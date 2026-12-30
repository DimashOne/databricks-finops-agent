package costdata

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"databricks-finops-agent/internal/finops"
)

const WasteDescription = "Check live Databricks compute for common waste: SQL warehouses that run without queries or stop too late, all-purpose clusters without auto termination, jobs on all-purpose compute, and money spent on failed job runs. Read-only and deterministic. Returns evidence with the cost in scope, not a savings figure. Each check has its own status, and a check that could not run is reported as unavailable. Costs of different checks can overlap: never add them up."

// Limits of the checks. They follow the defaults and advice in the Databricks documentation.
const (
	serverlessStopMinutes = 10
	classicStopMinutes    = 45
	clusterStopMinutes    = 120
	lowUsePct             = 25  // queries ran for less than this share of the running time
	minRunningMinutes     = 120 // shorter use says nothing
	maxWasteRows          = 20_000
)

type WasteInput struct {
	Days         int      `json:"days,omitempty" jsonschema:"Trailing complete days to check, 1 to 92 (default 30)"`
	WorkspaceIDs []string `json:"workspace_ids,omitempty" jsonschema:"Only these workspaces, as numeric workspace IDs"`
}

type WasteOutput struct {
	PeriodStart string       `json:"period_start"`
	PeriodEnd   string       `json:"period_end"`
	CostBasis   string       `json:"cost_basis"`
	Currency    string       `json:"currency"`
	Checks      []WasteCheck `json:"checks"`
	Notes       []string     `json:"notes"`
}

type WasteCheck struct {
	ID       string         `json:"id"`
	Status   finops.Status  `json:"status"`
	Reason   string         `json:"reason,omitempty"`
	Examined int            `json:"examined"` // objects with cost in the period
	Total    int            `json:"finding_count"`
	Counts   map[string]int `json:"problem_counts,omitempty"` // one object can have several problems
	Findings []WasteFinding `json:"findings"`
}

type WasteFinding struct {
	Entity      string             `json:"entity"`
	Problems    []WasteProblem     `json:"problems"`
	CostInScope float64            `json:"cost_in_scope"` // all cost of the entity, not a saving
	Evidence    map[string]float64 `json:"evidence,omitempty"`
}

type WasteProblem struct {
	Code string `json:"code"`
	Text string `json:"text"`
}

type wasteRule struct {
	id   string
	kind string // of the objects, as in resourceExpr
	sql  string // {filter} limits a table to the chosen workspaces
	// assess returns no problem for an object that is fine.
	assess func(r wasteRow) (problems []WasteProblem, evidence map[string]float64)
}

type wasteRow map[string]string

// num returns NaN for a missing value, so a missing setting is never mistaken for zero.
func (r wasteRow) num(col string) float64 {
	f, err := strconv.ParseFloat(r[col], 64)
	if err != nil {
		return math.NaN()
	}
	return f
}

const wasteUsage = pricedUsage + "{filter}"

const allPurposeSpend = `spend AS (
  SELECT u.workspace_id, u.usage_metadata.cluster_id AS cluster_id, SUM(` + listCost + `) AS cost
  ` + wasteUsage + ` AND u.billing_origin_product = 'ALL_PURPOSE' AND u.usage_metadata.cluster_id IS NOT NULL
  GROUP BY 1, 2
)`

// Every query starts with the usage of the period. The other tables cover only the region of the SQL
// warehouse, so objects that are not in them are left out: without their history they would look idle.
var wasteRules = []wasteRule{
	{
		id: "warehouse_idle", kind: "warehouse",
		// query_minutes adds up overlapping queries, so it is at least the time in which any query ran.
		sql: `WITH warehouses AS (
  SELECT workspace_id, warehouse_id, warehouse_type, warehouse_size, auto_stop_minutes FROM system.compute.warehouses` + latest("warehouse_id") + `
), usage_rows AS (
  SELECT u.workspace_id, u.usage_metadata.warehouse_id AS warehouse_id, u.usage_start_time, u.usage_end_time, SUM(` + listCost + `) AS cost
  ` + wasteUsage + ` AND u.usage_metadata.warehouse_id IS NOT NULL
  GROUP BY 1, 2, 3, 4
), queries AS (
  SELECT workspace_id, compute.warehouse_id AS warehouse_id, start_time, COALESCE(end_time, start_time) AS end_time
  FROM system.query.history
  WHERE compute.warehouse_id IS NOT NULL AND start_time >= date_sub(:start, 1) AND start_time < date_add(:end, 1){filter}
), busy_hours AS (
  SELECT DISTINCT workspace_id, warehouse_id, explode(sequence(date_trunc('HOUR', start_time), date_trunc('HOUR', end_time), INTERVAL 1 HOUR)) AS hour FROM queries
), idle AS (
  SELECT x.workspace_id, x.warehouse_id, SUM(x.cost) AS idle_cost
  FROM usage_rows AS x LEFT ANTI JOIN busy_hours AS b
    ON b.workspace_id = x.workspace_id AND b.warehouse_id = x.warehouse_id AND b.hour >= date_trunc('HOUR', x.usage_start_time) AND b.hour < x.usage_end_time
  GROUP BY 1, 2
), query_time AS (
  SELECT workspace_id, warehouse_id, COUNT(*) AS queries, SUM(unix_timestamp(end_time) - unix_timestamp(start_time)) / 60 AS query_minutes
  FROM queries WHERE start_time >= :start GROUP BY 1, 2
), events AS (
  SELECT workspace_id, warehouse_id, event_type, event_time,
    LEAD(event_time) OVER (PARTITION BY workspace_id, warehouse_id ORDER BY event_time) AS next_time
  FROM system.compute.warehouse_events WHERE event_time >= date_sub(:start, 30){filter}
), running AS (
  SELECT workspace_id, warehouse_id,
    SUM(GREATEST(0, unix_timestamp(LEAST(COALESCE(next_time, current_timestamp()), CAST(date_add(:end, 1) AS TIMESTAMP))) - unix_timestamp(GREATEST(event_time, CAST(:start AS TIMESTAMP))))) / 60 AS running_minutes
  FROM events WHERE event_type IN ('RUNNING', 'SCALED_UP', 'SCALED_DOWN') GROUP BY 1, 2
), totals AS (
  SELECT workspace_id, warehouse_id, SUM(cost) AS cost FROM usage_rows GROUP BY 1, 2
)
SELECT t.workspace_id, t.warehouse_id AS id, t.cost, w.warehouse_type, w.auto_stop_minutes,
  COALESCE(i.idle_cost, 0) AS idle_cost, COALESCE(q.queries, 0) AS queries, COALESCE(q.query_minutes, 0) AS query_minutes, r.running_minutes
FROM totals AS t JOIN warehouses AS w ON w.workspace_id = t.workspace_id AND w.warehouse_id = t.warehouse_id
LEFT JOIN idle AS i ON i.workspace_id = t.workspace_id AND i.warehouse_id = t.warehouse_id
LEFT JOIN query_time AS q ON q.workspace_id = t.workspace_id AND q.warehouse_id = t.warehouse_id
LEFT JOIN running AS r ON r.workspace_id = t.workspace_id AND r.warehouse_id = t.warehouse_id
WHERE t.cost > 0`,
		assess: assessWarehouse,
	},
	{
		id: "cluster_auto_termination", kind: "cluster",
		sql: `WITH clusters AS (
  SELECT workspace_id, cluster_id, auto_termination_minutes FROM system.compute.clusters
  WHERE cluster_source IN ('UI', 'API')` + latest("cluster_id") + `
), ` + allPurposeSpend + `
SELECT s.workspace_id, s.cluster_id AS id, s.cost, COALESCE(c.auto_termination_minutes, 0) AS auto_termination_minutes
FROM spend AS s JOIN clusters AS c ON c.workspace_id = s.workspace_id AND c.cluster_id = s.cluster_id
WHERE s.cost > 0`,
		assess: func(r wasteRow) ([]WasteProblem, map[string]float64) {
			stop := r.num("auto_termination_minutes")
			evidence := map[string]float64{"auto_termination_minutes": stop}
			switch {
			case stop == 0:
				return []WasteProblem{{"never_stops", "the cluster never stops by itself"}}, evidence
			case stop > clusterStopMinutes:
				return []WasteProblem{{"stops_late", fmt.Sprintf("the cluster stops only after %g idle minutes", stop)}}, evidence
			}
			return nil, nil
		},
	},
	{
		id: "jobs_on_all_purpose", kind: "cluster",
		sql: `WITH clusters AS (
  SELECT DISTINCT workspace_id, cluster_id FROM system.compute.clusters WHERE cluster_source IN ('UI', 'API')
), runs AS (
  SELECT workspace_id, job_id, job_run_id, explode(compute_ids) AS cluster_id FROM system.lakeflow.job_task_run_timeline
  WHERE period_start_time >= :start AND period_start_time < date_add(:end, 1){filter}
), jobs AS (
  SELECT r.workspace_id, r.cluster_id, COUNT(DISTINCT r.job_id) AS jobs, COUNT(DISTINCT r.job_run_id) AS job_runs
  FROM runs AS r JOIN clusters AS c ON c.workspace_id = r.workspace_id AND c.cluster_id = r.cluster_id GROUP BY 1, 2
), ` + allPurposeSpend + `
SELECT s.workspace_id, s.cluster_id AS id, s.cost, COALESCE(j.jobs, 0) AS jobs, COALESCE(j.job_runs, 0) AS job_runs
FROM spend AS s LEFT JOIN jobs AS j ON j.workspace_id = s.workspace_id AND j.cluster_id = s.cluster_id
WHERE s.cost > 0`,
		assess: func(r wasteRow) ([]WasteProblem, map[string]float64) {
			if !(r.num("job_runs") > 0) {
				return nil, nil
			}
			return []WasteProblem{{"jobs_on_all_purpose", "scheduled jobs run on all-purpose compute, which has a higher DBU price than job compute; the cost also includes interactive work"}},
				map[string]float64{"jobs": r.num("jobs"), "job_runs": r.num("job_runs")}
		},
	},
	{
		id: "failed_job_runs", kind: "job",
		sql: `WITH results AS (
  SELECT workspace_id, job_id, run_id, MAX(IF(result_state IN ('FAILED', 'ERROR', 'TIMED_OUT'), 1, 0)) AS failed
  FROM system.lakeflow.job_run_timeline
  WHERE period_start_time >= :start AND result_state IS NOT NULL{filter} GROUP BY 1, 2, 3
), spend AS (
  SELECT u.workspace_id, u.usage_metadata.job_id AS job_id, u.usage_metadata.job_run_id AS run_id, SUM(` + listCost + `) AS cost
  ` + wasteUsage + ` AND u.usage_metadata.job_run_id IS NOT NULL
  GROUP BY 1, 2, 3
)
SELECT s.workspace_id, s.job_id AS id, SUM(s.cost) AS cost, COUNT(*) AS runs,
  SUM(r.failed) AS failed_runs, SUM(IF(r.failed = 1, s.cost, 0)) AS failed_cost
FROM spend AS s JOIN results AS r ON r.workspace_id = s.workspace_id AND r.job_id = s.job_id AND r.run_id = s.run_id
GROUP BY 1, 2 HAVING SUM(s.cost) > 0`,
		assess: func(r wasteRow) ([]WasteProblem, map[string]float64) {
			if !(r.num("failed_cost") >= 0.01) {
				return nil, nil
			}
			return []WasteProblem{{"failed_runs", "runs failed after they used paid compute"}},
				map[string]float64{"failed_runs": r.num("failed_runs"), "runs": r.num("runs"), "failed_run_cost": r.num("failed_cost")}
		},
	},
}

func assessWarehouse(r wasteRow) ([]WasteProblem, map[string]float64) {
	stop, limit := r.num("auto_stop_minutes"), float64(classicStopMinutes)
	if r["warehouse_type"] == "SERVERLESS" {
		limit = serverlessStopMinutes
	}
	running, busy := r.num("running_minutes"), r.num("query_minutes")
	evidence := map[string]float64{
		"auto_stop_minutes": stop, "running_minutes": running, "query_minutes": busy,
		"queries": r.num("queries"), "cost_of_hours_without_queries": r.num("idle_cost"),
	}
	var problems []WasteProblem
	switch {
	case stop == 0:
		problems = append(problems, WasteProblem{"never_stops", "the warehouse never stops by itself"})
	case stop > limit:
		problems = append(problems, WasteProblem{"stops_late", fmt.Sprintf("the warehouse stops only after %g idle minutes; the default for this type is %g", stop, limit)})
	}
	if running >= minRunningMinutes && busy/running*100 < lowUsePct {
		evidence["query_share_pct_at_most"] = finops.Pct(busy, running)
		problems = append(problems, WasteProblem{"mostly_idle", "queries ran for only a small part of the running time"})
	}
	return problems, evidence
}

// Waste runs all checks at the same time. One failed check does not hide the others.
func (s *Service) Waste(ctx context.Context, in WasteInput) (*WasteOutput, error) {
	live, err := s.live()
	if err != nil {
		return nil, err
	}
	days, err := trailingDays(in.Days)
	if err != nil {
		return nil, err
	}
	filter, params, err := workspaceFilter("workspace_id", in.WorkspaceIDs)
	if err != nil {
		return nil, err
	}
	end := live.lastCompleteDay()
	start := end.AddDate(0, 0, 1-days)
	params = append(period(start, end), params...)

	results := make([][]map[string]string, len(wasteRules))
	errs := make([]error, len(wasteRules))
	var wg sync.WaitGroup
	for i, rule := range wasteRules {
		wg.Go(func() {
			res, err := live.DB.Query(ctx, strings.ReplaceAll(rule.sql, "{filter}", filter), params, maxWasteRows)
			if errs[i] = err; err == nil {
				results[i] = res.Rows
			}
		})
	}
	wg.Wait()
	if !slices.Contains(errs, nil) {
		return nil, errs[0]
	}

	kinds := []string{"workspace"}
	for i, rule := range wasteRules {
		if len(results[i]) > 0 && !slices.Contains(kinds, rule.kind) {
			kinds = append(kinds, rule.kind)
		}
	}
	names, notes := live.names(ctx, kinds)

	out := &WasteOutput{
		PeriodStart: start.Format(time.DateOnly), PeriodEnd: end.Format(time.DateOnly), Currency: "USD",
		CostBasis: costBases[BasisList].meaning,
		Notes: append(notes, "The checks see only compute in the region of the configured SQL warehouse.",
			"Virtual machines of classic compute are billed by the cloud provider and are not in these costs."),
	}
	for i, rule := range wasteRules {
		c := WasteCheck{ID: rule.id, Status: finops.StatusReady, Findings: []WasteFinding{}, Examined: len(results[i]), Counts: map[string]int{}}
		if errs[i] != nil {
			c.Status, c.Reason = finops.StatusUnavailable, errs[i].Error()
		} else if c.Examined == 0 {
			c.Reason = "no object of this type had a cost in the period"
		}
		for _, r := range results[i] {
			problems, evidence := rule.assess(r)
			if len(problems) == 0 {
				continue
			}
			for _, p := range problems {
				c.Counts[p.Code]++
			}
			for k, v := range evidence {
				if math.IsNaN(v) {
					delete(evidence, k) // unknown, not zero
				} else {
					evidence[k] = finops.Round2(v)
				}
			}
			c.Findings = append(c.Findings, WasteFinding{
				Entity:   namedResource(names, rule.kind+"/"+r["workspace_id"]+"/"+r["id"]),
				Problems: problems, CostInScope: finops.Round2(wasteRow(r).num("cost")), Evidence: evidence,
			})
		}
		sort.SliceStable(c.Findings, func(a, b int) bool { return c.Findings[a].CostInScope > c.Findings[b].CostInScope })
		c.Total, c.Findings = len(c.Findings), head(c.Findings)
		out.Checks = append(out.Checks, c)
	}
	return out, nil
}
