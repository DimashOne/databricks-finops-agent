package costdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"databricks-finops-agent/internal/databricks"
	"databricks-finops-agent/internal/finops"
)

// Cost bases of the live source.
const (
	BasisList      = "list"      // usage multiplied by the published price, always available
	BasisEffective = "effective" // cost after discounts, from the cost table that is in Beta
)

const (
	maxUsageRows = 200_000 // grouped rows held in memory for one analysis
	maxNames     = 50_000
	// freeSKU has no price by design: it records usage that is free of charge.
	freeSKU = "GENIE_FREE_USAGE"
)

// Querier runs one read-only query. It fails when the result has more than maxRows rows.
type Querier interface {
	Query(ctx context.Context, sql string, params []databricks.Param, maxRows int) (*databricks.Result, error)
}

// Live reads the system tables of a Databricks account.
type Live struct {
	DB    Querier
	Basis string
	Now   func() time.Time
}

// NewLive returns nil when no SQL warehouse is configured.
func NewLive(warehouse, basis string) (*Live, error) {
	switch basis {
	case "":
		basis = BasisList
	case BasisList, BasisEffective:
	default:
		return nil, fmt.Errorf("FINOPS_COST_BASIS %q must be %s or %s", basis, BasisList, BasisEffective)
	}
	client, err := databricks.NewClient(warehouse)
	if err != nil || client == nil {
		return nil, err
	}
	return &Live{DB: client, Basis: basis}, nil
}

func (l *Live) now() time.Time {
	if l.Now != nil {
		return l.Now().UTC()
	}
	return time.Now().UTC()
}

// lastCompleteDay is the newest UTC day that ended at least 12 hours ago: usage usually arrives by then.
func (l *Live) lastCompleteDay() time.Time {
	y, m, d := l.now().Add(-12 * time.Hour).Date()
	return time.Date(y, m, d-1, 0, 0, 0, 0, time.UTC)
}

// priceJoin finds the list price valid when the usage ended. A row can have no price.
const priceJoin = `LEFT JOIN system.billing.list_prices AS p
  ON p.cloud = u.cloud AND p.sku_name = u.sku_name AND p.usage_unit = u.usage_unit AND p.currency_code = 'USD'
  AND u.usage_end_time >= p.price_start_time AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)`

const listCost = "u.usage_quantity * p.pricing.effective_list.default"

const pricedUsage = "FROM system.billing.usage AS u\n" + priceJoin + "\nWHERE u.usage_date BETWEEN :start AND :end"

// costBasis is one way to price usage: the tables, the SQL columns and what the cost means.
type costBasis struct {
	dataset, meaning string
	alias            string // table with the workspace, SKU and product columns
	day, cost, dbus  string
	unpriced         string // condition for a record without a cost
	unpricedReason   string
	from             string
	fromWithUsage    string // also joins the usage row, which has the resource and the tags
}

const costWhere = "\nWHERE c.usage_start_time >= :start AND c.usage_start_time < date_add(:end, 1)"

var costBases = map[string]costBasis{
	BasisList: {
		dataset: "system.billing.usage and system.billing.list_prices",
		meaning: "list price (usage x published price); contractual discounts are not included",
		alias:   "u", day: "u.usage_date", cost: listCost, dbus: "IF(u.usage_unit = 'DBU', u.usage_quantity, 0)",
		unpriced: "p.sku_name IS NULL AND u.sku_name <> '" + freeSKU + "'", unpricedReason: "no matching list price",
		from: pricedUsage, fromWithUsage: pricedUsage,
	},
	BasisEffective: {
		dataset: "system.billing.cost",
		meaning: "effective cost after promotional and contractual discounts, before any prepaid commitment",
		// Add-ons and corrections are extra cost rows of one usage row, so units cannot be summed here.
		alias: "c", day: "to_date(c.usage_start_time)", cost: "c.effective_cost", dbus: "0",
		unpriced:       "c.effective_cost IS NULL",
		unpricedReason: "no effective cost, which is normal for reseller contracts; use FINOPS_COST_BASIS=list there",
		from:           "FROM system.billing.cost AS c" + costWhere,
		fromWithUsage: "FROM system.billing.cost AS c\nLEFT JOIN system.billing.usage AS u " +
			"ON u.record_id = c.related_usage_record_id AND u.usage_date BETWEEN :start AND :end" + costWhere,
	},
}

// resourceExpr names the most specific object behind a usage row as kind/workspace/id: most IDs are
// unique only inside their workspace.
var resourceExpr = func() string {
	var b strings.Builder
	b.WriteString("CASE")
	for _, k := range [][2]string{
		{"warehouse", "warehouse_id"}, {"job", "job_id"}, {"pipeline", "dlt_pipeline_id"}, {"endpoint", "endpoint_name"},
		{"app", "app_name"}, {"database", "database_instance_id"}, {"cluster", "cluster_id"}, {"notebook", "notebook_id"},
	} {
		fmt.Fprintf(&b, " WHEN u.usage_metadata.%s IS NOT NULL THEN concat('%s/', u.workspace_id, '/', u.usage_metadata.%s)", k[1], k[0], k[1])
	}
	return b.String() + " END"
}()

// usageFields maps row fields to fixed SQL. Nothing here comes from the model or the user.
// {t} is the main table of the cost basis; the other fields exist only in the usage table.
var usageFields = map[string]string{
	"resource":  resourceExpr,
	"sku":       "{t}.sku_name",
	"workspace": "{t}.workspace_id",
	"product":   "{t}.billing_origin_product",
	"tags":      "to_json(u.custom_tags)",
}

var workspaceID = regexp.MustCompile(`^\d{1,20}$`)

// workspaceFilter returns a condition with parameters, so IDs never become part of the SQL text.
func workspaceFilter(column string, ids []string) (string, []databricks.Param, error) {
	if len(ids) == 0 {
		return "", nil, nil
	}
	if len(ids) > 100 {
		return "", nil, errors.New("workspace_ids can have at most 100 entries")
	}
	var names []string
	var params []databricks.Param
	for i, id := range ids {
		if !workspaceID.MatchString(id) {
			return "", nil, fmt.Errorf("workspace_ids must hold numeric workspace IDs, not %q", id)
		}
		name := "w" + strconv.Itoa(i)
		names = append(names, ":"+name)
		params = append(params, databricks.Param{Name: name, Type: "STRING", Value: id})
	}
	return "\n  AND " + column + " IN (" + strings.Join(names, ", ") + ")", params, nil
}

func period(start, end time.Time) []databricks.Param {
	return []databricks.Param{
		{Name: "start", Type: "DATE", Value: start.Format(time.DateOnly)},
		{Name: "end", Type: "DATE", Value: end.Format(time.DateOnly)},
	}
}

type loaded struct {
	rows     []finops.CostRow
	cached   bool
	warnings []string
	notes    []string
}

// load returns cost per UTC day for [start, end]. All record types are summed: a correction is a
// negative row plus a new row, so filtering on the type would give a wrong total.
func (l *Live) load(ctx context.Context, start, end time.Time, fields, workspaces []string) (loaded, error) {
	var out loaded
	b := costBases[l.Basis]
	filter, params, err := workspaceFilter(b.alias+".workspace_id", workspaces)
	if err != nil {
		return out, err
	}
	from := b.from
	sel, groups := []string{"CAST(" + b.day + " AS STRING) AS day"}, []string{"1"}
	for _, f := range fields {
		if f == "resource" || f == "tags" {
			from = b.fromWithUsage
		}
		sel = append(sel, strings.Replace(usageFields[f], "{t}", b.alias, 1)+" AS f_"+f)
		groups = append(groups, strconv.Itoa(len(groups)+1))
	}
	sql := fmt.Sprintf(`SELECT %s,
  SUM(%s) AS cost, SUM(%s) AS dbus, COUNT_IF(%s) AS unpriced
%s%s
GROUP BY %s`, strings.Join(sel, ",\n  "), b.cost, b.dbus, b.unpriced, from, filter, strings.Join(groups, ", "))

	res, err := l.DB.Query(ctx, sql, append(period(start, end), params...), maxUsageRows)
	if errors.Is(err, databricks.ErrTooManyRows) {
		return out, fmt.Errorf("%w; narrow it with workspace_ids, fewer days, or broader dimensions such as workspace and product", err)
	}
	if err != nil {
		return out, err
	}
	out.cached = res.Cached

	noPrice := 0
	tagSets := map[string]map[string]string{} // rows with equal tags share one read-only map
	for _, r := range res.Rows {
		d, err := finops.ParseDay(r["day"])
		if err != nil {
			return out, err
		}
		n, _ := strconv.Atoi(r["unpriced"])
		noPrice += n
		row := finops.CostRow{
			Day: d, Currency: "USD", ChargeType: "usage",
			Resource: r["f_resource"], SKU: r["f_sku"], Workspace: r["f_workspace"], Product: r["f_product"],
		}
		if row.Cost, err = decimal(r["cost"]); err != nil {
			return out, err
		}
		if row.DBUs, err = decimal(r["dbus"]); err != nil {
			return out, err
		}
		if raw := r["f_tags"]; raw != "" {
			tags, ok := tagSets[raw]
			if !ok {
				if err := json.Unmarshal([]byte(raw), &tags); err != nil {
					return out, fmt.Errorf("decode tags: %w", err)
				}
				tagSets[raw] = tags
			}
			row.Tags = tags
		}
		out.rows = append(out.rows, row)
	}
	if noPrice > 0 {
		out.warnings = append(out.warnings, fmt.Sprintf("%d usage records have %s; their cost is unknown and not in the total", noPrice, b.unpricedReason))
	}
	if slices.Contains(fields, "resource") || slices.Contains(fields, "workspace") {
		out.notes = l.applyNames(ctx, out.rows)
	}
	return out, nil
}

// decimal reads a number that is empty when every value behind it was NULL.
func decimal(s string) (float64, error) {
	if s == "" {
		return 0, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || !finops.Finite(f) {
		return 0, fmt.Errorf("system tables returned an invalid number %q", s)
	}
	return f, nil
}

// latest keeps the newest version of each object: these tables add a row for every change.
func latest(id string) string {
	return " QUALIFY ROW_NUMBER() OVER (PARTITION BY workspace_id, " + id + " ORDER BY change_time DESC) = 1"
}

// nameQueries read the current name of each object. All but the first cover only the region of the warehouse.
var nameQueries = map[string]string{
	"workspace": "SELECT workspace_id, workspace_id AS id, workspace_name AS name FROM system.access.workspaces_latest",
	"warehouse": "SELECT workspace_id, warehouse_id AS id, warehouse_name AS name FROM system.compute.warehouses" + latest("warehouse_id"),
	"job":       "SELECT workspace_id, job_id AS id, name FROM system.lakeflow.jobs" + latest("job_id"),
	"pipeline":  "SELECT workspace_id, pipeline_id AS id, name FROM system.lakeflow.pipelines" + latest("pipeline_id"),
	// Job clusters are left out: there is a new one for every run.
	"cluster": "SELECT workspace_id, cluster_id AS id, cluster_name AS name FROM system.compute.clusters WHERE cluster_source IN ('UI', 'API')" + latest("cluster_id"),
}

// names reads the names of the given kinds. A kind that cannot be read is reported, not fatal.
func (l *Live) names(ctx context.Context, kinds []string) (map[string]string, []string) {
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		out   = map[string]string{}
		notes []string
	)
	for _, kind := range kinds {
		sql, ok := nameQueries[kind]
		if !ok {
			continue
		}
		wg.Go(func() {
			res, err := l.DB.Query(ctx, sql, nil, maxNames)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				notes = append(notes, fmt.Sprintf("%s names are not available, so IDs are shown: %v", kind, err))
				return
			}
			for _, r := range res.Rows {
				if name := strings.TrimSpace(r["name"]); name != "" {
					out[kind+"/"+r["workspace_id"]+"/"+r["id"]] = name
				}
			}
		})
	}
	wg.Wait()
	slices.Sort(notes)
	return out, notes
}

// applyNames replaces IDs with "name (id)". The ID stays, because names are neither unique nor stable.
func (l *Live) applyNames(ctx context.Context, rows []finops.CostRow) []string {
	kinds := []string{"workspace"}
	for _, r := range rows {
		if kind, _, ok := strings.Cut(r.Resource, "/"); ok && !slices.Contains(kinds, kind) {
			kinds = append(kinds, kind)
		}
	}
	names, notes := l.names(ctx, kinds)
	for i := range rows {
		rows[i].Resource = namedResource(names, rows[i].Resource)
		rows[i].Workspace = namedWorkspace(names, rows[i].Workspace)
	}
	return notes
}

func namedWorkspace(names map[string]string, id string) string {
	if name := names["workspace/"+id+"/"+id]; name != "" {
		return name + " (" + id + ")"
	}
	return id
}

func namedResource(names map[string]string, key string) string {
	p := strings.SplitN(key, "/", 3)
	if len(p) != 3 {
		return key
	}
	workspace, id := p[1], p[2]
	if name := names["workspace/"+workspace+"/"+workspace]; name != "" {
		workspace = name
	}
	if name := names[key]; name != "" {
		id = name + " (" + id + ")"
	}
	return p[0] + "/" + workspace + "/" + id
}

// fieldsFor lists the row fields a set of analysis dimensions needs.
func fieldsFor(dimensions []string) []string {
	var out []string
	for _, d := range dimensions {
		if strings.HasPrefix(d, "tag:") {
			d = "tags"
		}
		if _, ok := usageFields[d]; ok && !slices.Contains(out, d) {
			out = append(out, d)
		}
	}
	return out
}
