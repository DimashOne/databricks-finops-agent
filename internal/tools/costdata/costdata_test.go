package costdata

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	demodata "databricks-finops-agent/demo-data"
	"databricks-finops-agent/internal/databricks"
	"databricks-finops-agent/internal/finops"
	"databricks-finops-agent/internal/policy"
	"databricks-finops-agent/internal/tools/uploads"
)

const session = "s1"

var ctx = context.Background()

func withFile(t *testing.T, name, content string) *Service {
	t.Helper()
	store := uploads.NewStore()
	if _, err := store.Add(session, name, []byte(content)); err != nil {
		t.Fatal(err)
	}
	return &Service{Uploads: store}
}

func TestDemoFindsTheOneSpike(t *testing.T) {
	out, err := withFile(t, "d.csv", string(demodata.DailySampleCSV)).Anomalies(ctx, session, AnomalyInput{})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != finops.StatusReady || out.Day != "2026-11-29" || out.Total != 1 || out.Anomalies[0].Value != "notebook/feature-experiments" {
		t.Fatalf("got %+v", out)
	}
	if out.Data.Currency != "USD" || out.Data.CostBasis != "list_cost" {
		t.Fatalf("provenance %+v", out.Data)
	}
}

func TestDemoAllocationBalances(t *testing.T) {
	out, err := withFile(t, "d.csv", string(demodata.DailySampleCSV)).Allocation(ctx, session, AllocationInput{})
	if err != nil {
		t.Fatal(err)
	}
	if d := out.Allocated + out.Unallocated + out.NonUsage - out.Total; d > .02 || d < -.02 {
		t.Fatalf("does not balance by %v: %+v", d, out)
	}
	if out.UntaggedCount != 1 || len(out.Hygiene) != 1 || out.OwnerCount != 5 {
		t.Fatalf("got %+v", out)
	}
}

func TestUploadsKeepUnitsAndShowProblems(t *testing.T) {
	out, err := withFile(t, "u.csv", "usage_date,list_cost,billing_origin_product,usage_quantity,usage_unit\n2026-10-31,5,SQL,10,DBU\n2026-11-01,7,JOBS,20,DBU\n2026-11-02,1,STORAGE,99,GB\nTotal,5,,,\n").
		Breakdown(ctx, session, BreakdownInput{})
	if err != nil || out.Total != 13 || out.TotalDBUs != 30 || out.Status != finops.StatusPartial || len(out.Data.Warnings) != 1 {
		t.Fatalf("got %+v, %v", out, err)
	}
	for name, content := range map[string]string{
		"mixed currency": "date,cost,currency\n2026-11-01,5,USD\n2026-11-01,5,EUR\n",
		"no cost":        "date,amount\n2026-11-01,5\n",
		"no date":        "when,cost\n2026-11-01,5\n",
	} {
		if _, err := withFile(t, "x.csv", content).Allocation(ctx, session, AllocationInput{}); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	if _, err := (&Service{Uploads: uploads.NewStore()}).Anomalies(ctx, session, AnomalyInput{}); err == nil {
		t.Error("no file and no live source: expected an error")
	}
}

type row = map[string]string

// fakeDB answers by a piece of the SQL text and checks every query against the policy.
type fakeDB struct {
	t       *testing.T
	answers map[string][]row
	fail    map[string]error
	mu      sync.Mutex
	sql     []string
	params  [][]databricks.Param
}

func (f *fakeDB) Query(_ context.Context, sql string, params []databricks.Param, _ int) (*databricks.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sql, f.params = append(f.sql, sql), append(f.params, params)
	if err := policy.ValidateReadOnlySQL(sql); err != nil {
		f.t.Errorf("%v\n%s", err, sql)
	}
	for _, p := range params {
		if !strings.Contains(sql, ":"+p.Name) {
			f.t.Errorf("parameter %s is not used:\n%s", p.Name, sql)
		}
	}
	for piece, err := range f.fail {
		if strings.Contains(sql, piece) {
			return nil, err
		}
	}
	for piece, rows := range f.answers {
		if strings.Contains(sql, piece) {
			return &databricks.Result{Rows: rows}, nil
		}
	}
	return &databricks.Result{}, nil
}

func liveService(t *testing.T, f *fakeDB) *Service {
	f.t = t
	return &Service{Uploads: uploads.NewStore(), Live: &Live{DB: f, Basis: BasisList,
		// 11:00 UTC on the 20th: the 19th ended less than 12 hours ago, so the 18th is the last complete day.
		Now: func() time.Time { return time.Date(2026, 11, 20, 11, 0, 0, 0, time.UTC) }}}
}

func TestLastCompleteDay(t *testing.T) {
	for hour, want := range map[int]string{11: "2026-11-18", 12: "2026-11-19", 23: "2026-11-19"} {
		l := &Live{Now: func() time.Time { return time.Date(2026, 11, 20, hour, 0, 0, 0, time.UTC) }}
		if got := l.lastCompleteDay().Format(time.DateOnly); got != want {
			t.Errorf("at %d:00 UTC: got %s, want %s", hour, got, want)
		}
	}
}

func TestLiveBreakdown(t *testing.T) {
	f := &fakeDB{answers: map[string][]row{
		"AS f_workspace": {
			{"day": "2026-11-05", "f_product": "SQL", "f_workspace": "11", "cost": "40", "dbus": "80", "unpriced": "0"},
			{"day": "2026-11-12", "f_product": "SQL", "f_workspace": "11", "cost": "70", "dbus": "140", "unpriced": "0"},
			{"day": "2026-11-12", "f_product": "SQL", "f_workspace": "11", "cost": "-10.00", "dbus": "-20", "unpriced": "0"}, // retraction
			{"day": "2026-11-18", "f_product": "JOBS", "f_workspace": "22", "cost": "40", "dbus": "200", "unpriced": "0"},
		},
		"workspaces_latest": {{"workspace_id": "11", "id": "11", "name": "analytics"}},
	}}
	out, err := liveService(t, f).Breakdown(ctx, session, BreakdownInput{SourceInput: SourceInput{WorkspaceIDs: []string{"11", "22"}}, GroupBy: []string{"product", "workspace"}, Days: 7, Compare: true})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != finops.StatusReady || out.Total != 100 || out.TotalDBUs != 320 || *out.PreviousTotal != 40 {
		t.Fatalf("got %+v", out)
	}
	if out.Groups[0].Key["workspace"] != "analytics (11)" || out.Groups[1].Key["workspace"] != "22" {
		t.Errorf("a known workspace shows its name and ID, an unknown one its ID: %+v", out.Groups)
	}
	if out.Data.PeriodStart != "2026-11-12" || out.Data.PeriodEnd != "2026-11-18" || !strings.Contains(out.Data.CostBasis, "list price") {
		t.Errorf("provenance %+v", out.Data)
	}
	sql := f.sql[0]
	for _, want := range []string{"BETWEEN :start AND :end", "u.workspace_id IN (:w0, :w1)", "p.price_end_time IS NULL OR", "p.currency_code = 'USD'"} {
		if !strings.Contains(sql, want) {
			t.Errorf("SQL lacks %q:\n%s", want, sql)
		}
	}
	if strings.Contains(sql, "record_type") {
		t.Error("corrections must not be filtered out")
	}
	if p := f.params[0]; p[0].Value != "2026-11-05" || p[2].Value != "11" {
		t.Errorf("params %+v", p)
	}
}

func TestUnpricedUsageIsNotSilent(t *testing.T) {
	f := &fakeDB{answers: map[string][]row{"AS f_product": {
		{"day": "2026-11-18", "f_product": "SQL", "cost": "10", "dbus": "20", "unpriced": "0"},
		{"day": "2026-11-18", "f_product": "NEW", "dbus": "5", "unpriced": "3"}, // SUM over missing prices is NULL
	}}}
	out, err := liveService(t, f).Breakdown(ctx, session, BreakdownInput{Days: 1})
	if err != nil || out.Status != finops.StatusPartial || out.Total != 10 || !strings.Contains(strings.Join(out.Data.Warnings, " "), "3 usage records") {
		t.Fatalf("got %+v, %v", out, err)
	}
}

func TestLiveAllocationReadsTagsAndNames(t *testing.T) {
	f := &fakeDB{
		answers: map[string][]row{
			"AS f_tags": {
				{"day": "2026-10-20", "f_resource": "warehouse/11/abc", "f_workspace": "11", "f_product": "SQL", "f_tags": `{"team":"core"}`, "cost": "70"},
				{"day": "2026-11-18", "f_resource": "job/11/7", "f_workspace": "11", "f_product": "JOBS", "f_tags": `{}`, "cost": "30"},
			},
			"warehouse_name": {{"workspace_id": "11", "id": "abc", "name": "BI"}},
		},
		fail: map[string]error{"system.lakeflow.jobs": errors.New("no permission")},
	}
	out, err := liveService(t, f).Allocation(ctx, session, AllocationInput{})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != finops.StatusReady || out.Allocated != 70 || out.Unallocated != 30 || out.TopUntagged[0].Entity != "11: job/11/7" {
		t.Fatalf("got %+v", out)
	}
	if len(out.Data.Notes) != 1 || !strings.Contains(out.Data.Notes[0], "job names") {
		t.Errorf("missing names are a note: %+v", out.Data)
	}
}

func TestEffectiveCostUsesTheCostTable(t *testing.T) {
	f := &fakeDB{answers: map[string][]row{"system.billing.cost": {{"f_workspace": "11", "day": "2026-11-18", "f_sku": "X", "cost": "5", "dbus": "0", "unpriced": "0"}}}}
	svc := liveService(t, f)
	svc.Live.Basis = BasisEffective
	out, err := svc.Breakdown(ctx, session, BreakdownInput{SourceInput: SourceInput{WorkspaceIDs: []string{"11"}}, GroupBy: []string{"sku"}, Days: 1})
	if err != nil || out.Total != 5 || !strings.Contains(out.Data.CostBasis, "effective") {
		t.Fatalf("got %+v, %v", out, err)
	}
	for _, want := range []string{"SUM(c.effective_cost)", "c.sku_name AS f_sku", "c.workspace_id IN (:w0)"} {
		if !strings.Contains(f.sql[0], want) {
			t.Errorf("SQL lacks %q:\n%s", want, f.sql[0])
		}
	}
	if strings.Contains(f.sql[0], "system.billing.usage") {
		t.Error("the usage table is not needed for the SKU")
	}
	if _, err := svc.Allocation(ctx, session, AllocationInput{}); err != nil || !strings.Contains(f.sql[len(f.sql)-1]+f.sql[1], "c.related_usage_record_id") {
		t.Errorf("tags need the usage table: %v", err)
	}
}

func TestInputNeverReachesTheSQLText(t *testing.T) {
	for _, bad := range []string{"1' OR '1'='1", "", "abc", "1;2"} {
		f := &fakeDB{}
		if _, err := liveService(t, f).Breakdown(ctx, session, BreakdownInput{SourceInput: SourceInput{WorkspaceIDs: []string{bad}}}); err == nil || len(f.sql) > 0 {
			t.Errorf("workspace %q must be refused before a query", bad)
		}
	}
	f := &fakeDB{answers: map[string][]row{"list_prices": {{"sku_name": "A_JOBS", "cloud": "GCP", "usage_unit": "DBU", "currency_code": "USD", "list_price": "0.35", "effective_price": "0.30"}}}}
	svc := liveService(t, f)
	out, err := svc.Prices(ctx, PricesInput{Search: "jobs", Cloud: "gcp"})
	if err != nil || out.Count != 1 || out.Prices[0].List != .35 || out.Prices[0].Effective != .3 || strings.Contains(f.sql[0], "jobs") {
		t.Errorf("got %+v, %v\n%v", out, err, f.sql)
	}
	for _, in := range []PricesInput{{}, {Search: "a' OR 1=1"}, {Search: "JOBS", Cloud: "x"}} {
		if _, err := svc.Prices(ctx, in); err == nil {
			t.Errorf("%+v must be refused", in)
		}
	}
}

func check(t *testing.T, out *WasteOutput, id string) WasteCheck {
	t.Helper()
	i := slices.IndexFunc(out.Checks, func(c WasteCheck) bool { return c.ID == id })
	if i < 0 {
		t.Fatalf("no check %s", id)
	}
	return out.Checks[i]
}

func TestWaste(t *testing.T) {
	f := &fakeDB{
		answers: map[string][]row{
			"busy_hours": {
				{"workspace_id": "11", "id": "late", "cost": "100", "warehouse_type": "SERVERLESS", "auto_stop_minutes": "45", "idle_cost": "60", "queries": "9", "query_minutes": "7", "running_minutes": "1400"},
				{"workspace_id": "11", "id": "good", "cost": "900", "warehouse_type": "SERVERLESS", "auto_stop_minutes": "10", "idle_cost": "0", "queries": "900", "query_minutes": "1300", "running_minutes": "1400"},
				{"workspace_id": "11", "id": "classic", "cost": "50", "warehouse_type": "PRO", "auto_stop_minutes": "45", "idle_cost": "0", "queries": "1", "query_minutes": "1"}, // running time unknown
				{"workspace_id": "11", "id": "never", "cost": "200", "warehouse_type": "PRO", "auto_stop_minutes": "0", "idle_cost": "150", "queries": "0", "query_minutes": "0"},
			},
			"AS auto_termination_minutes": {
				{"workspace_id": "11", "id": "c1", "cost": "10", "auto_termination_minutes": "0"},
				{"workspace_id": "11", "id": "c2", "cost": "20", "auto_termination_minutes": "60"},
			},
			"failed_runs":          {{"workspace_id": "11", "id": "7", "cost": "30", "runs": "10", "failed_runs": "2", "failed_cost": "6.5"}},
			"cluster_name AS name": {{"workspace_id": "11", "id": "c1", "name": "shared"}},
		},
		fail: map[string]error{"job_task_run_timeline": errors.New("INSUFFICIENT_PERMISSIONS")},
	}
	out, err := liveService(t, f).Waste(ctx, WasteInput{WorkspaceIDs: []string{"11"}})
	if err != nil {
		t.Fatal(err)
	}
	w := check(t, out, "warehouse_idle")
	if w.Examined != 4 || w.Total != 2 || w.Findings[0].Entity != "warehouse/11/never" || w.Findings[1].Entity != "warehouse/11/late" {
		t.Fatalf("got %+v", w)
	}
	if w.Counts["never_stops"] != 1 || w.Counts["stops_late"] != 1 || w.Counts["mostly_idle"] != 1 || len(w.Findings[1].Problems) != 2 {
		t.Errorf("problems must be counted by kind: %+v", w)
	}
	if e := w.Findings[1].Evidence; e["query_share_pct_at_most"] != .5 || e["cost_of_hours_without_queries"] != 60 || w.Findings[1].CostInScope != 100 {
		t.Errorf("evidence %+v", e)
	}
	if _, ok := w.Findings[0].Evidence["running_minutes"]; ok {
		t.Error("an unknown running time must be left out, not reported as zero")
	}
	if c := check(t, out, "cluster_auto_termination"); c.Total != 1 || c.Findings[0].Entity != "cluster/11/shared (c1)" {
		t.Errorf("got %+v", c)
	}
	if c := check(t, out, "jobs_on_all_purpose"); c.Status != finops.StatusUnavailable || c.Reason == "" {
		t.Errorf("a check that failed must say so: %+v", c)
	}
	if c := check(t, out, "failed_job_runs"); c.Total != 1 || c.Findings[0].Evidence["failed_run_cost"] != 6.5 {
		t.Errorf("got %+v", c)
	}
	for _, sql := range f.sql {
		if strings.Contains(sql, "{filter}") || strings.Contains(sql, ":start") && !strings.Contains(sql, "IN (:w0)") {
			t.Errorf("the workspace filter is missing:\n%s", sql)
		}
	}
	if _, err := liveService(t, &fakeDB{fail: map[string]error{"SELECT": errors.New("login expired")}}).Waste(ctx, WasteInput{}); err == nil {
		t.Error("when every check fails, the call fails")
	}
	if _, err := (&Service{}).Waste(ctx, WasteInput{}); err == nil {
		t.Error("the checks need the live source")
	}
}

func TestUploadWorkspaceFilterMatchesTheID(t *testing.T) {
	svc := withFile(t, "u.csv", "date,cost,workspace_name,workspace_id\n2026-11-01,5,prod,11\n2026-11-01,7,dev,22\n")
	out, err := svc.Breakdown(ctx, session, BreakdownInput{SourceInput: SourceInput{WorkspaceIDs: []string{"11"}}, GroupBy: []string{"workspace"}})
	if err != nil || out.Total != 5 || out.Groups[0].Key["workspace"] != "prod" {
		t.Fatalf("got %+v, %v", out, err)
	}
}

func TestSpikeOfOneDimensionStillExplainsTheChange(t *testing.T) {
	var rows []row
	for d := range 29 { // 21 October to 18 November
		cost := "10"
		if d == 28 {
			cost = "100"
		}
		rows = append(rows, row{"day": time.Date(2026, 10, 21+d, 0, 0, 0, 0, time.UTC).Format(time.DateOnly), "f_sku": "X", "f_product": "SQL", "f_workspace": "11", "cost": cost})
	}
	svc := liveService(t, &fakeDB{answers: map[string][]row{"AS f_product": rows}})
	out, err := svc.Anomalies(ctx, session, AnomalyInput{Dimensions: []string{"sku"}})
	if err != nil || out.Total != 1 || len(out.Anomalies[0].TopChanges) != 1 {
		t.Fatalf("got %+v, %v", out, err)
	}
}

func TestCommitment(t *testing.T) {
	var rows []row
	for d := range 49 { // 1 October to 18 November
		rows = append(rows, row{"day": time.Date(2026, 10, 1+d, 0, 0, 0, 0, time.UTC).Format(time.DateOnly), "cost": "10", "unpriced": "0"})
	}
	svc := liveService(t, &fakeDB{answers: map[string][]row{"system.billing.usage": rows}})
	in := CommitmentInput{Amount: 1000, Currency: "GBP", StartDate: "2026-10-01", EndDate: "2027-01-08", USDRate: .8, DiscountPct: 50}
	out, err := svc.Commitment(ctx, in)
	if err != nil || out.Status != finops.StatusReady || out.Used != 196 || *out.ProjectedUse != 400 || *out.ProjectedUnused != 600 || out.Currency != "GBP" {
		t.Fatalf("got %+v, %v", out, err)
	}
	in.Currency = "gbp"
	if out, err := svc.Commitment(ctx, in); err != nil || out.Currency != "GBP" {
		t.Errorf("got %+v, %v", out, err)
	}
	for name, change := range map[string]func(*CommitmentInput){
		"no exchange rate": func(i *CommitmentInput) { i.USDRate = 0 },
		"rate for USD":     func(i *CommitmentInput) { i.Currency = "USD" },
		"no amount":        func(i *CommitmentInput) { i.Amount = 0 },
		"bad date":         func(i *CommitmentInput) { i.StartDate = "x" },
		"not started":      func(i *CommitmentInput) { i.StartDate = "2026-12-01" },
		"full discount":    func(i *CommitmentInput) { i.DiscountPct = 100 },
	} {
		bad := in
		change(&bad)
		if _, err := svc.Commitment(ctx, bad); err == nil {
			t.Errorf("%s must be refused", name)
		}
	}
}

func TestCheckAccessPrintsOnlyMissingGrants(t *testing.T) {
	var out strings.Builder
	svc := liveService(t, &fakeDB{answers: map[string][]row{"current_user": {{"name": "me"}}}, fail: map[string]error{"system.query.history": &databricks.QueryError{State: "FAILED", Code: "BAD_REQUEST", Message: "denied"}}})
	if err := svc.Live.CheckAccess(ctx, &out, "team`x"); err != nil {
		t.Fatal(err)
	}
	if s := out.String(); !strings.Contains(s, "GRANT SELECT ON TABLE system.query.history TO `team``x`;") || strings.Contains(s, "SCHEMA system.billing") {
		t.Errorf("got:\n%s", s)
	}
	svc = liveService(t, &fakeDB{fail: map[string]error{"system.billing.usage": &databricks.QueryError{State: "FAILED", Code: "BAD_REQUEST", Message: "denied"}}})
	if err := svc.Live.CheckAccess(ctx, &out, "x"); err == nil {
		t.Error("a missing required table is an error")
	}
	out.Reset()
	svc = liveService(t, &fakeDB{fail: map[string]error{"system.query.history": errors.New("HTTP 429")}})
	if err := svc.Live.CheckAccess(ctx, &out, "x"); err != nil || strings.Contains(out.String(), "GRANT") || !strings.Contains(out.String(), "ERROR") {
		t.Errorf("a failed request is not a missing grant: %v\n%s", err, out.String())
	}
	svc = liveService(t, &fakeDB{fail: map[string]error{"system.billing.cost": errors.New("denied")}})
	svc.Live.Basis = BasisEffective
	if err := svc.Live.CheckAccess(ctx, &out, "x"); err == nil {
		t.Error("effective cost needs the cost table")
	}
}

func TestStaleDataIsNotReportedAsClean(t *testing.T) {
	f := &fakeDB{answers: map[string][]row{"AS f_workspace": {{"day": "2026-11-10", "f_workspace": "1", "cost": "10"}}}}
	out, err := liveService(t, f).Anomalies(ctx, session, AnomalyInput{})
	if err != nil || out.Status != finops.StatusUnavailable || len(out.Data.Warnings) == 0 {
		t.Fatalf("got %+v, %v", out, err)
	}
}

func TestBreakdownInputs(t *testing.T) {
	svc := withFile(t, "u.csv", "date,cost,service\n2026-10-31,5,A\n2026-11-01,7,B\n2026-11-02,-2,B\n")
	out, err := svc.Breakdown(ctx, session, BreakdownInput{GroupBy: []string{"month", "product"}})
	if err != nil || out.Total != 10 || len(out.Groups) != 2 || out.Groups[1].Cost != 5 {
		t.Fatalf("got %+v, %v", out, err)
	}
	for name, in := range map[string]BreakdownInput{
		"unknown dimension": {GroupBy: []string{"team"}},
		"repeated":          {GroupBy: []string{"product", "product"}},
		"four":              {GroupBy: []string{"product", "sku", "resource", "workspace"}},
		"compare by day":    {GroupBy: []string{"day"}, Compare: true},
		"days and start":    {Days: 3, StartDate: "2026-11-01"},
		"reversed":          {StartDate: "2026-11-02", EndDate: "2026-11-01"},
		"after the data":    {StartDate: "2026-11-05"},
	} {
		if _, err := svc.Breakdown(ctx, session, in); err == nil {
			t.Errorf("%s must be rejected", name)
		}
	}
}

// A table that a query reads but the access check or the grants do not name would fail only in use.
func TestAccessCoversEveryTableInTheQueries(t *testing.T) {
	grants, err := os.ReadFile("../../../docs/access.md")
	if err != nil {
		t.Fatal(err)
	}
	table := regexp.MustCompile(`system\.[a-z_]+\.[a-z_]+`)
	known := map[string]bool{}
	for _, s := range systemTables {
		known[s.name] = true
	}
	sources, err := filepath.Glob("*.go")
	if err != nil || len(sources) < 5 {
		t.Fatalf("sources: %v, %v", sources, err)
	}
	for _, file := range sources {
		if file == "access.go" || strings.HasSuffix(file, "_test.go") {
			continue
		}
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range table.FindAllString(string(src), -1) {
			if !known[name] {
				t.Errorf("%s reads %s, which the access check does not know", file, name)
			}
		}
	}
	for name := range known {
		if !strings.Contains(string(grants), "GRANT SELECT ON TABLE "+name) {
			t.Errorf("docs/access.md has no grant for %s", name)
		}
	}
}
