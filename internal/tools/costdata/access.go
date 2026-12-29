package costdata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"

	"databricks-finops-agent/internal/databricks"
)

// systemTables lists everything the agent reads.
var systemTables = []struct {
	name     string
	required bool
	purpose  string
}{
	{"system.billing.usage", true, "all cost questions"},
	{"system.billing.list_prices", true, "all cost questions"},
	{"system.billing.cost", false, "FINOPS_COST_BASIS=effective (Beta, an account admin enables it)"},
	{"system.access.workspaces_latest", false, "workspace names"},
	{"system.compute.warehouses", false, "warehouse names and checks"},
	{"system.compute.warehouse_events", false, "warehouse running time"},
	{"system.compute.clusters", false, "cluster names and checks"},
	{"system.query.history", false, "warehouse use; only times are read, never the query text"},
	{"system.lakeflow.jobs", false, "job names"},
	{"system.lakeflow.pipelines", false, "pipeline names"},
	{"system.lakeflow.job_run_timeline", false, "failed job runs"},
	{"system.lakeflow.job_task_run_timeline", false, "jobs on all-purpose compute"},
}

// CheckAccess reads one row of every table and prints what works, with the grants for what does not.
// It fails only when a table cannot be read that every cost question needs.
func (l *Live) CheckAccess(ctx context.Context, w io.Writer, principal string) error {
	who, err := l.DB.Query(ctx, "SELECT current_user() AS name", nil, 1)
	if err != nil {
		return err
	}
	if len(who.Rows) == 1 {
		fmt.Fprintf(w, "Signed in as %s\n\n", who.Rows[0]["name"])
	}
	errs := make([]error, len(systemTables))
	var wg sync.WaitGroup
	for i, t := range systemTables {
		wg.Go(func() {
			_, errs[i] = l.DB.Query(ctx, "SELECT 1 AS ok FROM "+t.name+" LIMIT 1", nil, 1)
		})
	}
	wg.Wait()

	var missing, schemas []string
	unchecked := 0
	blocked := false
	for i, t := range systemTables {
		state := "ok     "
		var refused *databricks.QueryError
		if errs[i] != nil && !errors.As(errs[i], &refused) {
			state = "ERROR  " // a failed request says nothing about the grants
			unchecked++
		} else if errs[i] != nil {
			state = "MISSING"
			missing = append(missing, t.name)
			if schema := t.name[:strings.LastIndex(t.name, ".")]; !slices.Contains(schemas, schema) {
				schemas = append(schemas, schema)
			}
		}
		if errs[i] != nil && (t.required || t.name == "system.billing.cost" && l.Basis == BasisEffective) {
			blocked = true
		}
		fmt.Fprintf(w, "%s  %-40s %s\n", state, t.name, t.purpose)
		if errs[i] != nil {
			fmt.Fprintf(w, "         %v\n", errs[i])
		}
	}
	switch {
	case unchecked > 0:
		fmt.Fprintf(w, "\n%d tables could not be checked; run the command again.\n", unchecked)
	case len(missing) == 0:
		fmt.Fprintln(w, "\nAll tables can be read.")
	}
	if len(missing) > 0 {
		printGrants(w, principal, schemas, missing)
	}
	if blocked {
		return errors.New("a table that every cost question needs could not be read")
	}
	return nil
}

func printGrants(w io.Writer, principal string, schemas, tables []string) {
	grantee := "`" + strings.ReplaceAll(principal, "`", "``") + "`"
	fmt.Fprintf(w, "\nTo give access, an account admin who is also a metastore admin runs:\n\nGRANT USE CATALOG ON CATALOG system TO %s;\n", grantee)
	for _, s := range schemas {
		fmt.Fprintf(w, "GRANT USE SCHEMA ON SCHEMA %s TO %s;\n", s, grantee)
	}
	for _, t := range tables {
		fmt.Fprintf(w, "GRANT SELECT ON TABLE %s TO %s;\n", t, grantee)
	}
}
