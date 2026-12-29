package costdata

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"databricks-finops-agent/internal/finops"
	"databricks-finops-agent/internal/tools/uploads"
)

// Column names by field, in order of preference. They cover FOCUS files and dumps of the billing system
// tables with a cost column; dotted names also reach into nested objects.
var (
	dayColumns       = []string{"ChargePeriodStart", "usage_date", "usage_start_time", "date", "day"}
	costColumns      = []string{"EffectiveCost", "BilledCost", "effective_cost", "list_cost", "cost"}
	currencyColumns  = []string{"BillingCurrency", "currency_code", "currency"}
	workspaceColumns = []string{"SubAccountName", "SubAccountId", "workspace_name", "workspace_id", "workspace"}
	productColumns   = []string{"billing_origin_product", "ServiceName", "product", "service"}
	skuColumns       = []string{"sku_name", "x_SkuName", "SkuId", "sku"}
	resourceColumns  = []string{"ResourceName", "ResourceId", "resource_name", "resource"}
	chargeColumns    = []string{"ChargeCategory", "charge_type"}
	tagColumns       = []string{"Tags", "x_Tags", "custom_tags", "tags"}
	tagPrefixes      = []string{"custom_tags.", "tags.", "tag_", "Tag"}
)

func field(row map[string]any, name string) any {
	if v, ok := row[name]; ok {
		return v
	}
	head, rest, nested := strings.Cut(name, ".")
	if m, ok := row[head].(map[string]any); nested && ok {
		return field(m, rest)
	}
	return nil
}

func text(row map[string]any, names []string) string {
	for _, n := range names {
		if s := scalarText(field(row, n)); s != "" {
			return s
		}
	}
	return ""
}

func scalarText(v any) string {
	switch v := v.(type) {
	case nil, map[string]any, []any:
		return ""
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64) // numeric IDs must not turn into 1e+11
	default:
		return strings.TrimSpace(fmt.Sprint(v))
	}
}

func number(v any) (float64, bool) {
	f, ok := uploads.Number(v)
	return f, ok && finops.Finite(f)
}

func rowDay(row map[string]any) (time.Time, bool) {
	for _, n := range dayColumns {
		switch v := field(row, n).(type) {
		case time.Time:
			return v.UTC().Truncate(24 * time.Hour), true
		case string:
			if d, err := finops.ParseDay(v); err == nil {
				return d, true
			}
		}
	}
	return time.Time{}, false
}

type tagColumn struct{ name, key string }

// flatTagColumns finds columns that hold one tag each, such as tags.team or tag_env.
func flatTagColumns(columns []string) []tagColumn {
	var out []tagColumn
	for _, col := range slices.Sorted(slices.Values(columns)) {
		for _, p := range tagPrefixes {
			if k, ok := strings.CutPrefix(col, p); ok && k != "" && !slices.Contains(tagColumns, col) {
				out = append(out, tagColumn{col, strings.ToLower(k)})
				break
			}
		}
	}
	return out
}

func rowTags(row map[string]any, flat []tagColumn) map[string]string {
	out := map[string]string{}
	set := func(k string, v any) {
		if s := scalarText(v); strings.TrimSpace(k) != "" && s != "" {
			out[k] = s
		}
	}
	for _, col := range tagColumns {
		v := row[col]
		if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
			var decoded any
			if json.Unmarshal([]byte(s), &decoded) == nil {
				v = decoded
			}
		}
		switch v := v.(type) {
		case map[string]any:
			for k, val := range v {
				set(k, val)
			}
		case []any: // [{Key, Value}] in FOCUS x_Tags
			for _, item := range v {
				if m, ok := item.(map[string]any); ok {
					set(text(m, []string{"key", "Key"}), firstPresent(m, "value", "Value"))
				}
			}
		}
	}
	for _, c := range flat {
		set(c.key, row[c.name])
	}
	// The demo files and some spreadsheets write a placeholder instead of leaving the cell empty.
	for k, v := range out {
		if strings.EqualFold(v, "untagged") || strings.EqualFold(v, "none") {
			delete(out, k)
		}
	}
	return out
}

func firstPresent(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v
		}
	}
	return nil
}

type uploadRows struct {
	rows       []finops.CostRow
	skipped    int
	costColumn string
}

// fromDataset normalizes an uploaded file, optionally only for some workspaces. Rows without a usable day or cost are counted, not guessed.
func fromDataset(ds *uploads.Dataset, costColumn string, workspaces []string) (uploadRows, error) {
	out := uploadRows{costColumn: strings.TrimSpace(costColumn)}
	hasCost := func(name string) bool {
		for _, r := range ds.Rows {
			if _, ok := number(field(r, name)); ok {
				return true
			}
		}
		return false
	}
	if out.costColumn == "" {
		if i := slices.IndexFunc(costColumns, hasCost); i >= 0 {
			out.costColumn = costColumns[i]
		}
	} else if !hasCost(out.costColumn) {
		return out, fmt.Errorf("column %q in %s has no numeric values", out.costColumn, ds.Filename)
	}
	if out.costColumn == "" {
		return out, fmt.Errorf("%s has no recognized cost column (%s); pass cost_column", ds.Filename, strings.Join(costColumns, ", "))
	}
	flat := flatTagColumns(ds.Columns)
	for _, r := range ds.Rows {
		cost, okCost := number(field(r, out.costColumn))
		day, okDay := rowDay(r)
		if !okCost || !okDay {
			out.skipped++
			continue
		}
		if len(workspaces) > 0 && !inWorkspaces(r, workspaces) {
			continue
		}
		var dbus float64
		if strings.EqualFold(text(r, []string{"usage_unit", "ConsumedUnit"}), "DBU") {
			dbus, _ = number(firstPresent(r, "usage_quantity", "ConsumedQuantity"))
		}
		out.rows = append(out.rows, finops.CostRow{
			Day: day, Cost: cost, DBUs: dbus, Currency: text(r, currencyColumns), Workspace: text(r, workspaceColumns),
			Product: text(r, productColumns), SKU: text(r, skuColumns), Resource: text(r, resourceColumns),
			ChargeType: chargeType(text(r, chargeColumns)), Tags: rowTags(r, flat),
		})
	}
	if out.skipped == len(ds.Rows) {
		return out, fmt.Errorf("%s has no row with both a cost and a YYYY-MM-DD date in one of: %s", ds.Filename, strings.Join(dayColumns, ", "))
	}
	return out, nil
}

// inWorkspaces checks every workspace column, because a file can have both the name and the ID.
func inWorkspaces(row map[string]any, ids []string) bool {
	return slices.ContainsFunc(workspaceColumns, func(col string) bool {
		return slices.Contains(ids, scalarText(field(row, col)))
	})
}

// chargeType maps charge categories to one vocabulary: consumption is "usage".
func chargeType(s string) string {
	if s = strings.ToLower(strings.TrimSpace(s)); s != "" {
		return s
	}
	return "usage"
}
