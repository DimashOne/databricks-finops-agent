package costdata

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"databricks-finops-agent/internal/databricks"
)

const PricesDescription = "Look up current Databricks list prices per DBU or other unit in the live price table, by words in the SKU name (for example 'JOBS_SERVERLESS EUROPE') and cloud. Contract discounts are not included."

const maxPrices = 50

type PricesInput struct {
	Search string `json:"search" jsonschema:"One to five words that the SKU name must contain, separated by spaces, for example 'SERVERLESS_SQL LONDON'"`
	Cloud  string `json:"cloud,omitempty" jsonschema:"AWS, AZURE or GCP. Default: all clouds in the price table"`
}

type Price struct {
	SKU       string  `json:"sku_name"`
	Cloud     string  `json:"cloud"`
	Unit      string  `json:"unit"`
	Currency  string  `json:"currency"`
	List      float64 `json:"list_price"`
	Effective float64 `json:"effective_list_price"` // with a public promotion, when there is one
	Since     string  `json:"valid_since"`
}

type PricesOutput struct {
	Prices  []Price `json:"prices"`
	Count   int     `json:"count"`
	Source  string  `json:"source"`
	Warning string  `json:"warning,omitempty"`
}

var skuWord = regexp.MustCompile(`^[A-Za-z0-9_-]{2,60}$`)

func (s *Service) Prices(ctx context.Context, in PricesInput) (*PricesOutput, error) {
	live, err := s.live()
	if err != nil {
		return nil, err
	}
	words := strings.Fields(in.Search)
	if len(words) == 0 || len(words) > 5 {
		return nil, errors.New("search needs one to five words")
	}
	sql := `SELECT sku_name, cloud, usage_unit, currency_code, pricing.default AS list_price,
  pricing.effective_list.default AS effective_price, CAST(to_date(price_start_time) AS STRING) AS since
FROM system.billing.list_prices
WHERE price_end_time IS NULL`
	var params []databricks.Param
	for i, w := range words {
		if !skuWord.MatchString(w) {
			return nil, fmt.Errorf("search word %q may hold only letters, digits, - and _", w)
		}
		name := fmt.Sprintf("s%d", i)
		sql += "\n  AND contains(upper(sku_name), upper(:" + name + "))"
		params = append(params, databricks.Param{Name: name, Type: "STRING", Value: w})
	}
	switch cloud := strings.ToUpper(in.Cloud); cloud {
	case "":
	case "AWS", "AZURE", "GCP":
		sql += "\n  AND cloud = :cloud"
		params = append(params, databricks.Param{Name: "cloud", Type: "STRING", Value: cloud})
	default:
		return nil, fmt.Errorf("unknown cloud %q (use AWS, AZURE or GCP)", in.Cloud)
	}
	res, err := live.DB.Query(ctx, sql+"\nORDER BY sku_name, cloud, usage_unit", params, maxNames)
	if err != nil {
		return nil, err
	}
	out := &PricesOutput{Prices: []Price{}, Count: len(res.Rows), Source: "system.billing.list_prices"}
	for _, r := range res.Rows[:min(len(res.Rows), maxPrices)] {
		p := Price{SKU: r["sku_name"], Cloud: r["cloud"], Unit: r["usage_unit"], Currency: r["currency_code"], Since: r["since"]}
		if p.List, err = decimal(r["list_price"]); err != nil {
			return nil, err
		}
		if p.Effective, err = decimal(r["effective_price"]); err != nil {
			return nil, err
		}
		out.Prices = append(out.Prices, p)
	}
	switch {
	case out.Count == 0:
		out.Warning = "no SKU matches; use fewer words"
	case out.Count > maxPrices:
		out.Warning = fmt.Sprintf("only the first %d of %d matches are listed; add a word", maxPrices, out.Count)
	}
	return out, nil
}
