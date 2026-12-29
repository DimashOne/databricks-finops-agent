package costdata

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"databricks-finops-agent/internal/finops"
)

const CommitmentDescription = "Compare live usage with a prepaid Databricks commitment: used and remaining amount, daily run rate over the last 30 complete days, projected unused or exceeded amount, and the day it runs out. Deterministic straight-line forecast. The user must state the amount, currency and dates; for a commitment in another currency than USD the user must also give the exchange rate."

type CommitmentInput struct {
	Amount       float64  `json:"amount" jsonschema:"Committed amount, from the contract"`
	Currency     string   `json:"currency" jsonschema:"Three-letter currency of the commitment, for example USD or GBP"`
	StartDate    string   `json:"start_date" jsonschema:"First day of the commitment as YYYY-MM-DD"`
	EndDate      string   `json:"end_date" jsonschema:"Last day of the commitment as YYYY-MM-DD"`
	USDRate      float64  `json:"usd_rate,omitempty" jsonschema:"How much of the commitment currency one USD buys, for example 0.79 for GBP. Required unless the currency is USD. Ask the user; never guess"`
	DiscountPct  float64  `json:"discount_pct,omitempty" jsonschema:"Contract discount on list prices in percent, only when the user states it"`
	WorkspaceIDs []string `json:"workspace_ids,omitempty" jsonschema:"Only these workspaces, as numeric workspace IDs. Default: the whole account"`
}

type CommitmentOutput struct {
	Status finops.Status `json:"status"`
	finops.CommitmentForecast
	Currency string     `json:"commitment_currency"`
	Method   string     `json:"method"`
	Data     Provenance `json:"data"`
}

func (s *Service) Commitment(ctx context.Context, in CommitmentInput) (*CommitmentOutput, error) {
	live, err := s.live()
	if err != nil {
		return nil, err
	}
	start, err := finops.ParseDay(in.StartDate)
	if err != nil {
		return nil, err
	}
	end, err := finops.ParseDay(in.EndDate)
	if err != nil {
		return nil, err
	}
	if end.After(start.AddDate(5, 0, 0)) {
		return nil, errors.New("a commitment can cover at most five years")
	}
	in.Currency = strings.ToUpper(strings.TrimSpace(in.Currency))
	if len(in.Currency) != 3 {
		return nil, errors.New("currency must be a three-letter code")
	}
	if in.Currency == "USD" {
		if in.USDRate != 0 && in.USDRate != 1 {
			return nil, errors.New("usd_rate must be empty for a USD commitment")
		}
		in.USDRate = 1
	} else if in.USDRate <= 0 {
		return nil, fmt.Errorf("usage is priced in USD; ask the user for usd_rate, the price of one USD in %s", in.Currency)
	}
	if in.DiscountPct < 0 || in.DiscountPct >= 100 {
		return nil, errors.New("discount_pct must be at least 0 and below 100")
	}
	if in.DiscountPct > 0 && live.Basis == BasisEffective {
		return nil, errors.New("effective costs already include discounts; leave discount_pct empty")
	}
	c := finops.Commitment{Amount: in.Amount, Start: start, End: end, Rate: in.USDRate * (1 - in.DiscountPct/100)}
	last := live.lastCompleteDay()
	// Checked before a query is paid for.
	if _, err := finops.ForecastCommitment(nil, c, last); err != nil {
		return nil, err
	}
	rows, data, err := s.load(ctx, "", SourceInput{Source: SourceLive, WorkspaceIDs: in.WorkspaceIDs}, nil, func(*Live) (time.Time, time.Time, error) {
		if end.Before(last) {
			return start, end, nil
		}
		return start, last, nil
	})
	if err != nil {
		return nil, err
	}
	out := &CommitmentOutput{Status: finops.StatusReady, Currency: in.Currency, Data: data}
	if len(rows) == 0 {
		out.Status = finops.StatusUnavailable
		return out, nil
	}
	if out.CommitmentForecast, err = finops.ForecastCommitment(rows, c, last); err != nil {
		return nil, err
	}
	out.Method = fmt.Sprintf("USD cost x %g (exchange rate) x %g (after the stated discount); forecast = used + daily average of the last %d days x days left",
		in.USDRate, 1-in.DiscountPct/100, out.RunRateDays)
	if live.Basis == BasisList && in.DiscountPct == 0 {
		out.Data.Notes = append(out.Data.Notes, "Costs are list prices without a discount. If the contract has one, real use of the commitment is lower.")
	}
	out.Status = degrade(out.Status, data)
	return out, nil
}
