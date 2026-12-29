package finops

import (
	"errors"
	"math"
	"time"
)

const (
	runRateDays    = 30
	minRunRateDays = 7
)

// Commitment is a prepaid amount that usage draws down between two days, both included.
type Commitment struct {
	Amount     float64
	Start, End time.Time
	// Rate converts one unit of cost in the rows into the currency of the commitment, after discounts.
	Rate float64
}

// CommitmentForecast compares the drawdown so far with the commitment. The forecast is a straight line.
type CommitmentForecast struct {
	Amount          float64  `json:"commitment"`
	Used            float64  `json:"used"`
	UsedPct         float64  `json:"used_pct"`
	DaysElapsed     int      `json:"days_elapsed"`
	DaysTotal       int      `json:"days_total"`
	ElapsedPct      float64  `json:"time_elapsed_pct"`
	Remaining       float64  `json:"remaining"`
	RunRateDays     int      `json:"run_rate_days"`
	DailyRunRate    *float64 `json:"daily_run_rate,omitempty"`
	ProjectedUse    *float64 `json:"projected_use_at_end,omitempty"`
	ProjectedUnused *float64 `json:"projected_unused,omitempty"`
	ProjectedOver   *float64 `json:"projected_over,omitempty"`
	ExhaustedOn     string   `json:"projected_exhausted_on,omitempty"`
	BreakEvenDaily  *float64 `json:"daily_use_to_consume_all,omitempty"`
}

// ForecastCommitment expects rows from the first day of the commitment up to and including last, the
// newest day with complete data. It gives no forecast from less than a week of data.
func ForecastCommitment(rows []CostRow, c Commitment, last time.Time) (CommitmentForecast, error) {
	var res CommitmentForecast
	if !(c.Amount > 0) || math.IsInf(c.Amount, 0) || !(c.Rate > 0) || math.IsInf(c.Rate, 0) {
		return res, errors.New("the commitment and its rate must be positive numbers")
	}
	if !c.End.After(c.Start) {
		return res, errors.New("the commitment must end after it starts")
	}
	if last.Before(c.Start) {
		return res, errors.New("the commitment has no complete day of usage yet")
	}
	if last.After(c.End) {
		last = c.End
	}
	res.Amount, res.DaysTotal, res.DaysElapsed = c.Amount, DaysInclusive(c.Start, c.End), DaysInclusive(c.Start, last)
	res.RunRateDays = min(runRateDays, res.DaysElapsed)
	recentFrom := last.AddDate(0, 0, 1-res.RunRateDays)

	var used, recent float64
	for _, r := range rows {
		if r.Day.Before(c.Start) || r.Day.After(last) {
			continue
		}
		if !Finite(r.Cost) {
			return res, errors.New("a cost is not a finite number")
		}
		used += r.Cost * c.Rate
		if !r.Day.Before(recentFrom) {
			recent += r.Cost * c.Rate
		}
	}
	res.Used, res.UsedPct = Round2(used), Pct(used, c.Amount)
	res.ElapsedPct = Pct(float64(res.DaysElapsed), float64(res.DaysTotal))
	remaining := c.Amount - used
	res.Remaining = Round2(remaining)

	left := res.DaysTotal - res.DaysElapsed
	if left > 0 && remaining > 0 {
		v := Round2(remaining / float64(left))
		res.BreakEvenDaily = &v
	}
	if res.DaysElapsed < minRunRateDays {
		return res, nil
	}
	daily := recent / float64(res.RunRateDays)
	projected := used + daily*float64(left)
	d, p := Round2(daily), Round2(projected)
	res.DailyRunRate, res.ProjectedUse = &d, &p
	if gap := Round2(c.Amount - projected); gap >= 0 {
		res.ProjectedUnused = &gap
	} else {
		over := -gap
		res.ProjectedOver = &over
		if remaining > 0 {
			res.ExhaustedOn = last.AddDate(0, 0, int(math.Ceil(remaining/daily))).Format(dayLayout)
		}
	}
	return res, nil
}
