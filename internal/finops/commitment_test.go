package finops

import (
	"testing"
	"time"
)

func commitRows(start time.Time, days int, cost float64) []CostRow {
	var rows []CostRow
	for n := range days {
		rows = append(rows, CostRow{Day: start.AddDate(0, 0, n), Cost: cost})
	}
	return rows
}

func TestForecastCommitment(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := Commitment{Amount: 1000, Start: start, End: start.AddDate(0, 0, 99), Rate: 0.5}
	last := start.AddDate(0, 0, 49)

	res, err := ForecastCommitment(commitRows(start, 60, 10), c, last) // days after last are ignored
	if err != nil {
		t.Fatal(err)
	}
	if res.DaysTotal != 100 || res.DaysElapsed != 50 || res.Used != 250 || *res.DailyRunRate != 5 || *res.ProjectedUse != 500 || *res.ProjectedUnused != 500 || res.ProjectedOver != nil || *res.BreakEvenDaily != 15 {
		t.Fatalf("under-use: %+v", res)
	}

	res, err = ForecastCommitment(commitRows(start, 50, 30), c, last) // 15 a day: 750 used, 1500 projected
	if err != nil || res.ProjectedUnused != nil || *res.ProjectedOver != 500 || res.ExhaustedOn != start.AddDate(0, 0, 66).Format(time.DateOnly) {
		t.Fatalf("over-use: %+v, %v", res, err)
	}

	res, err = ForecastCommitment(commitRows(start, 5, 10), c, start.AddDate(0, 0, 4))
	if err != nil || res.DailyRunRate != nil || res.ProjectedUse != nil || res.Used != 25 {
		t.Fatalf("five days are too few for a forecast: %+v, %v", res, err)
	}

	res, err = ForecastCommitment(commitRows(start, 200, 10), c, start.AddDate(0, 0, 199))
	if err != nil || res.DaysElapsed != 100 || res.Used != 500 || *res.ProjectedUse != 500 || res.BreakEvenDaily != nil {
		t.Fatalf("a finished commitment: %+v, %v", res, err)
	}

	for name, bad := range map[string]Commitment{
		"no amount": {Start: start, End: c.End, Rate: 1},
		"no rate":   {Amount: 1, Start: start, End: c.End},
		"reversed":  {Amount: 1, Start: c.End, End: start, Rate: 1},
	} {
		if _, err := ForecastCommitment(nil, bad, c.End); err == nil {
			t.Errorf("%s must be refused", name)
		}
	}
	if _, err := ForecastCommitment(nil, c, start.AddDate(0, 0, -1)); err == nil {
		t.Error("a commitment that has not started must be refused")
	}
}
