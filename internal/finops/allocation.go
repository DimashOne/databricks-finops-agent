package finops

import (
	"fmt"
	"sort"
	"strings"
)

// RecommendedTags is advisory: coverage is reported against it, but it does not define "tagged".
var RecommendedTags = []string{"team", "env", "project", "cost-center", "app", "owner"}

type OwnerCost struct {
	Owner     string  `json:"owner"`
	Cost      float64 `json:"cost"`
	Pct       float64 `json:"pct"`
	Resources int     `json:"resource_count"`
}

type EntityCost struct {
	Entity string  `json:"entity"`
	Cost   float64 `json:"cost"`
}

type TagCoverage struct {
	Key       string  `json:"key"`
	Present   bool    `json:"present"`
	Resources int     `json:"resource_count"`
	Cost      float64 `json:"cost"`
	Pct       float64 `json:"pct"`
}

// SpellingVariant reports one owner written several ways, such as "Prod" and "prod".
type SpellingVariant struct {
	Canonical string             `json:"canonical"`
	Variants  map[string]float64 `json:"variants"`
	Cost      float64            `json:"cost_affected"`
}

// AllocationResult attributes cost to the values of one tag key.
type AllocationResult struct {
	TagKey string  `json:"tag_key"`
	Total  float64 `json:"total"`
	// Allocated + Unallocated + NonUsage equals Total.
	Allocated      float64           `json:"allocated"`
	Unallocated    float64           `json:"unallocated"`
	UnallocatedPct float64           `json:"unallocated_pct"`
	NonUsage       float64           `json:"unowned_non_usage"` // tax, adjustments and similar rows nobody owns
	Owners         []OwnerCost       `json:"owners"`
	TopUnallocated []EntityCost      `json:"top_unallocated"`
	Untagged       float64           `json:"untagged"` // rows with no tags at all; part of Unallocated
	TopUntagged    []EntityCost      `json:"top_untagged"`
	Inventory      []TagCoverage     `json:"tag_inventory"`
	Recommended    []TagCoverage     `json:"recommended_coverage"`
	Hygiene        []SpellingVariant `json:"tag_hygiene"`
}

var keySeparators = strings.NewReplacer("-", "", "_", "")

// normKey makes cost_center, cost-center and CostCenter the same key.
func normKey(k string) string {
	return keySeparators.Replace(strings.ToLower(strings.TrimSpace(k)))
}

func normValue(v string) string { return strings.ToLower(strings.TrimSpace(v)) }

// lookupTag finds a non-empty tag value, preferring an exact key match.
func lookupTag(tags map[string]string, key string) (string, bool) {
	if v := strings.TrimSpace(tags[key]); v != "" {
		return v, true
	}
	want, best := normKey(key), ""
	for k, v := range tags {
		if normKey(k) == want && strings.TrimSpace(v) != "" && (best == "" || k < best) {
			best = k
		}
	}
	if best == "" {
		return "", false
	}
	return strings.TrimSpace(tags[best]), true
}

// entity identifies what a row paid for, as precisely as the source allows.
func entity(r CostRow) string {
	what := r.Resource
	if what == "" {
		what = strings.Trim(r.Product+" / "+r.SKU, " /")
	}
	switch {
	case r.Workspace == "":
		return what
	case what == "":
		return r.Workspace
	}
	return r.Workspace + ": " + what
}

type tally struct {
	cost     float64
	entities map[string]struct{}
	spelling map[string]float64
}

func add(m map[string]*tally, key, raw, ent string, cost float64) {
	t := m[key]
	if t == nil {
		t = &tally{entities: map[string]struct{}{}, spelling: map[string]float64{}}
		m[key] = t
	}
	t.cost += cost
	t.entities[ent] = struct{}{}
	t.spelling[raw] += cost
}

// display picks the most expensive spelling, breaking ties alphabetically.
func (t *tally) display() string {
	best, found := "", false
	for s, c := range t.spelling {
		if !found || c > t.spelling[best] || c == t.spelling[best] && s < best {
			best, found = s, true
		}
	}
	return best
}

// Allocate attributes every row to a value of tagKey. Cost without that tag stays in an explicit
// unallocated bucket and is never spread over the tagged owners. Tags are part of each billing
// row, so a tag change in mid-period is split correctly.
func Allocate(rows []CostRow, tagKey string, recommended []string) (AllocationResult, error) {
	tagKey = strings.TrimSpace(tagKey)
	if normKey(tagKey) == "" {
		return AllocationResult{}, fmt.Errorf("tag key is required")
	}
	if len(recommended) == 0 {
		recommended = RecommendedTags
	}
	res := AllocationResult{TagKey: tagKey}
	owners, keys := map[string]*tally{}, map[string]*tally{}
	unallocated, untagged := map[string]float64{}, map[string]float64{}

	for _, r := range rows {
		if !Finite(r.Cost) {
			return AllocationResult{}, fmt.Errorf("cost on %s is not a finite number", r.Day.Format(dayLayout))
		}
		res.Total += r.Cost
		ent := entity(r)

		rowKeys := map[string]string{}
		for k, v := range r.Tags {
			nk := normKey(k)
			if nk == "" || strings.TrimSpace(v) == "" {
				continue
			}
			if prev, ok := rowKeys[nk]; !ok || k < prev {
				rowKeys[nk] = k // a row counts once per key, however many spellings it carries
			}
		}
		for nk, raw := range rowKeys {
			add(keys, nk, strings.TrimSpace(raw), ent, r.Cost)
		}

		owner, owned := lookupTag(r.Tags, tagKey)
		switch {
		case owned:
			res.Allocated += r.Cost
			add(owners, normValue(owner), owner, ent, r.Cost)
		case !r.IsUsage():
			res.NonUsage += r.Cost
		default:
			res.Unallocated += r.Cost
			unallocated[ent] += r.Cost
			if len(rowKeys) == 0 {
				res.Untagged += r.Cost
				untagged[ent] += r.Cost
			}
		}
	}

	res.Owners = []OwnerCost{}
	res.Hygiene = []SpellingVariant{}
	for _, t := range owners {
		name := t.display()
		res.Owners = append(res.Owners, OwnerCost{name, Round2(t.cost), Pct(t.cost, res.Total), len(t.entities)})
		if len(t.spelling) > 1 {
			v := make(map[string]float64, len(t.spelling))
			for s, c := range t.spelling {
				v[s] = Round2(c)
			}
			res.Hygiene = append(res.Hygiene, SpellingVariant{name, v, Round2(t.cost)})
		}
	}
	sort.Slice(res.Owners, func(i, j int) bool {
		a, b := res.Owners[i], res.Owners[j]
		return a.Cost > b.Cost || a.Cost == b.Cost && a.Owner < b.Owner
	})
	sort.Slice(res.Hygiene, func(i, j int) bool {
		a, b := res.Hygiene[i], res.Hygiene[j]
		return a.Cost > b.Cost || a.Cost == b.Cost && a.Canonical < b.Canonical
	})

	coverage := func(name, nk string) TagCoverage {
		t := keys[nk]
		if t == nil {
			return TagCoverage{Key: name}
		}
		return TagCoverage{name, true, len(t.entities), Round2(t.cost), Pct(t.cost, res.Total)}
	}
	res.Inventory = []TagCoverage{}
	for nk, t := range keys {
		res.Inventory = append(res.Inventory, coverage(t.display(), nk))
	}
	sort.Slice(res.Inventory, func(i, j int) bool {
		a, b := res.Inventory[i], res.Inventory[j]
		return a.Cost > b.Cost || a.Cost == b.Cost && a.Key < b.Key
	})
	for _, k := range recommended {
		res.Recommended = append(res.Recommended, coverage(k, normKey(k)))
	}

	res.TopUnallocated, res.TopUntagged = ranked(unallocated), ranked(untagged)
	res.UnallocatedPct = Pct(res.Unallocated, res.Total)
	for _, f := range []*float64{&res.Total, &res.Allocated, &res.Unallocated, &res.NonUsage, &res.Untagged} {
		*f = Round2(*f)
	}
	return res, nil
}

func ranked(m map[string]float64) []EntityCost {
	out := make([]EntityCost, 0, len(m))
	for e, c := range m {
		out = append(out, EntityCost{e, Round2(c)})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Cost > out[j].Cost || out[i].Cost == out[j].Cost && out[i].Entity < out[j].Entity
	})
	return out
}
