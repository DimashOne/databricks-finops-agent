---
name: cost-anomaly-detection
description: Find and explain Databricks cost spikes. Use for "did anything spike", "why did the bill jump", and scheduled cost checks. Covers running analyze_cost_anomalies, reading its data status, drilling down to a cause, and reporting without overstating the evidence.
---

# Cost anomaly detection

## 1. Detect
Call `analyze_cost_anomalies`. It applies all the rules; do not re-implement them or adjust its figures.
- It evaluates the newest complete UTC day. Usage records arrive up to about 12 hours late, and corrections later.
- A scope spikes when the day exceeds mean + 3 standard deviations of the last 28 days, or is at least 1.5 times the same weekday a week earlier. The change must also be at least 5 in the billing currency.
- Each spike appears once, at its most specific scope. `excludes` names narrower findings already removed from a broader one. Do not add findings together.

## 2. Read the status first
- `unavailable`: nothing was checked. Say why. Monthly files cannot be used; ask for daily rows.
- `partial`: say what is missing before the findings. No finding in a scope listed in `history_gaps` does not prove that nothing happened.
- `history_gaps` lists only scopes that cost at least `min_delta`. Report large entries with `scored: false` as "new or short history, not scored", with their cost: this is where a new expensive resource appears.
- `scored: true` in a gap means the scope was checked against fewer days than the full baseline. Say "checked on N days of history".
- `ready` with no findings: "no anomalies on <evaluated_day>".

## 3. Look for the cause
Start with `top_changes`: it names the products (or workspaces) that moved the cost of a finding. Do not suggest a cause that they contradict. Then narrow one dimension at a time: day, product, resource, SKU, tag.
| Pattern | Likely cause |
|---|---|
| Step on one warehouse | Larger size, more clusters, longer auto stop, a new dashboard refresh |
| Step on one job | More data, retries, a new schedule, a switch to serverless |
| Cost up on ALL_PURPOSE | A cluster without auto termination, or a job moved to interactive compute |
| INTERACTIVE jump | A long serverless notebook session |
| Cost up, DBU flat | Another SKU or a price change |
| MODEL_SERVING or AI jump | More tokens, or an endpoint that no longer scales to zero |
| Back to baseline next day | One-off backfill |

A resource key looks like `kind/workspace/name (id)`. Usage without a resource has an empty key.

Call these candidate causes and give the user the check that would confirm one. Never state a cause as fact from cost data alone. When nothing in the result points to a cause, write "cause unknown" and the check.

## 4. Report
One line with the evaluated day, the number of findings (`anomaly_count`) and the largest one, then a table: scope, cost, baseline, change, candidate cause. End with one prevention step, such as a budget alert, a compute policy or an owner tag.
