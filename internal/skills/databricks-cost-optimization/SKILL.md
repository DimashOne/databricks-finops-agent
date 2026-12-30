---
name: databricks-cost-optimization
description: Playbook for lowering and governing Databricks cost. Use before recommendations about SQL warehouses, clusters, jobs, serverless, Photon, tags, budgets, compute policies or prepaid commitments, and to explain the result of check_compute_waste.
---

# Databricks cost optimization

## 1. Start with the evidence
1. `analyze_cost_breakdown` by product, then by workspace and resource. Work on the largest items first.
2. `check_compute_waste` for the same period.
3. `forecast_commitment` when the user has a prepaid contract.

## 2. Read check_compute_waste
- Every check has its own status. `unavailable` means not checked, usually because of a missing grant. Say so; it is not a clean result.
- `finding_count` is the number of objects with a problem, and `problem_counts` the number per kind of problem. One object can have several. Quote these counts; do not count the list, which can be cut.
- `cost_in_scope` is all the cost of the object. It is not a saving, and costs of different checks overlap.
- `warehouse_idle`: `cost_of_hours_without_queries` is measured: no query of the warehouse overlapped these billing hours. `query_share_pct_at_most` is an upper limit, because overlapping queries are counted several times. A low share means the warehouse mostly waits.
- `jobs_on_all_purpose`: the cost includes interactive work on the same cluster. The system tables do not say how much of it belongs to the jobs.
- `failed_job_runs`: `failed_run_cost` covers job compute and serverless jobs only.

## 3. Fixes
| Finding | Fix | Check first |
|---|---|---|
| Warehouse stops late | Lower auto stop | Start time that users accept; classic and pro start more slowly than serverless |
| Warehouse mostly idle | Merge small warehouses, group scheduled queries, smaller size | Queue time and query latency in the query history |
| Cluster without auto termination | Set it, and enforce it with a compute policy | Streaming or long-running work on the cluster |
| Jobs on all-purpose compute | Job compute or serverless jobs | Start time, libraries, shared state |
| Failed runs | Fix the cause, limit retries, add a timeout | The run history of the job |
| Untagged usage | Tags on compute, required by policy | See the cost-allocation skill |

- Photon and serverless have a different DBU price or rate. They save money only when the work gets faster by more than that. Compare the full cost of the same job before and after, including virtual machines for classic compute.
- Spot workers fit work that can be retried. Keep the driver on demand.
- Budgets in the account console only send alerts, and they use list prices.

## 4. Commitments
- With a prepaid commitment, lower usage before the end date returns no money. It avoids an overage, or makes the next commitment smaller.
- Give the projected unused or exceeded amount with the run rate behind it. The forecast is a straight line: name planned changes that it cannot know.
- List prices can differ from the contract. Ask for the discount, or say that the drawdown can be lower.

## 5. Honesty
- Unknown is not zero. Mark unchecked items "Not assessed".
- Databricks usage bought through a cloud marketplace also appears on the cloud bill. Never add both.
- Virtual machines, disks and network of classic compute are only on the cloud bill. Say that they are missing.
- Give a saving only with a formula whose inputs come from a tool or the user.
