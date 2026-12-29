---
name: cost-allocation
description: Showback for Databricks by custom tag. Use for "who owns this spend", "cost by team", chargeback preparation, tag coverage, and finding spend without an owner. Covers running analyze_cost_allocation and reporting unallocated cost honestly.
---

# Cost allocation

## 1. Run
Call `analyze_cost_allocation` with the tag that names the owner (`team` by default). Run it again for `env` or `cost-center` if the user needs that view.

## 2. Read the result
- `allocated + unallocated + unowned_non_usage = total`.
- `unallocated` has no value for the requested tag. Never spread it over the owners. If the user asks for a split of shared cost, state the rule (proportional, even, fixed or usage-based) and show it separately.
- `untagged` is the part of `unallocated` with no custom tags at all: this is the tagging backlog.
- `tag_hygiene` lists owners spelled several ways. Totals already merge them; the tags still need fixing.

## 3. Databricks specifics
- Tags apply from the moment they are set. They do not change past usage.
- Classic compute takes tags from the cluster, pool, warehouse or job, and from the workspace. Compute policies can require a tag.
- Serverless notebooks, jobs and pipelines take tags from a serverless usage policy that is assigned to the user. Check the current docs for its release status.
- Workspaces are often the cleanest boundary of ownership. When tags are poor, show `analyze_cost_breakdown` by workspace next to the tag view.
- A shared SQL warehouse is billed as one resource, so its cost cannot be split by team from tags.

## 4. Report
Status and period first. Then a table of owners with cost and share, with the unallocated row always visible, then the top resources to tag. Below about 95% coverage, recommend showback only, not chargeback. For fixes, offer Terraform or a compute policy through `generate_script`; never claim to have changed tags.
