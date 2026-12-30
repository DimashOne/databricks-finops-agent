# databricks-finops-agent

Open-source FinOps agent for Databricks on AWS, Azure and Google Cloud. One Go binary with a web UI, a CLI and an MCP server. It reads the Databricks system tables, computes every figure in code, and lets a model explain them.

This project is not affiliated with Databricks.

## What it does

- **Cost analysis** from the live system tables or an uploaded file:
  - `analyze_cost_breakdown`: spend by product, workspace, SKU, resource, day, month or custom tag, with DBU totals and a comparison to the period before. Groups add up to the total.
  - `analyze_cost_anomalies`: spikes against a 28-day baseline and the same weekday a week earlier.
  - `analyze_cost_allocation`: showback by custom tag, with explicit unallocated cost and tag coverage.
- **Waste checks** (`check_compute_waste`): idle or slow-stopping SQL warehouses, clusters without auto termination, jobs on all-purpose compute, failed job runs. They return evidence and the cost in scope, not invented savings.
- **Commitment forecast** (`forecast_commitment`): use of a prepaid contract, run rate, and the projected unused or exceeded amount.
- **List prices** (`query_list_prices`) from the live price table.
- **Files and charts:** CSV, TSV, JSON, XLSX and Parquet uploads, interactive charts, XLSX and CSV reports, Terraform, SQL and CLI scripts to review.
- **Any model:** Gemini (AI Studio or Vertex AI), OpenAI, Anthropic, or a model of your own Databricks workspace, so billing data stays on the platform.

## Quick start

```bash
make build
./bin/dbx-finops analyze anomalies --demo     # no account and no model needed

export GOOGLE_API_KEY="your-key"              # or another provider, see .env.example
./bin/dbx-finops serve                        # open http://127.0.0.1:8080 and load the demo data
```

### Live data

```bash
databricks auth login --host https://WORKSPACE_URL --profile finops
export DATABRICKS_CONFIG_PROFILE=finops
export DATABRICKS_WAREHOUSE_ID=WAREHOUSE_ID   # runs and pays for the queries

./bin/dbx-finops access                       # what can be read, and the missing grants
./bin/dbx-finops analyze breakdown --by product,workspace --days 30 --compare
./bin/dbx-finops analyze waste --days 30
./bin/dbx-finops analyze commitment --amount 100000 --currency GBP --usd-rate 0.79 --start 2026-01-01 --end 2026-12-31
./bin/dbx-finops ask "What changed most in the last 30 days?"
```

[docs/access.md](docs/access.md) describes the identity, the grants and the sign-in for a server, and [docs/cloud-run.md](docs/cloud-run.md) a server on Cloud Run.

### MCP

```bash
./bin/dbx-finops mcp --transport stdio
```

`serve` also offers MCP over HTTP at `/mcp`.

## What the figures mean

- **Not an invoice.** The default is `FINOPS_COST_BASIS=list`: usage multiplied by the published price, in USD. `effective` reads `system.billing.cost` with your discounts. That table is in Beta, and reseller contracts have no effective cost there.
- Usage without a price is reported as a warning, not counted as zero.
- Days are UTC. The newest day is one that ended at least 12 hours ago. Corrections can still change older days.
- Virtual machines, disks and network of classic compute are on the bill of the cloud provider, not here. Databricks usage bought through a cloud marketplace is on both: do not add them.
- Billing data covers the whole account. Names and waste checks cover only the region of the SQL warehouse.

## Good to know

- The text is written by an AI model and can have small mistakes. The figures in tool results are computed in code: if the text and a table do not match, check the evidence panel or run the matching `analyze` command.
- Every open page is its own chat, and a reload starts a new one. Uploaded files are shared by all pages of one browser.
- Behind Identity-Aware Proxy, one person can have two answers running at once and send about 60 questions an hour. Other people are not affected.
- An uploaded file can have up to 25 MiB. Parquet files need Snappy, Gzip or Zstandard compression, or none.
- Chats, files and reports are kept in memory for up to a day. A restart removes them.

## Safety

- The model never writes SQL. All queries are fixed templates with parameters, and a second check allows one `SELECT` only.
- The client can only start, read and cancel SQL statements, and sends credentials only to a Databricks workspace domain.
- A query is canceled after six minutes and refused above a row limit. Equal queries are answered from memory for ten minutes.
- A workspace must be named. The default CLI profile is never used silently.
- The server has no login of its own. With live data it listens only on this machine, or behind Google Identity-Aware Proxy with `FINOPS_IAP_AUDIENCE`. Other sign-in proxies are not supported yet.
- `--allow-unauthenticated` opens a server without live data to everyone who can reach it, and they use the model at your cost. Limits then count per address. Use it only in a trusted network.
- Everyone who can open the server sees all cost that its Databricks identity can read.

## Development

```bash
make vet test build
```

## License

Apache-2.0. See [LICENSE](LICENSE) and [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
