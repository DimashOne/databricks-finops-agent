# Access to Databricks

The agent only reads system tables through one SQL warehouse. Give it its own identity with nothing else.

## 1. Try it with your own login

```bash
databricks auth login --host https://WORKSPACE_URL --profile finops
export DATABRICKS_CONFIG_PROFILE=finops
export DATABRICKS_WAREHOUSE_ID=WAREHOUSE_ID
dbx-finops access
```

`dbx-finops access` reads one row of every table that the agent uses and prints the missing grants. It changes nothing.

## 2. Identity for a server

1. Create a service principal in the account console, and add it to the workspace. Do not give it admin roles.
2. Create an account group, for example `finops-readers`, and add the service principal to it.
3. An account admin who is also a metastore admin runs the grants:

```sql
GRANT USE CATALOG ON CATALOG system TO `finops-readers`;

GRANT USE SCHEMA ON SCHEMA system.billing TO `finops-readers`;
GRANT SELECT ON TABLE system.billing.usage TO `finops-readers`;
GRANT SELECT ON TABLE system.billing.list_prices TO `finops-readers`;

-- Only for FINOPS_COST_BASIS=effective (Beta, an account admin enables the table first).
GRANT SELECT ON TABLE system.billing.cost TO `finops-readers`;

-- Names and waste checks. Without them the agent shows IDs and marks the checks as unavailable.
GRANT USE SCHEMA ON SCHEMA system.access TO `finops-readers`;
GRANT SELECT ON TABLE system.access.workspaces_latest TO `finops-readers`;
GRANT USE SCHEMA ON SCHEMA system.compute TO `finops-readers`;
GRANT SELECT ON TABLE system.compute.warehouses TO `finops-readers`;
GRANT SELECT ON TABLE system.compute.warehouse_events TO `finops-readers`;
GRANT SELECT ON TABLE system.compute.clusters TO `finops-readers`;
GRANT USE SCHEMA ON SCHEMA system.lakeflow TO `finops-readers`;
GRANT SELECT ON TABLE system.lakeflow.jobs TO `finops-readers`;
GRANT SELECT ON TABLE system.lakeflow.pipelines TO `finops-readers`;
GRANT SELECT ON TABLE system.lakeflow.job_run_timeline TO `finops-readers`;
GRANT SELECT ON TABLE system.lakeflow.job_task_run_timeline TO `finops-readers`;
GRANT USE SCHEMA ON SCHEMA system.query TO `finops-readers`;
GRANT SELECT ON TABLE system.query.history TO `finops-readers`;
```

Grant single tables, not whole schemas: `system.access` also holds the audit log. `system.query.history` holds
user names and, for some readers, query text. The agent reads only warehouse IDs and times from it. Leave the last
two grants out if that is still too much; only the check for idle warehouses is lost.

4. Give the group `CAN USE` on one SQL warehouse. A 2X-Small serverless warehouse with an auto stop of 5 to 10 minutes is
   enough. Set `STATEMENT_TIMEOUT` on it to a few minutes as a second limit: the default is two days.

## 3. Sign-in without a stored secret

Prefer workload identity federation: the service principal trusts tokens of your platform, and there is no secret to
rotate. Set `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` (the application ID) and `DATABRICKS_AUTH_TYPE`:

| `DATABRICKS_AUTH_TYPE` | Token of the platform |
|---|---|
| `google-oidc` | Service account attached to Cloud Run, GKE or Compute Engine, from the metadata server |
| `file-oidc` | File named by `DATABRICKS_OIDC_TOKEN_FILEPATH` |
| `env-oidc` | Variable named by `DATABRICKS_OIDC_TOKEN_ENV` |

If your platform cannot give such a token, use an OAuth secret in `DATABRICKS_CLIENT_SECRET` from a secret manager. Do not
use personal access tokens.

### Google Cloud

An account admin lets the service principal trust one Google service account:

```bash
gcloud iam service-accounts describe SERVICE_ACCOUNT_EMAIL --format='value(uniqueId)'

databricks account service-principal-federation-policy create SERVICE_PRINCIPAL_ID --policy-id finops-agent --json '{
  "oidc_policy": {
    "issuer": "https://accounts.google.com",
    "subject": "UNIQUE_ID",
    "audiences": ["https://WORKSPACE_HOST/oidc/v1/token"]
  }
}'
```

- `SERVICE_PRINCIPAL_ID` is the numeric ID, not the application ID.
- `subject` is the numeric unique ID, not the email. A service account that is created again gets a new one.
- Always set `audiences`: without it Databricks expects the account ID. The agent asks for the value above. To use another
  one, set it in the policy and in `DATABRICKS_TOKEN_AUDIENCE`.
- Use a separate service account for the agent. Every workload that runs as it can sign in as the service principal.

## What leaves Databricks

With an external model, answers need costs, tags, and names of workspaces, warehouses, clusters and jobs. Names often contain
user names. Databricks advises against moving system table data off the platform, so ask the data owner first, or set
`FINOPS_PROVIDER=databricks` to use a model of the workspace. `dbx-finops analyze` uses no model at all.
