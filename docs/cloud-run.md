# Cloud Run behind Identity-Aware Proxy

IAP signs users in before a request reaches the service. The agent then checks the signed
`X-Goog-Iap-Jwt-Assertion` header itself, so a wrong ingress or IAM setting does not expose data.

## Build

Pin a release tag and its commit. Do not build from a branch.

```bash
VERSION=v0.1.0
docker build -f deploy/Dockerfile --build-arg VERSION="$VERSION" -t IMAGE .
```

The container listens on port 8080 and runs as a non-root user.

## Service settings

| Setting | Value | Why |
|---|---|---|
| IAP | On, directly on the service | No load balancer needed |
| Max instances | 1 | Chat history, uploads and reports are kept in memory |
| Memory | 2 GiB | Uploaded files (up to about 400 MB in total) and query results are kept in memory |
| Request timeout | 600 s | One answer can take several tool calls |
| Service account | A dedicated one | It signs in to Databricks, so nothing else may run as it |
| Outbound network | HTTPS to the workspace host | The Databricks API is a public address, or Private Service Connect if you use it |

A new revision or a scale to zero clears chat history and files.

## Environment

```bash
FINOPS_IAP_AUDIENCE=/projects/PROJECT_NUMBER/locations/REGION/services/SERVICE_NAME
DATABRICKS_HOST=https://WORKSPACE_HOST
DATABRICKS_AUTH_TYPE=google-oidc       # no stored secret, see access.md
DATABRICKS_CLIENT_ID=APPLICATION_ID    # of the service principal
DATABRICKS_WAREHOUSE_ID=WAREHOUSE_ID
FINOPS_PROVIDER=databricks             # billing data stays on the platform
FINOPS_MODEL=system.ai.MODEL_NAME
```

`PROJECT_NUMBER` is the number, not the project ID. With a wrong format the server does not start;
with a wrong value every request gets 401.

## Access

| Who | Access | Where |
|---|---|---|
| Runtime service account | Federation policy of the service principal | Databricks account, see [access.md](access.md) |
| Service principal | Grants on system tables, `CAN USE` on one warehouse | Databricks, see [access.md](access.md) |
| IAP service agent `service-PROJECT_NUMBER@gcp-sa-iap.iam.gserviceaccount.com` | `roles/run.invoker` | The service |
| Users (a group) | `roles/iap.httpsResourceAccessor` | IAP policy of the service |

The runtime service account needs no Google Cloud role for this setup. Everyone with access can read all costs that the
service principal can read. Use a group that may already see billing data.

APIs in the runtime project: `run`, `iap`, `artifactregistry`, `cloudbuild`.

## Cost limits

- Each user can send about 60 chat messages and 600 MCP requests an hour. The numbers are in `internal/web/limits.go`.
- The agent has no limit for a whole day. Set a budget alert in Databricks for the warehouse and the model.

## Check

- `/healthz` answers inside the container without a sign-in, and shows only version, provider and model.
- Open the service URL as an allowed user and ask for the spend by product. Compare the total with a direct query.
- Open it as a user outside the group: IAP must refuse.
