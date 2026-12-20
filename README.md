# GCP AdOps PoC Hub

Ad telemetry ingestion, SQL anomaly detection, and signed CRM and Slack alerts in a single Python service. Run the same workflow on SQLite without cloud credentials or billing, or on Cloud Run with authenticated Pub/Sub push and BigQuery.

```mermaid
flowchart LR
    S[Seeded simulator or ad telemetry producer] --> P[Pub/Sub telemetry topic]
    P -->|OIDC push| API[FastAPI on Cloud Run]
    P -->|Repeated push failure| DLQ[Pub/Sub dead-letter topic]
    S -->|Local CLI or direct JSON| API
    API --> W{Warehouse backend}
    W --> SQ[(Local SQLite)]
    W --> BQ[(BigQuery)]
    W -->|Daily rollups| AN[Shared SQL anomaly rules]
    AN -->|Persist alert| W
    AN --> D[Signed webhook dispatcher]
    D --> CRM[CRM endpoint]
    D --> SL[Slack incoming webhook]
    D -->|Attempt and dead-letter state| W
    MCP[FastMCP over stdio] -->|Read only| W
```

## 30-second local demo

Install the development environment once with [uv](https://docs.astral.sh/uv/getting-started/installation/). Python 3.11–3.15 and SQLite 3.37+ are supported by the project.

```sh
uv sync
. .venv/bin/activate
export BACKEND=local SQLITE_PATH="$(mktemp -d)/adops.sqlite3"
adops-poc generate-data --seed 42 | adops-poc ingest-sample --input -
adops-poc ingest-sample
adops-poc detect-anomalies --as-of 2025-01-14
adops-poc dispatch-alerts
```

The first run receives 64 events across 16 push envelopes, inserts 56 campaign-day events, and skips 8 duplicates. The replay skips all 64. Detection records four alerts across three rules. Dispatch previews the stored alerts without outbound traffic. Add `adops-poc serve` to expose the seeded database at `http://127.0.0.1:8080` and open `/docs` for the HTTP API.

```sh
# With adops-poc serve running in another terminal using the same SQLITE_PATH
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS 'http://127.0.0.1:8080/campaigns/metrics?campaign_id=brand-search&limit=2'
curl -fsS http://127.0.0.1:8080/alerts
curl -fsS -X POST http://127.0.0.1:8080/sync/run \
  -H 'Content-Type: application/json' -d '{"as_of":"2025-01-14"}'
```

## CRM delivery monitor preview

![Delivery monitor with three successful CRM deliveries and one simulated failure after three attempts](docs/images/crm-delivery-monitor.jpg)

*Local drill with synthetic data. The CRM receiver returns HTTP 503 for one campaign.*

The screenshot shows a local dashboard preview. The demo uses a simulated CRM receiver and a separate Slack receiver to trace delivery outcomes by alert ID.

## Data and alert behavior

- `POST /ingest/pubsub` accepts a wrapped Pub/Sub push message and direct JSON. The decoded or direct payload can be a single event, an array of events, or `{"events":[...]}`. A request can contain up to 250 events and 512 KiB. Pub/Sub receives success after the warehouse commits. A non-2xx response triggers Pub/Sub redelivery under its retry and dead-letter policies. [Pub/Sub push documentation](https://cloud.google.com/pubsub/docs/push)
- `event_id` is SHA-256 over the compact JSON array `[source, source_event_id]`. Supply stable upstream IDs and reuse them on retries. The first accepted payload wins for each ID. Raw insertion and daily rollup updates share one transaction. Use the same currency for all contributions to a campaign. Monetary fields use integer micros.
- `POST /sync/run` (or `adops-poc detect-anomalies`) evaluates the requested `as_of` date or the latest loaded date. CPA compares against total spend divided by total conversions across the previous seven calendar days. ROAS checks positive-spend days against a revenue-to-spend floor. Tracking dropoff checks the click minimum and zero recorded conversions. See [.env.example](.env.example) for thresholds.
- Detection stores the first alert for each campaign, date, and rule. `GET /alerts` returns stored alerts. `GET /campaigns/metrics` returns daily rollups with CPA and ROAS. Both list endpoints use `limit` up to 200. Use `GET /healthz` for mode, configuration, and warehouse status.
- SQLite serializes writers. BigQuery uses a transaction that updates a shared coordination row so simultaneous inserts for the same identity conflict and can be retried. The BigQuery backend is designed for low-volume PoC batches. Raw deduplication checks event identity across partitions, so ledger growth can eventually require a higher query ceiling or a dedicated ingestion store. [BigQuery transaction documentation](https://cloud.google.com/bigquery/docs/transactions)

```json
{
  "events": [
    {
      "source": "google-ads",
      "source_event_id": "batch-2025-01-14-001",
      "campaign_id": "brand-search",
      "metric_date": "2025-01-14",
      "spend_micros": 120000000,
      "clicks": 150,
      "conversions": 12,
      "revenue_micros": 480000000
    }
  ]
}
```

### Webhooks

Export `CRM_WEBHOOK_URL` and/or `SLACK_WEBHOOK_URL` plus `WEBHOOK_SECRET` and use `adops-poc dispatch-alerts --apply`. Set `WEBHOOK_APPLY=true` to send from `/sync/run`. Each dispatch works through up to five pending alerts per destination. Run it again to drain additional alerts or pick up expired delivery leases. The database records three total attempts per alert and destination, with exponential backoff on network errors, HTTP 429, and HTTP 5xx. Other non-2xx responses and exhausted retries go to `webhook_deliveries` with `status = 'dead_letter'` for review.

Each attempt sends `X-AdOps-Timestamp` (Unix seconds), `X-AdOps-Signature` (`sha256=` followed by the HMAC-SHA256 of `timestamp + '.' + raw_body`), and `Idempotency-Key` (stable alert ID). Verify the signature on the raw body, enforce a five-minute replay window, and deduplicate by key before applying CRM side effects. Slack receives a `text` payload and the signed headers. Slack's incoming webhook interface provides no receiver-side deduplication guarantee, so an ambiguous network failure can produce duplicate Slack messages on retry. [Slack incoming webhooks](https://docs.slack.dev/messaging/sending-messages-using-incoming-webhooks/)

### FastMCP diagnostics

| Tool | Result |
| --- | --- |
| `get_campaign_health` | Bounded daily metrics, optionally filtered by campaign |
| `detect_tracking_dropoffs` | Click activity with zero conversions on the selected date |
| `run_readonly_sql` | Bounded results from one SELECT against unqualified AdOps tables |
| `preview_anomaly_alerts` | Calculated anomalies without storing or sending them |
| `estimate_query_cost` | Dry-run byte estimate and budget comparison, with zero bytes billed locally |

Use the following stdio server entry in the `mcpServers` object in Gemini CLI, Claude, or Cursor. For SQLite, set the database path to the file from the demo and use the absolute path to the virtual environment executable. The server opens SQLite read-only. For BigQuery, set `BACKEND=gcp`, `GCP_PROJECT`, `BQ_DATASET`, and `BQ_LOCATION`, and run with Application Default Credentials for the Terraform diagnostics identity. BigQuery diagnostics use a dry run followed by a billed-byte cap. [Gemini CLI MCP configuration](https://geminicli.com/docs/tools/mcp-server/), [BigQuery QueryJobConfig](https://docs.cloud.google.com/python/docs/reference/bigquery/latest/google.cloud.bigquery.job.QueryJobConfig)

```json
{
  "mcpServers": {
    "adops": {
      "command": "/absolute/path/to/gcp-adops-poc-hub/.venv/bin/adops-poc",
      "args": ["mcp"],
      "env": {"BACKEND": "local", "SQLITE_PATH": "/absolute/path/to/adops.sqlite3"}
    }
  }
}
```

## Deploy to Google Cloud

Use a billing-enabled project, `gcloud`, Terraform 1.6+, and Terraform Application Default Credentials. The deployment principal needs permission to enable APIs, provision resources and IAM grants, create a BigQuery schema job, and act as the runtime and push service accounts. For the HTTP smoke test, put your Google account or group in `operator_members`. Cloud Run enforces IAM on the service, including `/healthz`.

```sh
export TF_VAR_project_id=your-gcp-project
export TF_VAR_region=us-central1
export TF_VAR_operator_members='["user:you@example.com"]'
ADOPS_IMAGE_TAG="$(date -u +%Y%m%d%H%M%S)"
export TF_VAR_image="${TF_VAR_region}-docker.pkg.dev/${TF_VAR_project_id}/adops/adops:${ADOPS_IMAGE_TAG}"

gcloud auth application-default login
gcloud services enable serviceusage.googleapis.com cloudbuild.googleapis.com \
  --project "$TF_VAR_project_id"
terraform -chdir=infra/terraform init
terraform -chdir=infra/terraform validate
terraform -chdir=infra/terraform apply -target=google_artifact_registry_repository.adops
```

Give the Cloud Build execution identity `roles/artifactregistry.writer` on the `adops` repository and `roles/logging.logWriter` in the project if those permissions are missing. Use `gcloud builds get-default-service-account --project "$TF_VAR_project_id"` to identify the default identity. The submitter also needs access to the Cloud Build source staging bucket. [Cloud Build service account documentation](https://cloud.google.com/build/docs/cloud-build-service-account)

```sh
gcloud builds submit --project "$TF_VAR_project_id" --config cloudbuild.yaml \
  --substitutions "_REGION=${TF_VAR_region},_TAG=${ADOPS_IMAGE_TAG}" .
terraform -chdir=infra/terraform plan -out=adops.tfplan
terraform -chdir=infra/terraform apply adops.tfplan
```

Terraform initializes the partitioned and clustered tables with [the BigQuery schema](sql/bigquery_schema.sql). It grants the Cloud Run runtime dataset-scoped data editing, the separate diagnostics identity dataset-scoped viewing, and the Pub/Sub push identity Cloud Run invocation. The Pub/Sub service agent can mint a token for that push identity, forward failed messages to the dead-letter topic, and acknowledge the source subscription after forwarding. To enable webhook delivery, provision existing Secret Manager versions and set `webhook_secrets` and `webhook_apply` in Terraform. Secret values are read by Cloud Run at startup. [Cloud Run Pub/Sub tutorial](https://cloud.google.com/run/docs/tutorials/pubsub), [Pub/Sub dead-letter documentation](https://cloud.google.com/pubsub/docs/dead-letter-topics)

```sh
ADOPS_URL="$(terraform -chdir=infra/terraform output -raw service_url)"
ADOPS_TOPIC="$(terraform -chdir=infra/terraform output -raw telemetry_topic)"
ADOPS_TOKEN="$(gcloud auth print-identity-token)"
curl -fsS -H "Authorization: Bearer $ADOPS_TOKEN" "$ADOPS_URL/healthz"

adops-poc generate-data --seed 42 | python -c \
  'import sys,json,base64; [print(base64.b64decode(json.loads(l)["message"]["data"]).decode()) for l in sys.stdin]' |
while IFS= read -r batch; do
  gcloud pubsub topics publish "$ADOPS_TOPIC" --project "$TF_VAR_project_id" --message "$batch" >/dev/null || break
done
# Push is asynchronous. Check metrics for the published date before triggering detection.
curl -fsS -H "Authorization: Bearer $ADOPS_TOKEN" "$ADOPS_URL/campaigns/metrics?limit=4"
curl -fsS -X POST -H "Authorization: Bearer $ADOPS_TOKEN" -H 'Content-Type: application/json' \
  -d '{"as_of":"2025-01-14"}' "$ADOPS_URL/sync/run"
```

A publisher needs `roles/pubsub.publisher` on the telemetry topic. A reviewer with Subscriber access on the dead-letter review subscription can pull failed messages for investigation. Query `webhook_deliveries` to inspect external delivery failures independently of Pub/Sub.

## Verification

```sh
uv run ruff check .
uv run pytest --cov=gcp_adops --cov-branch --cov-report=term-missing --cov-fail-under=90
```

CI runs tests on Python 3.11 and 3.14 with line and branch coverage thresholds of 90% each. The suite uses a local SQLite store, a mocked BigQuery client, a mock HTTP transport for webhooks, and a live subprocess for MCP stdio. Live GCP smoke testing uses the deployment commands above.

## Comparison with related repositories

| Project | Documented scope | Gap addressed by this project |
| --- | --- | --- |
| [multi-cloud-mcp-server](https://github.com/anandapurva55/multi-cloud-mcp-server) | MCP inspection for BigQuery, Athena, and cloud runtime logs | Ad-event ingestion, campaign anomaly SQL, and a signed CRM delivery workflow |
| [adloop](https://github.com/kLOsk/adloop) | Direct Google Ads and GA4 diagnostics, attribution checks, and approval-gated campaign changes | A Pub/Sub-to-BigQuery telemetry pipeline packaged for Cloud Run with Terraform and signed customer alerts |
| [gcperros](https://github.com/agr-23/gcperros) | The project brief describes a local Pub/Sub, Cloud Run, and BigQuery simulation with Terraform. The repository was unavailable for direct verification. | Builds on the described simulation with signed CRM and Slack alerts and read-only MCP diagnostics |

The public [real-time-streaming-fraud-detection repository](https://github.com/sunnymoon1314/real-time-streaming-fraud-detection) also documents a Terraform-managed Pub/Sub and BigQuery pipeline with local simulation, applied to fraud detection.

[MIT license](LICENSE).
