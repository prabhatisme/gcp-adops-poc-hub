-- Terraform replaces the project and dataset placeholders before submitting this script.
CREATE TABLE IF NOT EXISTS `${project}.${dataset}.ad_telemetry_events` (
  event_id STRING NOT NULL,
  source STRING NOT NULL,
  source_event_id STRING NOT NULL,
  campaign_id STRING NOT NULL,
  metric_date DATE NOT NULL,
  spend_micros INT64 NOT NULL,
  clicks INT64 NOT NULL,
  conversions INT64 NOT NULL,
  revenue_micros INT64 NOT NULL
)
PARTITION BY metric_date CLUSTER BY event_id, campaign_id;

CREATE TABLE IF NOT EXISTS `${project}.${dataset}.campaign_daily_rollups` (
  campaign_id STRING NOT NULL,
  metric_date DATE NOT NULL,
  spend_micros INT64 NOT NULL,
  clicks INT64 NOT NULL,
  conversions INT64 NOT NULL,
  revenue_micros INT64 NOT NULL
)
PARTITION BY metric_date CLUSTER BY campaign_id;

CREATE TABLE IF NOT EXISTS `${project}.${dataset}.anomaly_alerts` (
  alert_id STRING NOT NULL,
  campaign_id STRING NOT NULL,
  metric_date DATE NOT NULL,
  kind STRING NOT NULL,
  observed FLOAT64 NOT NULL,
  threshold FLOAT64 NOT NULL,
  baseline_cpa FLOAT64
)
PARTITION BY metric_date CLUSTER BY campaign_id, alert_id;

CREATE TABLE IF NOT EXISTS `${project}.${dataset}.webhook_deliveries` (
  alert_id STRING NOT NULL,
  metric_date DATE NOT NULL,
  destination STRING NOT NULL,
  attempts INT64 NOT NULL,
  status STRING NOT NULL,
  lease_token STRING,
  available_at INT64 NOT NULL,
  last_error STRING
)
PARTITION BY metric_date CLUSTER BY destination, alert_id;

-- BigQuery keys are informational. Updating one existing row makes overlapping write
-- transactions conflict even when both would otherwise only insert new keys.
CREATE TABLE IF NOT EXISTS `${project}.${dataset}.write_mutex`
AS SELECT CAST(0 AS INT64) AS version;
