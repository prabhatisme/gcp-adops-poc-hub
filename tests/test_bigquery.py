import json
from datetime import date
from unittest.mock import Mock

import pytest
from google.api_core import exceptions
from google.cloud import bigquery

from gcp_adops.config import Settings
from gcp_adops.simulator import generate_events
from gcp_adops.sql_guard import QueryRejected, guard_select
from gcp_adops.warehouse import BigQueryWarehouse, open_warehouse


@pytest.fixture
def client():
    return Mock(spec=bigquery.Client)


@pytest.fixture
def bq(client, monkeypatch):
    monkeypatch.setenv("BACKEND", "gcp")
    settings = Settings(gcp_project="example-project", max_query_bytes=100)
    return BigQueryWarehouse(settings, client=client)


def fake_job(*rows, estimate=12):
    job = Mock(spec=bigquery.QueryJob)
    job.total_bytes_processed = estimate
    job.result.return_value = rows
    return job


@pytest.mark.parametrize("sql", [
    "INSERT anomaly_alerts VALUES (1)", "UPDATE anomaly_alerts SET observed=0 WHERE TRUE",
    "DELETE FROM anomaly_alerts WHERE TRUE", "DROP TABLE anomaly_alerts",
    "MERGE anomaly_alerts a USING anomaly_alerts b ON TRUE WHEN MATCHED THEN DELETE",
    "CREATE TABLE t (id INT64)", "ALTER TABLE anomaly_alerts ADD COLUMN x INT64",
    "SELECT 1; SELECT 2", "SELECT * FROM `other-project.other_data.ad_telemetry_events`",
    "SELECT * FROM INFORMATION_SCHEMA.JOBS", "SELECT EXTERNAL_QUERY('example','SELECT 1')",
    "SELECT `other_project.other_dataset.remote_fn`(1)", "SELECT * FROM other_table",
    "SELECT * FROM shadow WHERE EXISTS (WITH shadow AS (SELECT 1) SELECT * FROM shadow)",
    "SELECT INTO other_table FROM anomaly_alerts", "SELECT 1 FROM", " " * 8193,
])
def test_bigquery_readonly_ast_guard(sql):
    with pytest.raises(QueryRejected):
        guard_select(sql, "bigquery")


def test_bigquery_dry_run_then_capped_execution(bq, client):
    estimate = fake_job(estimate=100)
    result = fake_job({"n": 56, "metric_date": date(2025, 1, 14)})
    client.query.side_effect = [estimate, result]
    sql = "WITH t AS (SELECT * FROM ad_telemetry_events) SELECT COUNT(*) AS n FROM t"
    rows = bq.readonly_sql(sql, 7)
    assert rows == [{"n": 56, "metric_date": "2025-01-14"}]
    dry, real = (call.kwargs["job_config"] for call in client.query.call_args_list)
    assert dry.dry_run and dry.maximum_bytes_billed is None and dry.use_query_cache is False
    assert not real.dry_run and real.maximum_bytes_billed == 100
    assert real.default_dataset.dataset_id == "adops" and not real.use_legacy_sql
    estimate.result.assert_not_called()
    result.result.assert_called_once_with(timeout=50, max_results=7)


def test_bigquery_estimate_unknown_or_above_budget(bq, client):
    client.query.return_value = fake_job(estimate=101)
    with pytest.raises(QueryRejected, match="MAX_QUERY_BYTES"):
        bq.readonly_sql("SELECT 1")
    assert client.query.call_count == 1
    assert bq.estimate_query_cost("SELECT ';' AS punctuation;") == 101
    client.query.return_value = fake_job(estimate=None)
    with pytest.raises(QueryRejected, match="no byte estimate"):
        bq.readonly_sql("SELECT 1")
    count = client.query.call_count
    with pytest.raises(QueryRejected):
        bq.estimate_query_cost("DROP TABLE anomaly_alerts")
    assert client.query.call_count == count


def test_bigquery_parameterized_ingest_alerts_leases_and_factory(bq, client, monkeypatch):
    monkeypatch.setattr(bigquery, "Client", Mock(return_value=client))
    assert open_warehouse(bq.settings).mode == "gcp"
    readonly = open_warehouse(bq.settings, read_only=True)
    with pytest.raises(QueryRejected, match="read-only"):
        readonly.ingest(generate_events()[:1])
    bq.ping()
    assert client.get_table.call_count == 5
    monkeypatch.setattr("gcp_adops.warehouse.time.sleep", lambda _: None)
    client.query.side_effect = [exceptions.Aborted("busy"), fake_job({"inserted": 1})]
    event = generate_events()[0]
    assert bq.ingest([event, event]) == {"received": 2, "inserted": 1, "duplicates": 1}
    sql = client.query.call_args.args[0]
    assert "BEGIN TRANSACTION" in sql and "UPDATE write_mutex" in sql
    parameter, = client.query.call_args.kwargs["job_config"].query_parameters
    expected = {**event.model_dump(mode="json"), "event_id": event.event_id}
    assert json.loads(parameter.value) == [expected]
    client.query.side_effect = [fake_job(estimate=1), fake_job({"metric_date": date(2025, 1, 14),
                               "campaign_id": "c", "kind": "roas_floor"})]
    alerts = bq.anomalies(date(2025, 1, 14))
    assert len(alerts[0]["alert_id"]) == 64
    client.query.side_effect = [fake_job({"inserted": 1}), fake_job({"attempts": 1}), fake_job()]
    assert bq.store_alerts([]) == 0
    assert bq.store_alerts(alerts) == 1
    assert bq.claim(alerts[0], "crm", "token", 10, 3) == 1
    bq.finish("token", "delivered", 12, None)
    assert "lease_token = @token" in client.query.call_args.args[0]
    client.query.side_effect = exceptions.BadRequest("other query error")
    with pytest.raises(exceptions.BadRequest, match="other query error"):
        bq.ingest([event])
    client.query.side_effect = exceptions.BadRequest("Table was affected by a concurrent update")
    with pytest.raises(exceptions.BadRequest, match="concurrent update"):
        bq.ingest([event])
