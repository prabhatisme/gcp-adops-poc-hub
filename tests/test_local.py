import base64
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from gcp_adops.config import Settings
from gcp_adops.models import AdEvent, SyncRequest, decode_event_payload
from gcp_adops.simulator import generate_events, sample_pushes
from gcp_adops.sql_guard import QueryRejected
from gcp_adops.warehouse import LEASE_SECONDS, open_warehouse


def test_pubsub_shapes_identity_and_strict_validation():
    event = generate_events()[0]
    original = event.model_dump(mode="json")
    for payload in (original, [original], {"events": [original]}):
        assert decode_event_payload(json.dumps(payload).encode()) == [event]
    encoded = base64.b64encode(json.dumps(original).encode()).decode()
    push = {"message": {
        "data": encoded, "messageId": "100", "message_id": "100", "ordering_key": "adops",
        "publishTime": "2025-01-01T00:00:00Z", "publish_time": "2025-01-01T00:00:00Z",
        "attributes": {"a": "b"},
    }, "subscription": "projects/example/subscriptions/sample", "deliveryAttempt": 2}
    assert decode_event_payload(json.dumps(push).encode()) == [event]
    push["message"].pop("messageId")
    push["message"]["message_id"] = "200"
    assert decode_event_payload(json.dumps(push).encode())[0].event_id == event.event_id
    push["message"]["messageId"] = "300"
    with pytest.raises(ValidationError):
        decode_event_payload(json.dumps(push).encode())
    for bad in ([], [original] * 251, {**original, "clicks": "3"}, {**original, "clicks": True},
                {**original, "conversions": -1}, {**original, "bogus": 1},
                {"message": {"data": "??", "messageId": "1"}},
                {"message": {"data": "bm90IGpzb24=", "messageId": "1"}}):
        with pytest.raises(ValueError):
            decode_event_payload(json.dumps(bad).encode())
    assert len(event.event_id) == 64
    assert event.event_id != event.model_copy(update={"source": "other"}).event_id


def test_settings_validation(monkeypatch):
    monkeypatch.delenv("GCP_PROJECT", raising=False)
    with pytest.raises(ValidationError, match="GCP_PROJECT is required"):
        Settings(backend="gcp")
    with pytest.raises(ValidationError, match="delivery requires"):
        Settings(webhook_apply=True)
    urls = ("http://example.com/alerts", "https://name:pass@example.com", "https://example.com/#x")
    for url in urls:
        with pytest.raises(ValidationError, match="HTTPS"):
            Settings(crm_webhook_url=url)
    with pytest.raises(ValidationError):
        Settings(cpa_multiplier=1)
    assert SyncRequest(as_of="2025-01-14").as_of == date(2025, 1, 14)
    for invalid in ("20250114", 0):
        with pytest.raises(ValidationError):
            SyncRequest(as_of=invalid)


def test_concurrent_idempotency_rollup_and_first_event_wins(warehouse):
    event = generate_events()[0]
    replacement = event.model_copy(update={"spend_micros": 0})
    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(lambda _: warehouse.ingest([event, replacement]), range(12)))
    assert sum(result["inserted"] for result in results) == 1
    metric = warehouse.metrics(event.campaign_id)[0]
    assert metric["spend_micros"] == event.spend_micros
    assert metric["conversions"] == event.conversions
    assert metric["cpa"] == pytest.approx(event.spend_micros / event.conversions / 1_000_000)
    assert warehouse.ingest([event.model_copy(update={"source_event_id": "new"})])["inserted"] == 1
    assert warehouse.metrics(event.campaign_id)[0]["spend_micros"] == 2 * event.spend_micros


def test_deterministic_fixture_and_alerts(populated):
    assert sample_pushes(42) == sample_pushes(42)
    assert sample_pushes(0) != sample_pushes(42)
    assert len(sample_pushes()) == 16
    anomalies = populated.anomalies()
    assert [(row["campaign_id"], row["kind"]) for row in anomalies] == [
        ("brand-search", "cpa_spike"), ("prospecting", "roas_floor"),
        ("retargeting", "roas_floor"), ("retargeting", "tracking_dropoff"),
    ]
    assert anomalies[0]["baseline_cpa"] == pytest.approx(10.781609)
    assert populated.anomalies(date(2025, 1, 13)) == []
    assert populated.store_alerts(anomalies) == 4
    assert populated.store_alerts(anomalies) == 0
    assert populated.alerts(2) == anomalies[:2]
    assert populated.store_alerts([]) == 0
    assert len(populated.metrics(limit=2)) == 2
    populated.ping()


def test_weighted_prior_calendar_week_and_zero_denominators(warehouse):
    assert warehouse.anomalies() == []
    day = date(2025, 2, 1)
    events = []
    for offset, spend, conversions in ((-8, 9999, 1), (-7, 180, 9), (-1, 10, 1), (0, 40, 1)):
        events.append(AdEvent(
            source="test", source_event_id=str(offset), campaign_id="c",
            metric_date=day + timedelta(days=offset),
            spend_micros=spend * 1_000_000, clicks=15, conversions=conversions,
            revenue_micros=spend * 2_000_000,
        ))
    warehouse.ingest(events)
    zero = events[-1].model_copy(update={
        "source_event_id": "zero", "campaign_id": "z", "clicks": 0,
        "conversions": 0, "spend_micros": 0,
    })
    warehouse.ingest([zero])
    alert, = warehouse.anomalies(day)
    assert alert["baseline_cpa"] == 19
    assert alert["observed"] == 40
    assert warehouse.metrics("z")[0]["roas"] is None
    assert warehouse.metrics("z")[0]["cpa"] is None


@pytest.mark.parametrize("sql", [
    "INSERT INTO anomaly_alerts VALUES (1)", "UPDATE anomaly_alerts SET observed=0",
    "DELETE FROM anomaly_alerts", "DROP TABLE anomaly_alerts", "MERGE anomaly_alerts",
    "CREATE TABLE x (id INT)", "ALTER TABLE anomaly_alerts ADD COLUMN x INT",
    "SELECT 1; SELECT 2", "WITH x AS (SELECT 1) DELETE FROM anomaly_alerts",
    "SELECT * FROM sqlite_master", "SELECT 1 WHERE EXISTS (SELECT * FROM sqlite_master)",
    "SELECT load_extension('unused')", "PRAGMA user_version", "EXPLAIN SELECT 1",
    " " * 8193, "SELECT FROM",
])
def test_sqlite_guard_rejects_non_diagnostic_queries(warehouse, sql):
    with pytest.raises(QueryRejected):
        warehouse.readonly_sql(sql)
    with pytest.raises(QueryRejected):
        warehouse.estimate_query_cost(sql)


def test_sqlite_diagnostics_use_a_readonly_database(populated, settings):
    local = open_warehouse(settings, read_only=True)
    sql = ("-- demo\n /* comment */ WITH c AS (SELECT campaign_id FROM campaign_daily_rollups) "
           "SELECT COUNT(*) AS n FROM c")
    assert local.readonly_sql(sql) == [{"n": 56}]
    assert local.readonly_sql("SELECT ';' AS literal;") == [{"literal": ";"}]
    assert local.readonly_sql("SELECT * FROM campaign_daily_rollups", 3) == populated.readonly_sql(
        "SELECT * FROM campaign_daily_rollups", 3,
    )
    assert local.estimate_query_cost(sql) == 0
    with pytest.raises(QueryRejected, match="read-only"):
        local.store_alerts([])
    missing = settings.model_copy(update={"sqlite_path": settings.sqlite_path + ".missing"})
    open_warehouse(missing, read_only=True)
    assert not Path(missing.sqlite_path).exists()


def test_delivery_lease_recovers_without_exceeding_attempt_cap(populated):
    alert = populated.anomalies()[0]
    populated.store_alerts([alert])
    assert populated.claim(alert, "crm", "first", 10, 3) == 1
    assert populated.claim(alert, "crm", "overlap", 11, 3) == 0
    expiry = 10 + LEASE_SECONDS
    assert populated.pending_alerts("crm", expiry, 1) == [alert]
    assert populated.claim(alert, "crm", "next", expiry, 3) == 2
    populated.finish("first", "delivered", expiry, None)
    assert populated.claim(alert, "crm", "last", expiry + LEASE_SECONDS, 3) == 3
    assert populated.claim(alert, "crm", "over-cap", expiry + 2 * LEASE_SECONDS, 3) == 0
    row, = populated.readonly_sql("SELECT attempts, status, last_error FROM webhook_deliveries")
    assert row == {"attempts": 3, "status": "dead_letter", "last_error": "attempt_lease_expired"}
