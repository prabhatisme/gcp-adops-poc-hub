import json
import sqlite3

from fastapi.testclient import TestClient

from gcp_adops.api import create_app
from gcp_adops.models import MAX_BODY_BYTES
from gcp_adops.simulator import generate_events, sample_pushes
from gcp_adops.sql_guard import QueryRejected


def test_endpoint_workflow(settings, warehouse):
    with TestClient(create_app(settings, warehouse)) as client:
        health = client.get("/healthz")
        assert health.status_code == 200
        assert health.json() == {
            "status": "ok", "backend": "local", "database": "ok", "configuration": "ok",
        }
        for push in sample_pushes():
            response = client.post("/ingest/pubsub", json=push)
            assert response.status_code == 200
        assert response.json() == {"received": 4, "inserted": 0, "duplicates": 4}
        event = generate_events()[0]
        direct = client.post("/ingest/pubsub", json={"events": [event.model_dump(mode="json")]})
        assert direct.json() == {"received": 1, "inserted": 0, "duplicates": 1}
        first = client.post("/sync/run", json={"as_of": "2025-01-14"})
        assert first.status_code == 200
        assert (first.json()["detected"], first.json()["recorded"]) == (4, 4)
        assert first.json()["dispatch"]["dry_run"] is True
        assert client.post("/sync/run").json()["recorded"] == 0
        assert client.post("/sync/run", json={"as_of": "2025-02-01"}).json()["detected"] == 0
        assert client.post("/sync/run", json={"as_of": 8}).status_code == 422
        assert client.post("/sync/run", json={"as_of": "invalid"}).status_code == 422
        assert len(client.get("/alerts", params={"limit": 2}).json()["items"]) == 2
        assert client.get("/alerts", params={"limit": 0}).status_code == 422
        metrics = client.get("/campaigns/metrics", params={"campaign_id": "shopping", "limit": 1})
        item, = metrics.json()["items"]
        assert item["campaign_id"] == "shopping"
        assert item["metric_date"] == "2025-01-14"
        invalid = client.get("/campaigns/metrics", params={"campaign_id": "bad space"})
        assert invalid.status_code == 422
        assert client.get("/campaigns/metrics").status_code == 200
        assert "/ingest/pubsub" in client.get("/openapi.json").json()["paths"]


def test_ingest_rejects_bad_payloads_atomically(settings, warehouse):
    event = generate_events()[0].model_dump(mode="json")
    with TestClient(create_app(settings, warehouse)) as client:
        invalid = [
            [event, {**event, "clicks": False}],
            {"message": {"data": "!?", "messageId": "1"}},
        ]
        for payload in invalid:
            assert client.post("/ingest/pubsub", content=json.dumps(payload)).status_code == 422
        assert client.post("/ingest/pubsub", content=b"[").status_code == 422
        assert client.post("/ingest/pubsub", content=b" " * (MAX_BODY_BYTES + 1)).status_code == 413
        assert client.get("/campaigns/metrics").json() == {"items": []}


def test_health_unavailable_and_invalid_configuration(settings, warehouse, monkeypatch):
    def unavailable(*_args, **_kwargs):
        raise sqlite3.OperationalError("unavailable")

    monkeypatch.setattr(warehouse, "ping", unavailable)
    monkeypatch.setattr(warehouse, "metrics", unavailable)
    with TestClient(create_app(settings, warehouse)) as client:
        assert client.get("/healthz").status_code == 503
        assert client.get("/campaigns/metrics").json() == {"detail": "warehouse unavailable"}

    monkeypatch.setenv("BACKEND", "invalid")
    with TestClient(create_app()) as client:
        assert client.get("/healthz").json() == {
            "backend": None, "configuration": "invalid", "database": "unavailable",
            "status": "unavailable",
        }
        assert client.get("/alerts").status_code == 503

    monkeypatch.setattr("gcp_adops.api.open_warehouse", unavailable)
    with TestClient(create_app(settings)) as client:
        assert client.get("/healthz").json()["backend"] == "local"
        assert client.get("/healthz").json()["configuration"] == "ok"


def test_default_factory_and_cost_rejection(settings, monkeypatch):
    with TestClient(create_app(settings)) as client:
        assert client.get("/healthz").status_code == 200
        assert client.post("/sync/run").json()["detected"] == 0
    with TestClient(create_app(settings)) as client:
        def reject(*_args):
            raise QueryRejected("query above MAX_QUERY_BYTES")

        monkeypatch.setattr(client.app.state.warehouse, "metrics", reject)
        response = client.get("/campaigns/metrics")
        assert response.status_code == 422
        assert response.json()["detail"] == "query above MAX_QUERY_BYTES"
