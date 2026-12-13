import pytest

from gcp_adops.config import Settings
from gcp_adops.simulator import generate_events
from gcp_adops.warehouse import SQLiteWarehouse


@pytest.fixture
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("BACKEND", "local")
    for key in ("CRM_WEBHOOK_URL", "SLACK_WEBHOOK_URL", "WEBHOOK_SECRET", "WEBHOOK_APPLY"):
        monkeypatch.delenv(key, raising=False)
    return Settings(sqlite_path=str(tmp_path / "test.sqlite3"))


@pytest.fixture
def warehouse(settings):
    return SQLiteWarehouse(settings)


@pytest.fixture
def populated(warehouse):
    warehouse.ingest(generate_events())
    return warehouse
