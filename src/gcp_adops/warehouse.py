"""Transactional SQLite parity and BigQuery repositories."""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager
from datetime import date
from importlib.resources import files
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from .config import Settings
from .models import AdEvent, stable_id
from .sql_guard import QueryRejected, guard_select, sqlite_authorizer, sqlite_select

if TYPE_CHECKING:
    from google.cloud import bigquery

Row = dict[str, Any]


class DiagnosticBackend(Protocol):
    mode: str

    def metrics(self, campaign_id: str | None = None, limit: int = 100) -> list[Row]: ...
    def anomalies(self, as_of: date | None = None) -> list[Row]: ...
    def readonly_sql(self, sql: str, limit: int = 100) -> list[Row]: ...
    def estimate_query_cost(self, sql: str) -> int: ...


class WarehouseBackend(DiagnosticBackend, Protocol):
    def ping(self) -> None: ...
    def ingest(self, events: Sequence[AdEvent]) -> Row: ...
    def alerts(self, limit: int = 100) -> list[Row]: ...
    def store_alerts(self, alerts: list[Row]) -> int: ...
    def pending_alerts(self, destination: str, now: int, limit: int) -> list[Row]: ...
    def claim(
        self, alert: Row, destination: str, token: str, now: int, max_attempts: int,
    ) -> int: ...
    def finish(self, token: str, status: str, available_at: int, error: str | None) -> None: ...


METRICS = """
SELECT *, 1.0 * spend_micros / NULLIF(conversions, 0) / 1000000 AS cpa,
    1.0 * revenue_micros / NULLIF(spend_micros, 0) AS roas
FROM campaign_daily_rollups
WHERE (@campaign IS NULL OR campaign_id = @campaign)
ORDER BY metric_date DESC, campaign_id LIMIT @limit
"""
ALERTS = """
SELECT * FROM anomaly_alerts ORDER BY metric_date DESC, campaign_id, kind LIMIT @limit
"""
PENDING = """
SELECT a.* FROM anomaly_alerts AS a
LEFT JOIN webhook_deliveries AS d
    ON a.alert_id = d.alert_id AND a.metric_date = d.metric_date AND d.destination = @destination
WHERE d.alert_id IS NULL OR (d.status IN ('retryable', 'in_flight') AND d.available_at <= @now)
ORDER BY a.metric_date, a.campaign_id, a.kind LIMIT @limit
"""
ANOMALY_RESOURCE = files("gcp_adops").joinpath("anomaly_queries.sql")
ANOMALIES = (
    ANOMALY_RESOURCE if ANOMALY_RESOURCE.is_file()
    else Path(__file__).resolve().parents[2] / "sql" / "anomaly_queries.sql"
).read_text(encoding="utf-8")
LEASE_SECONDS = 120

DELIVERY_UPDATE = """
SET status = CASE WHEN attempts >= @max_attempts THEN 'dead_letter' ELSE 'in_flight' END,
    lease_token = CASE WHEN attempts >= @max_attempts THEN NULL ELSE @token END,
    available_at = @lease_until,
    last_error = CASE WHEN attempts >= @max_attempts
        THEN 'attempt_lease_expired' ELSE last_error END,
    attempts = CASE WHEN attempts >= @max_attempts THEN attempts ELSE attempts + 1 END
"""
DELIVERY_FINISH = """
UPDATE webhook_deliveries SET status = @status, available_at = @available_at,
    last_error = @error, lease_token = NULL WHERE lease_token = @token AND status = 'in_flight'
"""


class _Queries:
    settings: Settings

    def _select(self, sql: str, **parameters: Any) -> list[Row]:
        raise NotImplementedError  # pragma: no cover

    def metrics(self, campaign_id: str | None = None, limit: int = 100) -> list[Row]:
        return self._select(METRICS, campaign=campaign_id, limit=limit)

    def anomalies(self, as_of: date | None = None) -> list[Row]:
        if as_of is None:
            latest = self._select("SELECT MAX(metric_date) AS latest FROM campaign_daily_rollups")
            if latest[0]["latest"] is None:
                return []
            as_of = date.fromisoformat(latest[0]["latest"])
        rows = self._select(
            ANOMALIES, as_of=as_of, cpa_multiplier=self.settings.cpa_multiplier,
            roas_floor=self.settings.roas_floor, min_clicks=self.settings.min_dropoff_clicks,
        )
        for row in rows:
            row["alert_id"] = stable_id(row["campaign_id"], row["metric_date"], row["kind"])
        return rows

    def alerts(self, limit: int = 100) -> list[Row]:
        return self._select(ALERTS, limit=limit)

    def pending_alerts(self, destination: str, now: int, limit: int) -> list[Row]:
        return self._select(PENDING, destination=destination, now=now, limit=limit)


SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS ad_telemetry_events (
    event_id TEXT PRIMARY KEY, source TEXT NOT NULL, source_event_id TEXT NOT NULL,
    campaign_id TEXT NOT NULL, metric_date TEXT NOT NULL, spend_micros INTEGER NOT NULL,
    clicks INTEGER NOT NULL, conversions INTEGER NOT NULL, revenue_micros INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS campaign_daily_rollups (
    campaign_id TEXT NOT NULL, metric_date TEXT NOT NULL, spend_micros INTEGER NOT NULL,
    clicks INTEGER NOT NULL, conversions INTEGER NOT NULL, revenue_micros INTEGER NOT NULL,
    PRIMARY KEY (campaign_id, metric_date)
) STRICT;
CREATE INDEX IF NOT EXISTS rollups_day ON campaign_daily_rollups (metric_date);
CREATE TABLE IF NOT EXISTS anomaly_alerts (
    alert_id TEXT PRIMARY KEY, campaign_id TEXT NOT NULL, metric_date TEXT NOT NULL,
    kind TEXT NOT NULL, observed REAL NOT NULL, threshold REAL NOT NULL, baseline_cpa REAL
) STRICT;
CREATE INDEX IF NOT EXISTS alerts_day ON anomaly_alerts (metric_date);
CREATE TABLE IF NOT EXISTS webhook_deliveries (
    alert_id TEXT NOT NULL REFERENCES anomaly_alerts(alert_id), metric_date TEXT NOT NULL,
    destination TEXT NOT NULL, attempts INTEGER NOT NULL, status TEXT NOT NULL,
    lease_token TEXT, available_at INTEGER NOT NULL, last_error TEXT,
    PRIMARY KEY (alert_id, destination)
) STRICT;
CREATE INDEX IF NOT EXISTS deliveries_token ON webhook_deliveries (lease_token);
"""
EVENT_INSERT = """
INSERT INTO ad_telemetry_events VALUES (
    @event_id, @source, @source_event_id, @campaign_id, @metric_date,
    @spend_micros, @clicks, @conversions, @revenue_micros
) ON CONFLICT(event_id) DO NOTHING
"""
ROLLUP_UPSERT = """
INSERT INTO campaign_daily_rollups VALUES (
    @campaign_id, @metric_date, @spend_micros, @clicks, @conversions, @revenue_micros
) ON CONFLICT(campaign_id, metric_date) DO UPDATE SET
    spend_micros = spend_micros + excluded.spend_micros, clicks = clicks + excluded.clicks,
    conversions = conversions + excluded.conversions,
    revenue_micros = revenue_micros + excluded.revenue_micros
"""
ALERT_INSERT = """
INSERT INTO anomaly_alerts VALUES (
    @alert_id, @campaign_id, @metric_date, @kind, @observed, @threshold, @baseline_cpa
) ON CONFLICT(alert_id) DO NOTHING
"""


class SQLiteWarehouse(_Queries):
    mode = "local"

    def __init__(self, settings: Settings, *, read_only: bool = False):
        self.settings = settings
        self.path = Path(settings.sqlite_path).resolve()
        self.read_only = read_only
        if not read_only:
            with closing(self._connect()) as connection:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.executescript(SQLITE_SCHEMA)

    def _connect(self, *, read_only: bool = False) -> sqlite3.Connection:
        mode = "ro" if read_only else "rwc"
        connection = sqlite3.connect(f"{self.path.as_uri()}?mode={mode}", uri=True, timeout=10)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        if read_only:
            connection.execute("PRAGMA query_only=ON")
            deadline = time.monotonic() + 2
            connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        return connection

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        if self.read_only:
            raise QueryRejected("warehouse was opened read-only")
        with closing(self._connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            yield connection

    def _select(self, sql: str, **parameters: Any) -> list[Row]:
        sql = sql.replace("UNIX_DATE(metric_date)", "julianday(metric_date)").replace(
            "DATE_SUB(@as_of, INTERVAL 7 DAY)", "date(@as_of, '-7 days')"
        )
        values = {key: value.isoformat() if isinstance(value, date) else value
                  for key, value in parameters.items()}
        with closing(self._connect(read_only=True)) as connection:
            return [dict(row) for row in connection.execute(sql, values)]

    def ping(self) -> None:
        self._select("SELECT 1 FROM campaign_daily_rollups LIMIT 1")

    def ingest(self, events: Sequence[AdEvent]) -> Row:
        inserted = 0
        with self._write() as connection:
            for event in events:
                record = {**event.model_dump(mode="json"), "event_id": event.event_id}
                if connection.execute(EVENT_INSERT, record).rowcount:
                    connection.execute(ROLLUP_UPSERT, record)
                    inserted += 1
        return {"received": len(events), "inserted": inserted, "duplicates": len(events) - inserted}

    def store_alerts(self, alerts: list[Row]) -> int:
        with self._write() as connection:
            return connection.executemany(ALERT_INSERT, alerts).rowcount

    def claim(self, alert: Row, destination: str, token: str, now: int, max_attempts: int) -> int:
        params = _claim_parameters(alert, destination, token, now, max_attempts)
        params["metric_date"] = alert["metric_date"]
        with self._write() as connection:
            row = connection.execute(f"""
                INSERT INTO webhook_deliveries VALUES (
                    @alert_id, @metric_date, @destination, 1,
                    'in_flight', @token, @lease_until, NULL
                ) ON CONFLICT(alert_id, destination) DO UPDATE {DELIVERY_UPDATE}
                WHERE status IN ('retryable', 'in_flight') AND available_at <= @now
                RETURNING attempts, lease_token
                """, params).fetchone()
        return row["attempts"] if row is not None and row["lease_token"] == token else 0

    def finish(self, token: str, status: str, available_at: int, error: str | None) -> None:
        with self._write() as connection:
            connection.execute(DELIVERY_FINISH, dict(
                token=token, status=status, available_at=available_at, error=error,
            ))

    @contextmanager
    def _diagnostic(self, sql: str) -> Iterator[sqlite3.Connection]:
        sqlite_select(sql)
        with closing(self._connect(read_only=True)) as connection:
            connection.set_authorizer(sqlite_authorizer)
            try:
                yield connection
            except sqlite3.Error as exc:
                raise QueryRejected("invalid, unauthorized, or interrupted SELECT") from exc

    def readonly_sql(self, sql: str, limit: int = 100) -> list[Row]:
        with self._diagnostic(sql) as connection:
            return [dict(row) for row in connection.execute(sql).fetchmany(limit)]

    def estimate_query_cost(self, sql: str) -> int:
        with self._diagnostic(sql) as connection:
            connection.execute(f"EXPLAIN QUERY PLAN {sql}").fetchall()
        return 0


def _claim_parameters(alert: Row, destination: str, token: str, now: int, max_attempts: int) -> Row:
    return dict(alert_id=alert["alert_id"], metric_date=date.fromisoformat(alert["metric_date"]),
                destination=destination, token=token, now=now, lease_until=now + LEASE_SECONDS,
                max_attempts=max_attempts)


BQ_LOCK = """
BEGIN TRANSACTION;
UPDATE write_mutex SET version = version + 1 WHERE TRUE;
IF @@row_count != 1 THEN
    RAISE USING MESSAGE = 'write_mutex must contain exactly one row';
END IF;
"""
BQ_INGEST = f"""
{BQ_LOCK}
CREATE TEMP TABLE fresh_events AS
SELECT JSON_VALUE(item, '$.event_id') AS event_id, JSON_VALUE(item, '$.source') AS source,
    JSON_VALUE(item, '$.source_event_id') AS source_event_id,
    JSON_VALUE(item, '$.campaign_id') AS campaign_id,
    CAST(JSON_VALUE(item, '$.metric_date') AS DATE) AS metric_date,
    CAST(JSON_VALUE(item, '$.spend_micros') AS INT64) AS spend_micros,
    CAST(JSON_VALUE(item, '$.clicks') AS INT64) AS clicks,
    CAST(JSON_VALUE(item, '$.conversions') AS INT64) AS conversions,
    CAST(JSON_VALUE(item, '$.revenue_micros') AS INT64) AS revenue_micros
FROM UNNEST(JSON_QUERY_ARRAY(@payload)) AS item
WHERE NOT EXISTS (
    SELECT 1 FROM ad_telemetry_events AS existing
    WHERE existing.event_id = JSON_VALUE(item, '$.event_id')
);
INSERT INTO ad_telemetry_events (
    event_id, source, source_event_id, campaign_id, metric_date,
    spend_micros, clicks, conversions, revenue_micros
) SELECT * FROM fresh_events;
MERGE campaign_daily_rollups AS target
USING (SELECT campaign_id, metric_date, SUM(spend_micros) AS spend_micros, SUM(clicks) AS clicks,
       SUM(conversions) AS conversions, SUM(revenue_micros) AS revenue_micros
       FROM fresh_events GROUP BY campaign_id, metric_date) AS incoming
ON target.campaign_id = incoming.campaign_id AND target.metric_date = incoming.metric_date
WHEN MATCHED THEN UPDATE SET
    spend_micros = target.spend_micros + incoming.spend_micros,
    clicks = target.clicks + incoming.clicks,
    conversions = target.conversions + incoming.conversions,
    revenue_micros = target.revenue_micros + incoming.revenue_micros
WHEN NOT MATCHED THEN INSERT ROW;
COMMIT TRANSACTION;
SELECT COUNT(*) AS inserted FROM fresh_events;
"""
BQ_ALERTS = f"""
DECLARE inserted INT64;
{BQ_LOCK}
MERGE anomaly_alerts AS target
USING (SELECT JSON_VALUE(item, '$.alert_id') AS alert_id,
       JSON_VALUE(item, '$.campaign_id') AS campaign_id,
       CAST(JSON_VALUE(item, '$.metric_date') AS DATE) AS metric_date,
       JSON_VALUE(item, '$.kind') AS kind,
       CAST(JSON_VALUE(item, '$.observed') AS FLOAT64) AS observed,
       CAST(JSON_VALUE(item, '$.threshold') AS FLOAT64) AS threshold,
       CAST(JSON_VALUE(item, '$.baseline_cpa') AS FLOAT64) AS baseline_cpa
       FROM UNNEST(JSON_QUERY_ARRAY(@payload)) AS item) AS incoming
ON target.metric_date = incoming.metric_date AND target.alert_id = incoming.alert_id
WHEN NOT MATCHED THEN INSERT ROW;
SET inserted = @@row_count;
COMMIT TRANSACTION;
SELECT inserted;
"""
BQ_CLAIM = f"""
DECLARE claimed INT64;
{BQ_LOCK}
MERGE webhook_deliveries AS target
USING (SELECT @alert_id AS alert_id, @metric_date AS metric_date,
    @destination AS destination) AS incoming
ON target.alert_id = incoming.alert_id AND target.metric_date = incoming.metric_date
    AND target.destination = incoming.destination
WHEN MATCHED AND status IN ('retryable', 'in_flight') AND available_at <= @now
    THEN UPDATE {DELIVERY_UPDATE}
WHEN NOT MATCHED THEN INSERT (
    alert_id, metric_date, destination, attempts, status, lease_token, available_at, last_error
) VALUES (@alert_id, @metric_date, @destination, 1, 'in_flight', @token, @lease_until, NULL);
SET claimed = (SELECT COALESCE(MAX(attempts), 0) FROM webhook_deliveries
    WHERE metric_date = @metric_date AND alert_id = @alert_id AND lease_token = @token);
COMMIT TRANSACTION;
SELECT claimed AS attempts;
"""


class BigQueryWarehouse(_Queries):
    mode = "gcp"

    def __init__(
        self, settings: Settings, *, client: bigquery.Client | None = None, read_only: bool = False,
    ):
        from google.cloud import bigquery

        self.settings = settings
        self._sdk = bigquery
        self.client = client if client is not None else bigquery.Client(
            project=settings.gcp_project, location=settings.bq_location,
        )
        self.dataset = f"{settings.gcp_project}.{settings.bq_dataset}"
        self.read_only = read_only

    def _config(self, parameters: Row, *, dry_run: bool = False) -> bigquery.QueryJobConfig:
        types = {date: "DATE", str: "STRING", int: "INT64", float: "FLOAT64", type(None): "STRING"}
        kwargs: dict[str, Any] = {
            "use_legacy_sql": False,
            "default_dataset": self.dataset,
            "dry_run": dry_run,
            "use_query_cache": False,
            "query_parameters": [
                self._sdk.ScalarQueryParameter(key, types[type(value)], value)
                for key, value in parameters.items()
            ],
        }
        if not dry_run:
            kwargs["maximum_bytes_billed"] = self.settings.max_query_bytes
            kwargs["job_timeout_ms"] = 45_000
        return self._sdk.QueryJobConfig(**kwargs)

    def _submit(self, sql: str, parameters: Row, *, dry_run: bool = False) -> bigquery.QueryJob:
        return self.client.query(sql, job_config=self._config(parameters, dry_run=dry_run),
                                 location=self.settings.bq_location, timeout=10)

    def _estimate(self, sql: str, parameters: Row) -> int:
        estimate = self._submit(sql, parameters, dry_run=True).total_bytes_processed
        if estimate is None:
            raise QueryRejected("BigQuery returned no byte estimate")
        return estimate

    def _read(self, sql: str, parameters: Row, *, limit: int | None = None) -> list[Row]:
        estimate = self._estimate(sql, parameters)
        if estimate > self.settings.max_query_bytes:
            raise QueryRejected(f"query estimates {estimate} bytes, above MAX_QUERY_BYTES")
        return self._rows(self._submit(sql, parameters), limit=limit)

    @staticmethod
    def _rows(job: bigquery.QueryJob, *, limit: int | None = None) -> list[Row]:
        return [
            {key: value.isoformat() if isinstance(value, date) else value
             for key, value in row.items()}
            for row in job.result(timeout=50, max_results=limit)
        ]

    def _select(self, sql: str, **parameters: Any) -> list[Row]:
        return self._read(sql, parameters)

    def _mutate(self, sql: str, **parameters: Any) -> list[Row]:
        if self.read_only:
            raise QueryRejected("warehouse was opened read-only")
        from google.api_core import exceptions

        for attempt in range(4):
            try:
                return self._rows(self._submit(sql, parameters))
            except (exceptions.Aborted, exceptions.Conflict, exceptions.BadRequest) as exc:
                conflict = isinstance(exc, (exceptions.Aborted, exceptions.Conflict)) or (
                    "concurrent update" in str(exc).lower()
                )
                if not conflict or attempt == 3:
                    raise
                time.sleep(0.2 * 2**attempt)
        raise AssertionError("unreachable")  # pragma: no cover

    def ping(self) -> None:
        for table in ("ad_telemetry_events", "campaign_daily_rollups", "anomaly_alerts",
                      "webhook_deliveries", "write_mutex"):
            self.client.get_table(f"{self.dataset}.{table}", timeout=5)

    def ingest(self, events: Sequence[AdEvent]) -> Row:
        unique = {}
        for event in events:
            unique.setdefault(event.event_id, {**event.model_dump(mode="json"),
                                               "event_id": event.event_id})
        inserted = self._mutate(BQ_INGEST, payload=json.dumps(list(unique.values())))[0]["inserted"]
        return {"received": len(events), "inserted": inserted, "duplicates": len(events) - inserted}

    def store_alerts(self, alerts: list[Row]) -> int:
        if not alerts:
            return 0
        unique = {alert["alert_id"]: alert for alert in reversed(alerts)}
        return self._mutate(BQ_ALERTS, payload=json.dumps(list(unique.values())))[0]["inserted"]

    def claim(self, alert: Row, destination: str, token: str, now: int, max_attempts: int) -> int:
        return self._mutate(BQ_CLAIM, **_claim_parameters(
            alert, destination, token, now, max_attempts,
        ))[0]["attempts"]

    def finish(self, token: str, status: str, available_at: int, error: str | None) -> None:
        self._mutate(DELIVERY_FINISH, token=token, status=status,
                     available_at=available_at, error=error)

    def readonly_sql(self, sql: str, limit: int = 100) -> list[Row]:
        return self._read(guard_select(sql, "bigquery"), {}, limit=limit)

    def estimate_query_cost(self, sql: str) -> int:
        return self._estimate(guard_select(sql, "bigquery"), {})


def open_warehouse(settings: Settings, *, read_only: bool = False) -> WarehouseBackend:
    if settings.backend == "local":
        return SQLiteWarehouse(settings, read_only=read_only)
    return BigQueryWarehouse(settings, read_only=read_only)


def cloud_errors() -> tuple[type[Exception], ...]:
    from google.api_core.exceptions import GoogleAPIError
    from google.auth.exceptions import GoogleAuthError

    return GoogleAPIError, GoogleAuthError
