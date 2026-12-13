"""Signed webhook delivery with a durable attempt counter and lease."""

import hashlib
import hmac
import json
import math
import time
from collections.abc import Callable
from uuid import uuid4

import httpx

from .config import Settings
from .warehouse import Row, WarehouseBackend

MAX_ATTEMPTS = 3
BATCH_SIZE = 5


def signature(secret: str, timestamp: str, body: bytes) -> str:
    message = timestamp.encode("ascii") + b"." + body
    return "sha256=" + hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


def verify_signature(
    secret: str, timestamp: str, body: bytes, supplied: str, *, now: int, window: int = 300,
) -> bool:
    if not timestamp.isascii() or not timestamp.isdecimal() or len(timestamp) > 12:
        return False
    if abs(now - int(timestamp)) > window or not supplied.isascii():
        return False
    return hmac.compare_digest(signature(secret, timestamp, body), supplied)


def _body(destination: str, alert: Row) -> bytes:
    payload = {"alert": alert}
    if destination == "slack":
        payload = {"text": (
            f"AdOps {alert['kind']} | {alert['campaign_id']} | {alert['metric_date']}\n"
            f"Observed {alert['observed']:.3g} / threshold {alert['threshold']:.3g}\n"
            f"Alert {alert['alert_id']}"
        )}
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


class Dispatcher:
    def __init__(
        self,
        warehouse: WarehouseBackend,
        settings: Settings,
        *,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        transport: httpx.BaseTransport | None = None,
    ):
        self.warehouse = warehouse
        self.settings = settings
        self.clock = clock
        self.sleep = sleep
        self.transport = transport

    def dispatch(self, *, apply: bool = False) -> Row:
        destinations = self.settings.destinations()
        if not apply:
            return {"dry_run": True, "destinations": list(destinations),
                    "alerts": self.warehouse.alerts(), "deliveries": []}
        self.settings.require_webhooks()
        secret = self.settings.webhook_secret.get_secret_value()
        deliveries = []
        with httpx.Client(timeout=3, transport=self.transport, follow_redirects=False,
                          trust_env=False) as client:
            for destination, url in destinations.items():
                alerts = self.warehouse.pending_alerts(destination, int(self.clock()), BATCH_SIZE)
                for alert in alerts:
                    deliveries.append(self._deliver(client, destination, url, secret, alert))
        return {"dry_run": False, "deliveries": deliveries}

    def _deliver(
        self, client: httpx.Client, destination: str, url: str, secret: str, alert: Row,
    ) -> Row:
        body = _body(destination, alert)
        result = {"alert_id": alert["alert_id"], "destination": destination,
                  "status": "skipped", "attempts": 0}
        for _ in range(MAX_ATTEMPTS):
            token = uuid4().hex
            now = int(self.clock())
            attempt = self.warehouse.claim(alert, destination, token, now, MAX_ATTEMPTS)
            if not attempt:
                break
            timestamp = str(int(self.clock()))
            headers = {"Content-Type": "application/json", "X-AdOps-Timestamp": timestamp,
                       "X-AdOps-Signature": signature(secret, timestamp, body),
                       "Idempotency-Key": alert["alert_id"]}
            try:
                with client.stream("POST", url, content=body, headers=headers) as response:
                    code = response.status_code
                retryable = code == 429 or 500 <= code <= 599
                error = None if 200 <= code <= 299 else f"http_{code}"
            except httpx.RequestError:
                retryable, error = True, "network_error"
            delay = 2 ** (attempt - 1)
            if error is None:
                status = "delivered"
            elif retryable and attempt < MAX_ATTEMPTS:
                status = "retryable"
            else:
                status = "dead_letter"
            # Store the retry time before sleeping so a restarted worker observes the same backoff.
            now = self.clock()
            available_at = math.ceil(now + delay) if status == "retryable" else int(now)
            self.warehouse.finish(token, status, available_at, error)
            result.update(status=status, attempts=attempt)
            if status != "retryable":
                break
            self.sleep(max(0, available_at - self.clock()))
        return result
