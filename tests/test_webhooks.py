import hashlib
import hmac
import json

import httpx
import pytest

from gcp_adops.config import Settings
from gcp_adops.webhooks import Dispatcher, signature, verify_signature


class Clock:
    now = 1_750_000_000.0

    def __init__(self):
        self.delays = []

    def read(self):
        return self.now

    def sleep(self, seconds):
        self.delays.append(seconds)
        self.now += seconds


def test_signature_and_replay_window():
    expected = hmac.new(b"key", b"100.{\"ok\":true}", hashlib.sha256).hexdigest()
    body = b'{"ok":true}'
    signed = signature("key", "100", body)
    assert signed == f"sha256={expected}"
    assert verify_signature("key", "100", body, signed, now=400)
    assert not verify_signature("key", "100", body, signed, now=401)
    assert not verify_signature("key", "100", body, signed, now=-201)
    assert not verify_signature("key", "100", b"tamper", signed, now=100)
    assert not verify_signature("key", "100", body, "\u2014", now=100)
    for stamp in ("bad", "1" * 13, "\u0661"):
        assert not verify_signature("key", stamp, body, signed, now=100)


def test_dispatch_preview_retries_destination_keys_and_dead_letter(populated, settings):
    alert = populated.anomalies()[0]
    populated.store_alerts([alert])
    settings = Settings(sqlite_path=settings.sqlite_path, webhook_secret="key",
                        crm_webhook_url="https://crm.example/alerts",
                        slack_webhook_url="https://hooks.slack.com/services/test")
    clock = Clock()
    requests = []
    crm_outcomes = iter([429, "network", 503])

    def transport(request):
        requests.append(request)
        assert request.headers["Idempotency-Key"] == alert["alert_id"]
        assert verify_signature("key", request.headers["X-AdOps-Timestamp"], request.content,
                                request.headers["X-AdOps-Signature"], now=int(clock.read()))
        if request.url.host == "crm.example":
            assert json.loads(request.content) == {"alert": alert}
            code = next(crm_outcomes)
            if code == "network":
                raise httpx.ConnectError("simulated", request=request)
            return httpx.Response(code)
        assert alert["alert_id"] in json.loads(request.content)["text"]
        return httpx.Response(200)

    dispatcher = Dispatcher(populated, settings, clock=clock.read, sleep=clock.sleep,
                            transport=httpx.MockTransport(transport))
    assert dispatcher.dispatch() == {"dry_run": True, "destinations": ["crm", "slack"],
                                     "alerts": [alert], "deliveries": []}
    assert not requests
    assert populated.readonly_sql("SELECT * FROM webhook_deliveries") == []
    result = dispatcher.dispatch(apply=True)
    assert result["dry_run"] is False
    assert [(delivery["status"], delivery["attempts"]) for delivery in result["deliveries"]] == [
        ("dead_letter", 3), ("delivered", 1),
    ]
    assert clock.delays == [1.0, 2.0]
    assert len({r.headers["X-AdOps-Signature"] for r in requests[:3]}) == 3
    sql = "SELECT last_error FROM webhook_deliveries WHERE destination='crm'"
    assert populated.readonly_sql(sql) == [{"last_error": "http_503"}]
    assert not dispatcher.dispatch(apply=True)["deliveries"]
    assert len(requests) == 4


def test_terminal_http_status_does_not_retry(populated, settings):
    populated.store_alerts(populated.anomalies()[:1])
    settings = Settings(sqlite_path=settings.sqlite_path, webhook_secret="key",
                        crm_webhook_url="https://crm.example")
    clock = Clock()
    dispatcher = Dispatcher(populated, settings, clock=clock.read, sleep=clock.sleep,
                            transport=httpx.MockTransport(lambda _: httpx.Response(307)))
    result, = dispatcher.dispatch(apply=True)["deliveries"]
    assert (result["status"], result["attempts"]) == ("dead_letter", 1)
    assert not clock.delays


def test_apply_requires_config_and_skips_a_raced_claim(populated, settings, monkeypatch):
    with pytest.raises(ValueError, match="delivery requires"):
        Dispatcher(populated, settings).dispatch(apply=True)
    populated.store_alerts(populated.anomalies()[:1])
    settings = Settings(sqlite_path=settings.sqlite_path, webhook_secret="key",
                        crm_webhook_url="https://crm.example")
    monkeypatch.setattr(populated, "claim", lambda *_: 0)
    result, = Dispatcher(populated, settings).dispatch(apply=True)["deliveries"]
    assert result["status"] == "skipped"
