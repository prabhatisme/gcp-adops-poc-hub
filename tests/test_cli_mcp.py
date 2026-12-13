import json
import os
import sys
from pathlib import Path

import anyio
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from gcp_adops import cli, mcp_server
from gcp_adops.simulator import sample_pushes


def test_cli_roundtrip(settings, monkeypatch, capsys, tmp_path):
    monkeypatch.setenv("SQLITE_PATH", settings.sqlite_path)
    assert cli.main(["generate-data", "--seed", "42"]) == 0
    data = capsys.readouterr().out
    assert len(data.splitlines()) == 16
    infile = tmp_path / "telemetry.ndjson"
    infile.write_text(data + "\n")
    assert cli.main(["ingest-sample", "--input", str(infile)]) == 0
    assert json.loads(capsys.readouterr().out) == {"duplicates": 8, "inserted": 56, "received": 64}
    with infile.open() as stream:
        monkeypatch.setattr(sys, "stdin", stream)
        assert cli.main(["ingest-sample", "--input", "-"]) == 0
    assert json.loads(capsys.readouterr().out)["duplicates"] == 64
    assert cli.main(["ingest-sample"]) == 0
    assert json.loads(capsys.readouterr().out)["inserted"] == 0
    assert cli.main(["detect-anomalies", "--as-of", "2025-01-14"]) == 0
    assert json.loads(capsys.readouterr().out)["recorded"] == 4
    assert cli.main(["detect-anomalies"]) == 0
    assert json.loads(capsys.readouterr().out)["recorded"] == 0
    assert cli.main(["dispatch-alerts"]) == 0
    assert json.loads(capsys.readouterr().out)["dry_run"] is True
    assert cli.main(["dispatch-alerts", "--apply"]) == 1
    assert "delivery requires" in capsys.readouterr().err
    assert cli.main(["ingest-sample", "--input", str(tmp_path / "missing")]) == 1
    assert "FileNotFoundError" in capsys.readouterr().err
    infile.write_text("{}\n")
    assert cli.main(["ingest-sample", "--input", str(infile)]) == 1
    assert "invalid configuration or data" in capsys.readouterr().err


def test_serve_and_mcp_entry_points(settings, monkeypatch):
    options = {}
    monkeypatch.setattr(cli.uvicorn, "run", lambda app, **kwargs: options.update(app=app, **kwargs))
    assert cli.main(["serve", "--host", "0.0.0.0", "--port", "8123"]) == 0
    assert options == {"app": "gcp_adops.api:app", "host": "0.0.0.0", "port": 8123,
                       "proxy_headers": True}
    monkeypatch.setattr(mcp_server.FastMCP, "run", lambda _, **kwargs: options.update(kwargs))
    monkeypatch.setenv("SQLITE_PATH", settings.sqlite_path)
    assert cli.main(["mcp"]) == 0
    assert options["transport"] == "stdio"
    assert not Path(settings.sqlite_path).exists()


def test_in_process_tool_functions(populated):
    server = mcp_server.create_server(populated, 100)

    async def call():
        assert len(await server.list_tools()) == 5
        for name, args in [
            ("get_campaign_health", {"limit": 1}), ("detect_tracking_dropoffs", {}),
            ("run_readonly_sql", {"sql": "SELECT 1"}), ("preview_anomaly_alerts", {}),
            ("estimate_query_cost", {"sql": "SELECT 1"}),
        ]:
            assert await server.call_tool(name, args)

    anyio.run(call)


def test_stdio_roundtrip_all_five_tools(warehouse, settings):
    from gcp_adops.models import decode_event_payload

    for push in sample_pushes():
        warehouse.ingest(decode_event_payload(json.dumps(push).encode()))
    args = StdioServerParameters(
        command=str(Path(sys.executable).with_name("adops-poc")),
        args=["mcp"],
        env={**os.environ, "SQLITE_PATH": settings.sqlite_path, "BACKEND": "local"},
    )

    async def probe():
        with anyio.fail_after(20):
            async with stdio_client(args) as (reader, writer):
                async with ClientSession(reader, writer) as session:
                    assert (await session.initialize()).serverInfo.name == "gcp-adops-poc-hub"
                    tools = (await session.list_tools()).tools
                    assert {tool.name for tool in tools} == {
                        "get_campaign_health", "detect_tracking_dropoffs", "run_readonly_sql",
                        "preview_anomaly_alerts", "estimate_query_cost",
                    }
                    assert all(tool.annotations.readOnlyHint for tool in tools)
                    expected = [
                        ("get_campaign_health",
                         {"campaign_id": "shopping", "limit": 1}, "shopping"),
                        ("detect_tracking_dropoffs", {"as_of": "2025-01-14"}, "tracking_dropoff"),
                        ("run_readonly_sql",
                         {"sql": "SELECT COUNT(*) AS n FROM ad_telemetry_events"}, "56"),
                        ("preview_anomaly_alerts", {}, "cpa_spike"),
                        ("estimate_query_cost", {"sql": "SELECT 1"}, "estimated_bytes"),
                    ]
                    for name, parameters, value in expected:
                        result = await session.call_tool(name, parameters)
                        assert not result.isError, result
                        assert value in json.dumps(result.structuredContent)
                    blocked = await session.call_tool(
                        "run_readonly_sql", {"sql": "DELETE FROM anomaly_alerts"},
                    )
                    assert blocked.isError
    anyio.run(probe)
    assert not warehouse.alerts()
