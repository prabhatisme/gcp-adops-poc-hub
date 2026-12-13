"""Command-line workflows using the same ingest, warehouse, and delivery code as the API."""

import argparse
import json
import os
import sqlite3
import sys
from collections.abc import Iterable
from datetime import date
from pathlib import Path

import uvicorn
from pydantic import ValidationError

from .config import Settings
from .mcp_server import run as run_mcp
from .models import decode_event_payload
from .simulator import sample_pushes
from .warehouse import Row, cloud_errors, open_warehouse
from .webhooks import Dispatcher


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="adops-poc", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser(
        "generate-data", help="emit deterministic Pub/Sub envelopes as NDJSON",
    )
    generate.add_argument("--seed", type=int, default=42)
    ingest = commands.add_parser(
        "ingest-sample", help="ingest the built-in or provided NDJSON demo",
    )
    ingest.add_argument("--seed", type=int, default=42)
    ingest.add_argument("--input", help="path to NDJSON, or - for stdin")
    detect = commands.add_parser("detect-anomalies", help="detect and record anomalies")
    detect.add_argument("--as-of", type=date.fromisoformat)
    dispatch = commands.add_parser("dispatch-alerts", help="preview or send stored alerts")
    dispatch.add_argument("--apply", action="store_true", help="send external webhook requests")
    serve = commands.add_parser("serve", help="run the FastAPI HTTP service")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=os.getenv("PORT", "8080"))
    commands.add_parser("mcp", help="run the read-only MCP stdio server")
    return parser


def _ingest(args: argparse.Namespace, settings: Settings) -> Row:
    warehouse = open_warehouse(settings)
    totals = dict(received=0, inserted=0, duplicates=0)

    def consume(lines: Iterable[str]) -> None:
        for line in lines:
            if line.strip():
                result = warehouse.ingest(decode_event_payload(line.encode()))
                for key in totals:
                    totals[key] += result[key]

    if args.input == "-":
        consume(sys.stdin)
    elif args.input:
        with Path(args.input).open(encoding="utf-8") as infile:
            consume(infile)
    else:
        consume(json.dumps(push) for push in sample_pushes(args.seed))
    return totals


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    backend_errors = ()
    try:
        if args.command == "generate-data":
            for push in sample_pushes(args.seed):
                print(json.dumps(push, separators=(",", ":")))
            return 0
        if args.command == "serve":
            uvicorn.run("gcp_adops.api:app", host=args.host, port=args.port, proxy_headers=True)
            return 0
        settings = Settings()
        if settings.backend == "gcp":
            backend_errors = cloud_errors()
        if args.command == "mcp":
            run_mcp(settings)
            return 0
        if args.command == "ingest-sample":
            result = _ingest(args, settings)
        elif args.command == "detect-anomalies":
            warehouse = open_warehouse(settings)
            alerts = warehouse.anomalies(args.as_of)
            result = {"detected": len(alerts), "recorded": warehouse.store_alerts(alerts),
                      "alerts": alerts}
        else:
            warehouse = open_warehouse(settings, read_only=not args.apply)
            result = Dispatcher(warehouse, settings).dispatch(apply=args.apply)
        print(json.dumps(result, sort_keys=True))
        return 0
    except ValidationError as exc:
        message = f"invalid configuration or data ({exc.error_count()} errors)"
        print(f"adops-poc: {message}", file=sys.stderr)
        return 1
    except (ValueError, OSError, sqlite3.Error, TimeoutError, *backend_errors) as exc:
        print(f"adops-poc: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())  # pragma: no cover
