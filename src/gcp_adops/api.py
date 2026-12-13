"""FastAPI entry point for authenticated Cloud Run and local parity."""

import logging
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from google.api_core.exceptions import GoogleAPIError
from google.auth.exceptions import GoogleAuthError
from pydantic import ValidationError

from .config import Settings
from .models import MAX_BODY_BYTES, Identifier, SyncRequest, decode_event_payload
from .sql_guard import QueryRejected
from .warehouse import Row, WarehouseBackend, open_warehouse
from .webhooks import Dispatcher

logger = logging.getLogger(__name__)
BACKEND_ERRORS = (GoogleAPIError, GoogleAuthError, sqlite3.Error, TimeoutError)
Limit = Annotated[int, Query(ge=1, le=200)]


def warehouse(request: Request) -> WarehouseBackend:
    if request.app.state.warehouse is None:
        raise HTTPException(503, "warehouse unavailable")
    return request.app.state.warehouse


Backend = Annotated[WarehouseBackend, Depends(warehouse)]


async def _body(request: Request) -> bytes:
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_BODY_BYTES:
            raise HTTPException(413, "request exceeds 512 KiB")
        body.extend(chunk)
    return bytes(body)


def create_app(
    settings: Settings | None = None, backend: WarehouseBackend | None = None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = None
        app.state.warehouse = None
        try:
            app.state.settings = settings if settings is not None else Settings()
            app.state.warehouse = (
                backend if backend is not None
                else await run_in_threadpool(open_warehouse, app.state.settings)
            )
        except (ValidationError, *BACKEND_ERRORS) as exc:
            logger.error("Startup configuration or warehouse unavailable (%s)", type(exc).__name__)
        yield

    app = FastAPI(title="GCP AdOps PoC Hub", version="0.1.0", lifespan=lifespan)

    async def backend_failure(_request: Request, exc: Exception) -> JSONResponse:
        logger.error("Warehouse request failed (%s)", type(exc).__name__)
        return JSONResponse({"detail": "warehouse unavailable"}, status_code=503)

    for exception in BACKEND_ERRORS:
        app.add_exception_handler(exception, backend_failure)

    @app.exception_handler(QueryRejected)
    async def query_rejected(_request: Request, exc: QueryRejected) -> JSONResponse:
        return JSONResponse({"detail": str(exc)}, status_code=422)

    @app.get("/healthz")
    def health(request: Request) -> JSONResponse:
        configured = request.app.state.settings
        active = request.app.state.warehouse
        database_ok = False
        if active is not None:
            try:
                active.ping()
                database_ok = True
            except BACKEND_ERRORS as exc:
                logger.warning("Warehouse health check failed (%s)", type(exc).__name__)
        healthy = configured is not None and database_ok
        mode = configured.backend if configured else None
        return JSONResponse(
            {
                "status": "ok" if healthy else "unavailable",
                "backend": active.mode if active else mode,
                "database": "ok" if database_ok else "unavailable",
                "configuration": "ok" if configured else "invalid",
            },
            status_code=200 if healthy else 503,
        )

    @app.post("/ingest/pubsub", openapi_extra={"requestBody": {"required": True, "content": {
        "application/json": {"schema": {"type": ["object", "array"]}},
    }}})
    async def ingest(request: Request, active: Backend) -> Row:
        try:
            events = decode_event_payload(await _body(request))
        except (ValidationError, ValueError) as exc:
            raise HTTPException(422, "invalid telemetry batch or Pub/Sub push data") from exc
        return await run_in_threadpool(active.ingest, events)

    @app.post("/sync/run")
    def sync(request: Request, active: Backend, body: SyncRequest | None = None) -> Row:
        configured = request.app.state.settings
        anomalies = active.anomalies(body.as_of if body else None)
        inserted = active.store_alerts(anomalies)
        dispatch = Dispatcher(active, configured).dispatch(apply=configured.webhook_apply)
        return {"detected": len(anomalies), "recorded": inserted, "dispatch": dispatch}

    @app.get("/campaigns/metrics")
    def metrics(
        active: Backend,
        campaign_id: Annotated[Identifier | None, Query()] = None,
        limit: Limit = 100,
    ) -> Row:
        return {"items": active.metrics(campaign_id, limit)}

    @app.get("/alerts")
    def alerts(active: Backend, limit: Limit = 100) -> Row:
        return {"items": active.alerts(limit)}

    return app


app = create_app()
