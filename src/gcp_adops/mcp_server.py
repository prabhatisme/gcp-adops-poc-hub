"""Five read-only tools served over the MCP stdio transport."""

from datetime import date
from typing import Annotated

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import Field

from .config import Settings
from .models import Identifier
from .warehouse import DiagnosticBackend, Row, open_warehouse

Limit = Annotated[int, Field(ge=1, le=200, strict=True)]
READ_ONLY = ToolAnnotations(
    readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False,
)


def create_server(warehouse: DiagnosticBackend, max_query_bytes: int) -> FastMCP:
    server = FastMCP("gcp-adops-poc-hub")

    @server.tool(annotations=READ_ONLY)
    def get_campaign_health(campaign_id: Identifier | None = None, limit: Limit = 30) -> list[Row]:
        """Read daily campaign totals, cost per acquisition, and return on ad spend."""
        return warehouse.metrics(campaign_id, limit)

    @server.tool(annotations=READ_ONLY)
    def detect_tracking_dropoffs(as_of: date | None = None) -> list[Row]:
        """Find campaigns with clicks and zero conversions on the requested or latest date."""
        alerts = warehouse.anomalies(as_of)
        return [alert for alert in alerts if alert["kind"] == "tracking_dropoff"]

    @server.tool(annotations=READ_ONLY)
    def run_readonly_sql(sql: str, limit: Limit = 100) -> list[Row]:
        """Run one bounded SELECT against unqualified AdOps tables in the active dialect."""
        return warehouse.readonly_sql(sql, limit)

    @server.tool(annotations=READ_ONLY)
    def preview_anomaly_alerts(as_of: date | None = None) -> list[Row]:
        """Calculate anomaly alerts without persisting or delivering them."""
        return warehouse.anomalies(as_of)

    @server.tool(annotations=READ_ONLY)
    def estimate_query_cost(sql: str) -> Row:
        """Estimate bytes processed and report whether the query fits the configured budget."""
        estimated = warehouse.estimate_query_cost(sql)
        return {"backend": warehouse.mode, "estimated_bytes": estimated,
                "max_query_bytes": max_query_bytes, "within_budget": estimated <= max_query_bytes}

    return server


def run(settings: Settings) -> None:
    create_server(open_warehouse(settings, read_only=True), settings.max_query_bytes).run(
        transport="stdio",
    )
