"""Restrict ad hoc diagnostics to SELECTs and a small set of analytical functions."""

import re
import sqlite3

PUBLIC_TABLES = frozenset({
    "ad_telemetry_events", "campaign_daily_rollups", "anomaly_alerts", "webhook_deliveries",
})
FUNCTIONS = frozenset({
    "ABS", "AVG", "CAST", "COALESCE", "COUNT", "COUNT_IF", "CURRENT_DATE", "DATE", "DATE_ADD",
    "DATE_DIFF", "DATE_SUB", "DENSE_RANK", "EXTRACT", "GREATEST", "LAG", "LEAD", "LEAST",
    "LOWER", "MAX", "MIN", "NULLIF", "RANK", "ROUND", "ROW_NUMBER", "SAFE_DIVIDE", "SUM",
    "UPPER", "UNIX_DATE",
})


class QueryRejected(ValueError):
    """The diagnostic statement violates the read-only or byte-budget policy."""


def guard_select(sql: str, dialect: str) -> str:
    from sqlglot import exp, parse
    from sqlglot.errors import SqlglotError
    from sqlglot.optimizer.scope import Scope, traverse_scope

    _check_length(sql)
    try:
        statements = parse(sql, read=dialect)
        if len(statements) != 1 or not isinstance(statements[0], (exp.Select, exp.Union)):
            raise QueryRejected("provide exactly one read-only SELECT")
        statement = statements[0]
        cte_references = {
            id(node)
            for scope in traverse_scope(statement)
            for node, source in scope.selected_sources.values()
            if isinstance(source, Scope)
        }
        for node in statement.walk():
            if isinstance(node, (exp.DDL, exp.DML, exp.Into, exp.Lock, exp.Command)):
                raise QueryRejected("SQL contains a non-read-only operation")
            if isinstance(node, exp.Table) and (
                node.catalog
                or node.db
                or not isinstance(node.this, exp.Identifier)
                or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", node.name)
                or (node.name.casefold() not in PUBLIC_TABLES and id(node) not in cte_references)
            ):
                raise QueryRejected("use unqualified AdOps tables or CTEs")
            if isinstance(node, exp.Dot):
                raise QueryRejected("qualified function and field paths are disabled")
            if isinstance(node, exp.Func) and node.sql_name() not in FUNCTIONS:
                raise QueryRejected("function is outside the diagnostic allowlist")
        return statement.sql(dialect=dialect, comments=False)
    except (SqlglotError, RecursionError) as exc:
        raise QueryRejected("invalid SELECT syntax") from exc


def _check_length(sql: str) -> None:
    if len(sql) > 8_192:
        raise QueryRejected("SQL exceeds the 8192-character limit")


SQLITE_TRIVIA = re.compile(r"\s+|--[^\n]*|/\*.*?\*/", re.S)
SQLITE_START = re.compile(r"(?:SELECT|WITH)\b", re.I)


def sqlite_select(sql: str) -> None:
    _check_length(sql)
    start = 0
    while match := SQLITE_TRIVIA.match(sql, start):
        start = match.end()
    if not SQLITE_START.match(sql, start):
        raise QueryRejected("provide exactly one read-only SELECT")


def sqlite_authorizer(action: int, arg1: str | None, arg2: str | None,
                      database: str | None, _source: str | None) -> int:
    if action == sqlite3.SQLITE_SELECT:
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_READ and database in ("main", None) and arg1 in PUBLIC_TABLES:
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION and arg2 and arg2.upper() in FUNCTIONS:
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY
