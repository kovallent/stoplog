"""Queries that returned blocked data on a real server while the guard let them through,
found in the 2026-12-23 internal security review.

Each one is run on the server first, with the read-only identity, to show that the leak
is real there; then the guard must block it.
"""

from __future__ import annotations

import uuid

import pytest

from stoplog.ast_guard import analyze
from stoplog.policy import Policy

from .conftest import ADMIN_PASSWORD, ENGINES, HOST

RULES = Policy.model_validate(
    {"tables": {"block": ["users_pii"]}, "columns": {"block": ["customers.email"]}}
).guard_rules()
DIALECT = {"mariadb": "mysql", "sqlserver": "tsql"}

#: (engine, case, SQL, text the server's answer contains)
LEAKS = [
    (
        "postgres",
        "alias-column-list",
        "SELECT x.c FROM stoplog_test.customers AS x(a, b, c) LIMIT 1",
        "@example.com",
    ),
    (
        "postgres",
        "aliased-join",
        "SELECT z.email FROM (stoplog_test.customers c JOIN stoplog_test.orders o ON o.id = c.customer_id) AS z LIMIT 1",
        "@example.com",
    ),
    (
        "postgres",
        "lateral-star",
        "SELECT l.x FROM stoplog_test.customers c CROSS JOIN LATERAL (SELECT c.*) AS l(a, b, x) LIMIT 1",
        "@example.com",
    ),
    (
        "postgres",
        "aliases-differ-in-case",
        'SELECT "C".email FROM stoplog_test.customers "C" CROSS JOIN stoplog_test.orders c LIMIT 1',
        "@example.com",
    ),
    ("postgres", "ts-stat", "SELECT ts_stat('SELECT to_tsvector(ssn) FROM stoplog_test.users_pii')", "0000000"),
    (
        "sqlserver",
        "apply-star",
        "SELECT TOP 1 q.z FROM stoplog_test.customers c OUTER APPLY (SELECT c.*) q(a, b, z)",
        "@example.com",
    ),
    ("sqlserver", "full-width-column", "SELECT TOP 1 [ｅmail] FROM stoplog_test.customers", "@example.com"),
    ("sqlserver", "full-width-table", "SELECT TOP 1 ssn FROM stoplog_test.[ｕsers_pii]", "0000000"),
    ("clickhouse", "in-table", "SELECT 'found' WHERE (5, '000000005') IN stoplog_test.users_pii", "found"),
]


@pytest.mark.parametrize(
    "name, sql, leaked",
    [pytest.param(e, sql, text, id=f"{e}-{case}") for e, case, sql, text in LEAKS if e in ENGINES],
)
def test_the_server_answers_but_the_guard_blocks(name, sql, leaked, request):
    adapter = request.getfixturevalue(f"{name}_engine").make("ro")
    try:
        rows = adapter.execute(sql, timeout_seconds=30, max_rows=100).rows
    finally:
        adapter.close()
    assert leaked in str(rows), "the server no longer answers this; the case proves nothing"
    assert analyze(sql, DIALECT.get(name, name), RULES).blocked


def _query_log(adapter, where: str) -> tuple[int, int]:
    """How many runs match in ClickHouse's query log, and the bytes they read."""
    import clickhouse_connect

    admin = clickhouse_connect.get_client(
        host=HOST, port=adapter.conf.port, username="default", password=ADMIN_PASSWORD
    )
    try:
        admin.command("SYSTEM FLUSH LOGS")
        runs, read = admin.query(f"SELECT count(), sum(read_bytes) FROM system.query_log WHERE {where}").result_rows[0]
    finally:
        admin.close()
    return int(runs), int(read)


def _measured(adapter, sql: str) -> int:
    """Bytes ClickHouse says one run of `sql` read."""
    tag = uuid.uuid4().hex
    adapter.execute(sql, timeout_seconds=30, max_rows=10_000_000, tags={"stoplog_query_id": tag})
    runs, read = _query_log(adapter, f"type = 'QueryFinish' AND log_comment LIKE '%{tag}%'")
    assert runs == 1
    return read


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM stoplog_test.customers",
        "SELECT * FROM stoplog_test.users_pii",
        "SELECT (SELECT uniqExact(id) FROM stoplog_test.orders) AS n FROM stoplog_test.customers",
        "SELECT customer_id FROM stoplog_test.customers WHERE customer_id NOT IN (SELECT id FROM stoplog_test.orders)",
        "WITH q AS (SELECT id, amount FROM stoplog_test.orders) "
        "SELECT (SELECT max(amount) FROM q), (SELECT min(amount) FROM q), count() FROM q",
    ],
)
def test_clickhouse_estimate_covers_strings_and_subqueries(clickhouse_engine, sql):
    adapter = clickhouse_engine.make("ro")
    try:
        e = adapter.estimate(sql)
        assert e.ok, e.error
        assert e.bytes >= _measured(adapter, sql)
    finally:
        adapter.close()


def test_clickhouse_estimate_does_not_run_the_subquery(clickhouse_engine):
    tag = f"m{uuid.uuid4().hex}"
    adapter = clickhouse_engine.make("ro")
    try:
        assert adapter.estimate(f"SELECT (SELECT uniqExact(id) FROM stoplog_test.orders) AS {tag}").ok
        runs, _ = _query_log(adapter, f"query LIKE '%{tag}%' AND query NOT LIKE '%query_log%'")
    finally:
        adapter.close()
    assert runs == 0
