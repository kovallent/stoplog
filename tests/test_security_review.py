"""Gaps found in the 2026-12-23 internal security review, outside the AST guard.

The guard's own cases are in `src/stoplog/data/dangerous_sql.yaml` (section "Security
review 2026-12-23"); the ones a real server answers are in `tests/live/test_guard_bypasses.py`.
"""

from __future__ import annotations

import subprocess
import sys
import threading

import anyio
import pytest

from stoplog import engine as engine_mod
from stoplog.adapters.clickhouse import ClickHouseAdapter, expression_reads
from stoplog.adapters.dremio import DremioAdapter
from stoplog.approvals import ApprovalError, ApprovalStore
from stoplog.ast_guard import GuardRules, _globs_overlap, analyze
from stoplog.budget import BudgetTracker
from stoplog.cli import _one_line
from stoplog.config import ClickHouseConnection, ConfigError, DremioConnection, load_connection
from stoplog.engine import Guard
from stoplog.mcp_server import BearerAuth
from stoplog.policy import BudgetRules, Policy, load_policy

from .conftest import FakeAdapter


def _rules(sql: str, dialect: str, **guard) -> set[str]:
    return {f.rule for f in analyze(sql, dialect, GuardRules(**guard)).findings if f.severity == "block"}


# ---------------------------------------------------------------- allowed writes


WRITES = Policy.model_validate(
    {
        "statements": {"allow": ["SELECT", "UPDATE", "MERGE", "INSERT"]},
        "columns": {"block": ["customers.email"]},
    }
).guard_rules()


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE orders SET note = c.email FROM customers c WHERE c.id = orders.customer_id",
        "MERGE INTO orders o USING customers c ON o.customer_id = c.id WHEN MATCHED THEN UPDATE SET note = c.email",
        "INSERT INTO notes SELECT email FROM customers",
        "UPDATE customers SET name = 'x' WHERE id = 1 RETURNING email",
    ],
)
def test_an_allowed_write_cannot_copy_a_blocked_column(sql):
    assert "column_blocked" in {f.rule for f in analyze(sql, "postgres", WRITES).findings}


def test_an_allowed_write_of_other_columns_passes():
    sql = "UPDATE orders SET note = c.name FROM customers c WHERE c.id = orders.customer_id"
    assert "column_blocked" not in {f.rule for f in analyze(sql, "postgres", WRITES).findings}


# ---------------------------------------------------------------- pattern matching


@pytest.mark.parametrize(
    "a, b, overlap",
    [
        ("users_*", "users_pii", True),
        ("users_*", "*_pii", True),
        ("sales_*", "users_*", False),
        ("sales_*", "users_pii", False),
        ("*", "users_pii", True),
        ("u?ers*", "users_pii", True),
    ],
)
def test_globs_overlap(a, b, overlap):
    assert _globs_overlap(a, b) is overlap
    assert _globs_overlap(b, a) is overlap


def test_look_alike_names_match_block_lists_but_never_allow_lists():
    assert "table_blocked" in _rules("SELECT 1 FROM [ｏrders]", "tsql", table_block=["orders"])
    assert "table_not_allowed" in _rules("SELECT 1 FROM [ｏrders]", "tsql", table_allow=["orders"])
    assert not _rules("SELECT 1 FROM orders", "tsql", table_allow=["orders"])


def test_dremio_context_folders_match_block_patterns():
    conf = {"type": "dremio", "host": "localhost", "user": "u", "context": ["lake", "eu", "sales"]}
    adapter = DremioAdapter(DremioConnection.model_validate(conf))
    assert (adapter.default_catalog, adapter.default_db) == ("eu", "sales")
    for pattern in ("sales.users_pii", "eu.sales.users_pii"):
        got = _rules(
            "SELECT ssn FROM users_pii",
            "dremio",
            table_block=[pattern],
            default_catalog=adapter.default_catalog,
            default_db=adapter.default_db,
        )
        assert got == {"table_blocked"}


# ---------------------------------------------------------------- policy files


def test_a_repeated_policy_key_is_an_error(tmp_path):
    p = tmp_path / "policy.yaml"
    p.write_text("version: 1\ntables:\n  block: [users_pii]\ntables:\n  required_filters: {}\n")
    with pytest.raises(ValueError, match="tables"):
        load_policy(p)


@pytest.mark.parametrize("bom", [b"", b"\xef\xbb\xbf"])
def test_a_policy_file_is_read_as_utf8_on_every_system(tmp_path, bom):
    # Windows' default encoding turned `größen_pii` into a name that matches no table.
    p = tmp_path / "policy.yaml"
    p.write_bytes(bom + "version: 1\ntables:\n  block: [größen_pii]\n".encode())
    assert load_policy(p).tables.block == ["größen_pii"]
    p.write_bytes("version: 1\ntables:\n  block: [größen_pii]\n".encode("cp1252"))
    with pytest.raises(ValueError):
        load_policy(p)


def test_a_repeated_config_key_is_an_error(tmp_path):
    p = tmp_path / "stoplog.yaml"
    p.write_text("connection: {type: duckdb, path: a.db}\nconnection: {type: duckdb, path: b.db}\n")
    with pytest.raises(ConfigError, match="connection"):
        load_connection(p)


@pytest.mark.parametrize(
    "section, pattern",
    [("tables", "a.b.c.users_pii"), ("tables", "sales..users_pii"), ("columns", "a.b.c.d.ssn"), ("columns", ".ssn")],
)
def test_a_pattern_that_could_never_match_is_an_error(section, pattern):
    with pytest.raises(ValueError):
        Policy.model_validate({section: {"block": [pattern]}})


def test_full_patterns_are_accepted():
    Policy.model_validate({"tables": {"block": ["a.b.users_pii"]}, "columns": {"block": ["a.b.customers.email"]}})


# ---------------------------------------------------------------- budgets


def test_two_servers_share_one_agent_budget(tmp_path):
    rules = BudgetRules(per_agent_usd=10, per_session_usd=None, state_file=str(tmp_path / "budget.json"))
    first, second = BudgetTracker(rules), BudgetTracker(rules)
    held, _ = first.reserve("a", "s1", 9)
    refused, why = second.reserve("a", "s2", 9)
    assert held and refused is None and "budget" in why.rule
    first.settle(held, 1.0)
    assert second.reserve("a", "s2", 8)[0]  # sees the settled amount
    assert first.reserve("a", "s1", 2)[0] is None


def test_separate_processes_never_overspend(tmp_path):
    state = tmp_path / "budget.json"
    code = (
        "import sys\n"
        "from stoplog.budget import BudgetTracker\n"
        "from stoplog.policy import BudgetRules\n"
        "t = BudgetTracker(BudgetRules(per_agent_usd=10, per_session_usd=None, state_file=sys.argv[1]))\n"
        "print(sum(t.reserve('a', 's', 1)[0] is not None for _ in range(8)))\n"
    )
    procs = [
        subprocess.Popen([sys.executable, "-c", code, str(state)], stdout=subprocess.PIPE, text=True) for _ in range(4)
    ]
    outs = [p.communicate(timeout=60)[0] for p in procs]
    assert [p.returncode for p in procs] == [0] * 4
    assert sum(int(o) for o in outs) == 10


# ---------------------------------------------------------------- approvals


def test_an_approval_is_only_good_on_its_own_warehouse(policy_factory):
    store = ApprovalStore(policy_factory().approvals)
    req = store.create(
        sql="SELECT 1", agent_id="a", session_id="s", reasons=[], estimate={}, tables=[], target="postgres staging"
    )
    store.decide(req.id, True, by="alice")
    with pytest.raises(ApprovalError, match="different warehouse"):
        store.consume(req.id, sql="SELECT 1", agent_id="a", target="postgres production")
    assert store.consume(req.id, sql="SELECT 1", agent_id="a", target="postgres staging").status == "used"


def test_the_approvals_list_shows_agent_text_on_one_line():
    fake = "SELECT 1\napr_x  approved  agent=boss\x1b[2K \u202ereversed"
    shown = _one_line(fake)
    assert "\n" not in shown and "\x1b" not in shown and "\u202e" not in shown
    assert _one_line("SELECT id\n  FROM größe") == "SELECT id FROM größe"


# ---------------------------------------------------------------- estimates


def test_estimates_run_at_most_max_concurrent_at_a_time(policy_factory, monkeypatch):
    monkeypatch.setattr(engine_mod, "ESTIMATE_WAIT_S", 0.05)
    started, release = threading.Event(), threading.Event()

    class Slow(FakeAdapter):
        def estimate(self, sql):
            started.set()
            release.wait(10)
            return super().estimate(sql)

    adapter = Slow()
    guard = Guard(policy_factory(limits={"max_concurrent_queries": 1}), adapter)
    first: list = []
    t = threading.Thread(target=lambda: first.append(guard.run("SELECT 1 AS a", agent_id="a", session_id="s")))
    t.start()
    assert started.wait(10)
    second = guard.run("SELECT 2 AS a", agent_id="a", session_id="s")
    release.set()
    t.join()
    assert second.status == "blocked" and "concurrency" in str(second.reasons)
    assert first[0].status != "blocked"
    assert guard.run("SELECT 3 AS a", agent_id="a", session_id="s").status != "blocked"  # slot released


@pytest.mark.parametrize(
    "sql, found, reads",
    [
        ("SELECT id FROM orders", False, ["orders"]),
        ("SELECT id FROM (SELECT id FROM orders) x JOIN customers c ON c.id = x.id", False, ["customers", "orders"]),
        ("WITH q AS (SELECT id FROM orders) SELECT id FROM q", False, ["orders"]),
        ("SELECT (SELECT max(id) FROM orders)", True, ["orders"]),
        ("SELECT id FROM customers WHERE id IN (SELECT id FROM orders)", True, ["customers", "orders"]),
        ("SELECT 1 WHERE 5 IN orders", True, ["orders"]),
        ("WITH (SELECT max(id) FROM orders) AS m SELECT m", True, ["orders"]),
        ("WITH q AS (SELECT id FROM orders) SELECT (SELECT max(id) FROM q) FROM q", True, ["orders", "orders"]),
        ("SELECT id FROM orders WHERE id IN (1, 2)", False, ["orders"]),
    ],
)
def test_clickhouse_subqueries_outside_from_are_found(sql, found, reads):
    got, tables = expression_reads(sql)
    assert got is found
    assert sorted(name for _, name in tables) == reads


def _clickhouse(monkeypatch, engine="MergeTree"):
    conf = ClickHouseConnection.model_validate({"type": "clickhouse", "host": "localhost", "username": "u"})
    adapter = ClickHouseAdapter(conf, client_fn=lambda: None)
    sent: list[str] = []

    def query(sql, *a, **k):
        sent.append(sql)
        if "as_select" in sql:
            return [], [(engine, 1_000_000, 4_000_000, "")]
        if "system.columns" in sql:
            return [], [("default", "orders", "String", 8_000_000)]
        return [], [("default", "orders", 8_000_000, 1_000_000)]

    monkeypatch.setattr(adapter, "_query", query)
    return adapter, sent


def test_clickhouse_never_explains_a_subquery_outside_from(monkeypatch):
    adapter, sent = _clickhouse(monkeypatch)
    e = adapter.estimate("SELECT (SELECT max(id) FROM default.orders) AS m")
    assert e.ok and e.source == "clickhouse.system_tables"
    assert e.details["rows"] == 1_000_000
    assert e.bytes == 8_000_000 + 8 * 1_000_000  # one string column: 8 more bytes a row
    assert not any("EXPLAIN" in s.upper() for s in sent)


def test_clickhouse_subquery_on_an_unsized_table_fails_closed(monkeypatch):
    adapter, sent = _clickhouse(monkeypatch, engine="Distributed")
    e = adapter.estimate("SELECT (SELECT max(id) FROM default.orders) AS m")
    assert not e.ok and "Distributed" in e.error
    assert not any("EXPLAIN" in s.upper() for s in sent)


# ---------------------------------------------------------------- HTTP


def test_a_websocket_never_reaches_the_app_without_a_token():
    reached: list = []
    sent: list = []

    async def inner(scope, receive, send):
        reached.append(scope)

    async def receive():
        return {"type": "websocket.connect"}

    async def send(msg):
        sent.append(msg)

    anyio.run(BearerAuth(inner, "t" * 32), {"type": "websocket", "path": "/mcp", "headers": []}, receive, send)
    assert sent == [{"type": "websocket.close", "code": 1008}] and not reached
