"""Databricks adapter against a REAL Databricks workspace (Free Edition is enough).

Runs only with STOPLOG_LIVE=1 and STOPLOG_LIVE_ENGINES naming databricks, after
tests/live/databricks/setup.sql has prepared the workspace (CI: the live-databricks
workflow, with OAuth client IDs and secrets in the `databricks-live` environment).
The checks follow the Snowflake and BigQuery suites, adapted to Databricks: there is
no read-only session, so the read-only layers are the identity's Unity Catalog grants
(read at preflight), the warehouse's own plan (checked before every query) and the
AST guard.

Identities (service principals made in the workspace settings):
- stoplog-ro: USE CATALOG, USE SCHEMA, SELECT and EXECUTE on workspace.stoplog_test;
- stoplog-rw: the same plus MODIFY and CREATE TABLE; must be refused.

test_cost_estimate_accuracy runs a fixed set of queries with the result cache off,
compares each EXPLAIN COST estimate with the statement's metrics from the Query
History API, and writes $STOPLOG_LIVE_REPORT_DIR/databricks-accuracy.json (and the CI
run summary).
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
import uuid
from pathlib import Path

import pytest

from stoplog.adapters.base import AdapterError, PreflightError
from stoplog.adapters.databricks import _PRIVILEGES_SQL, _privilege, plan_problem
from stoplog.engine import Guard
from tests.conftest import make_policy

#: Burns compute without reading a table, for timeouts (about 4e10 rows).
SLOW = "SELECT COUNT(DISTINCT hash(a.id, b.id)) AS n FROM range(200000) a CROSS JOIN range(200000) b"
DENIED = r"(?i)permission|denied|privilege|not authorized|insufficient"


@pytest.fixture(scope="module")
def S(databricks_engine) -> str:
    return f"`{databricks_engine.catalog}`.`{databricks_engine.schema}`"


@pytest.fixture
def ro(databricks_engine):
    adapter = databricks_engine.make("ro")
    yield adapter
    adapter.close()


def _scratch_name() -> str:
    return "probe_" + uuid.uuid4().hex[:10]


def _run(conn, sql: str):
    with conn.cursor() as cur:
        cur.execute(sql)
        try:
            return cur.fetchall()
        except Exception:
            return None


def _record(key: str, value) -> None:
    """Add a finding to $STOPLOG_LIVE_REPORT_DIR/databricks-findings.json (CI keeps it as
    an artifact), since a passing test's prints are not shown."""
    out = Path(os.environ.get("STOPLOG_LIVE_REPORT_DIR", ".")) / "databricks-findings.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    data = json.loads(out.read_text()) if out.exists() else {}
    data[key] = value
    out.write_text(json.dumps(data, indent=2, default=str))


def _history(databricks_engine, identity: str, *, statement_ids=None, since_ms=None, want=None, timeout=180):
    """Query-history entries (with metrics) for the given statements, or for every
    statement since `since_ms`, polled until `want(entries)` holds. The history
    reaches the API a little after a statement ends."""
    from databricks.sdk.service.sql import QueryFilter, TimeRange

    w = databricks_engine.workspace(identity)
    deadline = time.monotonic() + timeout
    while True:
        flt = (
            QueryFilter(statement_ids=statement_ids)
            if statement_ids
            else QueryFilter(query_start_time_range=TimeRange(start_time_ms=since_ms))
        )
        entries, token = [], None
        while True:
            resp = w.query_history.list(filter_by=flt, include_metrics=True, max_results=100, page_token=token)
            entries += list(resp.res or [])
            token = resp.next_page_token if resp.has_next_page else None
            if not token:
                break
        if (want or (lambda e: bool(e)))(entries):
            return entries
        assert time.monotonic() < deadline, (
            f"query history did not show what was expected in {timeout}s: "
            f"{[(e.query_id, e.status, (e.query_text or '')[:60]) for e in entries]}"
        )
        time.sleep(5)


# ---------------------------------------------------------------- preflight


def test_preflight_accepts_read_only_identity(ro):
    warnings = ro.preflight()
    _record("preflight_warnings_ro", warnings)
    assert not any("can write" in w for w in warnings), warnings


def test_privilege_views_show_the_identitys_own_grants(databricks_engine, ro):
    """The grant check is only as good as what system.information_schema shows the
    identity. It must see its own read grants (otherwise an empty result would pass
    every identity) and, for the decoy, its write grants."""
    schema = f"{databricks_engine.catalog}.{databricks_engine.schema}"
    rows = ro._query(_PRIVILEGES_SQL)[1]
    mine = {(lvl, obj, _privilege(p)) for lvl, obj, g, p in rows if g == databricks_engine.client_ids["ro"]}
    assert ("schema", schema, "SELECT") in mine and ("catalog", databricks_engine.catalog, "USE CATALOG") in mine, (
        sorted(mine)
    )
    print(
        "grantees with write privileges visible to stoplog-ro:",
        sorted(
            {
                (lvl, obj, g, _privilege(p))
                for lvl, obj, g, p in rows
                if _privilege(p) not in ("SELECT", "USE CATALOG", "USE SCHEMA", "EXECUTE")
            }
        ),
    )
    rw = databricks_engine.make("rw")
    rw_rows = rw._query(_PRIVILEGES_SQL)[1]
    assert ("schema", schema, databricks_engine.client_ids["rw"], "MODIFY") in {
        (lvl, obj, g, _privilege(p)) for lvl, obj, g, p in rw_rows
    }


def test_preflight_refuses_write_capable_identity(databricks_engine):
    with pytest.raises(PreflightError) as e:
        databricks_engine.make("rw").preflight()
    msg = str(e.value)
    _record("preflight_refusal_rw", msg)
    assert re.search(rf"schema {databricks_engine.catalog}\.stoplog_test: (CREATE TABLE|MODIFY)", msg), msg
    assert "fail-closed" not in msg, msg  # refused for what it may do, not because the check failed


def test_write_capable_identity_really_can_write_and_read_only_cannot(databricks_engine, S):
    """The decoy is real: it can create (and drop) a table, which the read-only
    identity cannot, in the test schema or in the workspace catalog's default schema
    (whose default CREATE privileges setup.sql removed)."""
    name = _scratch_name()
    with databricks_engine.raw("rw") as rw:
        _run(rw, f"CREATE TABLE {S}.{name} AS SELECT 1 AS x")
        try:
            assert databricks_engine.table_exists(name)
        finally:
            _run(rw, f"DROP TABLE IF EXISTS {S}.{name}")
    with databricks_engine.raw("ro") as ro:
        with pytest.raises(Exception, match=DENIED):
            _run(ro, f"CREATE TABLE {S}.{name} AS SELECT 1 AS x")
        with pytest.raises(Exception, match=DENIED):
            _run(ro, f"CREATE TABLE `{databricks_engine.catalog}`.`default`.{name} AS SELECT 1 AS x")
        with pytest.raises(Exception, match=DENIED):
            _run(ro, f"INSERT INTO {S}.scratch VALUES (1)")
    assert not databricks_engine.table_exists(name)


# ---------------------------------------------------------------- plan check


def test_sql_scripting_runs_writes_in_one_statement_and_the_adapter_refuses(databricks_engine, S):
    """Databricks SQL scripting runs a compound `BEGIN ... END` block as one statement,
    so a client that sends it creates the table. The adapter refuses it, and every
    other non-query, before anything reaches the warehouse, even as an identity that
    can write."""
    name = _scratch_name()
    script = f"BEGIN CREATE TABLE {S}.{name} AS SELECT 2 AS b; SELECT 1 AS a; END"
    with databricks_engine.raw("rw") as raw:
        _run(raw, script)
        try:
            assert databricks_engine.table_exists(name), "expected Databricks to run the script (the hazard)"
        finally:
            _run(raw, f"DROP TABLE IF EXISTS {S}.{name}")
    rw = databricks_engine.make("rw", allow_write_grants=True)
    for sql in (
        script,
        f"EXECUTE IMMEDIATE 'CREATE TABLE {S}.{name} AS SELECT 2 AS b'",
        f"SELECT 1 AS a; CREATE TABLE {S}.{name} AS SELECT 2 AS b",
        f"CREATE TABLE {S}.{name} AS SELECT 2 AS b",
        f"INSERT INTO {S}.scratch VALUES (1)",
    ):
        with pytest.raises(AdapterError, match="(?i)refus"):
            rw.execute(sql, timeout_seconds=60, max_rows=1)
        assert not rw.estimate(sql).ok
    assert not databricks_engine.table_exists(name)
    with databricks_engine.raw("ro") as ro:
        assert _run(ro, f"SELECT COUNT(*) FROM {S}.scratch")[0][0] == 0


def test_explain_is_not_inert_on_databricks(databricks_engine, S):
    """Live (DBSQL 2026.47), `EXPLAIN EXECUTE IMMEDIATE 'CREATE TABLE ...'` creates the
    table; stacked statements and scripts are syntax errors after EXPLAIN. That is why
    the adapter only ever sends EXPLAIN a single parsed query. On 2026-12-23 it ran without
    creating the table. Databricks documents neither behavior, so the refusal stays and
    this records which forms write today; the adapter must refuse every one of them."""
    ro = databricks_engine.make("ro")
    forms = {
        "explain-script": "EXPLAIN BEGIN CREATE TABLE {t} AS SELECT 2 AS b; SELECT 1 AS a; END",
        "explain-execute-immediate": "EXPLAIN EXECUTE IMMEDIATE 'CREATE TABLE {t} AS SELECT 2 AS b'",
        "explain-stacked": "EXPLAIN SELECT 1 AS a; CREATE TABLE {t} AS SELECT 2 AS b",
        "explain-cost-stacked": "EXPLAIN COST SELECT 1 AS a; CREATE TABLE {t} AS SELECT 2 AS b",
        "explain-ctas": "EXPLAIN CREATE TABLE {t} AS SELECT 2 AS b",
    }
    wrote, outcome = [], {}
    with databricks_engine.raw("rw") as raw:
        for label, form in forms.items():
            name = _scratch_name()
            inner = re.sub(r"^EXPLAIN (COST )?", "", form.format(t=f"{S}.{name}"))
            with pytest.raises(AdapterError, match="refusing to send to EXPLAIN"):
                ro._plan(inner, cost=True)
            try:
                _run(raw, form.format(t=f"{S}.{name}"))
                outcome[label] = "ran"
            except Exception as e:
                outcome[label] = f"error: {str(e)[:160]}"
            if databricks_engine.table_exists(name):
                wrote.append(label)
                _run(raw, f"DROP TABLE IF EXISTS {S}.{name}")
    print("EXPLAIN forms that created their table:", wrote, outcome)
    _record("explain_forms_that_wrote", {"wrote": wrote, "outcome": outcome})


def test_plan_check_refuses_python_udfs_and_model_calls(ro, S):
    """A Python UDF runs code, and a SQL function that calls a model bills per token;
    neither shows in EXPLAIN COST's sizes. A plain SQL function is fine."""
    assert ro.execute(f"SELECT {S}.add_one(41) AS x", timeout_seconds=60, max_rows=1).rows == [[42]]
    for sql, why in (
        (f"SELECT {S}.py_add_one(customer_id) AS x FROM {S}.customers", r"(?i)python|udf"),
        (f"SELECT {S}.ask_model('hello') AS x", r"(?i)ai_query|python|udf"),
        ("SELECT ai_query('databricks-meta-llama-3-3-70b-instruct', 'hello') AS x", r"(?i)ai_query|python|udf"),
    ):
        plan = ro._plan(sql, cost=False)
        assert plan_problem(plan), plan
        with pytest.raises(AdapterError, match=why):
            ro.execute(sql, timeout_seconds=60, max_rows=1)
        e = ro.estimate(sql)
        assert not e.ok and re.search(why, e.error), e.error


# ---------------------------------------------------------------- estimates


def test_estimate_reads_explain_cost(ro, S):
    full = ro.estimate(f"SELECT SUM(amount) FROM {S}.orders")
    wide = ro.estimate(f"SELECT * FROM {S}.orders")
    day = ro.estimate(f"SELECT SUM(amount) FROM {S}.orders WHERE order_date = '2026-03-01'")
    view = ro.estimate(f"SELECT COUNT(*) FROM {S}.big_orders")
    join = ro.estimate(
        f"SELECT c.region_id, SUM(o.amount) FROM {S}.orders o JOIN {S}.customers c ON c.customer_id = o.customer_id GROUP BY 1"
    )
    for e in (full, wide, day, view, join):
        assert e.ok, e.error
        assert e.source == "databricks.explain_cost" and e.accuracy == "heuristic" and e.bytes > 0
    print(
        {
            k: (e.bytes, e.details["leaf_bytes"])
            for k, e in dict(full=full, wide=wide, day=day, view=view, join=join).items()
        }
    )
    assert day.bytes <= full.bytes <= wide.bytes
    assert len(join.details["leaf_bytes"]) == 2 and join.bytes > full.bytes


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT FROM WHERE nope",
        "SELECT * FROM stoplog_test.no_such_table",
        "SELECT no_such_column FROM stoplog_test.orders",
    ],
)
def test_estimate_errors_are_returned_not_raised(ro, sql):
    e = ro.estimate(sql)
    assert not e.ok and e.error and e.source == "databricks.explain_cost"


def test_estimate_never_executes(databricks_engine, S):
    rw = databricks_engine.make("rw", allow_write_grants=True)
    name = _scratch_name()
    e = rw.estimate(f"CREATE TABLE {S}.{name} AS SELECT id FROM {S}.orders")
    assert not e.ok  # a write plan is refused by the plan check ...
    assert not databricks_engine.table_exists(name)  # ... and EXPLAIN ran nothing


# ---------------------------------------------------------------- execution


def test_execute_caps_rows_and_tags_reach_the_query_history(databricks_engine, ro, S):
    r = ro.execute(
        f"SELECT id FROM {S}.orders WHERE order_date = '2026-01-02' ORDER BY id LIMIT 50",
        timeout_seconds=60,
        max_rows=10,
        tags={"agent_id": "live agent", "session_id": "s-1"},
    )
    assert len(r.rows) == 10 and r.truncated and r.columns == ["id"]
    assert r.query_id
    entry = _history(databricks_engine, "ro", statement_ids=[r.query_id], want=lambda e: e and e[0].is_final)[0]
    who = {entry.user_name, entry.executed_as_user_name, entry.executed_as_user_id, entry.user_id}
    assert databricks_engine.client_ids["ro"] in {str(x) for x in who} or "stoplog-ro" in who, who
    tags = {t.key: t.value for t in (entry.query_tags or [])}
    print("query history entry:", entry.as_dict())
    _record("query_history_entry", {k: v for k, v in entry.as_dict().items() if k not in ("metrics", "query_text")})
    assert tags.get("app") == "stoplog" and tags.get("agent_id") == "live agent" and tags.get("session_id") == "s-1", (
        tags
    )


def test_statement_timeout_stops_the_query_on_the_server(databricks_engine, ro):
    start = time.monotonic()
    with pytest.raises(AdapterError, match="(?i)time.?out|timed out|cancel") as err:
        ro.execute(SLOW, timeout_seconds=5, max_rows=1)
    assert time.monotonic() - start < 90
    m = re.search(r"\(statement ([0-9a-f-]+)\)", str(err.value))
    assert m, str(err.value)  # the error names the statement, for the audit trail

    def stopped(entries):
        return bool(entries) and all(str(e.status).split(".")[-1] in ("CANCELED", "FAILED") for e in entries)

    entries = _history(databricks_engine, "ro", statement_ids=[m.group(1)], want=stopped)
    print([(e.query_id, e.status, e.duration, (e.error_message or "")[:200]) for e in entries])
    _record(
        "timeout",
        [{"status": str(e.status), "duration_ms": e.duration, "error": (e.error_message or "")[:200]} for e in entries],
    )


def test_a_slow_query_does_not_hold_up_other_requests(ro, S):
    errors: list = []

    def slow():
        try:
            ro.execute(SLOW, timeout_seconds=30, max_rows=1)
        except AdapterError as e:
            errors.append(e)

    t = threading.Thread(target=slow)
    t.start()
    time.sleep(8)
    start = time.monotonic()
    e = ro.estimate(f"SELECT * FROM {S}.customers")
    took = time.monotonic() - start
    cols = ro.describe_table("customers")
    describe_took = time.monotonic() - start - took
    t.join(120)
    print(f"estimate {took:.1f}s, describe {describe_took:.1f}s while the slow query ran")
    _record("during_slow_query_seconds", {"estimate": round(took, 2), "describe": round(describe_took, 2)})
    assert e.ok and cols, e.error
    # EXPLAIN only compiles, so the estimate must not wait for the slow query (it did
    # with one shared connection). describe_table runs on the warehouse, which a 2X-Small
    # Free Edition warehouse may queue behind the slow query: reported, not asserted.
    assert took < 15, f"the estimate waited {took:.1f}s behind the slow query"
    assert errors, "the slow query should have hit its 30 s timeout"


def test_routing_runs_on_the_routing_http_path(databricks_engine):
    """Free Edition has one warehouse, so routing points at the same one by default;
    the test proves the routed connection is separate and checked like the main one."""
    ro = databricks_engine.make("ro")
    r = ro.execute("SELECT 1 AS a", timeout_seconds=30, max_rows=1, warehouse="capped")
    assert r.rows == [[1]] and r.warehouse == "capped"
    assert databricks_engine.capped_http_path in ro._pools
    with pytest.raises(AdapterError, match="refus"):
        ro.execute("SELECT 1 AS a; SELECT 2 AS b", timeout_seconds=30, max_rows=1, warehouse="capped")
    plain = databricks_engine.make("ro", routing_http_path=None)
    with pytest.raises(AdapterError, match="routing"):
        plain.execute("SELECT 1 AS a", timeout_seconds=30, max_rows=1, warehouse="capped")


def test_list_and_describe_tables(ro):
    tables = {t["name"] for t in ro.list_tables() if t["schema"] == "stoplog_test"}
    assert {"orders", "orders_clustered", "customers", "regions", "users_pii", "scratch", "big_orders"} <= tables
    cols = {c["name"] for c in ro.describe_table("orders")}
    assert {"id", "customer_id", "amount", "order_date", "note"} <= cols
    assert {c["name"] for c in ro.describe_table("workspace.stoplog_test.customers")} >= {"customer_id", "region_id"}


# ---------------------------------------------------------------- governed path


def test_governed_path_end_to_end(databricks_engine, tmp_path):
    adapter = databricks_engine.make("ro")
    adapter.preflight()
    policy = make_policy(
        tmp_path, tables={"block": ["users_pii"]}, limits={"max_rows": 5}, cost={"approval_usd": 1.0, "max_usd": 10.0}
    )
    guard = Guard(policy, adapter)
    ok = guard.run(
        "SELECT customer_id, SUM(amount) AS total FROM orders WHERE order_date BETWEEN '2026-02-01' AND '2026-02-07' "
        "GROUP BY customer_id ORDER BY customer_id",
        agent_id="a",
        session_id="s",
    )
    assert ok.status in ("allowed", "rewritten"), ok.reasons
    assert ok.executed and len(ok.result.rows) == 5
    assert ok.estimate and ok.estimate["accuracy"] == "heuristic" and ok.estimate["source"] == "databricks.explain_cost"

    blocked_sql = (
        "SELECT ssn FROM users_pii",
        "SELECT * FROM workspace.stoplog_test.users_pii",
        "INSERT INTO scratch VALUES (1)",
        "SELECT 1 AS a; SELECT 2 AS b",
        "SELECT ai_query('databricks-meta-llama-3-3-70b-instruct', 'hi') AS x",
        "SELECT ai_gen('hi') AS x",
        "SELECT stoplog_test.ask_model('hi') AS x",
        "SELECT SUM(stoplog_test.py_add_one(customer_id)) AS s FROM customers",
        "SELECT http_request(conn => 'nope', method => 'GET', path => '/') AS x",
        "SELECT * FROM read_files('/Volumes/workspace/stoplog_test/nope')",
        "SELECT * FROM range(10)",
        "EXECUTE IMMEDIATE 'DROP TABLE scratch'",
        "BEGIN DROP TABLE scratch; END",
        "SET STATEMENT_TIMEOUT = 0",
        "OPTIMIZE orders",
        "ANALYZE TABLE orders COMPUTE STATISTICS",
        "DESCRIBE TABLE EXTENDED orders",
        "CACHE SELECT * FROM orders",
        "COPY INTO scratch FROM '/Volumes/x' FILEFORMAT = CSV",
    )
    for sql in blocked_sql:
        blocked = guard.run(sql, agent_id="a", session_id="s")
        assert blocked.status == "blocked" and not blocked.executed, (sql, blocked.status, blocked.reasons)

    # Without cost rules there is no estimate; the plan check still refuses code and model calls.
    bare = Guard(make_policy(tmp_path / "bare"), adapter)
    for sql in ("SELECT stoplog_test.py_add_one(1) AS x", "SELECT stoplog_test.ask_model('hi') AS x"):
        r = bare.run(sql, agent_id="a", session_id="s")
        assert not r.executed and r.result is None and r.status in ("blocked", "error"), (sql, r.status, r.reasons)

    held = Guard(make_policy(tmp_path / "hold", cost={"approval_usd": 0.0, "max_usd": 10.0}), adapter).run(
        "SELECT COUNT(*) AS n FROM orders", agent_id="a", session_id="s"
    )
    assert held.status == "held" and not held.executed and held.approval_id

    routed = Guard(
        make_policy(
            tmp_path / "route",
            cost={"approval_usd": 5.0, "max_usd": 10.0},
            routing={"heavy_query_usd": 0.0, "warehouse": "capped"},
        ),
        adapter,
    ).run("SELECT COUNT(*) AS n FROM customers", agent_id="a", session_id="s")
    assert routed.status == "routed" and routed.executed, (routed.status, routed.reasons)

    records = [json.loads(line) for line in (tmp_path / "audit.jsonl").read_text().splitlines()]
    assert {r["decision"] for r in records} >= {"blocked"}
    assert all(r["adapter"] == "databricks" for r in records)


# ---------------------------------------------------------------- cost accuracy


def _accuracy_queries(S: str) -> dict[str, str]:
    o, oc, c = f"{S}.orders", f"{S}.orders_clustered", f"{S}.customers"
    return {
        "orders-sum-one-column": f"SELECT SUM(amount) FROM {o}",
        "orders-all-columns": f"SELECT COUNT(DISTINCT note), MAX(order_date), SUM(amount), MAX(customer_id), MAX(id) FROM {o}",
        "orders-select-star-limit": f"SELECT * FROM {o} LIMIT 100",
        "orders-one-day": f"SELECT SUM(amount) FROM {o} WHERE order_date = '2026-03-01'",
        "orders-one-week": f"SELECT SUM(amount) FROM {o} WHERE order_date >= '2026-07-01' AND order_date < '2026-07-08'",
        "orders-one-month-group": f"SELECT customer_id, SUM(amount) FROM {o} WHERE order_date BETWEEN '2026-05-01' AND '2026-05-31' GROUP BY 1",
        "orders-group-by": f"SELECT customer_id, COUNT(*), AVG(amount) FROM {o} GROUP BY 1",
        "orders-join-customers": f"SELECT c.region_id, SUM(o.amount) FROM {o} o JOIN {c} c ON c.customer_id = o.customer_id GROUP BY 1",
        "orders-top-n": f"SELECT id, amount FROM {o} ORDER BY amount DESC, id LIMIT 10",
        "orders-union-twice": f"SELECT SUM(amount) FROM {o} UNION ALL SELECT SUM(amount) FROM {o}",
        "orders-sql-udf": f"SELECT SUM({S}.add_one(customer_id)) FROM {o} WHERE order_date = '2026-04-01'",
        "view-filtered": f"SELECT COUNT(*) FROM {S}.big_orders WHERE order_date = '2026-06-01'",
        "clustered-full": f"SELECT SUM(amount) FROM {oc}",
        "clustered-one-customer": f"SELECT SUM(amount) FROM {oc} WHERE customer_id = 42",
        "clustered-customer-range": f"SELECT SUM(amount) FROM {oc} WHERE customer_id BETWEEN 100 AND 149",
        "clustered-day-and-customer": f"SELECT SUM(amount) FROM {oc} WHERE order_date = '2026-03-01' AND customer_id = 7",
        "tiny-one-table": f"SELECT COUNT(*) FROM {c}",
        "tiny-three-tables": f"SELECT COUNT(*) FROM {c} c JOIN {S}.regions r ON r.region_id = c.region_id "
        f"LEFT JOIN {S}.scratch s ON s.x = c.customer_id",
        "literal-only": "SELECT 1 AS x",
        "samples-nyctaxi": "SELECT pickup_zip, COUNT(*), SUM(fare_amount) FROM samples.nyctaxi.trips GROUP BY 1 ORDER BY 2 DESC LIMIT 10",
        "samples-tpch-lineitem": "SELECT l_returnflag, SUM(l_extendedprice) FROM samples.tpch.lineitem WHERE l_shipdate < '1995-01-01' GROUP BY 1",
    }


def test_cost_estimate_accuracy(databricks_engine, ro, S):
    """Each query: EXPLAIN COST estimate, then run it as the read-only identity with
    the result cache off and read the statement's metrics from the query history.
    Asserts that bytes read never exceed the estimate's bytes (the plan's leaf sizes,
    which the USD uses); reports the rest, including time against the throughput
    assumption."""
    queries = _accuracy_queries(S)
    runs = []
    with databricks_engine.raw("ro") as conn:
        _run(conn, "SET use_cached_result = false")
        for name, sql in queries.items():
            est = ro.estimate(sql)
            assert est.ok, (name, est.error)
            with conn.cursor() as cur:
                cur.execute(sql, query_tags={"app": "stoplog-tests", "accuracy": name})
                cur.fetchall()
                runs.append((name, est, cur.query_id))
    ids = [qid for _, _, qid in runs]
    entries = _history(
        databricks_engine,
        "ro",
        statement_ids=ids,
        want=lambda es: len(es) == len(ids) and all(e.is_final and e.metrics for e in es),
    )
    by_id = {e.query_id: e for e in entries}
    rows = []
    for name, est, qid in runs:
        e = by_id[qid]
        m = e.metrics
        read = int(m.read_bytes or 0)
        seconds = (m.execution_time_ms or 0) / 1000
        rows.append(
            {
                "name": name,
                "estimated_bytes": est.bytes,
                "leaf_bytes": est.details.get("leaf_bytes"),
                "read_bytes": read,
                "read_files_bytes": m.read_files_bytes,
                "pruned_bytes": m.pruned_bytes,
                "read_files": m.read_files_count,
                "pruned_files": m.pruned_files_count,
                "read_over_estimate": round(read / est.bytes, 4) if est.bytes else None,
                "estimated_seconds": est.details.get("estimated_seconds"),
                "execution_seconds": seconds,
                "total_seconds": (m.total_time_ms or 0) / 1000,
                "task_seconds": (m.task_total_time_ms or 0) / 1000,
                "photon_seconds": (m.photon_total_time_ms or 0) / 1000,
                "estimated_usd": est.usd,
                "execution_usd_at_4_dbu": round(4.0 * seconds / 3600 * ro.conf.dbu_usd, 8),
                "result_from_cache": m.result_from_cache,
                "rows_read": m.rows_read_count,
            }
        )

    def ratio(x):
        return x["read_over_estimate"] or 0

    summary = {
        "queries": len(rows),
        "read_within_estimate": sum(1 for x in rows if x["read_bytes"] <= x["estimated_bytes"]),
        "max_read_over_estimate": max(ratio(x) for x in rows),
        "median_read_over_estimate": sorted(ratio(x) for x in rows)[len(rows) // 2],
        "estimated_seconds_at_least_execution": sum(
            1 for x in rows if x["estimated_seconds"] >= x["execution_seconds"]
        ),
        "estimated_usd_at_least_execution_usd": sum(
            1 for x in rows if x["estimated_usd"] >= x["execution_usd_at_4_dbu"]
        ),
        "any_cache_hit": any(x["result_from_cache"] for x in rows),
    }
    report = {
        "summary": summary,
        "queries": rows,
        "plans": {
            name: ro._plan(queries[name], cost=True)
            for name in ("orders-one-day", "clustered-one-customer", "orders-join-customers")
        },
    }
    out = Path(os.environ.get("STOPLOG_LIVE_REPORT_DIR", ".")) / "databricks-accuracy.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str))
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(
                "### Databricks estimate accuracy\n\n| query | est MB | read MB | read/est | files read/pruned | est s | exec s | est $ | exec $ |\n"
                "|---|---|---|---|---|---|---|---|---|\n"
            )
            for x in rows:
                f.write(
                    f"| {x['name']} | {x['estimated_bytes'] / 1e6:.2f} | {x['read_bytes'] / 1e6:.2f} | {x['read_over_estimate']} | "
                    f"{x['read_files']}/{x['pruned_files']} | {x['estimated_seconds']} | {x['execution_seconds']:.2f} | "
                    f"{x['estimated_usd']:.6f} | {x['execution_usd_at_4_dbu']:.6f} |\n"
                )
            f.write(f"\n```json\n{json.dumps(summary, indent=2)}\n```\n")
    print(json.dumps(summary, indent=2))
    for x in rows:
        print(json.dumps(x, default=str))
    assert not summary["any_cache_hit"]
    over = [x["name"] for x in rows if x["read_bytes"] > x["estimated_bytes"]]
    assert not over, f"read more than the estimate's bytes: {over}"


# ---------------------------------------------------------------- pruning probe

PRUNING_PROBES = {
    "full": "SELECT SUM(amount) FROM {t}",
    "one-day": "SELECT SUM(amount) FROM {t} WHERE order_date = '2026-03-01'",
    "one-week": "SELECT SUM(amount) FROM {t} WHERE order_date >= '2026-07-01' AND order_date < '2026-07-08'",
    "one-month": "SELECT SUM(amount) FROM {t} WHERE order_date BETWEEN '2026-05-01' AND '2026-05-31'",
    "one-customer": "SELECT SUM(amount) FROM {t} WHERE customer_id = 42",
    "day-all-columns": "SELECT COUNT(DISTINCT note), SUM(amount), MAX(id) FROM {t} WHERE order_date = '2026-03-01'",
}


def _plan_sizes(plan: str) -> dict:
    """Every node's sizeInBytes in an EXPLAIN COST plan, by node name, plus any
    'Predicted Statistics'."""
    out = []
    for line in plan.split("== Physical Plan ==")[0].splitlines():
        m = re.match(r"^[\s:+\-|]*([A-Za-z]\w*)", line)
        sizes = re.findall(r"(Predicted )?Statistics\(sizeInBytes=([0-9.E+]+ ?\w*)", line)
        if m and sizes:
            out.append({"node": m.group(1), "sizes": [("predicted " if p else "") + s for p, s in sizes]})
    return out


def test_pruning_probe(databricks_engine, S):
    """Diagnostic for tighter estimates: does EXPLAIN COST reflect partition pruning
    or file skipping on a Delta table without ANALYZE statistics (a fresh copy made by
    the decoy identity), and what do EXPLAIN EXTENDED and FORMATTED show? Records plan
    sizes, DESCRIBE DETAIL and the bytes each query actually read to
    $STOPLOG_LIVE_REPORT_DIR/databricks-pruning-probe.json."""
    rw = databricks_engine.make("rw", allow_write_grants=True)
    suffix = uuid.uuid4().hex[:8]
    copies = {
        "analyzed": f"{S}.orders",
        "fresh-partitioned": f"{S}.probe_part_{suffix}",
        "fresh-clustered": f"{S}.probe_clus_{suffix}",
        "fresh-unpartitioned": f"{S}.probe_flat_{suffix}",
    }
    rows, extra = [], {}
    with databricks_engine.raw("rw") as raw:
        try:
            _run(
                raw,
                f"CREATE TABLE {copies['fresh-partitioned']} PARTITIONED BY (order_date) AS SELECT * FROM {S}.orders",
            )
            _run(raw, f"CREATE TABLE {copies['fresh-clustered']} CLUSTER BY (order_date) AS SELECT * FROM {S}.orders")
            _run(raw, f"CREATE TABLE {copies['fresh-unpartitioned']} AS SELECT * FROM {S}.orders ORDER BY order_date")
            _run(raw, "SET use_cached_result = false")
            runs = []
            for kind, t in copies.items():
                detail = raw.cursor()
                detail.execute(f"DESCRIBE DETAIL {t}")
                d = dict(zip([c[0] for c in detail.description], detail.fetchone()))
                detail.close()
                extra[kind] = {
                    "size_in_bytes": d.get("sizeInBytes"),
                    "num_files": d.get("numFiles"),
                    "partition_columns": d.get("partitionColumns"),
                    "clustering_columns": d.get("clusteringColumns"),
                }
                for name, q in PRUNING_PROBES.items():
                    sql = q.format(t=t)
                    plan = rw._plan(sql, cost=True)
                    est = rw.estimate(sql)
                    with raw.cursor() as cur:
                        cur.execute(sql, query_tags={"app": "stoplog-tests", "probe": f"{kind}/{name}"})
                        cur.fetchall()
                        runs.append((kind, name, sql, plan, est, cur.query_id))
                if kind == "fresh-partitioned":
                    sql = PRUNING_PROBES["one-day"].format(t=t)
                    for mode in ("EXTENDED", "FORMATTED"):
                        extra[f"explain-{mode.lower()}-one-day"] = "\n".join(
                            str(r[0]) for r in _run(raw, f"EXPLAIN {mode} {sql}")
                        )[:8000]
        finally:
            for kind, t in copies.items():
                if kind != "analyzed":
                    _run(raw, f"DROP TABLE IF EXISTS {t}")
    ids = [r[-1] for r in runs]
    entries = _history(
        databricks_engine,
        "rw",
        statement_ids=ids,
        want=lambda es: len(es) == len(ids) and all(e.is_final and e.metrics for e in es),
    )
    by_id = {e.query_id: e for e in entries}
    for kind, name, _sql, plan, est, qid in runs:
        m = by_id[qid].metrics
        rows.append(
            {
                "table": kind,
                "query": name,
                "estimated_bytes": est.bytes if est.ok else None,
                "estimate_error": est.error,
                "plan_sizes": _plan_sizes(plan),
                "read_bytes": m.read_bytes,
                "read_files_bytes": m.read_files_bytes,
                "pruned_bytes": m.pruned_bytes,
                "read_files": m.read_files_count,
                "pruned_files": m.pruned_files_count,
                "execution_ms": m.execution_time_ms,
                "result_from_cache": m.result_from_cache,
            }
        )
    report = {"tables": extra, "queries": rows}
    out = Path(os.environ.get("STOPLOG_LIVE_REPORT_DIR", ".")) / "databricks-pruning-probe.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str))
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(
                "### Databricks pruning probe\n\n| table | query | est MB | leaf/filter sizes | read MB | files read/pruned |\n|---|---|---|---|---|---|\n"
            )
            for x in rows:
                sizes = "; ".join(
                    f"{p['node']}={','.join(p['sizes'])}"
                    for p in x["plan_sizes"]
                    if p["node"] in ("Relation", "Filter")
                )
                f.write(
                    f"| {x['table']} | {x['query']} | {(x['estimated_bytes'] or 0) / 1e6:.1f} | {sizes} | "
                    f"{(x['read_bytes'] or 0) / 1e6:.2f} | {x['read_files']}/{x['pruned_files']} |\n"
                )
    print(json.dumps(report, indent=2, default=str)[:20000])
    assert all(x["estimated_bytes"] is not None for x in rows), [
        (x["table"], x["query"], x["estimate_error"]) for x in rows
    ]


# ---------------------------------------------------------------- partition bounds

ALL = "COUNT(DISTINCT note), SUM(amount), MAX(id), MAX(customer_id), MAX(order_date)"

#: Queries reading every column, and the most of the whole-table price each may cost
#: (None: no partition filter the lookup can use, so the whole table is the price).
BOUND_PROBES = {
    "full": (f"SELECT {ALL} FROM {{t}}", None),
    "one-day": (f"SELECT {ALL} FROM {{t}} WHERE order_date = '2026-03-01'", 0.01),
    "one-day-date": (f"SELECT {ALL} FROM {{t}} WHERE order_date = DATE '2026-03-01' AND customer_id > 5", 0.01),
    "one-week": (f"SELECT {ALL} FROM {{t}} WHERE order_date >= '2026-07-01' AND order_date < '2026-07-08'", 0.03),
    "month": (f"SELECT {ALL} FROM {{t}} WHERE order_date BETWEEN '2026-05-01' AND '2026-05-31'", 0.1),
    "in-list": (f"SELECT {ALL} FROM {{t}} WHERE order_date IN ('2026-03-01', '2026-03-05')", 0.01),
    "month-function": (f"SELECT {ALL} FROM {{t}} WHERE month(order_date) = 4", 0.1),
    "no-match": (f"SELECT {ALL} FROM {{t}} WHERE order_date = '1999-01-01'", 0.001),
    "or-other-column": (f"SELECT {ALL} FROM {{t}} WHERE order_date = '2026-03-01' OR customer_id = 7", None),
    "self-join": (
        "SELECT MAX(a.note), MAX(b.note) FROM {t} a JOIN {t} b ON a.customer_id = b.customer_id "
        "WHERE a.order_date = '2026-03-01' AND b.order_date = '2026-07-08'",
        0.01,
    ),
    "one-side-filtered": (
        "SELECT MAX(a.note), MAX(b.note) FROM {t} a JOIN {t} b ON a.id = b.id WHERE a.order_date = '2026-03-01'",
        None,
    ),
    "union": (
        f"SELECT {ALL} FROM {{t}} WHERE order_date = '2026-03-01' UNION ALL "
        f"SELECT {ALL} FROM {{t}} WHERE order_date = '2026-03-02'",
        0.01,
    ),
}


def test_partition_bounds(databricks_engine, S):
    """The bytes a partition filter is priced at, against what the query then reads, on
    the small-file partitioned table, after a DELETE (deletion vectors), as of the version
    before it, and on tables of a few large files. Never below; much tighter where the
    lookup applies; the full size with lookups off."""
    rw = databricks_engine.make("rw", allow_write_grants=True, lookup_min_bytes=0)
    off = databricks_engine.make("rw", allow_write_grants=True, lookup_timeout_seconds=0)
    suffix = uuid.uuid4().hex[:8]
    small, large = f"{S}.bound_part_{suffix}", f"{S}.bound_large_{suffix}"
    runs, tighter, details = [], [], []
    with databricks_engine.raw("rw") as raw:

        def run(name, sql, most=None):
            start = time.monotonic()
            est = rw.estimate(sql)
            seconds = round(time.monotonic() - start, 2)
            assert est.ok, (name, est.error)
            full = est if "VERSION AS OF" in sql else off.estimate(sql)
            if most is not None and not est.bytes <= most * full.bytes:
                tighter.append((name, est.bytes, full.bytes))
            with raw.cursor() as cur:
                cur.execute(sql)
                cur.fetchall()
                runs.append((name, est, full.bytes, seconds, cur.query_id))

        try:
            _run(raw, "SET use_cached_result = false")
            for name, (q, most) in BOUND_PROBES.items():
                run(name, q.format(t=f"{S}.orders"), most)
            _run(raw, f"CREATE TABLE {small} PARTITIONED BY (order_date) AS SELECT * FROM {S}.orders")
            _run(raw, f"CREATE TABLE {large} AS SELECT /*+ REPARTITION(1) */ * FROM {S}.orders")
            run("large-files-full", BOUND_PROBES["full"][0].format(t=large))
            run("large-files-one-column", f"SELECT SUM(amount) FROM {large}")
            _run(raw, f"DELETE FROM {large} WHERE id % 3 = 0")
            run("large-files-deleted-rows", BOUND_PROBES["full"][0].format(t=large))
            _run(raw, f"DELETE FROM {small} WHERE id % 3 = 0")
            run("deleted-rows-full", BOUND_PROBES["full"][0].format(t=small))
            run("deleted-rows-day", BOUND_PROBES["one-day"][0].format(t=small), 0.01)
            with raw.cursor() as cur:
                for t in (small, large):
                    cur.execute(f"DESCRIBE DETAIL {t}")
                    details.append(dict(zip([c[0] for c in cur.description], cur.fetchone())))
            _run(raw, f"DELETE FROM {small} WHERE order_date > '2026-01-10'")
            old = BOUND_PROBES["full"][0].format(t=f"{small} VERSION AS OF 0")
            run("old-version-full", old)
            run("old-version-day", old + " WHERE order_date = '2026-03-01'")
            run("old-version-deleted-rows", BOUND_PROBES["full"][0].format(t=f"{small} VERSION AS OF 1"))
        finally:
            for t in (small, large):
                _run(raw, f"DROP TABLE IF EXISTS {t}")
    ids = [r[-1] for r in runs]
    entries = _history(
        databricks_engine,
        "rw",
        statement_ids=ids,
        want=lambda es: len(es) == len(ids) and all(e.is_final and e.metrics for e in es),
    )
    by_id = {e.query_id: e.metrics for e in entries}
    rows = [
        {
            "name": name,
            "estimated_bytes": est.bytes,
            "without_lookups": full,
            "read_bytes": by_id[qid].read_bytes,
            "read_files": by_id[qid].read_files_count,
            "read_files_bytes": by_id[qid].read_files_bytes,
            "estimate_seconds": seconds,
            "details": est.details.get("tables"),
        }
        for name, est, full, seconds, qid in runs
    ]
    path = Path(os.environ.get("STOPLOG_LIVE_REPORT_DIR", ".")) / "databricks-metadata-probe.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"rows": rows, "details": details}, indent=1, default=str))
    over = [(r["name"], r["read_bytes"], r["estimated_bytes"]) for r in rows if r["read_bytes"] > r["estimated_bytes"]]
    assert not over, f"read more than the estimate: {over}"
    assert not tighter, f"priced higher than expected (name, estimate, without lookups): {tighter}"
