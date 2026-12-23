"""Offline tests for the SQL Server, Oracle, StarRocks and Dremio adapters: config,
plan parsing and the fail-closed paths. The same adapters run against real servers in
tests/live/ (STOPLOG_LIVE=1); these tests need no server.
"""

from __future__ import annotations

import json
import math

import pytest

from stoplog.adapters.base import AdapterError, PreflightError
from stoplog.adapters.dremio import SCAN_MARGIN, SCAN_SLACK_BYTES, DremioAdapter, _row_width, parse_plan, scans_of
from stoplog.adapters.mysql import grant_problems
from stoplog.adapters.oracle import OracleAdapter
from stoplog.adapters.sqlserver import parse_showplan
from stoplog.adapters.starrocks import SAFE_PRIVILEGES as SR_SAFE
from stoplog.adapters.starrocks import parse_explain_costs
from stoplog.config import (
    ConfigError,
    DremioConnection,
    OracleConnection,
    SQLServerConnection,
    StarRocksConnection,
    load_connection,
)

# ---------------------------------------------------------------- config


@pytest.mark.parametrize(
    "raw, model",
    [
        ({"type": "sqlserver", "database": "dw", "user": "agent_ro", "password": "env:DB_PW"}, SQLServerConnection),
        ({"type": "oracle", "service_name": "FREEPDB1", "user": "agent_ro", "password": "env:DB_PW"}, OracleConnection),
        ({"type": "starrocks", "user": "agent_ro", "database": "shop", "password": "env:DB_PW"}, StarRocksConnection),
        ({"type": "dremio", "user": "agent", "password": "env:DB_PW"}, DremioConnection),
    ],
)
def test_connection_configs_load_with_strict_defaults(tmp_path, monkeypatch, raw, model):
    monkeypatch.setenv("DB_PW", "s3cret")
    f = tmp_path / "p.yaml"
    f.write_text(json.dumps({"connection": raw}))
    conn = load_connection(f)
    assert isinstance(conn, model)
    assert conn.read_only is True and conn.allow_write_grants is False
    assert conn.password == "s3cret"
    if model is SQLServerConnection:
        assert conn.encrypt is True and conn.trust_server_certificate is False and conn.hard_cost_cap is True
    if model is DremioConnection:
        assert conn.allow_admin is False


@pytest.mark.parametrize(
    "kind, base",
    [
        ("sqlserver", {"database": "d"}),
        ("oracle", {"service_name": "s", "user": "u"}),
        ("starrocks", {"user": "u", "database": "d"}),
        ("dremio", {"user": "u"}),
    ],
)
def test_unknown_connection_keys_are_errors(kind, base):
    with pytest.raises(ConfigError):
        load_connection(None, {"type": kind, **base, "readonly": False})


# ---------------------------------------------------------------- SQL Server showplan

NS = 'xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan"'


def _showplan(stmts: str) -> str:
    return f'<ShowPlanXML {NS} Version="1.6"><BatchSequence><Batch><Statements>{stmts}</Statements></Batch></BatchSequence></ShowPlanXML>'


def test_showplan_turns_io_cost_back_into_pages():
    # 0.533495 is SQL Server's I/O cost for a 717-page clustered index scan.
    doc = _showplan(
        '<StmtSimple StatementType="SELECT" StatementSubTreeCost="0.75"><QueryPlan>'
        '<RelOp PhysicalOp="Clustered Index Scan" EstimateIO="0.533495" EstimateRows="200000" EstimateRebinds="0" EstimateRewinds="0">'
        '<IndexScan><Object Schema="[s]" Table="[orders]"/></IndexScan></RelOp></QueryPlan></StmtSimple>'
    )
    [st] = parse_showplan([doc])
    assert st["type"] == "SELECT" and st["cost"] == 0.75 and st["sequence"] is False
    assert st["bytes"] == (math.ceil(717 * 1.01) + 4) * 8192  # leaf pages + 1% + upper index levels
    assert st["scans"][0]["object"] == "s.orders"


def test_showplan_counts_rewinds_stacked_statements_and_sequences():
    doc = _showplan(
        '<StmtSimple StatementType="SELECT WITHOUT QUERY" StatementSubTreeCost="0"/>'
        '<StmtSimple StatementType="INSERT" StatementSubTreeCost="0.01"><QueryPlan>'
        '<RelOp PhysicalOp="Table Scan" EstimateIO="0.003125" EstimateRebinds="1" EstimateRewinds="2"/>'
        '<Intrinsic FunctionName="GetSequenceNext"/></QueryPlan></StmtSimple>'
    )
    a, b = parse_showplan([doc])
    assert a["type"] == "SELECT WITHOUT QUERY" and a["bytes"] == 0
    assert b["type"] == "INSERT" and b["bytes"] == (math.ceil(1.01) + 4) * 4 * 8192 and b["sequence"] is True


# ---------------------------------------------------------------- Oracle


def test_oracle_plan_statement_type():
    assert OracleAdapter._plan_statement([{"id": 0, "operation": "SELECT STATEMENT"}]) == "SELECT"
    assert OracleAdapter._plan_statement([{"id": 0, "operation": "CREATE TABLE STATEMENT"}]) == "CREATE TABLE"
    assert OracleAdapter._plan_statement([]) == "UNKNOWN"


# ---------------------------------------------------------------- StarRocks

SR_PLAN = """PLAN COST
  CPU: 3200000.0

PLAN FRAGMENT 0(F05)
  Output Exprs:9: id
  RESULT SINK

  5:EXCHANGE
     cardinality: 400000

PLAN FRAGMENT 2(F02)
  3:OlapScanNode
     table: orders, rollup: orders
     actualRows=0, avgRowSize=4.0
     cardinality: 200000

PLAN FRAGMENT 3(F00)
  1:OlapScanNode
     table: orders, rollup: orders
     actualRows=0, avgRowSize=4.0
     cardinality: 200000
"""


def test_starrocks_explain_costs_counts_every_scan():
    plan = parse_explain_costs(SR_PLAN)
    assert plan["sinks"] == ["RESULT SINK"]
    assert [(s["table"], s["rows"], s["width"]) for s in plan["scans"]] == [("orders", 200000.0, 4.0)] * 2


def test_starrocks_explain_costs_sees_write_sinks_and_missing_estimates():
    plan = parse_explain_costs("PLAN FRAGMENT 0\n  OLAP TABLE SINK\n  0:OlapScanNode\n     table: t, rollup: t\n")
    assert plan["sinks"] == ["OLAP TABLE SINK"]
    assert plan["scans"][0]["rows"] is None  # the adapter fails closed on this


def test_starrocks_grants_use_the_mysql_format():
    problems, roles = grant_problems(
        [
            "GRANT SELECT ON ALL TABLES IN DATABASE shop TO USER 'agent'@'%'",
            "GRANT USAGE ON CATALOG hive TO USER 'agent'@'%'",
            "GRANT 'analyst', 'db_admin' TO 'agent'@'%'",
        ],
        SR_SAFE,
    )
    assert problems == [] and roles == ["'analyst'", "'db_admin'"]
    problems, _ = grant_problems(["GRANT DELETE, INSERT, SELECT ON ALL TABLES IN DATABASE shop TO ROLE 'w'"], SR_SAFE)
    assert problems == ["DELETE on ALL TABLES IN DATABASE shop", "INSERT on ALL TABLES IN DATABASE shop"]


# ---------------------------------------------------------------- Dremio

DREMIO_PLAN = (
    "00-00    Screen : rowType = RecordType(VARCHAR(65536) Fragment): rowcount = 100000.0, cumulative cost = {1 rows}, id = 1\n"
    "00-01      WriterCommitter(final=[/opt/dremio/data/pdfs/results/x]) : rowType = RecordType(VARCHAR(65536) Fragment): rowcount = 100000.0, cumulative cost = {1 rows}, id = 2\n"
    "00-02        Writer : rowType = RecordType(VARCHAR(65536) Fragment): rowcount = 100000.0, cumulative cost = {1 rows}, id = 3\n"
    "00-03          TableFunction(filters=[[Filter on `amount`: greater_than(`amount`, 5i) ]], columns=[`id`, `amount`], "
    'Table Function Type=[DATA_FILE_SCAN], table=["$scratch".orders]) : rowType = RecordType(INTEGER id, DECIMAL(10, 2) amount): '
    "rowcount = 100000.0, cumulative cost = {1 rows}, id = 4\n"
    '00-04            IcebergManifestList(table=["$scratch".orders]) : rowType = RecordType(VARBINARY(65536) splits): rowcount = 1.0, cumulative cost = {1 rows}, id = 5\n'
)


def test_dremio_plan_parsing_finds_scans_and_widths():
    nodes = parse_plan(DREMIO_PLAN)
    assert [n["op"] for n in nodes] == ["Screen", "WriterCommitter", "Writer", "TableFunction", "IcebergManifestList"]
    [scan] = scans_of(nodes)
    assert scan["rows"] == 100000.0 and scan["width"] == 4 + 16 + 1 and "filters=" in scan["args"]  # + validity bits
    assert _row_width("INTEGER a, DECIMAL(10, 2) b, VARCHAR(65536) c, MAP x") == 4 + 16 + 4 + 16 + 1  # text: its offset
    assert _row_width("DATE d") == 8 + 1  # Arrow DateMilli


def test_dremio_unknown_leaf_fails_closed():
    plan = (
        "00-00    Screen : rowType = RecordType(INTEGER a): rowcount = 1.0, cumulative cost = {1 rows}, id = 1\n"
        "00-01      MysteryReader(x=[1]) : rowType = RecordType(INTEGER a): rowcount = 1.0, cumulative cost = {1 rows}, id = 2\n"
    )
    with pytest.raises(ValueError, match="fail-closed"):
        scans_of(parse_plan(plan))


class FakeDremio:
    """Stands in for Dremio's REST API."""

    def __init__(self, *, admin: bool, plan: str = DREMIO_PLAN):
        self.admin = admin
        self.plan = plan
        self.calls: list[tuple[str, str, object]] = []

    def __call__(self, method, path, body=None, *, auth=None, timeout=30):
        self.calls.append((method, path, body))
        if path == "/apiv2/login":
            return {"token": "t", "admin": self.admin}
        if path == "/api/v3/sql":
            return {"id": f"job{len(self.calls)}"}
        if path.startswith("/api/v3/job/") and path.endswith("/results?offset=0&limit=10"):
            return {"rowCount": 1, "schema": [{"name": "text"}], "rows": [{"text": self.plan}]}
        if path.startswith("/api/v3/job/") and "/results" not in path:
            return {"jobState": "COMPLETED"}
        raise AssertionError(path)


def _dremio(fake, **kw):
    conf = DremioConnection.model_validate({"type": "dremio", "user": "agent", "password": "p", **kw})
    return DremioAdapter(conf, transport=fake)


def test_dremio_preflight_refuses_admins_unless_allowed():
    with pytest.raises(PreflightError, match="allow_admin"):
        _dremio(FakeDremio(admin=True)).preflight()
    assert any("allow_admin is on" in w for w in _dremio(FakeDremio(admin=True), allow_admin=True).preflight())
    with pytest.raises(PreflightError, match="allow_write_grants"):
        _dremio(FakeDremio(admin=False)).preflight()


def test_dremio_execute_refuses_a_plan_that_writes():
    plan = DREMIO_PLAN.replace(
        "WriterCommitter(final=[/x])", "WriterCommitter(final=[/x], iceberg_operation=[INSERT])"
    ).replace("final=[/opt/dremio/data/pdfs/results/x]", "final=[/x], iceberg_operation=[INSERT]")
    fake = FakeDremio(admin=True, plan=plan)
    with pytest.raises(AdapterError, match="table write"):
        _dremio(fake, allow_admin=True).execute("INSERT INTO t VALUES (1)", timeout_seconds=5, max_rows=1)
    assert not any(c[2] == {"sql": "INSERT INTO t VALUES (1)"} for c in fake.calls)  # never submitted


def test_dremio_estimate_resizes_filtered_scans():
    unfiltered = DREMIO_PLAN.replace("filters=[[Filter on `amount`: greater_than(`amount`, 5i) ]], ", "").replace(
        "rowcount = 100000.0, cumulative cost = {1 rows}, id = 4",
        "rowcount = 200000.0, cumulative cost = {1 rows}, id = 4",
    )

    class Replan(FakeDremio):
        def __call__(self, method, path, body=None, **kw):
            if path == "/api/v3/sql":
                self.plan = (
                    unfiltered if body["sql"].startswith('EXPLAIN PLAN FOR SELECT "id", "amount" FROM') else DREMIO_PLAN
                )
            return super().__call__(method, path, body, **kw)

    e = _dremio(Replan(admin=True), allow_admin=True).estimate("SELECT id FROM orders WHERE amount > 5")
    assert e.ok, e.error
    assert e.bytes == math.ceil(200000 * 21 * SCAN_MARGIN) + SCAN_SLACK_BYTES and e.statement_type == "SELECT"


_SR_NOSTATS = """PLAN FRAGMENT 0(F00)
  RESULT SINK
  0:OlapScanNode
     table: orders, rollup: orders
     actualRows=0, avgRowSize=2.0
     cardinality: 1
     column statistics: 
     * customer_id-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN
     * amount-->[-Infinity, Infinity, 0.0, 1.0, 1.0] UNKNOWN
"""


def test_starrocks_scan_without_statistics_fails_closed():
    # Seen in CI: a freshly loaded 200,000-row table whose ANALYZE had failed was planned as
    # one row, which priced a full scan at ~$0 and let a cost hold pass.
    from types import SimpleNamespace

    from stoplog.adapters.starrocks import StarRocksAdapter

    plan = parse_explain_costs(_SR_NOSTATS)
    assert plan["scans"][0]["no_stats"] is True
    a = StarRocksAdapter(SimpleNamespace(catalog=None, database="shop", usd_per_tib=6.25), lambda: None)
    a._run = _sr_catalog()
    a._explain = lambda sql: plan
    est = a.estimate("SELECT customer_id, sum(amount) FROM orders GROUP BY customer_id")
    assert not est.ok and "no statistics" in est.error and "fail-closed" in est.error

    analyzed = parse_explain_costs(
        _SR_NOSTATS.replace("UNKNOWN", "ESTIMATE").replace("cardinality: 1\n", "cardinality: 200000\n")
    )
    assert analyzed["scans"][0]["no_stats"] is False
    a._explain = lambda sql: analyzed
    est = a.estimate("SELECT customer_id, sum(amount) FROM orders GROUP BY customer_id")
    # Rows x (declared width + one null-flag byte per column read): INT 4, DECIMAL(10,2) 8,
    # though the statistics say 1 byte each.
    assert est.ok and est.bytes == math.ceil(200000 * (4 + 1 + 8 + 1) * 1.01), est

    # A filtered scan's cardinality is after its predicates; StarRocks reads the whole
    # table's predicate columns, so the scan is sized at the unfiltered row count.
    filtered = parse_explain_costs(
        _SR_NOSTATS.replace("UNKNOWN", "ESTIMATE").replace("cardinality: 1\n", "cardinality: 37\n")
    )
    seen = []

    def explain(sql):
        seen.append(sql)
        return analyzed if sql.startswith("SELECT * FROM") else filtered

    a._explain = explain
    est = a.estimate("SELECT customer_id, amount FROM orders WHERE customer_id = 7")
    assert est.ok and est.bytes == math.ceil(200000 * (4 + 1 + 8 + 1) * 1.01), est
    assert "SELECT * FROM `shop`.`orders`" in seen


def _sr_catalog(
    model="DUP_KEYS",
    columns=None,
    partitions=(),
    tablets=(),
    fail=None,
    loaded="2026-12-16 10:00:00",
    analyzed=(("ALL", "2026-12-16 10:00:01"),),
):
    """A fake StarRocks _run for the metadata the estimate reads. By default the last
    ANALYZE started after the last load, so string statistics count as fresh."""
    cols = columns or [("customer_id", "int"), ("amount", "decimal(10,2)")]

    def run(sql, params=None, **kw):
        if fail and fail in sql:
            raise RuntimeError("Access denied")
        if "MAX(VISIBLE_VERSION_TIME)" in sql:
            return ["MAX"], [(loaded,)]
        if "analyze_status" in sql:
            return ["Columns", "StartTime"], list(analyzed)
        if "tables_config" in sql:
            return ["TABLE_MODEL"], [(model,)]
        if sql.startswith("DESC "):
            return ["Field", "Type"], cols
        if "partitions_meta" in sql:
            return ["PARTITION_ID", "VISIBLE_VERSION"], list(partitions)
        if "be_tablets" in sql:
            want = set(params or ())
            return ["TABLET_ID", "PARTITION_ID", "MAX_VERSION", "NUM_ROW"], [t for t in tablets if t[0] in want]
        raise AssertionError(sql)

    return run


_SR_SCAN = """PLAN FRAGMENT 0(F00)
  RESULT SINK
  0:OlapScanNode
     table: orders, rollup: orders
     Predicates: [1: id, INT, true] = 4242
     partitionsRatio=1/2, tabletsRatio=2/4
     tabletList=11,12
     actualRows=0, avgRowSize=12.0
     cardinality: 1
     column statistics: 
     * id-->[1.0, 200000.0, 0.0, 4.0, 200000.0] ESTIMATE
     * note-->[-Infinity, Infinity, 0.0, 30.0, 900.0] ESTIMATE
"""


def _sr_adapter(run, scan_plan=_SR_SCAN, full_rows=200000):
    from types import SimpleNamespace

    from stoplog.adapters.starrocks import StarRocksAdapter

    a = StarRocksAdapter(SimpleNamespace(catalog=None, database="shop", usd_per_tib=6.25), lambda: None)
    a._run = run
    full = parse_explain_costs(scan_plan.replace("cardinality: 1\n", f"cardinality: {full_rows}\n"))
    plan = parse_explain_costs(scan_plan)
    a._explain = lambda sql: full if sql.startswith("SELECT * FROM `shop`.`orders`") else plan
    return a


SR_COLS = [("id", "int"), ("note", "varchar(200)")]
SR_WIDTH = (4 + 1) + (30 + 4 + 1)  # INT + null flag; VARCHAR average + offset + null flag


def test_starrocks_sizes_scans_from_the_planned_tablets_live_row_counts():
    partitions = [(101, 7), (102, 9)]
    tablets = [  # tablet, partition, replica version, rows (replicas of a tablet can differ)
        (11, 101, 7, 30000),
        (11, 101, 7, 31000),
        (12, 101, 7, 20000),
        (13, 102, 9, 90000),  # not in the plan's list: pruned
    ]
    a = _sr_adapter(_sr_catalog(columns=SR_COLS, partitions=partitions, tablets=tablets))
    est = a.estimate("SELECT * FROM orders WHERE id = 4242")
    assert est.ok, est.error
    scan = est.details["scans"][0]
    assert scan["tablet_ids"] == [11, 12] and scan["rows_bound"] == "2 scanned tablets (be_tablets)"
    assert est.bytes == math.ceil((31000 + 20000) * SR_WIDTH * 1.01)

    # A replica behind its partition's visible version does not count; with no other
    # replica of that tablet, the whole table is used.
    behind = [(11, 101, 6, 30000), (12, 101, 7, 20000)]
    est = _sr_adapter(_sr_catalog(columns=SR_COLS, partitions=partitions, tablets=behind)).estimate(
        "SELECT * FROM orders WHERE id = 4242"
    )
    assert est.ok and est.bytes == math.ceil(200000 * SR_WIDTH * 1.01)
    assert "no up-to-date replica of 1 of 2 tablets" in est.details["scans"][0]["rows_bound"]

    # be_tablets unreadable: whole table for duplicate keys.
    est = _sr_adapter(_sr_catalog(columns=SR_COLS, partitions=partitions, tablets=tablets, fail="be_tablets")).estimate(
        "SELECT * FROM orders WHERE id = 4242"
    )
    assert est.ok and est.bytes == math.ceil(200000 * SR_WIDTH * 1.01)
    assert "Access denied" in est.details["scans"][0]["rows_bound"]

    # A tablet list that does not match the ratio is not trusted.
    est = _sr_adapter(
        _sr_catalog(columns=SR_COLS, partitions=partitions, tablets=tablets),
        scan_plan=_SR_SCAN.replace("tabletsRatio=2/4", "tabletsRatio=3/4"),
    ).estimate("SELECT * FROM orders WHERE id = 4242")
    assert est.ok and est.bytes == math.ceil(200000 * SR_WIDTH * 1.01)


@pytest.mark.parametrize("model", ["AGG_KEYS", "UNIQUE_KEYS", None])
def test_starrocks_merge_on_read_tables_fail_closed_without_live_tablet_counts(model):
    # Measured live: before compaction a scan of an aggregate or unique key table reads
    # every loaded version (measured: up to 4x the planned rows), so the whole-table row count from
    # the plan is not a bound for them.
    run = _sr_catalog(model=model or "", columns=SR_COLS, fail="be_tablets")
    est = _sr_adapter(run).estimate("SELECT * FROM orders WHERE id = 4242")
    assert not est.ok and "unmerged rows" in est.error and "fail-closed" in est.error
    # With live counts they are sized like any other table.
    run = _sr_catalog(
        model=model or "", columns=SR_COLS, partitions=[(101, 7)], tablets=[(11, 101, 7, 5), (12, 101, 7, 5)]
    )
    assert _sr_adapter(run).estimate("SELECT * FROM orders WHERE id = 4242").ok


def test_starrocks_column_widths_never_trust_unknown_statistics():
    from stoplog.adapters.starrocks import _scan_width, _type_width

    assert [_type_width(t) for t in ("int", "bigint", "largeint", "date", "datetime", "boolean")] == [4, 8, 16, 4, 8, 1]
    assert [_type_width(t) for t in ("decimal(9,2)", "decimal(10,2)", "decimal(30,4)", "decimal(76,2)")] == [
        4,
        8,
        16,
        32,
    ]
    assert _type_width("varchar(100)") == 104 and _type_width("char(10)") == 14
    assert _type_width("string") is None and _type_width("json") is None and _type_width("array<int>") is None

    def scan(*cols):
        return {"width": 1.0, "column_stats": [{"name": n, "size": z, "kind": k} for n, z, k in cols]}

    # UNKNOWN statistics are planned at 1 byte: use the declared size instead.
    assert _scan_width(scan(("v", 1.0, "UNKNOWN")), {"v": "bigint"}) == (9.0, "columns")
    assert _scan_width(scan(("s", 1.0, "UNKNOWN")), {"s": "varchar(20)"}) == (25.0, "columns")
    w, why = _scan_width(scan(("s", 1.0, "UNKNOWN")), {"s": "string"})
    assert w is None and "no declared length" in why
    w, why = _scan_width(scan(("x", 1.0, "UNKNOWN")), {})
    assert w is None and "no known type" in why
    # Fresh string statistics: average length + a 4-byte offset (measured: CHAR(10) holding
    # 'abc' read 8 bytes a row, 3 + 4 + 1).
    assert _scan_width(scan(("ch", 3.0, "ESTIMATE")), {"ch": "char(10)"}, {"ch"}) == (8.0, "columns")
    # Statistics older than the last load (owner decision 2026-12-16): the declared length.
    assert _scan_width(scan(("ch", 3.0, "ESTIMATE")), {"ch": "char(10)"}) == (15.0, "columns")
    w, why = _scan_width(scan(("j", 3.0, "ESTIMATE")), {"j": "json"})
    assert w is None and "older than its last load" in why
    assert _scan_width(scan(("j", 3.0, "ESTIMATE")), {"j": "json"}, {"j"}) == (8.0, "columns")


@pytest.mark.parametrize(
    "loaded, analyzed, fresh",
    [
        ("2026-12-16 10:00:00", [("ALL", "2026-12-16 10:00:01")], {"id", "note"}),
        ("2026-12-16 10:00:00", [("ALL", "2026-12-16 10:00:00")], set()),  # same second: not provably after
        ("2026-12-16 10:00:00", [("ALL", "2026-12-16 09:00:00")], set()),
        ("2026-12-16 10:00:00", [("id,note", "2026-12-16 09:00:00"), ("id", "2026-12-16 11:00:00")], {"id"}),
        ("2026-12-16 10:00:00", [], set()),
        (None, [("ALL", "2026-12-16 11:00:00")], set()),
    ],
)
def test_starrocks_string_statistics_count_only_when_collected_after_the_last_load(loaded, analyzed, fresh):
    a = _sr_adapter(_sr_catalog(columns=SR_COLS, loaded=loaded, analyzed=analyzed))
    assert a._fresh_columns("shop", "orders", {"id", "note"}) == fresh


def test_starrocks_sizes_stale_strings_at_their_declared_length():
    tablets = [(11, 101, 7, 1000), (12, 101, 7, 1000)]
    run = _sr_catalog(
        columns=SR_COLS, partitions=[(101, 7)], tablets=tablets, analyzed=[("ALL", "2026-12-16 09:00:00")]
    )
    est = _sr_adapter(run).estimate("SELECT * FROM orders WHERE id = 4242")
    assert est.ok and est.bytes == math.ceil(2000 * ((4 + 1) + (200 + 4 + 1)) * 1.01), est
    # Unreadable job history counts as stale too.
    run = _sr_catalog(columns=SR_COLS, partitions=[(101, 7)], tablets=tablets, fail="analyze_status")
    assert _sr_adapter(run).estimate("SELECT * FROM orders WHERE id = 4242").bytes == est.bytes


def test_starrocks_parses_tablet_lists_and_column_statistics():
    plan = parse_explain_costs(_SR_SCAN)
    sc = plan["scans"][0]
    assert sc["tablet_ids"] == [11, 12] and sc["tablets"] == (2, 4)
    assert sc["column_stats"] == [
        {"name": "id", "size": 4.0, "kind": "ESTIMATE"},
        {"name": "note", "size": 30.0, "kind": "ESTIMATE"},
    ]


def test_starrocks_parses_pruning_ratios():
    plan = parse_explain_costs(
        SR_PLAN.replace(
            "table: orders, rollup: orders\n     actualRows",
            "table: orders, rollup: orders\n     partitionsRatio=1/10, tabletsRatio=4/4\n     actualRows",
            1,
        )
    )
    assert plan["scans"][0]["partitions"] == (1, 10) and plan["scans"][0]["tablets"] == (4, 4)
