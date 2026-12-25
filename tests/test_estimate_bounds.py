"""Estimate formulas that keep self-hosted estimates at or above what the engine reads
(measured live in tests/live/test_estimate_accuracy.py)."""

from __future__ import annotations

import json
import math
from types import SimpleNamespace

import pytest

from stoplog.adapters.base import AdapterError
from stoplog.adapters.dremio import (
    MAX_LOOKUPS,
    SCAN_MARGIN,
    SCAN_SLACK_BYTES,
    DremioAdapter,
    _Lookups,
    compile_partition_filter,
    partition_values,
    text_columns,
)
from stoplog.adapters.lookups import constant_conditions
from stoplog.adapters.mysql import STALE_STATS_MARGIN, MySQLAdapter, innodb_pages
from stoplog.adapters.postgres import INDEX_DESCENT_PAGES, PostgresAdapter

META = (15_220_736, 1_589_248, 100_000)  # data_length, index_length, table_rows
PAGE = 16384


def test_innodb_full_scan_reads_the_whole_clustered_index():
    pages, runs = innodb_pages({"access_type": "ALL"}, 1, META, PAGE, "mysql")
    assert pages == math.ceil(META[0] / PAGE) + 1 and runs == 1


def test_innodb_hash_join_scan_runs_once():
    _, runs = innodb_pages({"access_type": "ALL", "using_join_buffer": "hash join"}, 5000, META, PAGE, "mysql")
    assert runs == 1


def test_innodb_primary_lookup_is_a_descent_per_run():
    pages, runs = innodb_pages(
        {"access_type": "eq_ref", "key": "PRIMARY", "rows_examined_per_scan": 1}, 2000, META, PAGE, "mysql"
    )
    assert runs == 2000 and 2 <= pages <= 5


def test_innodb_secondary_lookup_adds_a_clustered_descent_per_row():
    t = {"access_type": "range", "key": "order_date", "rows_examined_per_scan": 300}
    plain, _ = innodb_pages(t, 1, META, PAGE, "mysql")
    covering, _ = innodb_pages({**t, "using_index": True}, 1, META, PAGE, "mysql")
    assert plain >= covering + 300


def test_mariadb_uses_loops():
    _, runs = innodb_pages(
        {"access_type": "eq_ref", "key": "PRIMARY", "rows": 1, "loops": 777}, 1, META, PAGE, "mariadb"
    )
    assert runs == 777


def _pg(plan):
    a = PostgresAdapter(SimpleNamespace(usd_per_tib=6.25, dbname="db", schema_="s"), lambda: None)
    a._query = lambda sql, params=None: (["QUERY PLAN"], [([{"Plan": plan}],)])
    return a


def test_postgres_counts_repeated_index_probes():
    inner = {
        "Node Type": "Index Scan",
        "Parent Relationship": "Inner",
        "Relation Name": "orders",
        "Plan Rows": 1,
        "Total Cost": 0.3,
    }
    outer = {
        "Node Type": "Seq Scan",
        "Parent Relationship": "Outer",
        "Relation Name": "orders",
        "Plan Rows": 2000,
        "Total Cost": 3000,
    }
    plan = {"Node Type": "Nested Loop", "Total Cost": 5000.0, "Plan Rows": 2000, "Plans": [outer, inner]}
    e = _pg(plan).estimate("SELECT 1")
    assert e.ok, e.error
    assert e.details["repeated_probe_pages"] == 2000 * (INDEX_DESCENT_PAGES + 1)
    assert e.bytes == (5000 + 2000 * (INDEX_DESCENT_PAGES + 1)) * 8192


def test_postgres_single_index_scan_adds_nothing():
    plan = {"Node Type": "Index Scan", "Relation Name": "orders", "Plan Rows": 1, "Total Cost": 8.44}
    e = _pg(plan).estimate("SELECT 1")
    assert e.details["repeated_probe_pages"] == 0 and e.bytes == int(8.44 * 8192)


# --- MySQL / MariaDB: every table at its full size, unique lookups exact -------------

ORDERS = ("shop", "orders", 15_220_736, 1_589_248, 100_000, "InnoDB", "")
FULL_ORDERS = math.ceil(math.ceil((ORDERS[2] + ORDERS[3]) / PAGE) * STALE_STATS_MARGIN) + 1


def _mysql(plan: dict, tables=(ORDERS,), auto_recalc="1", flavor="mysql"):
    ad = MySQLAdapter(
        SimpleNamespace(database="shop", usd_per_tib=6.25, lookup_timeout_seconds=0, lookup_min_bytes=0), lambda: None
    )
    ad.flavor = flavor

    def run(sql, params=None, **kw):
        if sql.startswith("EXPLAIN"):
            return ["EXPLAIN"], [[json.dumps(plan)]]
        if sql.startswith("SELECT @@innodb_page_size"):
            return [], [[PAGE, "shop", auto_recalc]]
        return [], [list(t) for t in tables if t[1] in (params or ())]

    ad._run = run
    return ad


def _table(access, rows=1, key=None, name="orders"):
    return {"table_name": name, "access_type": access, "key": key, "rows_examined_per_scan": rows}


@pytest.mark.parametrize(
    "access,key,rows",
    [
        ("ALL", None, 100_000),
        ("ref", "order_date", 3),
        ("range", "PRIMARY", 10),
        ("index", "order_date", 100_000),
        ("eq_ref", "PRIMARY", 1),
        ("index_merge", "a,b", 5),
        ("fulltext", "ft", 1),
        ("ref_or_null", "k", 2),
    ],
)
def test_mysql_any_access_that_may_read_more_than_one_row_prices_the_whole_table(access, key, rows):
    """Row counts in a plan are guesses: a skewed key read 36x the guess live."""
    est = _mysql({"query_block": {"table": _table(access, rows, key)}}).estimate("SELECT * FROM orders")
    assert est.ok and est.bytes == FULL_ORDERS * PAGE
    assert est.details["scans"][0]["priced_as"] == "whole table"


def test_mysql_unique_lookup_is_priced_by_its_descent():
    est = _mysql({"query_block": {"table": _table("const", 1, "PRIMARY")}}).estimate(
        "SELECT * FROM orders WHERE id = 5"
    )
    assert est.ok and 2 * PAGE <= est.bytes <= 6 * PAGE
    assert est.details["scans"][0]["priced_as"] == "unique-key lookup"


def test_mysql_each_access_is_priced_a_table_read_twice_counts_twice():
    plan = {
        "query_block": {
            "nested_loop": [
                {"table": {**_table("const", 1, "PRIMARY"), "table_name": "a"}},
                {"table": {**_table("ALL", 100_000), "table_name": "b"}},
            ]
        }
    }
    est = _mysql(plan).estimate("SELECT * FROM orders a JOIN orders b ON a.id = 5")
    lookup = est.details["scans"][0]["pages"]
    assert est.ok and 2 <= lookup <= 6 and est.bytes == (FULL_ORDERS + lookup) * PAGE
    union = {
        "query_block": {
            "union_result": {
                "query_specifications": [
                    {"query_block": {"table": _table("ALL", 100_000)}},
                    {"query_block": {"table": _table("ALL", 100_000)}},
                ]
            }
        }
    }
    est = _mysql(union).estimate("SELECT * FROM orders UNION ALL SELECT * FROM orders")
    assert est.ok and est.bytes == 2 * FULL_ORDERS * PAGE


def test_mysql_eq_ref_inside_a_join_is_the_whole_table():
    """Its runs come from the outer side's row guess, so it is not a single-row access."""
    customers = ("shop", "customers", 1_000_000, 0, 10_000, "InnoDB", "")
    plan = {
        "query_block": {
            "nested_loop": [
                {"table": _table("ALL", 100_000)},
                {"table": _table("eq_ref", 1, "PRIMARY", name="customers")},
            ]
        }
    }
    est = _mysql(plan, tables=(ORDERS, customers)).estimate(
        "SELECT * FROM orders JOIN customers ON customers.id = orders.customer_id"
    )
    full_customers = math.ceil(math.ceil(customers[2] / PAGE) * STALE_STATS_MARGIN) + 1
    assert est.ok and est.bytes == (FULL_ORDERS + full_customers) * PAGE


@pytest.mark.parametrize(
    "options,auto_recalc",
    [("stats_auto_recalc=0", "1"), ("", "0"), ("stats_persistent=1 stats_auto_recalc=0", "ON"), ("", "OFF")],
)
def test_mysql_sizes_without_automatic_statistics_fail_closed(options, auto_recalc):
    t = (*ORDERS[:6], options)
    est = _mysql({"query_block": {"table": _table("ALL", 100_000)}}, tables=(t,), auto_recalc=auto_recalc).estimate(
        "SELECT * FROM orders"
    )
    assert not est.ok and "STATS_AUTO_RECALC" in est.error


def test_mysql_table_level_auto_recalc_overrides_a_global_off():
    t = (*ORDERS[:6], "stats_auto_recalc=1")
    est = _mysql({"query_block": {"table": _table("ALL", 100_000)}}, tables=(t,), auto_recalc="0").estimate(
        "SELECT * FROM orders"
    )
    assert est.ok


def test_mysql_non_innodb_tables_need_no_statistics():
    t = ("shop", "orders", 1_000_000, 0, 1000, "MEMORY", "")
    est = _mysql({"query_block": {"table": _table("ALL", 1000)}}, tables=(t,), auto_recalc="0").estimate(
        "SELECT * FROM orders"
    )
    assert est.ok


def test_mysql_unsized_table_fails_closed():
    est = _mysql({"query_block": {"table": _table("ALL", 100_000)}}, tables=()).estimate("SELECT * FROM orders")
    assert not est.ok and "fail-closed" in est.error


def test_mariadb_prices_the_same_way():
    plan = {"query_block": {"table": {**_table("ref", 3, "order_date"), "loops": 1}}}
    est = _mysql(plan, flavor="mariadb").estimate("SELECT * FROM orders WHERE order_date = '2026-01-01'")
    assert est.ok and est.bytes == FULL_ORDERS * PAGE


# --- MySQL / MariaDB: measured index ranges ------------------------------------------

BIG = ("shop", "orders", 15_220_736 * 100, 1_589_248 * 100, 10_000_000, "InnoDB", "")
FULL_BIG = math.ceil(math.ceil((BIG[2] + BIG[3]) / PAGE) * STALE_STATS_MARGIN) + 1


def _measured(query_ranges, probe_ranges=None, *, entries=50, pages=6, columns=None, access="range", ref=None, **conf):
    """A MySQL adapter whose server describes and counts index ranges as given."""
    settings = {"lookup_timeout_seconds": 1.0, "lookup_min_bytes": 0, **conf}
    ad = MySQLAdapter(SimpleNamespace(database="shop", usd_per_tib=6.25, **settings), lambda: None)
    t = {**_table(access, rows=40, key="d"), "used_key_parts": ["d"], "possible_keys": ["d"], "ref": ref}
    counted: list[str] = []

    def run(sql, params=None, **kw):
        if sql.startswith("EXPLAIN"):
            return [], [[json.dumps({"query_block": {"table": t}})]]
        if sql.startswith("SELECT @@innodb_page_size"):
            return [], [[PAGE, "shop", "1"]]
        if "information_schema.columns" in sql:
            return [], columns or [["id", "int", 0], ["d", "date", 0]]
        if "information_schema.statistics" in sql:
            return [], [["d", 1, "d", None, "BTREE"], ["primary", 1, "id", None, "BTREE"]]
        return [], [list(BIG)]

    def ranges(sql):
        found = probe_ranges if sql.startswith("SELECT COUNT(*)") and probe_ranges is not None else query_ranges
        return {("orders", "d"): found}

    def count(table, key, where, seconds):
        counted.append(where)
        if isinstance(entries, Exception):
            raise entries
        return entries, pages

    ad._run, ad._index_ranges, ad._count_range = run, ranges, count
    ad.counted = counted
    return ad


DAY = "SELECT * FROM orders WHERE d = '2026-03-01' AND amount > 5"


def test_mysql_index_range_is_priced_at_its_measured_entries():
    ad = _measured({("(d = '2026-03-01')",)})
    e = ad.estimate(DAY)
    assert e.ok and "measured" in e.details["scans"][0]["priced_as"]
    pages = e.bytes // PAGE
    assert 50 * 2 + 6 <= pages < FULL_BIG / 50
    assert ad.counted == ["d = '2026-03-01'"]  # only the comparison on the index's column


@pytest.mark.parametrize(
    "ad,sql",
    [
        (lambda: _measured({("(d = 1)",)}, {("(d = 2)",)}), DAY),  # the lookup reads another range
        (lambda: _measured({("(d = 1)",), ("(d = 2)",)}), DAY),  # one alias, two different ranges
        (lambda: _measured({()}), DAY),  # not a plain range
        (lambda: _measured({("(d = 1) OR (12 more)",)}), DAY),  # the server cut the list short
        (lambda: _measured({("(d = 1)",)}, entries=TimeoutError()), DAY),
        (lambda: _measured({("(d = 1)",)}, entries=9_000_000), DAY),
        (lambda: _measured({("(d = 1)",)}, columns=[["id", "int", 0], ["d", "date", 0], ["j", "json", 0]]), DAY),
        (lambda: _measured({("(d = 1)",)}, columns=[["id", "int", 0], ["s", "varchar", 9000]]), DAY),
        (lambda: _measured({("(d = 1)",)}, access="ref", ref=["shop.o.d"]), DAY),  # a join key, not a constant
        (lambda: _measured({("(d = 1)",)}, lookup_timeout_seconds=0), DAY),
        (lambda: _measured({("(d = 1)",)}, lookup_min_bytes=10**12), DAY),
        (lambda: _measured({("(d = 1)",)}), "SELECT * FROM orders WHERE d = CURDATE()"),
    ],
)
def test_mysql_range_without_proof_keeps_the_full_size(ad, sql):
    e = ad().estimate(sql)
    assert e.ok and e.bytes == FULL_BIG * PAGE, e.details


def test_mysql_lookup_conditions_hold_only_columns_and_literals():
    sql = (
        "SELECT * FROM t a WHERE a.d >= DATE '2026-01-01' AND a.d < '2026-02-01' AND d IN (SELECT x FROM u) "
        "AND a.d = b AND d = SLEEP(5) AND other = 3 AND d = @v AND d BETWEEN 1 AND 2"
    )
    got = {c.sql(dialect="mysql") for c in constant_conditions(sql, {"d"}, "mysql")}
    assert got == {"d >= '2026-01-01'", "d < '2026-02-01'", "d BETWEEN 1 AND 2"}


# --- Dremio: Iceberg partitions -------------------------------------------------------


@pytest.mark.parametrize(
    "text,keeps,drops",
    [
        ('(not_null(ref(name="d")) and ref(name="d") == 5)', [{"d": 5}], [{"d": 6}]),
        (
            '((not_null(ref(name="d")) and ref(name="d") >= 5) and ref(name="d") <= 7)',
            [{"d": 5}, {"d": 7}],
            [{"d": 4}, {"d": 8}],
        ),
        ('(ref(name="d") == -5 or ref(name="d") > 9)', [{"d": -5}, {"d": 10}], [{"d": 9}]),
        ('(ref(name="d") == 5 and ref(name="r") == 1)', [{"d": 5}, {"d": 5, "r": 1}, {}], [{"d": 5, "r": 2}, {"d": 4}]),
    ],
)
def test_dremio_partition_filter(text, keeps, drops):
    test, _ = compile_partition_filter(text)
    assert all(test(r) for r in keeps) and not any(test(r) for r in drops)


@pytest.mark.parametrize(
    "text",
    ["", "true", 'ref(name="d") != 5', 'not(ref(name="d") == 5)', 'ref(name="d") == "x"', 'ref(name="d") == 5.5', '(ref(name="d") == 5',
     'ref(name="d") == 5)', 'ref(name="d") == 5 or ref(name="d") == 6 and ref(name="d") == 7', 'ref(name="d") == 5 ref(name="d") == 6'],
)  # fmt: skip
def test_dremio_partition_filter_refuses_what_it_does_not_know(text):
    with pytest.raises(ValueError):
        compile_partition_filter(text)


def test_dremio_partition_values():
    assert partition_values("{d=20456, r=eu}") == {"d": "20456", "r": "eu"}
    for bad in ("d=1", "{d=1, d=2}", "{r=a, b, d=1}", "{r=a=b}", ""):
        with pytest.raises(ValueError):
            partition_values(bad)


def _node(depth, op, args, rows=1000.0, row="INTEGER id, DATE d"):
    return f"00-0{depth}{' ' * (4 + 2 * depth)}{op}({args}) : rowType = RecordType({row}): rowcount = {rows}, cumulative cost = {{1 rows}}, id = 1"


def _dremio_plan(
    *, filters="", snapshot="1", expr='ref(name="d") == 5', row="INTEGER id, DATE d", cols="`id`, `d`", extra=()
):
    scan = f"{filters}columns=[{cols}], Table Function Type=[DATA_FILE_SCAN], table=[lake.t]"
    pruning = f"ManifestList Filter Expression =[{expr}], " if expr else ""
    listing = f"table=[lake.t], snapshot=[{snapshot}], columns=[`splits`], {pruning}manifestContent=[DATA]"
    return "\n".join(
        [
            _node(0, "Screen", ""),
            *extra,
            _node(1, "TableFunction", scan, row=row),
            _node(2, "IcebergManifestList", listing),
        ]
    )


def _dremio(plan, partitions, current="1"):
    ad = DremioAdapter(SimpleNamespace(context=None, usd_per_tib=6.25), transport=lambda *a, **k: {})
    ad._explain = lambda sql: plan if sql == "Q" else _dremio_plan(snapshot=current)
    ad._query = lambda sql, limit=0: ([], partitions)
    return ad


PARTS = [["{d=5}", 0, 10, 2], ["{d=6}", 0, 990, 3]]
FULL_DREMIO = math.ceil(1000 * 13 * SCAN_MARGIN) + SCAN_SLACK_BYTES


def test_dremio_pruned_partitions_are_counted_from_metadata():
    e = _dremio(_dremio_plan(), PARTS).estimate("Q")
    assert e.ok and e.bytes == math.ceil((10 + 2) * 13 * SCAN_MARGIN) + SCAN_SLACK_BYTES
    assert e.details["scans"][0]["partition_rows"] == 10


@pytest.mark.parametrize(
    "plan,parts,current",
    [
        (_dremio_plan(expr='ref(name="d") != 5'), PARTS, "1"),
        (_dremio_plan(), PARTS, "2"),  # the query reads another snapshot
        (_dremio_plan(), [PARTS[0], ["{}", 1, 990, 3]], "1"),  # files from another partition spec
        (_dremio_plan(), [["{d_month=5}", 0, 10, 2], ["{d_month=6}", 0, 990, 3]], "1"),  # a transform
        (_dremio_plan(), [["{d=5, d=6}", 0, 10, 2]], "1"),
        (_dremio_plan(), [], "1"),
    ],
)
def test_dremio_without_proof_keeps_the_full_size(plan, parts, current):
    e = _dremio(plan, parts, current).estimate("Q")
    assert e.ok and "partition_rows" not in e.details["scans"][0]
    assert e.bytes >= FULL_DREMIO


# --- Dremio: text columns ---------------------------------------------------------------

TEXT = dict(row="INTEGER id, DATE d, VARCHAR(65536) note", cols="`id`, `d`, `note`")
LOOKUP = dict(row="DATE d, VARCHAR(65536) note", cols="`d`, `note`")
DAY_SQL = "SELECT * FROM lake.t WHERE d = 5"


def _dremio_text(query, *, pruned=None, whole=None, sizes=(700, 90_000), **conf):
    """An adapter whose lookups see the given plans: `pruned` for one with a WHERE,
    `whole` for one without. `sizes` are the text bytes each then finds."""
    conf = {"lookup_timeout_seconds": 5, "text_bytes": None, **conf}
    ad = DremioAdapter(SimpleNamespace(context=None, usd_per_tib=6.25, **conf), transport=lambda *a, **k: {})
    ad.measured = []
    pruned = pruned or _dremio_plan(**LOOKUP)
    whole = whole or _dremio_plan(**LOOKUP, expr="")

    def explain(sql):
        if "OCTET_LENGTH" in sql:
            return pruned if " WHERE " in sql else whole
        return query if sql.startswith("SELECT *") else _dremio_plan(expr="")

    def job(sql, timeout):
        ad.measured.append((sql, timeout))
        return sql

    ad._explain = explain
    ad._query = lambda sql, limit=0: ([], PARTS)
    ad._job = job
    ad._results = lambda sql, limit: ([], [[sizes[0] if " WHERE " in sql else sizes[1]]])
    return ad


def _dremio_bytes(rows, text):
    return math.ceil((rows * (4 + 8 + 4 + 1) + text) * SCAN_MARGIN) + SCAN_SLACK_BYTES


def test_dremio_text_is_measured_in_the_partitions_read_and_remembered():
    ad = _dremio_text(_dremio_plan(**TEXT))
    for _ in range(2):
        e = ad.estimate(DAY_SQL)
        assert e.ok and e.bytes == _dremio_bytes(12, 700), e.error
    [(sql, timeout)] = ad.measured  # the second estimate used the first one's figure
    assert timeout == 5 and sql.endswith("FROM lake.t WHERE d = 5") and 'OCTET_LENGTH("note")' in sql


@pytest.mark.parametrize(
    "pruned",
    [
        _dremio_plan(**LOOKUP, expr='ref(name="d") == 6'),
        _dremio_plan(**LOOKUP, expr=""),
        _dremio_plan(**LOOKUP, snapshot="2"),
        _dremio_plan(**LOOKUP, filters="filters=[[Filter on `d`: equal(`d`, 5) ]], "),
        _dremio_plan(**LOOKUP, extra=[_node(1, "Filter", "condition=[=($0, 5)]")]),
    ],
)
def test_dremio_text_lookup_that_may_miss_files_measures_the_whole_table(pruned):
    e = _dremio_text(_dremio_plan(**TEXT), pruned=pruned).estimate(DAY_SQL)
    assert e.ok and e.bytes == _dremio_bytes(12, 90_000), e.error


def test_dremio_text_of_a_new_table_version_is_measured_again():
    ad = _dremio_text(_dremio_plan(**TEXT, expr=""))
    assert ad.estimate("SELECT * FROM lake.t").bytes == _dremio_bytes(1000, 90_000)
    newer = _dremio_text(
        _dremio_plan(**TEXT, expr="", snapshot="2"), whole=_dremio_plan(**LOOKUP, expr="", snapshot="2")
    )
    newer._text_cache = ad._text_cache
    assert newer.estimate("SELECT * FROM lake.t").ok and len(newer.measured) == 1


@pytest.mark.parametrize(
    "why,query,conf",
    [
        ("lookup_timeout_seconds is 0", _dremio_plan(**TEXT), {"lookup_timeout_seconds": 0}),
        (
            "as this query reads it",
            _dremio_plan(**TEXT),
            {"whole": _dremio_plan(**LOOKUP, expr="", snapshot="2"), "pruned": "x"},
        ),
        ("list, map or struct", _dremio_plan(row="INTEGER id, VARCHAR(65536) ARRAY d"), {}),
        ("list, map or struct", _dremio_plan(row="INTEGER id, RecordType(VARCHAR(65536) a, INTEGER b) d"), {}),
        ("cannot match the columns", _dremio_plan(row="INTEGER id, VARCHAR(65536) other"), {}),
        (
            "deleted rows",
            _dremio_plan(
                row="VARCHAR(65536) note, VARCHAR(65536) D_R_E_M_I_O_D_A_T_A_F_I_L_E_F_I_L_E_P_A_T_H",
                cols="`note`, `D_R_E_M_I_O_D_A_T_A_F_I_L_E_F_I_L_E_P_A_T_H`",
            ),
            {},
        ),
    ],
)
def test_dremio_text_that_cannot_be_measured_has_no_estimate(why, query, conf):
    e = _dremio_text(query, **conf).estimate(DAY_SQL)
    assert not e.ok and why in e.error


def test_dremio_text_lookup_timeout_has_no_estimate():
    ad = _dremio_text(_dremio_plan(**TEXT, expr=""))

    def job(sql, timeout):
        raise AdapterError("statement timeout after 5s")

    ad._job = job
    e = ad.estimate("SELECT * FROM lake.t")
    assert not e.ok and "raise lookup_timeout_seconds or set text_bytes" in e.error


def test_dremio_text_bytes_setting_replaces_the_measurement():
    ad = _dremio_text(_dremio_plan(**TEXT, expr=""), text_bytes=200)
    e = ad.estimate("SELECT * FROM lake.t")
    assert e.ok and e.bytes == _dremio_bytes(1000, 200_000) and not ad.measured


def test_dremio_counts_the_file_paths_read_with_deleted_rows():
    path = "D_R_E_M_I_O_D_A_T_A_F_I_L_E_F_I_L_E_P_A_T_H"
    ad = _dremio_text(_dremio_plan(row=f"DATE d, VARCHAR(65536) {path}", cols=f"`d`, `{path}`", expr=""), sizes=(0, 84))
    assert (
        ad.estimate("SELECT * FROM lake.t").bytes
        == math.ceil((1000 * 13 + 1000 * 100) * SCAN_MARGIN) + SCAN_SLACK_BYTES
    )


def _dremio_many(row, cols, scans, *, size=100):
    """An adapter whose query reads `scans`, a list of (table, snapshot or None) pairs;
    a scan with no snapshot has no manifest. Lookups see each table's own plan."""
    ad = _dremio_text("", sizes=(size, size))

    def plan(pairs, **kw):
        out = []
        for table, snapshot in pairs:
            text = _dremio_plan(**{"row": row, "cols": cols, "expr": "", **kw}, snapshot=snapshot or "1")
            text = text.replace("lake.t]", f"{table}]")
            out += [line for line in text.splitlines() if snapshot or "IcebergManifest" not in line]
        return "\n".join(out)

    ad.scans = scans

    def explain(sql):
        if sql.startswith("SELECT *"):
            return plan(ad.scans)
        table = sql.split(" FROM ")[1]
        return plan([next(s for s in ad.scans if s[0] == table)], **(LOOKUP if "OCTET_LENGTH" in sql else {}))

    ad._explain = explain
    return ad


def _tables(n, snapshot="1"):
    return [(f"lake.t{i}", snapshot) for i in range(n)]


PATH = "D_R_E_M_I_O_D_A_T_A_F_I_L_E_F_I_L_E_P_A_T_H"
DELETED = (f"DATE d, VARCHAR(65536) {PATH}", f"`d`, `{PATH}`")


@pytest.mark.parametrize("columns", [(TEXT["row"], TEXT["cols"]), DELETED])
def test_dremio_runs_at_most_four_lookups_per_query(columns):
    ad = _dremio_many(*columns, _tables(MAX_LOOKUPS))
    assert ad.estimate("SELECT *").ok and len(ad.measured) == MAX_LOOKUPS == 4

    ad = _dremio_many(*columns, _tables(9))
    for done in (4, 8):
        e = ad.estimate("SELECT *")
        assert not e.ok and "more than 4 lookups" in e.error and "set text_bytes" in e.error
        assert len(ad.measured) == done  # what was measured is remembered, so a retry goes on
    e = ad.estimate("SELECT *")
    assert e.ok and len(ad.measured) == len({sql for sql, _ in ad.measured}) == 9
    assert len(e.details["scans"]) == 9 and all(s["text_bytes"] for s in e.details["scans"])


# The scan with no manifest reads text only: delete files are known from a manifest.
@pytest.mark.parametrize(
    "columns,snapshot", [((TEXT["row"], TEXT["cols"]), "1"), ((TEXT["row"], TEXT["cols"]), None), (DELETED, "1")]
)
def test_dremio_scans_of_one_table_share_a_lookup(columns, snapshot):
    ad = _dremio_many(*columns, _tables(1, snapshot) * 6)
    e = ad.estimate("SELECT *")
    assert e.ok and len(ad.measured) == 1 and len(e.details["scans"]) == 6


def test_dremio_tables_without_text_or_with_text_bytes_need_no_lookups():
    assert _dremio_many("INTEGER id, DATE d", "`id`, `d`", _tables(9)).estimate("SELECT *").ok
    ad = _dremio_many(TEXT["row"], TEXT["cols"], _tables(9))
    ad.conf.text_bytes = 200
    assert ad.estimate("SELECT *").ok and not ad.measured


def test_dremio_failed_lookups_count_towards_the_limit():
    """A partition lookup that fails is followed by one of the whole table: two each."""
    ad = _dremio_text(_dremio_plan(**TEXT))
    lookups = _Lookups()

    def fail(sql):
        raise ValueError("timed out")

    for i in range(MAX_LOOKUPS):
        with pytest.raises(ValueError, match="timed out"):
            lookups.run(f"q{i}", fail)
    with pytest.raises(ValueError, match="more than 4 lookups"):
        ad._measure_text(DAY_SQL, "lake.t", None, ["note"], lookups)
    assert not ad.measured


def test_dremio_file_paths_of_a_table_that_just_changed_are_not_remembered():
    ad = _dremio_many(*DELETED, _tables(1))
    ad._is_current = lambda found: False
    assert ad.estimate("SELECT *").ok and ad.estimate("SELECT *").ok
    assert len(ad.measured) == 2 and not ad._path_cache


def test_dremio_column_names_with_commas_and_spaces():
    scan = {"id": "1", "args": "(columns=[`a b,c`, `x, y`], table=[t])"}
    assert text_columns({**scan, "row_type": "VARCHAR(65536) a b,c, DECIMAL(10, 2) x, y"}) == ["a b,c"]
    with pytest.raises(ValueError, match="fail-closed"):
        text_columns({**scan, "row_type": "VARCHAR(65536) a b,c, INTEGER z"})
