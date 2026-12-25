"""Estimate accuracy on the self-hosted engines, against what each engine says it read.

For every probe query (tests/live/conftest.py: accuracy_probes), the read-only adapter
estimates it, then the admin runs it and reads the engine's own counters (buffers,
query log, query stats or profile). Both go to
$STOPLOG_LIVE_REPORT_DIR/estimate-accuracy-<engine>.json (CI prints it).

The rule is the same as on the cloud warehouses: an estimate as tight as the planner
allows, but never below what the query reads, by the engine's own counter (see each
measure() in conftest.py). Trino's tpch connector generates data and reports no input
bytes, so those rows are recorded only; its Iceberg and Hive probes are asserted.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from tests.live.conftest import ACCURACY


def _plan_text(name: str, adapter, sql: str) -> str | None:
    """The raw plan, for engines whose scans are sized at the whole table: what it says
    about pruning is what a tighter bound would have to come from."""
    try:
        if name == "starrocks":
            return "\n".join(str(r[0]) for r in adapter._run("EXPLAIN COSTS " + sql)[1])
        if name == "dremio":
            return adapter._explain(sql)
    except Exception as e:  # recorded, not fatal: the estimate itself is what is asserted
        return f"{type(e).__name__}: {e}"
    return None


def test_estimate_accuracy_report(engine):
    measure, probes = ACCURACY[engine.name]
    adapter = engine.make("ro")
    rows = []
    try:
        for name, sql in probes.items():
            est = adapter.estimate(sql)
            row = {
                "name": name,
                "sql": sql,
                "estimate_ok": est.ok,
                "estimated_bytes": est.bytes,
                "estimate_error": est.error,
                "estimate_details": est.details,
            }
            plan = _plan_text(engine.name, adapter, sql)
            if plan:
                row["plan"] = plan[:6000]
            try:
                actual = measure(sql)
                row["actual"] = actual
                if est.ok and est.bytes is not None and actual.get("bytes"):
                    row["estimate_over_actual"] = round(est.bytes / actual["bytes"], 4)
            except Exception as e:  # recorded: the counters are what this probe is learning about
                row["measure_error"] = f"{type(e).__name__}: {str(e)[:300]}"
            rows.append(row)
    finally:
        adapter.close()

    ratios = [r["estimate_over_actual"] for r in rows if "estimate_over_actual" in r]
    report = {
        "engine": engine.name,
        "summary": {
            "probes": len(rows),
            "estimated": sum(r["estimate_ok"] for r in rows),
            "measured": sum("actual" in r for r in rows),
            "estimate_at_least_actual": sum(x >= 1 for x in ratios),
            "min_estimate_over_actual": min(ratios) if ratios else None,
            "max_estimate_over_actual": max(ratios) if ratios else None,
            "under": [r["name"] for r in rows if r.get("estimate_over_actual", 1) < 1],
        },
        "probes": rows,
    }
    out = Path(os.environ.get("STOPLOG_LIVE_REPORT_DIR", "live-report"))
    out.mkdir(parents=True, exist_ok=True)
    (out / f"estimate-accuracy-{engine.name}.json").write_text(json.dumps(report, indent=2, default=str))

    assert all(r["estimate_ok"] for r in rows), [(r["name"], r["estimate_error"]) for r in rows if not r["estimate_ok"]]
    assert all("actual" in r for r in rows), [(r["name"], r.get("measure_error")) for r in rows if "actual" not in r]
    under = [
        (r["name"], r["estimated_bytes"], r["actual"]["bytes"]) for r in rows if r.get("estimate_over_actual", 1) < 1
    ]
    assert not under, f"estimate below what {engine.name} read: {under}"


def test_dremio_text_is_measured_or_has_no_estimate(dremio_engine):
    text = "SELECT * FROM lake.stoplog_text"
    adapter = dremio_engine.make("ro")
    day = adapter.estimate(text + " WHERE order_date = DATE '2026-01-05'")
    full = adapter.estimate(text)
    assert day.ok and full.ok and full.bytes > 50_000_000 and day.bytes < full.bytes / 50
    for table, why in (("stoplog_deleted", "OPTIMIZE TABLE"), ("stoplog_list", "list, map or struct")):
        e = adapter.estimate(f"SELECT * FROM lake.{table}")
        assert not e.ok and why in e.error, e
    off = dremio_engine.make("ro", lookup_timeout_seconds=0)
    assert not off.estimate(text).ok and off.estimate("SELECT id FROM lake.stoplog_text").ok
    assert dremio_engine.make("ro", text_bytes=500).estimate(text).bytes >= full.bytes


def _lookup_charge(adapter, sql: str) -> tuple[int, float]:
    from stoplog.adapters.lookups import metered
    from stoplog.budget import BudgetTracker, LookupMeter
    from stoplog.policy import BudgetRules

    meter = LookupMeter(BudgetTracker(BudgetRules(state_file=None)), "agent", "session")
    with metered(meter):
        assert adapter.estimate(sql).ok
    return meter.count, meter.usd


def test_dremio_text_lookups_are_charged_once_per_table_version(dremio_engine):
    adapter = dremio_engine.make("ro")
    full = adapter.estimate("SELECT * FROM lake.stoplog_text")
    count, usd = _lookup_charge(dremio_engine.make("ro"), "SELECT * FROM lake.stoplog_text")
    assert count == 1 and full.usd / 2 < usd <= full.usd
    assert _lookup_charge(adapter, "SELECT * FROM lake.stoplog_text") == (0, 0.0)  # remembered


def test_dremio_runs_at_most_four_text_lookups_per_query(dremio_engine):
    adapter = dremio_engine.make("ro")
    lookups = []
    measure = adapter._measure
    adapter._measure = lambda sql: lookups.append(sql) or measure(sql)
    columns = [
        ("note", "lake.stoplog_text"),
        ("note", "lake.stoplog_same"),
        ("note", "lake.stoplog_mixed"),
        ("email", "$scratch.customers"),
        ("ssn", "$scratch.users_pii"),
    ]
    five = " UNION ALL ".join(f"SELECT {c} AS v FROM {t}" for c, t in columns)
    e = adapter.estimate(five)
    assert not e.ok and "more than 4 lookups" in e.error and len(lookups) == 4, e.error
    e = adapter.estimate(five)  # the first four are remembered
    assert e.ok and len(lookups) == 5, e.error
    # So is the path of a table's files, which Dremio reads with deleted rows.
    for _ in range(2):
        assert adapter.estimate("SELECT SUM(id + 0) FROM lake.stoplog_deleted").ok
    assert len(lookups) == 6 and "table_files" in lookups[-1]


MYSQL_FAMILY = ["mysql", "mariadb"]


@pytest.mark.parametrize("engine_name", MYSQL_FAMILY)
def test_mysql_lookups_are_charged_the_pages_they_read(request, engine_name):
    engine = request.getfixturevalue(f"{engine_name}_engine")
    sql = "SELECT * FROM stoplog_test.skewed FORCE INDEX (d) WHERE d = DATE '2026-06-02'"
    adapter = engine.make("ro", lookup_min_bytes=0, lookup_timeout_seconds=5)
    full = engine.make("ro", lookup_timeout_seconds=0).estimate(sql)
    count, usd = _lookup_charge(adapter, sql)
    assert count == 1 and 0 < usd <= full.usd


def _admin_cursor(engine):
    """A writable root session (the adapter's own sessions are read-only)."""
    import pymysql

    from tests.live.conftest import ADMIN_PASSWORD, HOST

    port = int(
        os.environ.get(f"STOPLOG_LIVE_{engine.name.upper()}_PORT", {"mysql": "13306", "mariadb": "13307"}[engine.name])
    )
    conn = pymysql.connect(host=HOST, port=port, user="root", password=ADMIN_PASSWORD, autocommit=True)
    return conn, conn.cursor()


@pytest.mark.parametrize("engine_name", MYSQL_FAMILY)
def test_mysql_estimate_covers_a_table_that_grew_since_its_statistics(request, engine_name):
    """Sizes come from InnoDB statistics, which are recalculated once 10% of the rows
    change. Grow a table by 9% with no ANALYZE: the estimate (+10% margin) must still
    cover the table's fresh size."""
    engine = request.getfixturevalue(f"{engine_name}_engine")
    _, cur = _admin_cursor(engine)
    cur.execute("DROP TABLE IF EXISTS stoplog_test.grown")
    cur.execute("CREATE TABLE stoplog_test.grown (id INT PRIMARY KEY, pad CHAR(200)) STATS_PERSISTENT = 1")
    cur.execute("INSERT INTO stoplog_test.grown SELECT id, 'x' FROM stoplog_test.orders WHERE id <= 20000")
    cur.execute("ANALYZE TABLE stoplog_test.grown")
    cur.fetchall()
    cur.execute("INSERT INTO stoplog_test.grown SELECT id + 20000, 'x' FROM stoplog_test.orders WHERE id <= 1800")
    ro = engine.make("ro")
    est = ro.estimate("SELECT * FROM stoplog_test.grown")
    assert est.ok, est.error
    cur.execute("ANALYZE TABLE stoplog_test.grown")
    cur.fetchall()
    cur.execute(
        "SELECT CEIL((data_length + index_length) / @@innodb_page_size) * @@innodb_page_size "
        "FROM information_schema.tables WHERE table_schema = 'stoplog_test' AND table_name = 'grown'"
    )
    fresh = int(cur.fetchone()[0])
    assert est.bytes >= fresh, (est.bytes, fresh, est.details)


@pytest.mark.parametrize("engine_name", MYSQL_FAMILY)
def test_mysql_estimate_fails_closed_without_automatic_statistics(request, engine_name):
    """With STATS_AUTO_RECALC = 0 a table's sizes can trail it without limit."""
    engine = request.getfixturevalue(f"{engine_name}_engine")
    _, cur = _admin_cursor(engine)
    cur.execute("DROP TABLE IF EXISTS stoplog_test.frozen")
    cur.execute("CREATE TABLE stoplog_test.frozen (id INT PRIMARY KEY) STATS_AUTO_RECALC = 0")
    cur.execute("INSERT INTO stoplog_test.frozen VALUES (1), (2), (3)")
    est = engine.make("ro").estimate("SELECT * FROM stoplog_test.frozen")
    assert not est.ok and "STATS_AUTO_RECALC" in est.error
    # A unique-key lookup is sized from the table's statistics too, so it fails as well.
    assert not engine.make("ro").estimate("SELECT * FROM stoplog_test.frozen WHERE id = 1").ok


@pytest.mark.parametrize("engine_name", MYSQL_FAMILY)
def test_mysql_measured_index_ranges(request, engine_name):
    """Index ranges built from constants are measured (lookup_timeout_seconds): never below
    the pages the query reads, much tighter where few entries match, and at the full size
    where the range cannot be shown to be the query's own."""
    engine = request.getfixturevalue(f"{engine_name}_engine")
    conn, cur = _admin_cursor(engine)
    for stmt in (
        "DROP TABLE IF EXISTS stoplog_test.events",
        "CREATE TABLE stoplog_test.events (id INT PRIMARY KEY, tenant INT, d DATETIME, s VARCHAR(40), v INT, "
        "KEY td (tenant, d), KEY s (s), KEY pre (s(3)))",
        "INSERT INTO stoplog_test.events SELECT id, id % 50, TIMESTAMP(order_date) + INTERVAL id SECOND, "
        "CONCAT(CHAR(97 + id % 26), id), id % 9 FROM stoplog_test.orders",
        "DROP TABLE IF EXISTS stoplog_test.purge_lag",
        "CREATE TABLE stoplog_test.purge_lag (id INT PRIMARY KEY, d DATE, pad CHAR(100), KEY (d))",
        "INSERT INTO stoplog_test.purge_lag SELECT id, order_date, 'x' FROM stoplog_test.orders",
        "ANALYZE TABLE stoplog_test.events, stoplog_test.purge_lag",
    ):
        cur.execute(stmt)
        cur.fetchall()
    measure, _ = ACCURACY[engine_name]
    ro = engine.make("ro", lookup_min_bytes=0, lookup_timeout_seconds=5)
    off = engine.make("ro", lookup_min_bytes=0, lookup_timeout_seconds=0)
    e, o = "stoplog_test.events", "stoplog_test.orders"
    measured = {
        "tenant-day": f"SELECT * FROM {e} WHERE tenant = 3 AND d >= '2026-03-01' AND d < '2026-03-02'",
        "in-list": f"SELECT v FROM {e} WHERE tenant IN (3, 4) AND d = '2026-03-01'",
    }
    either = {
        "one-day": f"SELECT * FROM {o} WHERE order_date = '2026-03-01'",
        "hot-key": "SELECT * FROM stoplog_test.skewed FORCE INDEX (d) WHERE d = DATE '2026-06-01'",
        "prefix-index": f"SELECT * FROM {e} FORCE INDEX (pre) WHERE s = 'c28'",
        "like-with-residual": f"SELECT * FROM {e} FORCE INDEX (s) WHERE s LIKE 'c1%2'",
        "first-column-only": f"SELECT * FROM {e} FORCE INDEX (td) WHERE tenant = 3 AND v = 1",
        "computed-bound": f"SELECT * FROM {o} WHERE order_date >= '2026-03-01' - INTERVAL 3 DAY AND order_date < '2026-03-01'",
        "same-alias-twice": f"SELECT amount FROM {o} o WHERE o.order_date = '2026-03-01' UNION ALL "
        f"SELECT amount FROM {o} o WHERE o.order_date >= '2026-05-01' AND o.order_date < '2026-05-20'",
    }
    # An open snapshot keeps deleted rows' index entries, which a scan still walks through.
    old, old_cur = _admin_cursor(engine)
    old_cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")
    old_cur.execute("SELECT count(*) FROM stoplog_test.purge_lag")
    cur.execute("DELETE FROM stoplog_test.purge_lag WHERE d BETWEEN '2026-02-01' AND '2026-05-01'")
    either["deleted-rows"] = (
        "SELECT * FROM stoplog_test.purge_lag FORCE INDEX (d) WHERE d BETWEEN '2026-02-01' AND '2026-03-01'"
    )
    try:
        for name, sql in {**measured, **either}.items():
            est, full = ro.estimate(sql), off.estimate(sql)
            actual = measure(sql)
            assert est.ok and full.ok, (name, est.error, full.error)
            assert actual["bytes"] <= est.bytes <= full.bytes, (name, est.bytes, actual, est.details)
            if name in measured:
                assert "measured" in est.details["scans"][0]["priced_as"], (name, est.details)
                assert est.bytes * 5 < full.bytes, (name, est.bytes, full.bytes)
    finally:
        old.rollback()
        old.close()
        conn.close()


def _tighter(engine, names: dict[str, float]) -> None:
    """The named accuracy probes are estimated at no more than this many times the read."""
    measure, probes = ACCURACY[engine.name]
    adapter = engine.make("ro")
    for name, most in names.items():
        est, actual = adapter.estimate(probes[name]), measure(probes[name])
        assert est.ok, (name, est.error)
        assert actual["bytes"] <= est.bytes <= actual["bytes"] * most, (name, est.bytes, actual["bytes"], est.details)


def test_dremio_partition_filters_are_sized_at_their_partitions(dremio_engine):
    _tighter(dremio_engine, {"iceberg-day": 1.5, "iceberg-day-range": 1.5, "iceberg-day-in": 1.5})


def test_trino_partition_filters_are_sized_at_their_files(trino_engine):
    _tighter(
        trino_engine,
        {"iceberg-full-scan": 1.3, "iceberg-partitioned-one-column": 1.3, "iceberg-partitioned-one-month": 1.6},
    )
