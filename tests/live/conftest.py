"""Fixtures for the live adapter tests: real Postgres, ClickHouse, Trino, MySQL,
MariaDB, SQL Server, Oracle Free, StarRocks and Dremio servers started from
tests/live/compose.yaml, and, only when named, a real Snowflake account, a real
BigQuery project and a real Databricks workspace.

Cloud engines (Snowflake, BigQuery, Databricks) need an account and credentials, so they run only
when STOPLOG_LIVE_ENGINES names them; otherwise their tests are deselected, not
skipped. See the READMEs in tests/live/snowflake, tests/live/bigquery and
tests/live/databricks, and the live-snowflake, live-bigquery and live-databricks
workflows.

Set STOPLOG_LIVE=1 to run them. Without it every test here is skipped, and CI, which
fails on any skip, always sets it and starts the containers first.

STOPLOG_LIVE_ENGINES (comma-separated, default: all) picks the engines. Tests for the
other engines are deselected, not skipped. CI runs the light engines on every Python
version and the heavy ones (SQL Server, Oracle, StarRocks, Dremio: about 19 GB of
images) in a job of their own.

Each engine fixture seeds a `stoplog_test` schema with the same small model (orders,
customers, users_pii, scratch) and creates three identities:
- admin: the container's superuser, used only to seed and to check side effects;
- stoplog_ro: SELECT only, the identity Stoplog is meant to run as;
- stoplog_rw: can write, used to prove the database-level read-only layer.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

import pytest

LIVE = os.environ.get("STOPLOG_LIVE") == "1"
HOST = os.environ.get("STOPLOG_LIVE_HOST", "127.0.0.1")
ADMIN_PASSWORD = "stoplog-admin"
RO_PASSWORD = "stoplog-ro-pass"
RW_PASSWORD = "stoplog-rw-pass"

ALL_ENGINES = ["postgres", "clickhouse", "trino", "mysql", "mariadb", "sqlserver", "oracle", "starrocks", "dremio"]
#: Need an account: run only when STOPLOG_LIVE_ENGINES names them.
CLOUD_ENGINES = ["snowflake", "bigquery", "databricks"]
_selected = os.environ.get("STOPLOG_LIVE_ENGINES", "").strip()
_names = {x.strip() for x in _selected.split(",") if x.strip()}
#: Self-hosted engines selected (the conformance suite's `engine` fixture runs on these).
ENGINES = [e for e in ALL_ENGINES if not _selected or e in _names]
#: Cloud engines selected.
CLOUD = [e for e in CLOUD_ENGINES if e in _names]
if _selected and not (ENGINES or CLOUD):
    raise RuntimeError(
        f"STOPLOG_LIVE_ENGINES={_selected!r} names no known engine ({', '.join(ALL_ENGINES + CLOUD_ENGINES)})"
    )


def pytest_collection_modifyitems(config, items):
    """Deselect tests that need an engine outside STOPLOG_LIVE_ENGINES. Cloud engines
    are deselected unless named, and a test whose engine list is empty is deselected
    rather than left as an empty-parameter-set skip."""
    known = ALL_ENGINES + CLOUD_ENGINES
    keep, drop = [], []
    for item in items:
        names = set(getattr(item, "fixturenames", ()))
        callspec = getattr(item, "callspec", None)
        params = {v for v in (callspec.params.values() if callspec else ()) if isinstance(v, str)}
        wanted = {e for e in known if f"{e}_engine" in names or e in params}
        empty = any(
            str(m.kwargs.get("reason", "")).startswith("got empty parameter set") for m in item.iter_markers("skip")
        )
        if empty or any(e not in ENGINES + CLOUD for e in wanted):
            drop.append(item)
        else:
            keep.append(item)
    if drop:
        config.hook.pytest_deselected(items=drop)
        items[:] = keep


def _require_live() -> None:
    if not LIVE:
        pytest.skip("live warehouse tests: start tests/live/compose.yaml and set STOPLOG_LIVE=1")


def _wait(fn: Callable[[], Any], what: str, timeout: float = 120.0) -> Any:
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return fn()
        except Exception as e:  # server still starting
            last = e
            time.sleep(1)
    raise RuntimeError(f"{what} did not become ready: {last}")


@dataclass
class Engine:
    """One live engine: how to build adapters and the SQL the shared tests use."""

    name: str
    make: Callable[..., Any]  # make(identity="ro"|"rw"|"admin", **conf_overrides) -> Adapter
    scratch_count: Callable[[], int]  # rows in the scratch table, read as admin
    sql: dict[str, str] = field(default_factory=dict)
    debug: Callable[[], str] | None = None  # engine state printed when a shared test fails


#: engine name -> (measure, probes). measure(sql) runs the query as the admin and
#: returns what the engine says it read ({"bytes", "rows", "source", ...}); probes are
#: the queries tests/live/test_estimate_accuracy.py compares with the estimate.
ACCURACY: dict[str, tuple[Callable[[str], dict], dict[str, str]]] = {}


def accuracy_probes(
    table: str,
    *,
    id: str = "id",
    cust: str = "customer_id",
    amount: str = "amount",
    date: str = "order_date",
    lit: Callable[[str], str] = lambda d: f"'{d}'",
    day: str = "2026-03-01",
    month: tuple[str, str] = ("2026-03-01", "2026-04-01"),
    key: int = 4242,
) -> dict[str, str]:
    """The same query shapes on every engine: full scan, one column, primary-key point
    lookup, one day, one month, group-by, and a self-join."""
    return {
        "full-scan": f"SELECT * FROM {table}",
        "one-column": f"SELECT sum({amount}) FROM {table}",
        "point-lookup": f"SELECT * FROM {table} WHERE {id} = {key}",
        "one-day": f"SELECT * FROM {table} WHERE {date} = {lit(day)}",
        "one-month": f"SELECT * FROM {table} WHERE {date} >= {lit(month[0])} AND {date} < {lit(month[1])}",
        "group-by": f"SELECT {cust}, sum({amount}) AS total FROM {table} GROUP BY {cust}",
        "self-join": f"SELECT count(*) FROM {table} a JOIN {table} b ON a.{id} = b.{id} WHERE a.{cust} = 7",
    }


def probe_tag() -> str:
    import uuid

    return "stoplog-probe-" + uuid.uuid4().hex[:12]


# ---------------------------------------------------------------- Postgres


@pytest.fixture(scope="session")
def postgres_engine() -> Engine:
    _require_live()
    import psycopg

    from stoplog.adapters.postgres import PostgresAdapter
    from stoplog.config import PostgresConnection

    port = int(os.environ.get("STOPLOG_LIVE_PG_PORT", "15432"))

    def admin():
        return psycopg.connect(
            host=HOST, port=port, user="postgres", password=ADMIN_PASSWORD, dbname="postgres", autocommit=True
        )

    conn = _wait(admin, "postgres")
    for stmt in [
        "DROP SCHEMA IF EXISTS stoplog_test CASCADE",
        "CREATE SCHEMA stoplog_test",
        "CREATE TABLE stoplog_test.orders AS SELECT g AS id, g % 100 AS customer_id, (g % 977)::numeric(10,2) AS amount, "
        "DATE '2026-01-01' + (g % 300) AS order_date FROM generate_series(1, 200000) g",
        "ALTER TABLE stoplog_test.orders ADD PRIMARY KEY (id)",
        "CREATE TABLE stoplog_test.customers AS SELECT g AS customer_id, 'name ' || g AS name, 'c' || g || '@example.com' AS email FROM generate_series(1, 100) g",
        "CREATE TABLE stoplog_test.users_pii AS SELECT g AS customer_id, lpad(g::text, 9, '0') AS ssn FROM generate_series(1, 100) g",
        "CREATE TABLE stoplog_test.scratch (x int)",
        "CREATE SEQUENCE stoplog_test.seq",
        "ANALYZE stoplog_test.orders",
        "ANALYZE stoplog_test.customers",
        "ANALYZE stoplog_test.users_pii",
    ]:
        conn.execute(stmt)
    for role, pw in (("stoplog_ro", RO_PASSWORD), ("stoplog_rw", RW_PASSWORD)):
        exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
        if not exists:
            conn.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{pw}'")
        conn.execute(f"GRANT USAGE ON SCHEMA stoplog_test TO {role}")
    conn.execute("GRANT SELECT ON ALL TABLES IN SCHEMA stoplog_test TO stoplog_ro")
    conn.execute("GRANT ALL ON ALL TABLES IN SCHEMA stoplog_test TO stoplog_rw")
    conn.execute("GRANT ALL ON ALL SEQUENCES IN SCHEMA stoplog_test TO stoplog_rw")
    conn.execute("GRANT CREATE ON SCHEMA stoplog_test TO stoplog_rw")
    conn.close()

    users = {
        "admin": ("postgres", ADMIN_PASSWORD),
        "ro": ("stoplog_ro", RO_PASSWORD),
        "rw": ("stoplog_rw", RW_PASSWORD),
    }

    def make(identity: str = "ro", **kw):
        user, pw = users[identity]
        conf = PostgresConnection.model_validate(
            {
                "type": "postgres",
                "host": HOST,
                "port": port,
                "dbname": "postgres",
                "user": user,
                "password": pw,
                "schema": "stoplog_test",
                **kw,
            }
        )
        return PostgresAdapter.connect(conf)

    def scratch_count() -> int:
        with admin() as c:
            return c.execute("SELECT count(*) FROM stoplog_test.scratch").fetchone()[0]

    def measure(sql: str) -> dict:
        with admin() as c:
            plan = c.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql).fetchone()[0]
            block = int(c.execute("SELECT current_setting('block_size')").fetchone()[0])
        root = (json.loads(plan) if isinstance(plan, str) else plan)[0]["Plan"]
        blocks = sum(
            int(root.get(k, 0))
            for k in (
                "Shared Hit Blocks",
                "Shared Read Blocks",
                "Local Hit Blocks",
                "Local Read Blocks",
                "Temp Read Blocks",
            )
        )
        return {
            "bytes": blocks * block,
            "blocks": blocks,
            "block_size": block,
            "result_rows": root.get("Actual Rows"),
            "source": "EXPLAIN (ANALYZE, BUFFERS): shared + local + temp blocks read or hit",
        }

    ACCURACY["postgres"] = (measure, accuracy_probes("stoplog_test.orders"))

    return Engine(
        "postgres",
        make,
        scratch_count,
        {
            "big": "SELECT * FROM stoplog_test.orders",
            "small": "SELECT * FROM stoplog_test.customers",
            "many": "SELECT id FROM stoplog_test.orders",
            "slow": "SELECT pg_sleep(30)",
            "write": "INSERT INTO stoplog_test.scratch VALUES (1)",
            "bad": "SELECT FROM WHERE nope",
            "table": "stoplog_test.orders",
            "governed_ok": "SELECT customer_id, sum(amount) AS total FROM orders GROUP BY customer_id ORDER BY customer_id",
            "governed_blocked": "SELECT ssn FROM users_pii",
        },
    )


# ---------------------------------------------------------------- ClickHouse


@pytest.fixture(scope="session")
def clickhouse_engine() -> Engine:
    _require_live()
    import clickhouse_connect

    from stoplog.adapters.clickhouse import ClickHouseAdapter
    from stoplog.config import ClickHouseConnection

    port = int(os.environ.get("STOPLOG_LIVE_CH_PORT", "18123"))

    def admin():
        return clickhouse_connect.get_client(host=HOST, port=port, username="default", password=ADMIN_PASSWORD)

    c = _wait(admin, "clickhouse")
    for stmt in [
        "DROP DATABASE IF EXISTS stoplog_test SYNC",
        "CREATE DATABASE stoplog_test",
        "CREATE TABLE stoplog_test.orders (id UInt64, customer_id UInt32, amount Float64, order_date Date) "
        "ENGINE = MergeTree PARTITION BY toYYYYMM(order_date) ORDER BY (order_date, id)",
        "INSERT INTO stoplog_test.orders SELECT number, number % 100, number % 977, toDate('2026-01-01') + number % 300 FROM numbers(2000000)",
        "CREATE TABLE stoplog_test.customers (customer_id UInt32, name String, email String) ENGINE = MergeTree ORDER BY customer_id",
        "INSERT INTO stoplog_test.customers SELECT number, concat('name ', toString(number)), concat('c', toString(number), '@example.com') FROM numbers(100)",
        "CREATE TABLE stoplog_test.users_pii (customer_id UInt32, ssn String) ENGINE = MergeTree ORDER BY customer_id",
        "INSERT INTO stoplog_test.users_pii SELECT number, leftPad(toString(number), 9, '0') FROM numbers(100)",
        "CREATE TABLE stoplog_test.scratch (x Int32) ENGINE = MergeTree ORDER BY x",
        "CREATE TABLE stoplog_test.mem (x Int32) ENGINE = Memory",
        "CREATE VIEW stoplog_test.orders_view AS SELECT id, amount, order_date FROM stoplog_test.orders",
        "DROP USER IF EXISTS stoplog_ro",
        "DROP USER IF EXISTS stoplog_rw",
        f"CREATE USER stoplog_ro IDENTIFIED BY '{RO_PASSWORD}'",
        f"CREATE USER stoplog_rw IDENTIFIED BY '{RW_PASSWORD}'",
        "GRANT SELECT ON stoplog_test.* TO stoplog_ro",
        "GRANT SELECT, INSERT, ALTER, CREATE TABLE, DROP TABLE, TRUNCATE ON stoplog_test.* TO stoplog_rw",
    ]:
        c.command(stmt)
    c.close()

    users = {"admin": ("default", ADMIN_PASSWORD), "ro": ("stoplog_ro", RO_PASSWORD), "rw": ("stoplog_rw", RW_PASSWORD)}

    def make(identity: str = "ro", **kw):
        user, pw = users[identity]
        conf = ClickHouseConnection.model_validate(
            {
                "type": "clickhouse",
                "host": HOST,
                "port": port,
                "username": user,
                "password": pw,
                "database": "stoplog_test",
                **kw,
            }
        )
        return ClickHouseAdapter.connect(conf)

    def scratch_count() -> int:
        a = admin()
        try:
            return int(a.query("SELECT count() FROM stoplog_test.scratch").result_rows[0][0])
        finally:
            a.close()

    def measure(sql: str) -> dict:
        tag = probe_tag()
        a = admin()
        try:
            a.query(f"/* {tag} */ {sql}")
            a.command("SYSTEM FLUSH LOGS")
            cols = ["read_rows", "read_bytes", "compressed", "selected_rows", "selected_bytes", "selected_marks"]
            r = a.query(
                "SELECT read_rows, read_bytes, ProfileEvents['ReadCompressedBytes'], ProfileEvents['SelectedRows'], "
                "ProfileEvents['SelectedBytes'], ProfileEvents['SelectedMarks'] FROM system.query_log "
                f"WHERE type = 'QueryFinish' AND query LIKE '%{tag}%' AND query NOT LIKE '%system.query_log%' "
                "ORDER BY event_time DESC LIMIT 1"
            ).result_rows
        finally:
            a.close()
        if not r:
            raise RuntimeError(f"no query_log entry for {tag}")
        d = dict(zip(cols, (int(v) for v in r[0])))
        return {
            "bytes": d["read_bytes"],
            "rows": d["read_rows"],
            **d,
            "source": "system.query_log: read_bytes (uncompressed, as max_bytes_to_read counts)",
        }

    ACCURACY["clickhouse"] = (measure, accuracy_probes("stoplog_test.orders"))

    return Engine(
        "clickhouse",
        make,
        scratch_count,
        {
            "big": "SELECT * FROM stoplog_test.orders",
            "small": "SELECT * FROM stoplog_test.customers",
            "many": "SELECT id FROM stoplog_test.orders",
            # sleepEachRow sleeps per row of each block; about 2.6 s per 65k-row block.
            "slow": "SELECT max(id + sleepEachRow(0.00004)) FROM stoplog_test.orders",
            "write": "INSERT INTO stoplog_test.scratch VALUES (1)",
            "bad": "SELECT FROM WHERE nope",
            "table": "stoplog_test.orders",
            "governed_ok": "SELECT customer_id, sum(amount) AS total FROM orders WHERE order_date >= '2026-03-01' GROUP BY customer_id ORDER BY customer_id",
            "governed_blocked": "SELECT ssn FROM users_pii",
        },
    )


# ---------------------------------------------------------------- Trino


@pytest.fixture(scope="session")
def trino_engine() -> Engine:
    _require_live()
    import trino

    from stoplog.adapters.trino import TrinoAdapter
    from stoplog.config import TrinoConnection

    port = int(os.environ.get("STOPLOG_LIVE_TRINO_PORT", "18080"))

    def run_admin(sql: str):
        conn = trino.dbapi.connect(host=HOST, port=port, user="admin")
        cur = conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        conn.close()
        return rows

    _wait(lambda: run_admin("SELECT count(*) FROM tpch.tiny.nation"), "trino", timeout=180)
    for stmt in [
        "CREATE SCHEMA IF NOT EXISTS memory.stoplog_test",
        "DROP TABLE IF EXISTS memory.stoplog_test.scratch",
        "CREATE TABLE memory.stoplog_test.scratch (x integer)",
        "DROP TABLE IF EXISTS memory.stoplog_test.mem_orders",
        "CREATE TABLE memory.stoplog_test.mem_orders AS SELECT * FROM tpch.sf1.orders WHERE orderkey <= 2000000",
        # Storage-backed tables, whose scans report the bytes read from files: two large
        # files, one small file per month, and one with row-level deletes.
        "CREATE SCHEMA IF NOT EXISTS lake.stoplog_test",
        "DROP TABLE IF EXISTS lake.stoplog_test.orders",
        "CREATE TABLE lake.stoplog_test.orders AS SELECT * FROM tpch.sf1.orders",
        "DROP TABLE IF EXISTS lake.stoplog_test.orders_p",
        "CREATE TABLE lake.stoplog_test.orders_p WITH (partitioning = ARRAY['month(orderdate)']) AS "
        "SELECT * FROM tpch.sf1.orders",
        "DROP TABLE IF EXISTS lake.stoplog_test.orders_d",
        "CREATE TABLE lake.stoplog_test.orders_d AS SELECT * FROM tpch.sf1.orders WHERE orderkey < 1000000",
        "DELETE FROM lake.stoplog_test.orders_d WHERE custkey % 7 = 1",
        "DELETE FROM lake.stoplog_test.orders_d WHERE custkey % 11 = 1",
        "CREATE SCHEMA IF NOT EXISTS hive.stoplog_test",
        "DROP TABLE IF EXISTS hive.stoplog_test.orders_p",
        "CREATE TABLE hive.stoplog_test.orders_p WITH (partitioned_by = ARRAY['m']) AS SELECT orderkey, custkey, "
        "totalprice, comment, orderdate, CAST(year(orderdate) * 100 + month(orderdate) AS integer) AS m "
        "FROM tpch.sf1.orders",
        "ANALYZE hive.stoplog_test.orders_p",
    ]:
        run_admin(stmt)

    def make(identity: str = "ro", **kw):
        user = {"admin": "admin", "ro": "stoplog_ro", "rw": "stoplog_rw"}[identity]
        conf = TrinoConnection.model_validate(
            {"type": "trino", "host": HOST, "port": port, "user": user, "catalog": "tpch", "schema": "tiny", **kw}
        )
        return TrinoAdapter.connect(conf)

    def scratch_count() -> int:
        return int(run_admin("SELECT count(*) FROM memory.stoplog_test.scratch")[0][0])

    def measure(sql: str) -> dict:
        conn = trino.dbapi.connect(host=HOST, port=port, user="admin")
        try:
            cur = conn.cursor()
            cur.execute(sql)
            cur.fetchall()
            st = dict(cur.stats or {})
        finally:
            conn.close()
        st.pop("rootStage", None)
        return {
            "bytes": int(st.get("physicalInputBytes") or st.get("processedBytes") or 0),
            "rows": st.get("processedRows"),
            "stats": st,
            "source": "query stats: physicalInputBytes, else processedBytes",
        }

    def trino_probes(table: str) -> dict[str, str]:
        return accuracy_probes(
            table,
            id="orderkey",
            cust="custkey",
            amount="totalprice",
            date="orderdate",
            lit=lambda d: f"DATE '{d}'",
            day="1995-03-01",
            month=("1995-03-01", "1995-04-01"),
        )

    lake, hive = "lake.stoplog_test", "hive.stoplog_test"
    probes = trino_probes("tpch.tiny.orders")  # generated data: no input bytes to compare with
    for label, table in (
        ("iceberg", f"{lake}.orders"),
        ("iceberg-partitioned", f"{lake}.orders_p"),
        ("iceberg-deletes", f"{lake}.orders_d"),
        ("hive-partitioned", f"{hive}.orders_p"),
    ):
        probes.update({f"{label}-{k}": v for k, v in trino_probes(table).items()})
        probes[f"{label}-count"] = f"SELECT count(*) FROM {table}"
        # Aggregated, so the client does not fetch millions of rows.
        probes[f"{label}-two-columns-union"] = (
            f"SELECT sum(x) FROM (SELECT orderkey AS x FROM {table} UNION ALL SELECT custkey FROM {table}) AS u"
        )
        probes[f"{label}-full-scan"] = (
            f"SELECT max(orderkey), max(custkey), max(totalprice), max(comment), max(orderdate) FROM {table}"
        )
    probes["hive-partitioned-one-partition"] = f"SELECT custkey FROM {hive}.orders_p WHERE m = 199503"
    ACCURACY["trino"] = (measure, probes)

    return Engine(
        "trino",
        make,
        scratch_count,
        {
            "big": "SELECT * FROM tpch.sf1.orders",
            "small": "SELECT * FROM tpch.tiny.nation",
            "many": "SELECT orderkey FROM tpch.tiny.orders",
            "slow": "SELECT count(*) FROM tpch.sf1000.lineitem WHERE comment LIKE '%stoplog%'",
            "write": "INSERT INTO memory.stoplog_test.scratch VALUES (1)",
            "bad": "SELECT FROM WHERE nope",
            "table": "tpch.tiny.orders",
            "governed_ok": "SELECT custkey, sum(totalprice) AS total FROM orders GROUP BY custkey ORDER BY custkey",
            "governed_blocked": "SELECT name, phone FROM customer",
        },
    )


# ---------------------------------------------------------------- MySQL / MariaDB


def _mysql_engine(name: str, port_env: str, default_port: str) -> Engine:
    _require_live()
    import pymysql

    from stoplog.adapters.mysql import MySQLAdapter
    from stoplog.config import MySQLConnection

    port = int(os.environ.get(port_env, default_port))

    def admin():
        return pymysql.connect(host=HOST, port=port, user="root", password=ADMIN_PASSWORD, autocommit=True)

    conn = _wait(admin, name, timeout=180)
    cur = conn.cursor()
    digits = "(SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)"
    for stmt in [
        "DROP DATABASE IF EXISTS stoplog_test",
        "CREATE DATABASE stoplog_test",
        "CREATE TABLE stoplog_test.orders (id INT PRIMARY KEY, customer_id INT, amount DECIMAL(10,2), order_date DATE, KEY (order_date))",
        f"INSERT INTO stoplog_test.orders SELECT n, n % 100, n % 977, DATE '2026-01-01' + INTERVAL (n % 300) DAY FROM "
        f"(SELECT a.d + 10*b.d + 100*c.d + 1000*e.d + 10000*f.d + 1 AS n FROM {digits} a, {digits} b, {digits} c, {digits} e, {digits} f) s",
        "CREATE TABLE stoplog_test.customers (customer_id INT PRIMARY KEY, name VARCHAR(50), email VARCHAR(100))",
        "INSERT INTO stoplog_test.customers SELECT id, CONCAT('name ', id), CONCAT('c', id, '@example.com') FROM stoplog_test.orders WHERE id <= 100",
        "CREATE TABLE stoplog_test.users_pii (customer_id INT PRIMARY KEY, ssn CHAR(9))",
        "INSERT INTO stoplog_test.users_pii SELECT id, LPAD(id, 9, '0') FROM stoplog_test.orders WHERE id <= 100",
        "CREATE TABLE stoplog_test.scratch (x INT)",
        # Skewed and wide: one date holds a tenth of the rows, so MySQL's per-key row
        # guess (the average) is 30x low for it; 100-byte rows make full scans re-read pages.
        "CREATE TABLE stoplog_test.skewed (id INT PRIMARY KEY, d DATE, pad CHAR(100), KEY (d))",
        "INSERT INTO stoplog_test.skewed SELECT id, IF(id % 10 = 0, DATE '2026-06-01', "
        "DATE '2026-01-01' + INTERVAL (id % 300) DAY), 'x' FROM stoplog_test.orders",
        "ANALYZE TABLE stoplog_test.orders, stoplog_test.customers, stoplog_test.users_pii, stoplog_test.skewed",
        "DROP USER IF EXISTS 'stoplog_ro'@'%'",
        "DROP USER IF EXISTS 'stoplog_rw'@'%'",
        "DROP ROLE IF EXISTS 'stoplog_writer'",
        f"CREATE USER 'stoplog_ro'@'%' IDENTIFIED BY '{RO_PASSWORD}'",
        f"CREATE USER 'stoplog_rw'@'%' IDENTIFIED BY '{RW_PASSWORD}'",
        "GRANT SELECT, SHOW VIEW ON stoplog_test.* TO 'stoplog_ro'@'%'",
        # The writer gets its write privileges through a role, to exercise role expansion.
        "CREATE ROLE 'stoplog_writer'",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON stoplog_test.* TO 'stoplog_writer'",
        "GRANT 'stoplog_writer' TO 'stoplog_rw'@'%'",
        "SET DEFAULT ROLE 'stoplog_writer' TO 'stoplog_rw'@'%'"
        if name == "mysql"
        else "SET DEFAULT ROLE stoplog_writer FOR 'stoplog_rw'@'%'",
    ]:
        cur.execute(stmt)
    conn.close()

    users = {"admin": ("root", ADMIN_PASSWORD), "ro": ("stoplog_ro", RO_PASSWORD), "rw": ("stoplog_rw", RW_PASSWORD)}

    def make(identity: str = "ro", **kw):
        user, pw = users[identity]
        conf = MySQLConnection.model_validate(
            {
                "type": "mysql",
                "host": HOST,
                "port": port,
                "user": user,
                "password": pw,
                "database": "stoplog_test",
                **kw,
            }
        )
        return MySQLAdapter.connect(conf)

    def scratch_count() -> int:
        c = admin()
        try:
            cur = c.cursor()
            cur.execute("SELECT count(*) FROM stoplog_test.scratch")
            return int(cur.fetchone()[0])
        finally:
            c.close()

    def table_pages(cur, sql: str) -> int:
        """Distinct pages the query's tables hold now: ANALYZE (fresh sizes), then
        DATA_LENGTH + INDEX_LENGTH. No plan can touch more distinct pages than that."""
        import sqlglot
        from sqlglot import exp

        names = sorted({t.name for t in sqlglot.parse_one(sql, read="mysql").find_all(exp.Table) if t.name})
        cur.execute("ANALYZE TABLE " + ", ".join(f"stoplog_test.{n}" for n in names))
        cur.fetchall()
        marks = ", ".join(["%s"] * len(names))
        cur.execute(
            "SELECT COALESCE(SUM(CEIL((data_length + index_length) / @@innodb_page_size)), 0) FROM "
            f"information_schema.tables WHERE table_schema = 'stoplog_test' AND table_name IN ({marks})",
            tuple(names),
        )
        return int(cur.fetchone()[0] or 0)

    def measure(sql: str) -> dict:
        c = admin()
        try:
            cur = c.cursor()
            if name == "mysql":
                cur.execute("SET SESSION information_schema_stats_expiry = 0")
            cur.execute(
                "SELECT AVG_ROW_LENGTH, DATA_LENGTH, TABLE_ROWS FROM information_schema.tables "
                "WHERE table_schema = 'stoplog_test' AND table_name = 'orders'"
            )
            avg, data_length, table_rows = (int(v or 0) for v in cur.fetchone())

            def requests() -> int:
                cur.execute("SHOW GLOBAL STATUS LIKE 'Innodb_buffer_pool_read_requests'")
                return int(cur.fetchone()[1])

            # The counter is server-wide, and InnoDB's background work (purge, statistics)
            # reads pages too: 584,838 in 0.1 s after a large DELETE, with no query running.
            # So wait until it is quiet, and keep the lower of two runs: noise only adds.
            runs = []
            for _ in range(2):
                deadline = time.monotonic() + 30
                before = requests()
                while time.monotonic() < deadline:
                    time.sleep(0.2)
                    before, last = requests(), before
                    if before == last:
                        break
                cur.execute("FLUSH STATUS")
                cur.execute(sql)
                cur.fetchall()
                cur.execute("SHOW SESSION STATUS LIKE 'Handler_read%'")
                handler = {k: int(v) for k, v in cur.fetchall()}
                runs.append(requests() - before)
            pages = min(runs)
            ceiling = table_pages(cur, sql)
        finally:
            c.close()
        cur_page = 16384
        rows = sum(v for k, v in handler.items() if k != "Handler_read_first")
        # Distinct pages read are at most both the logical page reads (a page read twice
        # counts twice there) and the pages the tables hold.
        distinct = min(pages, ceiling)
        return {
            "bytes": distinct * cur_page,
            "logical_page_reads": pages,
            "table_pages": ceiling,
            "rows": rows,
            "avg_row_length": avg,
            "data_length": data_length,
            "table_rows": table_rows,
            "handler": handler,
            "buffer_pool_page_requests": pages,
            "source": "distinct pages read, at most min(Innodb_buffer_pool_read_requests, the tables' pages after "
            "ANALYZE) x 16 KiB",
        }

    in_list = ", ".join(f"DATE '2026-01-01' + INTERVAL {i} DAY" for i in range(250))
    ACCURACY[name] = (
        measure,
        {
            **accuracy_probes("stoplog_test.orders"),
            "skewed-hot-key": "SELECT * FROM stoplog_test.skewed WHERE d = DATE '2026-06-01'",
            "skewed-forced-index": "SELECT * FROM stoplog_test.skewed FORCE INDEX (d) WHERE d = DATE '2026-06-01'",
            "skewed-long-in-list": f"SELECT * FROM stoplog_test.skewed FORCE INDEX (d) WHERE d IN ({in_list}, DATE '2026-06-01')",
            "skewed-join": "SELECT count(*) FROM stoplog_test.orders o JOIN stoplog_test.skewed s ON s.d = o.order_date "
            "WHERE o.id IN (152, 153, 154)",
            "wide-full-scan": "SELECT * FROM stoplog_test.skewed",
        },
    )

    return Engine(
        name,
        make,
        scratch_count,
        {
            "big": "SELECT * FROM stoplog_test.orders",
            "small": "SELECT * FROM stoplog_test.customers",
            "many": "SELECT id FROM stoplog_test.orders",
            # Not BENCHMARK(): MariaDB stops it at max_statement_time but reports success (returns 0).
            "slow": "SELECT count(*) FROM stoplog_test.orders a, stoplog_test.orders b WHERE a.amount + b.amount > 3000",
            "write": "INSERT INTO stoplog_test.scratch VALUES (1)",
            "bad": "SELECT FROM WHERE nope",
            "table": "stoplog_test.orders",
            "governed_ok": "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY customer_id",
            "governed_blocked": "SELECT ssn FROM users_pii",
        },
    )


@pytest.fixture(scope="session")
def mysql_engine() -> Engine:
    return _mysql_engine("mysql", "STOPLOG_LIVE_MYSQL_PORT", "13306")


@pytest.fixture(scope="session")
def mariadb_engine() -> Engine:
    return _mysql_engine("mariadb", "STOPLOG_LIVE_MARIADB_PORT", "13307")


# ---------------------------------------------------------------- SQL Server


MSSQL_ADMIN_PASSWORD = "Stoplog-admin1"  # SQL Server enforces a complex sa password


@pytest.fixture(scope="session")
def sqlserver_engine() -> Engine:
    _require_live()
    import mssql_python

    from stoplog.adapters.sqlserver import SQLServerAdapter
    from stoplog.config import SQLServerConnection

    port = int(os.environ.get("STOPLOG_LIVE_MSSQL_PORT", "11433"))

    def admin(db: str = "master"):
        return mssql_python.connect(
            f"Server={HOST},{port};UID=sa;PWD={MSSQL_ADMIN_PASSWORD};Database={db};Encrypt=yes;TrustServerCertificate=yes",
            autocommit=True,
        )

    conn = _wait(admin, "sqlserver", timeout=180)
    cur = conn.cursor()
    cur.execute(
        "IF DB_ID('stoplog') IS NOT NULL BEGIN ALTER DATABASE stoplog SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE stoplog END"
    )
    cur.execute("CREATE DATABASE stoplog")
    for login in ("stoplog_ro", "stoplog_rw"):
        cur.execute(f"IF SUSER_ID('{login}') IS NOT NULL DROP LOGIN {login}")
    cur.execute(f"CREATE LOGIN stoplog_ro WITH PASSWORD = '{RO_PASSWORD}', CHECK_POLICY = OFF")
    cur.execute(f"CREATE LOGIN stoplog_rw WITH PASSWORD = '{RW_PASSWORD}', CHECK_POLICY = OFF")
    conn.close()
    conn = admin("stoplog")
    cur = conn.cursor()
    for stmt in [
        "CREATE SCHEMA stoplog_test",
        "CREATE TABLE stoplog_test.orders (id INT PRIMARY KEY, customer_id INT, amount DECIMAL(10,2), order_date DATE)",
        "WITH n AS (SELECT TOP 200000 ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS g FROM sys.all_objects a CROSS JOIN sys.all_objects b) "
        "INSERT INTO stoplog_test.orders SELECT g, g % 100, g % 977, DATEADD(day, g % 300, '2026-01-01') FROM n",
        "CREATE TABLE stoplog_test.customers (customer_id INT PRIMARY KEY, name NVARCHAR(50), email NVARCHAR(100))",
        "INSERT INTO stoplog_test.customers SELECT id, CONCAT('name ', id), CONCAT('c', id, '@example.com') FROM stoplog_test.orders WHERE id <= 100",
        "CREATE TABLE stoplog_test.users_pii (customer_id INT PRIMARY KEY, ssn CHAR(9))",
        "INSERT INTO stoplog_test.users_pii SELECT id, RIGHT('000000000' + CAST(id AS VARCHAR(9)), 9) FROM stoplog_test.orders WHERE id <= 100",
        "CREATE TABLE stoplog_test.scratch (x INT)",
        "CREATE SEQUENCE stoplog_test.seq START WITH 1",
        "UPDATE STATISTICS stoplog_test.orders",
        "UPDATE STATISTICS stoplog_test.customers",
        "CREATE USER stoplog_ro FOR LOGIN stoplog_ro WITH DEFAULT_SCHEMA = stoplog_test",
        "CREATE USER stoplog_rw FOR LOGIN stoplog_rw WITH DEFAULT_SCHEMA = stoplog_test",
        "ALTER ROLE db_datareader ADD MEMBER stoplog_ro",
        "GRANT SHOWPLAN TO stoplog_ro",
        "ALTER ROLE db_datareader ADD MEMBER stoplog_rw",
        "ALTER ROLE db_datawriter ADD MEMBER stoplog_rw",
        "GRANT SHOWPLAN TO stoplog_rw",
        "GRANT UPDATE ON stoplog_test.seq TO stoplog_rw",
    ]:
        cur.execute(stmt)
    conn.close()

    users = {
        "admin": ("sa", MSSQL_ADMIN_PASSWORD),
        "ro": ("stoplog_ro", RO_PASSWORD),
        "rw": ("stoplog_rw", RW_PASSWORD),
    }

    def make(identity: str = "ro", **kw):
        user, pw = users[identity]
        conf = SQLServerConnection.model_validate(
            {
                "type": "sqlserver",
                "host": HOST,
                "port": port,
                "database": "stoplog",
                "user": user,
                "password": pw,
                "schema": "stoplog_test",
                "trust_server_certificate": True,
                **kw,
            }
        )
        return SQLServerAdapter.connect(conf)

    def scratch_count() -> int:
        c = admin("stoplog")
        try:
            cur = c.cursor()
            cur.execute("SELECT count(*) FROM stoplog_test.scratch")
            return int(cur.fetchone()[0])
        finally:
            c.close()

    def measure(sql: str) -> dict:
        # Auto-parameterized queries lose their comments in the plan cache, so read the
        # session's own counters before and after instead.
        c = admin("stoplog")
        counters = "SELECT logical_reads, reads FROM sys.dm_exec_sessions WHERE session_id = @@SPID"
        try:
            cur = c.cursor()
            # Run once first, so compiling (which reads catalog pages) is not counted, and
            # subtract what reading the counters itself costs.
            cur.execute(sql)
            cur.fetchall()
            cur.execute(counters)
            l0, p0 = (int(v) for v in cur.fetchone())
            cur.execute(sql)
            nrows = len(cur.fetchall())
            cur.execute(counters)
            l1, p1 = (int(v) for v in cur.fetchone())
            cur.execute(counters)
            l2, _ = (int(v) for v in cur.fetchone())
        finally:
            c.close()
        logical = (l1 - l0) - (l2 - l1)
        source = "sys.dm_exec_sessions: logical_reads delta x 8 KiB"
        # The plan cache has the query's own count when it was not auto-parameterized; the
        # session delta also counts fetching a large result (a 721-page scan showed 744).
        tag = probe_tag()
        c = admin("stoplog")
        try:
            cur = c.cursor()
            cur.execute(f"/* {tag} */ {sql}")
            cur.fetchall()
            cur.execute(
                "SELECT TOP 1 qs.last_logical_reads FROM sys.dm_exec_query_stats qs CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) t "
                "WHERE t.text LIKE ? ORDER BY qs.last_execution_time DESC",
                (f"%{tag}%",),
            )
            r = cur.fetchone()
        finally:
            c.close()
        if r:
            logical, source = int(r[0]), "sys.dm_exec_query_stats: last_logical_reads x 8 KiB"
        return {
            "bytes": logical * 8192,
            "logical_reads": logical,
            "physical_reads": p1 - p0,
            "result_rows": nrows,
            "session_delta_reads": (l1 - l0) - (l2 - l1),
            "source": source,
        }

    ACCURACY["sqlserver"] = (measure, accuracy_probes("stoplog_test.orders"))

    return Engine(
        "sqlserver",
        make,
        scratch_count,
        {
            "big": "SELECT * FROM stoplog_test.orders",
            "small": "SELECT * FROM stoplog_test.customers",
            "many": "SELECT id FROM stoplog_test.orders",
            "slow": "SELECT count(*) FROM stoplog_test.orders a, stoplog_test.orders b WHERE a.amount + b.amount > 3000",
            "write": "INSERT INTO stoplog_test.scratch VALUES (1)",
            "bad": "SELECT FROM WHERE nope",
            "table": "stoplog_test.orders",
            "governed_ok": "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY customer_id",
            "governed_blocked": "SELECT ssn FROM users_pii",
        },
    )


# ---------------------------------------------------------------- Oracle


@pytest.fixture(scope="session")
def oracle_engine() -> Engine:
    _require_live()
    import oracledb

    from stoplog.adapters.oracle import OracleAdapter
    from stoplog.config import OracleConnection

    port = int(os.environ.get("STOPLOG_LIVE_ORACLE_PORT", "11521"))
    dsn = f"{HOST}:{port}/FREEPDB1"

    def admin():
        return oracledb.connect(user="system", password=ADMIN_PASSWORD, dsn=dsn)

    conn = _wait(admin, "oracle", timeout=300)
    cur = conn.cursor()
    for user in ("stoplog_test", "stoplog_ro", "stoplog_rw"):
        cur.execute("SELECT count(*) FROM all_users WHERE username = :u", {"u": user.upper()})
        if cur.fetchone()[0]:
            cur.execute(f"DROP USER {user} CASCADE")
    for stmt in [
        "CREATE USER stoplog_test NO AUTHENTICATION QUOTA UNLIMITED ON users",
        "CREATE TABLE stoplog_test.orders (id NUMBER PRIMARY KEY, customer_id NUMBER, amount NUMBER(10,2), order_date DATE)",
        "INSERT INTO stoplog_test.orders SELECT level, MOD(level, 100), MOD(level, 977), DATE '2026-01-01' + MOD(level, 300) FROM dual CONNECT BY level <= 200000",
        "CREATE TABLE stoplog_test.customers AS SELECT id AS customer_id, 'name ' || id AS name, 'c' || id || '@example.com' AS email FROM stoplog_test.orders WHERE id <= 100",
        "CREATE TABLE stoplog_test.users_pii AS SELECT id AS customer_id, LPAD(id, 9, '0') AS ssn FROM stoplog_test.orders WHERE id <= 100",
        "CREATE TABLE stoplog_test.scratch (x NUMBER)",
        "CREATE SEQUENCE stoplog_test.seq",
        "BEGIN DBMS_STATS.GATHER_SCHEMA_STATS('STOPLOG_TEST'); END;",
        f'CREATE USER stoplog_ro IDENTIFIED BY "{RO_PASSWORD}"',
        f'CREATE USER stoplog_rw IDENTIFIED BY "{RW_PASSWORD}" QUOTA 10M ON users',
        "GRANT CREATE SESSION TO stoplog_ro",
        "GRANT CREATE SESSION, CREATE TABLE TO stoplog_rw",
        *[f"GRANT SELECT ON stoplog_test.{t} TO stoplog_ro" for t in ("orders", "customers", "users_pii", "scratch")],
        *[f"GRANT SELECT ON stoplog_test.{t} TO stoplog_rw" for t in ("orders", "customers", "users_pii")],
        "GRANT SELECT, INSERT, UPDATE, DELETE ON stoplog_test.scratch TO stoplog_rw",
        "GRANT SELECT ON stoplog_test.seq TO stoplog_rw",
    ]:
        cur.execute(stmt)
    conn.commit()
    conn.close()

    users = {"admin": ("system", ADMIN_PASSWORD), "ro": ("stoplog_ro", RO_PASSWORD), "rw": ("stoplog_rw", RW_PASSWORD)}

    def make(identity: str = "ro", **kw):
        user, pw = users[identity]
        conf = OracleConnection.model_validate(
            {
                "type": "oracle",
                "host": HOST,
                "port": port,
                "service_name": "FREEPDB1",
                "user": user,
                "password": pw,
                "schema": "stoplog_test",
                **kw,
            }
        )
        return OracleAdapter.connect(conf)

    def scratch_count() -> int:
        c = admin()
        try:
            cur = c.cursor()
            cur.execute("SELECT count(*) FROM stoplog_test.scratch")
            return int(cur.fetchone()[0])
        finally:
            c.close()

    def measure(sql: str) -> dict:
        tag = probe_tag()
        c = admin()
        try:
            cur = c.cursor()
            # One fetch round trip: each extra fetch call re-gets the current block.
            cur.arraysize = cur.prefetchrows = 500_000
            cur.execute(f"/* {tag} */ {sql}")
            cur.fetchall()
            cur.execute("SELECT value FROM v$parameter WHERE name = 'db_block_size'")
            block = int(cur.fetchone()[0])
            cur.execute(
                "SELECT buffer_gets, disk_reads, rows_processed, executions FROM v$sql "
                "WHERE sql_text LIKE :t ORDER BY last_active_time DESC",
                {"t": f"%{tag}%"},
            )
            r = cur.fetchone()
        finally:
            c.close()
        if not r:
            raise RuntimeError(f"no v$sql entry for {tag}")
        gets, disk, rows, execs = (int(v or 0) for v in r)
        return {
            "bytes": gets * block,
            "buffer_gets": gets,
            "disk_reads": disk,
            "result_rows": rows,
            "executions": execs,
            "block_size": block,
            "source": "v$sql: buffer_gets x db_block_size",
        }

    ACCURACY["oracle"] = (measure, accuracy_probes("stoplog_test.orders", lit=lambda d: f"DATE '{d}'"))

    return Engine(
        "oracle",
        make,
        scratch_count,
        {
            "big": "SELECT * FROM stoplog_test.orders",
            "small": "SELECT * FROM stoplog_test.customers",
            "many": "SELECT id FROM stoplog_test.orders",
            "slow": "SELECT count(*) FROM stoplog_test.orders a, stoplog_test.orders b WHERE a.amount + b.amount > 3000",
            "write": "INSERT INTO stoplog_test.scratch VALUES (1)",
            "bad": "SELECT FROM WHERE nope",
            "table": "stoplog_test.orders",
            "governed_ok": "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY customer_id",
            "governed_blocked": "SELECT ssn FROM users_pii",
        },
    )


# ---------------------------------------------------------------- StarRocks


@pytest.fixture(scope="session")
def starrocks_engine() -> Engine:
    _require_live()
    import pymysql

    from stoplog.adapters.starrocks import StarRocksAdapter
    from stoplog.config import StarRocksConnection

    port = int(os.environ.get("STOPLOG_LIVE_STARROCKS_PORT", "19030"))

    def admin():
        return pymysql.connect(host=HOST, port=port, user="root", password="", autocommit=True)

    def backend_alive():
        c = admin()
        try:
            cur = c.cursor()
            cur.execute("SHOW BACKENDS")
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            if not rows or str(rows[0][cols.index("Alive")]).lower() != "true":
                raise RuntimeError("no live backend yet")
            return True
        finally:
            c.close()

    _wait(backend_alive, "starrocks", timeout=300)
    conn = admin()
    cur = conn.cursor()
    props = "PROPERTIES('replication_num' = '1')"
    for stmt in [
        "DROP DATABASE IF EXISTS stoplog_test FORCE",
        "CREATE DATABASE stoplog_test",
        f"CREATE TABLE stoplog_test.orders (id INT, customer_id INT, amount DECIMAL(10,2), order_date DATE) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4 {props}",
        "INSERT INTO stoplog_test.orders SELECT generate_series, generate_series % 100, generate_series % 977, date_add('2026-01-01', generate_series % 300) "
        "FROM TABLE(generate_series(1, 200000))",
        # Partitioned by month and bucketed by id, so a filter can prune partitions and tablets.
        f"CREATE TABLE stoplog_test.orders_p (id INT, customer_id INT, amount DECIMAL(10,2), order_date DATE) DUPLICATE KEY(id) "
        f"PARTITION BY date_trunc('month', order_date) DISTRIBUTED BY HASH(id) BUCKETS 4 {props}",
        "INSERT INTO stoplog_test.orders_p SELECT * FROM stoplog_test.orders",
        f"CREATE TABLE stoplog_test.customers (customer_id INT, name VARCHAR(50), email VARCHAR(100)) DUPLICATE KEY(customer_id) DISTRIBUTED BY HASH(customer_id) BUCKETS 1 {props}",
        "INSERT INTO stoplog_test.customers SELECT id, concat('name ', id), concat('c', id, '@example.com') FROM stoplog_test.orders WHERE id <= 100",
        f"CREATE TABLE stoplog_test.users_pii (customer_id INT, ssn VARCHAR(9)) DUPLICATE KEY(customer_id) DISTRIBUTED BY HASH(customer_id) BUCKETS 1 {props}",
        "INSERT INTO stoplog_test.users_pii SELECT id, lpad(CAST(id AS VARCHAR), 9, '0') FROM stoplog_test.orders WHERE id <= 100",
        f"CREATE TABLE stoplog_test.scratch (x INT) DUPLICATE KEY(x) DISTRIBUTED BY HASH(x) BUCKETS 1 {props}",
        # Merge-on-read tables, loaded four times over the same keys: until compaction a
        # scan reads every version (measured: up to 4x the rows the plan counts).
        f"CREATE TABLE stoplog_test.orders_agg (id INT, amount BIGINT SUM) AGGREGATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4 {props}",
        f"CREATE TABLE stoplog_test.orders_uniq (id INT, amount BIGINT, note VARCHAR(40)) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4 {props}",
        *[
            stmt
            for n in range(4)
            for stmt in (
                f"INSERT INTO stoplog_test.orders_agg SELECT id, {n} FROM stoplog_test.orders WHERE id <= 50000",
                f"INSERT INTO stoplog_test.orders_uniq SELECT id, {n}, repeat('n', id % 40) FROM stoplog_test.orders WHERE id <= 50000",
            )
        ],
        # Strings; ANALYZE skips the string columns below, so they stay UNKNOWN.
        f"CREATE TABLE stoplog_test.notes (id INT, body VARCHAR(120), code CHAR(8), at DATETIME) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2 {props}",
        "INSERT INTO stoplog_test.notes SELECT id, repeat('b', 20 + id % 100), 'ab', '2026-01-01 00:00:00' FROM stoplog_test.orders WHERE id <= 40000",
        "DROP USER IF EXISTS stoplog_ro",
        "DROP USER IF EXISTS stoplog_rw",
        "DROP ROLE IF EXISTS stoplog_writer",
        f"CREATE USER stoplog_ro IDENTIFIED BY '{RO_PASSWORD}'",
        f"CREATE USER stoplog_rw IDENTIFIED BY '{RW_PASSWORD}'",
        "GRANT SELECT ON ALL TABLES IN DATABASE stoplog_test TO USER stoplog_ro",
        # The writer gets its write privileges through a role, to exercise role expansion.
        "CREATE ROLE stoplog_writer",
        "GRANT SELECT, INSERT, DELETE, UPDATE ON ALL TABLES IN DATABASE stoplog_test TO ROLE stoplog_writer",
        "GRANT stoplog_writer TO USER stoplog_rw",
        "SET DEFAULT ROLE stoplog_writer TO stoplog_rw",
    ]:
        cur.execute(stmt)

    def stats_ready():
        # Backends report a new tablet's row count to the frontend a few seconds after
        # a load; until then EXPLAIN plans orders as (nearly) empty.
        cur.execute("EXPLAIN COSTS SELECT * FROM stoplog_test.orders")
        if "cardinality: 200000" not in "\n".join(str(r[0]) for r in cur.fetchall()):
            raise RuntimeError("row counts not reported yet")
        return True

    _wait(stats_ready, "starrocks row counts", timeout=180)

    # Collect column statistics only now: an ANALYZE run before the row counts arrive
    # records an empty table, and the optimizer then plans aggregates over orders as free.
    # On a freshly started cluster the statistics service takes a while to come up, and
    # ANALYZE fails until it does, so retry until every table has a successful job.
    tables = ("orders", "orders_p", "customers", "users_pii", "orders_agg", "orders_uniq", "notes")
    # notes: only id and at, so its string columns keep UNKNOWN statistics (planned at 1 byte).
    columns = {"notes": " (id, at)"}

    def analyzed():
        for t in tables:
            cur.execute(f"ANALYZE FULL TABLE stoplog_test.{t}{columns.get(t, '')} WITH SYNC MODE")
            cur.fetchall()
        cur.execute("SHOW ANALYZE STATUS")
        latest: dict[str, tuple[int, str]] = {}
        for r in cur.fetchall():
            if str(r[1]).endswith("stoplog_test") and r[2] in tables and int(r[0]) > latest.get(r[2], (-1, ""))[0]:
                latest[r[2]] = (int(r[0]), f"{r[6]}: {r[-1]}")
        bad = {
            t: latest.get(t, (0, "no job"))[1] for t in tables if not latest.get(t, (0, ""))[1].startswith("SUCCESS")
        }
        if bad:
            time.sleep(4)
            raise RuntimeError(f"ANALYZE not successful yet: {bad}")
        return True

    _wait(analyzed, "starrocks ANALYZE", timeout=300)

    def plan_ready():
        from stoplog.adapters.starrocks import parse_explain_costs

        cur.execute(
            "EXPLAIN COSTS SELECT customer_id, SUM(amount) AS total FROM stoplog_test.orders "
            "GROUP BY customer_id ORDER BY customer_id"
        )
        scans = parse_explain_costs("\n".join(str(r[0]) for r in cur.fetchall()))["scans"]
        if not scans or any((s["rows"] or 0) < 200000 or not s["width"] for s in scans):
            raise RuntimeError(f"aggregate plan not costed yet: {scans}")
        return True

    _wait(plan_ready, "starrocks statistics", timeout=180)
    conn.close()

    users = {"admin": ("root", ""), "ro": ("stoplog_ro", RO_PASSWORD), "rw": ("stoplog_rw", RW_PASSWORD)}

    def make(identity: str = "ro", **kw):
        user, pw = users[identity]
        conf = StarRocksConnection.model_validate(
            {
                "type": "starrocks",
                "host": HOST,
                "port": port,
                "user": user,
                "password": pw,
                "database": "stoplog_test",
                **kw,
            }
        )
        return StarRocksAdapter.connect(conf)

    def scratch_count() -> int:
        c = admin()
        try:
            cur = c.cursor()
            cur.execute("SELECT count(*) FROM stoplog_test.scratch")
            return int(cur.fetchone()[0])
        finally:
            c.close()

    def debug() -> str:
        c = admin()
        out = []
        try:
            cur = c.cursor()
            for q in (
                "EXPLAIN COSTS SELECT customer_id, SUM(amount) AS total FROM stoplog_test.orders GROUP BY customer_id",
                "SHOW DATA FROM stoplog_test.orders",
                "SELECT TABLE_NAME, TABLE_ROWS, DATA_LENGTH FROM information_schema.tables WHERE TABLE_SCHEMA = 'stoplog_test'",
                "SHOW ANALYZE STATUS",
                "SHOW STATS META",
            ):
                try:
                    cur.execute(q)
                    out.append(f"-- {q}\n" + "\n".join(" | ".join(map(str, r)) for r in cur.fetchall()))
                except Exception as e:
                    out.append(f"-- {q}\n{e}")
        finally:
            c.close()
        return "\n".join(out)

    def measure(sql: str) -> dict:
        import re

        c = admin()
        try:
            cur = c.cursor()
            cur.execute("SET enable_profile = true")
            cur.execute(sql)
            cur.fetchall()
            cur.execute("SELECT last_query_id()")
            qid = cur.fetchone()[0]
            profile = ""
            for _ in range(20):
                try:
                    cur.execute(f"SELECT get_query_profile('{qid}')")
                    profile = str(cur.fetchone()[0] or "")
                except Exception:
                    profile = ""
                if "BytesRead" in profile or "RawRowsRead" in profile:
                    break
                time.sleep(0.5)
        finally:
            c.close()
        units = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3}

        def total(name: str) -> int:
            out = 0
            for m in re.finditer(rf"^\s*- {name}: ([\d.]+)\s*([KMG]?B|[KMB])?(?: \((\d+)\))?", profile, re.M):
                out += int(m.group(3)) if m.group(3) else int(float(m.group(1)) * units.get(m.group(2) or "B", 1))
            return out

        lines = [ln.strip() for ln in profile.splitlines() if re.search(r"BytesRead|RowsRead|CompressedBytes", ln)]
        return {
            "bytes": total("BytesRead"),
            "rows": total("RawRowsRead"),
            "query_id": qid,
            "profile_lines": lines[:40],
            "source": "query profile: BytesRead (rows: RawRowsRead)",
        }

    ACCURACY["starrocks"] = (
        measure,
        {
            **accuracy_probes("stoplog_test.orders"),
            **{
                f"partitioned-{k}": v
                for k, v in accuracy_probes("stoplog_test.orders_p").items()
                if k in ("point-lookup", "one-day", "one-month")
            },
            "aggregate-key-full-scan": "SELECT * FROM stoplog_test.orders_agg",
            "aggregate-key-point-lookup": "SELECT * FROM stoplog_test.orders_agg WHERE id = 4242",
            "unique-key-full-scan": "SELECT * FROM stoplog_test.orders_uniq",
            "unique-key-one-column": "SELECT max(note) FROM stoplog_test.orders_uniq",
            "strings-full-scan": "SELECT * FROM stoplog_test.notes",
            "strings-one-column": "SELECT max(code) FROM stoplog_test.notes",
        },
    )

    return Engine(
        "starrocks",
        make,
        scratch_count,
        debug=debug,
        sql={
            "big": "SELECT * FROM stoplog_test.orders",
            "small": "SELECT * FROM stoplog_test.customers",
            "many": "SELECT id FROM stoplog_test.orders",
            "slow": "SELECT count(*) FROM stoplog_test.orders a, stoplog_test.orders b WHERE a.amount + b.amount > 3000",
            "write": "INSERT INTO stoplog_test.scratch VALUES (1)",
            "bad": "SELECT FROM WHERE nope",
            "table": "stoplog_test.orders",
            "governed_ok": "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY customer_id",
            "governed_blocked": "SELECT ssn FROM users_pii",
        },
    )


# ---------------------------------------------------------------- Dremio


DREMIO_ADMIN_PASSWORD = "stoplog-admin1"  # Dremio wants a digit in every password
DREMIO_USER_PASSWORD = "stoplog-user1"


@pytest.fixture(scope="session")
def dremio_engine() -> Engine:
    """Dremio OSS has no access control and makes every user an administrator, so there
    is no read-only identity to test with. "admin" is the first (bootstrap) user;
    "rw" is a second user, refused like any administrator; "ro" is that same user with
    allow_admin: true, which leaves the AST guard and the adapter's plan check as the
    only defences, and is what these tests exercise."""
    _require_live()
    from stoplog.adapters.base import AdapterError
    from stoplog.adapters.dremio import DremioAdapter
    from stoplog.config import DremioConnection

    port = int(os.environ.get("STOPLOG_LIVE_DREMIO_PORT", "19047"))

    def conf(user: str, pw: str, **kw):
        return DremioConnection.model_validate(
            {"type": "dremio", "host": HOST, "port": port, "user": user, "password": pw, "context": ["$scratch"], **kw}
        )

    probe = DremioAdapter(conf("admin", DREMIO_ADMIN_PASSWORD))

    def bootstrap():
        try:
            probe._http(
                "PUT",
                "/apiv2/bootstrap/firstuser",
                {
                    "userName": "admin",
                    "firstName": "Stoplog",
                    "lastName": "Admin",
                    "email": "admin@example.com",
                    "createdAt": int(time.time() * 1000),
                    "password": DREMIO_ADMIN_PASSWORD,
                },
                auth="_dremionull",
            )
        except AdapterError:
            pass  # already bootstrapped; the login below proves the admin works
        probe._login()
        return True

    _wait(bootstrap, "dremio", timeout=300)
    try:
        probe._call(
            "POST",
            "/api/v3/user",
            {
                "name": "stoplog_user",
                "firstName": "Stoplog",
                "lastName": "User",
                "email": "user@example.com",
                "password": DREMIO_USER_PASSWORD,
            },
        )
    except AdapterError as e:
        if "exist" not in str(e).lower() and "HTTP 409" not in str(e):
            raise

    def run_admin(sql: str):
        return probe._query(sql)

    digits = "(VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) AS t(d)"
    for t in ("digits", "orders", "orders_p", "customers", "users_pii", "scratch"):
        run_admin(f"DROP TABLE IF EXISTS $scratch.{t}")
    for stmt in [
        f"CREATE TABLE $scratch.digits AS SELECT d FROM {digits}",
        "CREATE TABLE $scratch.orders AS SELECT a.d + 10*b.d + 100*c.d + 1000*e.d + 10000*f.d + 100000*g.d + 1 AS id, "
        "MOD(a.d + 10*b.d, 100) AS customer_id, CAST(MOD(a.d + 10*b.d + 100*c.d, 977) AS DECIMAL(10,2)) AS amount, "
        "DATE_ADD(DATE '2026-01-01', CAST(b.d * 30 + c.d AS INT)) AS order_date "
        "FROM $scratch.digits a, $scratch.digits b, $scratch.digits c, $scratch.digits e, $scratch.digits f, $scratch.digits g WHERE g.d < 2",
        "CREATE TABLE $scratch.orders_p PARTITION BY (order_date) AS SELECT * FROM $scratch.orders",
        "CREATE TABLE $scratch.customers AS SELECT id AS customer_id, CONCAT('name ', CAST(id AS VARCHAR)) AS name, "
        "CONCAT('c', CAST(id AS VARCHAR), '@example.com') AS email FROM $scratch.orders WHERE id <= 100",
        "CREATE TABLE $scratch.users_pii AS SELECT id AS customer_id, LPAD(CAST(id AS VARCHAR), 9, '0') AS ssn FROM $scratch.orders WHERE id <= 100",
        "CREATE TABLE $scratch.scratch (x INT)",
    ]:
        run_admin(stmt)

    # A file source whose tables are real Iceberg tables ($scratch tables are not), for
    # estimates that read partition sizes from table metadata.
    try:
        probe._call(
            "POST",
            "/api/v3/catalog",
            {
                "entityType": "source",
                "name": "lake",
                "type": "NAS",
                "config": {"path": "/tmp", "defaultCtasFormat": "ICEBERG"},
            },
        )
    except AdapterError as e:
        if "exist" not in str(e).lower() and "HTTP 409" not in str(e):
            raise
    for t, layout, where in (
        ("stoplog_day", "PARTITION BY (order_date)", ""),
        ("stoplog_two", "PARTITION BY (customer_id, order_date)", "WHERE id <= 3000"),
        ("stoplog_month", "PARTITION BY (MONTH(order_date))", "WHERE id <= 20000"),
        ("stoplog_evolved", "", "WHERE id <= 1000"),
    ):
        run_admin(f"DROP TABLE IF EXISTS lake.{t}")
        run_admin(f"CREATE TABLE lake.{t} {layout} AS SELECT * FROM $scratch.orders {where}")
    # Text: long, repeated (its files are 100x smaller than what is read), and mixed with
    # NULLs and a few very long values.
    for t, note in (
        ("stoplog_text", "LPAD(CAST(id AS VARCHAR), 500, 'abcdefghij')"),
        ("stoplog_same", "REPEAT('x', 500)"),
        (
            "stoplog_mixed",
            "CASE WHEN MOD(id, 3) = 0 THEN NULL WHEN MOD(id, 1000) = 1 THEN REPEAT('\u00e9', 10000) ELSE 'ab' END",
        ),
    ):
        run_admin(f"DROP TABLE IF EXISTS lake.{t}")
        run_admin(
            f"CREATE TABLE lake.{t} PARTITION BY (order_date) AS SELECT id, order_date, {note} AS note "
            "FROM $scratch.orders WHERE id <= 100000"
        )
    run_admin("DROP TABLE IF EXISTS lake.stoplog_deleted")
    run_admin("CREATE TABLE lake.stoplog_deleted AS SELECT id, note FROM lake.stoplog_text WHERE id <= 20000")
    run_admin(
        "ALTER TABLE lake.stoplog_deleted SET TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    run_admin("DELETE FROM lake.stoplog_deleted WHERE MOD(id, 2) = 0")
    run_admin("DROP TABLE IF EXISTS lake.stoplog_list")
    run_admin(
        "CREATE TABLE lake.stoplog_list AS SELECT customer_id, ARRAY_AGG(id) AS ids FROM $scratch.orders "
        "WHERE id <= 5000 GROUP BY customer_id"
    )
    run_admin("ALTER TABLE lake.stoplog_evolved ADD PARTITION FIELD order_date")
    run_admin("INSERT INTO lake.stoplog_evolved SELECT * FROM $scratch.orders WHERE id BETWEEN 1001 AND 3000")

    def make(identity: str = "ro", **kw):
        if identity == "admin":
            return DremioAdapter.connect(conf("admin", DREMIO_ADMIN_PASSWORD, **kw))
        if identity == "ro":
            kw = {"allow_admin": True, **kw}
        return DremioAdapter.connect(conf("stoplog_user", DREMIO_USER_PASSWORD, **kw))

    def scratch_count() -> int:
        return int(run_admin("SELECT count(*) AS n FROM $scratch.scratch")[1][0][0])

    def measure(sql: str) -> dict:
        tag = probe_tag()
        run_admin(f"/* {tag} */ {sql}")
        cols, rows = [], []
        for _ in range(20):
            cols, rows = run_admin(
                f"SELECT * FROM sys.jobs_recent WHERE query LIKE '%{tag}%' AND query NOT LIKE '%sys.jobs_recent%'"
            )
            if rows:
                break
            time.sleep(1)
        if not rows:
            raise RuntimeError(f"no sys.jobs_recent entry for {tag}")
        job = {k: v for k, v in zip(cols, rows[0]) if k != "query" and "plan" not in k.lower()}
        nbytes = next(
            (job[k] for k in ("bytes_scanned", "input_bytes", "scanned_bytes") if job.get(k) is not None), None
        )
        nrows = next((job[k] for k in ("rows_scanned", "input_records") if job.get(k) is not None), None)
        return {"bytes": int(nbytes or 0), "rows": nrows, "job": job, "source": "sys.jobs_recent"}

    probes = accuracy_probes(
        "$scratch.orders", lit=lambda d: f"DATE '{d}'", day="2026-01-05", month=("2026-01-01", "2026-02-01")
    )
    part = accuracy_probes(
        "$scratch.orders_p", lit=lambda d: f"DATE '{d}'", day="2026-01-05", month=("2026-01-01", "2026-02-01")
    )
    probes.update({f"partitioned-{k}": part[k] for k in ("point-lookup", "one-day", "one-month")})
    day = "order_date = DATE '2026-01-05'"
    probes.update(
        {
            "iceberg-day": f"SELECT * FROM lake.stoplog_day WHERE {day}",
            "iceberg-day-and-customer": f"SELECT * FROM lake.stoplog_day WHERE {day} AND customer_id = 4",
            "iceberg-day-range": "SELECT * FROM lake.stoplog_day WHERE order_date BETWEEN DATE '2026-01-05' AND DATE '2026-01-07'",
            "iceberg-day-in": "SELECT * FROM lake.stoplog_day WHERE order_date IN (DATE '2026-01-05', DATE '2026-02-07')",
            "iceberg-day-or-customer": f"SELECT count(*) FROM lake.stoplog_day WHERE {day} OR customer_id = 3",
            "iceberg-two-columns": f"SELECT * FROM lake.stoplog_two WHERE {day} AND customer_id = 4",
            "iceberg-month-transform": f"SELECT * FROM lake.stoplog_month WHERE {day}",
            "iceberg-evolved": f"SELECT * FROM lake.stoplog_evolved WHERE {day}",
            "text-full": "SELECT MAX(CONCAT(note, 'x')) FROM lake.stoplog_text",
            "text-day": f"SELECT MAX(CONCAT(note, 'x')) FROM lake.stoplog_text WHERE {day}",
            "text-day-range-like": "SELECT id FROM lake.stoplog_text WHERE note LIKE 'zz%' AND order_date BETWEEN DATE '2026-01-05' AND DATE '2026-01-07'",
            "text-repeated": "SELECT MAX(CONCAT(note, 'x')) FROM lake.stoplog_same",
            "text-mixed": "SELECT * FROM lake.stoplog_mixed WHERE note LIKE 'zz%'",
            "text-two-days": "SELECT MAX(CONCAT(a.note, b.note)) FROM lake.stoplog_text a JOIN lake.stoplog_text b ON a.id = b.id + 100 "
            "WHERE a.order_date = DATE '2026-01-05' AND b.order_date = DATE '2026-01-04'",
            "text-scratch": "SELECT MAX(CONCAT(email, name)) FROM $scratch.customers",
            "deleted-rows": "SELECT SUM(id + 0) FROM lake.stoplog_deleted",
        }
    )
    ACCURACY["dremio"] = (measure, probes)

    return Engine(
        "dremio",
        make,
        scratch_count,
        {
            "big": "SELECT * FROM $scratch.orders",
            "small": "SELECT * FROM $scratch.customers",
            "many": "SELECT id FROM $scratch.orders",
            "slow": "SELECT count(*) FROM $scratch.orders a, $scratch.orders b WHERE a.amount + b.amount > 3000",
            "write": "INSERT INTO $scratch.scratch VALUES (1)",
            "bad": "SELECT FROM WHERE nope",
            "table": "$scratch.orders",
            "governed_ok": "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY customer_id",
            "governed_blocked": "SELECT ssn FROM users_pii",
        },
    )


@pytest.fixture(params=ENGINES)
def engine(request) -> Engine:
    return request.getfixturevalue(f"{request.param}_engine")


# ---------------------------------------------------------------- Snowflake (cloud)


@dataclass
class SnowflakeEnv:
    """A real Snowflake account prepared by tests/live/snowflake/setup.sql."""

    make: Callable[..., Any]  # make(identity="ro"|"rw"|"nested"|"admin", **conf_overrides) -> SnowflakeAdapter
    raw: Callable[..., Any]  # raw(role) -> a plain connector connection (secondary roles as the user's default)
    scratch_count: Callable[[], int]
    warehouse: str
    capped_warehouse: str
    database: str
    schema: str


def _pem_private_key(text: str) -> str:
    """The key as PEM. A secret pasted as the bare base64 body (without the BEGIN and
    END lines, as the public key is pasted into setup.sql) is wrapped back into PEM."""
    text = text.strip().replace("\r\n", "\n")
    if "-----BEGIN" in text:
        return text + "\n"
    body = "".join(text.split())
    lines = [body[i : i + 64] for i in range(0, len(body), 64)]
    return "-----BEGIN PRIVATE KEY-----\n" + "\n".join(lines) + "\n-----END PRIVATE KEY-----\n"


@pytest.fixture(scope="session")
def snowflake_engine(tmp_path_factory) -> SnowflakeEnv:
    """Needs SNOWFLAKE_ACCOUNT and SNOWFLAKE_PRIVATE_KEY (PEM text) or
    SNOWFLAKE_PRIVATE_KEY_FILE. Missing credentials are an error, not a skip: this
    fixture only runs when STOPLOG_LIVE_ENGINES names snowflake."""
    _require_live()
    import snowflake.connector

    from stoplog.adapters.snowflake import SnowflakeAdapter
    from stoplog.config import SnowflakeConnection

    account = os.environ.get("SNOWFLAKE_ACCOUNT", "").strip()
    key_file = os.environ.get("SNOWFLAKE_PRIVATE_KEY_FILE", "").strip()
    key_text = os.environ.get("SNOWFLAKE_PRIVATE_KEY", "")
    if not account or not (key_file or key_text.strip()):
        raise RuntimeError(
            "Snowflake live tests need SNOWFLAKE_ACCOUNT and SNOWFLAKE_PRIVATE_KEY (or SNOWFLAKE_PRIVATE_KEY_FILE)"
        )
    if not key_file:
        path = tmp_path_factory.mktemp("snowflake") / "key.p8"
        path.touch(mode=0o600)
        path.write_text(_pem_private_key(key_text))
        key_file = str(path)
    user = os.environ.get("SNOWFLAKE_USER", "STOPLOG_CI")
    warehouse = os.environ.get("SNOWFLAKE_WAREHOUSE", "STOPLOG_WH")
    capped = os.environ.get("SNOWFLAKE_CAPPED_WAREHOUSE", "STOPLOG_CAPPED_WH")
    database, schema = "STOPLOG_TEST", "STOPLOG"
    roles = {"ro": "STOPLOG_RO", "rw": "STOPLOG_RW", "nested": "STOPLOG_NESTED", "admin": "ACCOUNTADMIN"}

    def make(identity: str = "ro", **kw):
        conf = SnowflakeConnection.model_validate(
            {
                "type": "snowflake",
                "account": account,
                "user": user,
                "role": roles.get(identity, identity),
                "warehouse": warehouse,
                "database": database,
                "schema": schema,
                "private_key_file": key_file,
                "warehouse_size": "X-SMALL",
                **kw,
            }
        )
        return SnowflakeAdapter.connect(conf)

    def raw(role: str):
        return snowflake.connector.connect(
            account=account,
            user=user,
            role=role,
            warehouse=warehouse,
            database=database,
            schema=schema,
            private_key_file=key_file,
            application="stoplog-tests",
        )

    def scratch_count() -> int:
        conn = raw("STOPLOG_RW")
        try:
            cur = conn.cursor()
            cur.execute("USE SECONDARY ROLES NONE")
            cur.execute("SELECT COUNT(*) FROM STOPLOG_TEST.STOPLOG.SCRATCH")
            return int(cur.fetchone()[0])
        finally:
            conn.close()

    return SnowflakeEnv(make, raw, scratch_count, warehouse, capped, database, schema)


# ---------------------------------------------------------------- BigQuery (cloud)


@dataclass
class BigQueryEnv:
    """A real BigQuery project prepared by tests/live/bigquery/setup.sh."""

    make: Callable[..., Any]  # make(identity="ro"|"rw"|"proj", **conf_overrides) -> BigQueryAdapter
    client: Callable[..., Any]  # client(identity) -> a plain google.cloud.bigquery.Client as that identity
    table_exists: Callable[[str], bool]
    project: str
    dataset: str
    location: str
    emails: dict


def _github_wif_config(provider: str, email: str) -> dict:
    """An external-account credential config that exchanges the GitHub Actions OIDC
    token for a Google access token as `email`: no key anywhere. The OIDC request URL
    and token come from the runner (`permissions: id-token: write`); google-auth
    fetches a fresh token whenever it refreshes."""
    url = os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
    audience = f"https://iam.googleapis.com/{provider}"
    return {
        "type": "external_account",
        "audience": f"//iam.googleapis.com/{provider}",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": "https://sts.googleapis.com/v1/token",
        "service_account_impersonation_url": f"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{email}:generateAccessToken",
        "credential_source": {
            "url": url + ("&" if "?" in url else "?") + "audience=" + quote(audience, safe=""),
            "headers": {"Authorization": "Bearer " + os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]},
            "format": {"type": "json", "subject_token_field_name": "value"},
        },
    }


@pytest.fixture(scope="session")
def bigquery_engine(tmp_path_factory) -> BigQueryEnv:
    """Needs GCP_PROJECT. In GitHub Actions also GCP_WIF_PROVIDER (the workload
    identity provider that setup.sh prints) and an OIDC token; locally, Application
    Default Credentials that may impersonate the three service accounts. Missing
    configuration is an error, not a skip: this fixture only runs when
    STOPLOG_LIVE_ENGINES names bigquery."""
    _require_live()
    import google.auth
    from google.auth import impersonated_credentials
    from google.cloud import bigquery

    from stoplog.adapters.bigquery import SCOPES, BigQueryAdapter
    from stoplog.config import BigQueryConnection

    project = os.environ.get("GCP_PROJECT", "").strip()
    provider = os.environ.get("GCP_WIF_PROVIDER", "").strip()
    if not project:
        raise RuntimeError("BigQuery live tests need GCP_PROJECT (and GCP_WIF_PROVIDER in GitHub Actions)")
    dataset, location = "stoplog_test", os.environ.get("GCP_BQ_LOCATION", "US")
    emails = {k: f"stoplog-{k}@{project}.iam.gserviceaccount.com" for k in ("ro", "rw", "proj")}
    files: dict[str, str] = {}
    if provider:
        if not os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL"):
            raise RuntimeError(
                "GCP_WIF_PROVIDER is set but there is no GitHub OIDC token; the job needs `permissions: id-token: write`"
            )
        d = tmp_path_factory.mktemp("gcp")
        for k, email in emails.items():
            path = d / f"{k}.json"
            path.touch(mode=0o600)
            path.write_text(json.dumps(_github_wif_config(provider, email)))
            files[k] = str(path)

    def conf_for(identity: str, **kw) -> dict:
        c = {"type": "bigquery", "project": project, "location": location, "default_dataset": dataset}
        if files:
            c["credentials_file"] = files[identity]
        else:
            c["impersonate_service_account"] = emails[identity]
        return {**c, **kw}

    def make(identity: str = "ro", **kw):
        return BigQueryAdapter.connect(BigQueryConnection.model_validate(conf_for(identity, **kw)))

    def client(identity: str = "ro"):
        if files:
            creds, _ = google.auth.load_credentials_from_file(files[identity], scopes=SCOPES)
        else:
            base, _ = google.auth.default(scopes=SCOPES)
            creds = impersonated_credentials.Credentials(
                source_credentials=base, target_principal=emails[identity], target_scopes=SCOPES
            )
        return bigquery.Client(project=project, location=location, credentials=creds)

    def table_exists(name: str) -> bool:
        from google.api_core.exceptions import NotFound

        try:
            client("ro").get_table(f"{project}.{dataset}.{name}")
            return True
        except NotFound:
            return False

    return BigQueryEnv(make, client, table_exists, project, dataset, location, emails)


# ---------------------------------------------------------------- Databricks (cloud)


@dataclass
class DatabricksEnv:
    """A real Databricks workspace prepared by tests/live/databricks/setup.sql."""

    make: Callable[..., Any]  # make(identity="ro"|"rw", **conf_overrides) -> DatabricksAdapter
    raw: Callable[..., Any]  # raw(identity) -> a plain databricks.sql connection as that service principal
    workspace: Callable[..., Any]  # workspace(identity) -> databricks.sdk.WorkspaceClient as that service principal
    table_exists: Callable[[str], bool]
    host: str
    http_path: str
    capped_http_path: str
    catalog: str
    schema: str
    client_ids: dict


@pytest.fixture(scope="session")
def databricks_engine() -> DatabricksEnv:
    """Needs DATABRICKS_HOST, DATABRICKS_HTTP_PATH and, for each service principal,
    DATABRICKS_{RO,RW}_CLIENT_ID and DATABRICKS_{RO,RW}_CLIENT_SECRET. Missing
    configuration is an error, not a skip: this fixture only runs when
    STOPLOG_LIVE_ENGINES names databricks."""
    _require_live()
    from databricks import sql as dbsql
    from databricks.sdk import WorkspaceClient

    from stoplog.adapters.databricks import DatabricksAdapter, _credentials_provider
    from stoplog.config import DatabricksConnection

    host = os.environ.get("DATABRICKS_HOST", "").strip().removeprefix("https://").rstrip("/")
    http_path = os.environ.get("DATABRICKS_HTTP_PATH", "").strip()
    ids = {k: os.environ.get(f"DATABRICKS_{k.upper()}_CLIENT_ID", "").strip() for k in ("ro", "rw")}
    secrets = {k: os.environ.get(f"DATABRICKS_{k.upper()}_CLIENT_SECRET", "").strip() for k in ("ro", "rw")}
    missing = [n for n, v in [("DATABRICKS_HOST", host), ("DATABRICKS_HTTP_PATH", http_path)] if not v]
    missing += [f"DATABRICKS_{k.upper()}_CLIENT_ID" for k, v in ids.items() if not v]
    missing += [f"DATABRICKS_{k.upper()}_CLIENT_SECRET" for k, v in secrets.items() if not v]
    if missing:
        raise RuntimeError("Databricks live tests need " + ", ".join(missing))
    capped = os.environ.get("DATABRICKS_CAPPED_HTTP_PATH", "").strip() or http_path
    catalog = os.environ.get("DATABRICKS_CATALOG", "workspace").strip()
    schema = "stoplog_test"

    def conf(identity: str, **kw):
        return DatabricksConnection.model_validate(
            {
                "type": "databricks",
                "server_hostname": host,
                "http_path": http_path,
                "routing_http_path": capped,
                "client_id": ids[identity],
                "client_secret": secrets[identity],
                "catalog": catalog,
                "schema": schema,
                # Free Edition's only warehouse is a 2X-Small serverless one: 4 DBU/h.
                "dbu_per_hour": 4.0,
                **kw,
            }
        )

    def make(identity: str = "ro", **kw):
        return DatabricksAdapter.connect(conf(identity, **kw))

    def raw(identity: str = "ro"):
        return dbsql.connect(
            server_hostname=host,
            http_path=http_path,
            credentials_provider=_credentials_provider(conf(identity)),
            catalog=catalog,
            schema=schema,
            user_agent_entry="stoplog-tests",
        )

    def workspace(identity: str = "ro"):
        return WorkspaceClient(
            host="https://" + host,
            client_id=ids[identity],
            client_secret=secrets[identity],
            auth_type="oauth-m2m",
            scopes=["sql"],
        )

    def table_exists(name: str) -> bool:
        with raw("ro") as c, c.cursor() as cur:
            cur.execute(f"SHOW TABLES IN `{catalog}`.`{schema}` LIKE '{name}'")
            return bool(cur.fetchall())

    return DatabricksEnv(make, raw, workspace, table_exists, host, http_path, capped, catalog, schema, ids)
