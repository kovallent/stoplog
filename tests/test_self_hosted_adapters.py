"""Offline tests for the Postgres, ClickHouse, Trino and MySQL adapters: config,
grant parsing and estimate arithmetic. The same adapters run against real servers in
tests/live/ (STOPLOG_LIVE=1); these tests need no server.
"""

from __future__ import annotations

import json

import pytest

from stoplog.adapters.clickhouse import _grant_problems as ch_grant_problems
from stoplog.adapters.mysql import grant_problems as my_grant_problems
from stoplog.adapters.mysql import parse_size
from stoplog.adapters.trino import WIDTH_SCAN_SLACK, TrinoAdapter, files_bound_sql
from stoplog.config import (
    ClickHouseConnection,
    ConfigError,
    MySQLConnection,
    PostgresConnection,
    TrinoConnection,
    load_connection,
)

# ---------------------------------------------------------------- config


@pytest.mark.parametrize(
    "raw, model",
    [
        ({"type": "postgres", "dbname": "analytics", "user": "agent_ro", "password": "env:PG_PW"}, PostgresConnection),
        ({"type": "clickhouse", "username": "agent_ro", "password": "env:PG_PW"}, ClickHouseConnection),
        ({"type": "trino", "user": "agent_ro", "catalog": "hive", "schema": "sales"}, TrinoConnection),
        ({"type": "mysql", "user": "agent_ro", "database": "shop", "password": "env:PG_PW"}, MySQLConnection),
    ],
)
def test_connection_configs_load_with_strict_defaults(tmp_path, monkeypatch, raw, model):
    monkeypatch.setenv("PG_PW", "s3cret")
    f = tmp_path / "p.yaml"
    f.write_text(json.dumps({"connection": raw}))
    conn = load_connection(f)
    assert isinstance(conn, model)
    assert conn.read_only is True and conn.allow_write_grants is False
    if "password" in raw:
        assert conn.password == "s3cret"


@pytest.mark.parametrize("kind", ["postgres", "clickhouse", "trino", "mysql"])
def test_unknown_connection_keys_are_errors(kind):
    base = {
        "postgres": {"dbname": "d", "user": "u"},
        "clickhouse": {"username": "u"},
        "trino": {"user": "u", "catalog": "c"},
        "mysql": {"user": "u", "database": "d"},
    }[kind]
    with pytest.raises(ConfigError):
        load_connection(None, {"type": kind, **base, "readonly": False})


# ---------------------------------------------------------------- MySQL grants


@pytest.mark.parametrize(
    "line, bad",
    [
        ("GRANT USAGE ON *.* TO `agent`@`%`", False),
        ("GRANT SELECT, SHOW VIEW ON `shop`.* TO `agent`@`%`", False),
        ("GRANT SELECT (`id`, `amount`) ON `shop`.`orders` TO `agent`@`%`", False),
        ("GRANT SELECT, INSERT ON `shop`.* TO `agent`@`%`", True),
        ("GRANT ALL PRIVILEGES ON *.* TO `root`@`%` IDENTIFIED BY PASSWORD '*AB' WITH GRANT OPTION", True),
        ("GRANT SELECT ON `shop`.* TO `agent`@`%` WITH GRANT OPTION", True),
        ("GRANT PROXY ON ``@`%` TO `root`@`%` WITH GRANT OPTION", True),
        ("GRANT FILE ON *.* TO `agent`@`%`", True),
        ("GRANT EXECUTE ON `shop`.* TO `agent`@`%`", True),
        ("GRANT SYSTEM_VARIABLES_ADMIN,SESSION_VARIABLES_ADMIN ON *.* TO `agent`@`%`", True),
        ("REVOKE something odd", True),
    ],
)
def test_mysql_grant_parsing(line, bad):
    problems, roles = my_grant_problems([line])
    assert bool(problems) is bad, problems
    assert roles == []


def test_mysql_role_grants_are_followed():
    problems, roles = my_grant_problems(
        ["GRANT USAGE ON *.* TO `agent`@`%`", "GRANT `writer`@`%`,`reader`@`%` TO `agent`@`%`"]
    )
    assert problems == []
    assert roles == ["`writer`@`%`", "`reader`@`%`"]


@pytest.mark.parametrize(
    "v, n", [(123, 123), ("13K", 13 * 1024), ("1.5G", int(1.5 * 1024**3)), ("2M", 2 * 1024**2), (" 7 ", 7)]
)
def test_mysql_explain_sizes(v, n):
    assert parse_size(v) == n


def test_mysql_explain_size_garbage_fails():
    with pytest.raises(ValueError):
        parse_size("lots")


# ---------------------------------------------------------------- ClickHouse grants


@pytest.mark.parametrize(
    "line, bad",
    [
        ("GRANT SELECT ON stoplog_test.* TO stoplog_ro", False),
        ("GRANT SELECT(id, amount) ON db.orders TO ro", False),
        ("GRANT SHOW TABLES, SELECT ON db.* TO ro", False),
        ("GRANT SELECT, INSERT ON db.* TO rw", True),
        ("GRANT CREATE TABLE ON db.* TO rw", True),
        ("GRANT ALTER UPDATE ON db.orders TO rw", True),
        ("GRANT SYSTEM DROP CACHE ON *.* TO rw", True),
        ("GRANT KILL QUERY ON *.* TO rw", True),
        ("GRANT URL ON *.* TO rw", True),
        ("GRANT S3 ON *.* TO rw", True),
        ("GRANT ALL ON *.* TO default WITH GRANT OPTION", True),
        ("GRANT CREATE USER, ALTER USER ON * TO default", True),
        ("GRANT writer TO ro", False),  # a role line; SHOW GRANTS FINAL lists its privileges
        ("something else", True),
    ],
)
def test_clickhouse_grant_parsing(line, bad):
    assert bool(ch_grant_problems([line])) is bad


# ---------------------------------------------------------------- Trino estimates


def _io(tables: list[tuple[str, float | str]]) -> str:
    return json.dumps(
        {
            "inputTableColumnInfos": [
                {
                    "table": {"catalog": "hive", "schemaTable": {"schema": "sales", "table": t}},
                    "estimate": {"outputRowCount": 10.0, "outputSizeInBytes": b},
                }
                for t, b in tables
            ],
            "estimate": {"outputRowCount": 1.0},
        }
    )


def _trino(doc: str, connector: str = "postgresql", files: list | None = None, full: str | None = None) -> TrinoAdapter:
    conf = TrinoConnection.model_validate({"type": "trino", "user": "u", "catalog": "hive", "schema": "sales"})
    sent: list[str] = []

    def run(sql, **kw):
        sent.append(sql)
        if "system.metadata.catalogs" in sql:
            return [], [["hive", connector]], "q1"
        if "$files" in sql:
            if files is None:
                raise RuntimeError("Table not found")
            return [], [files], "q1"
        if 'SELECT * FROM "hive"' in sql:
            return [], [[full or doc]], "q1"
        return ["Query Plan"], [[doc]], "q1"

    a = TrinoAdapter(conf, run)
    a.sent = sent  # type: ignore[attr-defined]
    return a


def test_trino_estimate_sums_inputs_and_never_runs_the_query():
    a = _trino(_io([("orders", 1000.0), ("customers", 50.0)]))
    e = a.estimate("SELECT * FROM orders o JOIN customers c ON c.id = o.customer_id")
    assert e.ok and e.bytes == 1050 and e.accuracy == "heuristic"
    assert all(s.startswith("EXPLAIN (TYPE IO, FORMAT JSON) ") or "system.metadata" in s for s in a.sent)


def test_trino_estimate_scales_repeated_scans():
    a = _trino(_io([("orders", 1000.0)]))
    e = a.estimate("SELECT id FROM orders UNION ALL SELECT id FROM orders UNION ALL SELECT id FROM sales.orders")
    assert e.bytes == 3000


def test_trino_estimate_without_statistics_fails_closed():
    a = _trino(_io([("orders", "NaN")]))
    e = a.estimate("SELECT * FROM orders")
    assert not e.ok and "NaN" in e.error


def test_trino_estimate_parse_errors_fail_closed():
    a = _trino("not json")
    assert not a.estimate("SELECT 1").ok


def test_trino_iceberg_scan_is_sized_from_its_file_list():
    a = _trino(_io([("orders", 10.0)]), connector="iceberg", files=[7.0, 5000.2])
    e = a.estimate("SELECT id FROM orders")
    assert e.ok and e.bytes == 5008  # 7 bytes of delete files + the files, not the 10 output bytes
    assert e.details["scans"][0]["output_bytes"] == 10
    assert a.estimate("SELECT id FROM orders UNION ALL SELECT id FROM orders").bytes == 2 * 5008


@pytest.mark.parametrize("connector", ["hive", "delta_lake", "iceberg", "", None])
def test_trino_file_connectors_without_a_file_list_use_every_columns_width(connector):
    """count(*) reports 0 output bytes, yet reads small files whole."""
    a = _trino(_io([("orders", 0.0)]), connector=connector, files=None, full=_io([("orders", 4000.0)]))
    assert a.estimate("SELECT count(*) FROM orders").bytes == 4000 + WIDTH_SCAN_SLACK


def test_trino_file_scan_without_column_statistics_fails_closed():
    a = _trino(_io([("orders", 5.0)]), connector="hive", full=_io([("orders", "NaN")]))
    e = a.estimate("SELECT id FROM orders")
    assert not e.ok and "ANALYZE" in e.error


def test_trino_time_travel_does_not_use_the_current_file_list():
    a = _trino(_io([("orders", 5.0)]), connector="iceberg", files=[0.0, 1.0], full=_io([("orders", 4000.0)]))
    e = a.estimate("SELECT id FROM orders FOR VERSION AS OF 123")
    assert e.ok and e.bytes == 4000 + WIDTH_SCAN_SLACK and not any("$files" in s for s in a.sent)


def test_trino_files_bound_covers_every_set_of_files_with_that_many_rows():
    """The bound, run on DuckDB: at least the size of any files holding the planned rows."""
    import itertools
    import random

    import duckdb

    con = duckdb.connect()
    rng = random.Random(7)
    for _ in range(40):
        files = [
            (0, rng.choice([900, 40_000, 5_000_000, 90_000_000]) + rng.randrange(999), rng.randrange(0, 60))
            for _ in range(6)
        ]
        con.execute("CREATE OR REPLACE TABLE f (content INT, file_size_in_bytes BIGINT, record_count BIGINT)")
        con.executemany("INSERT INTO f VALUES (?, ?, ?)", files)
        for k in range(1, 7):
            for chosen in itertools.combinations(files, k):
                rows, size = sum(c[2] for c in chosen), sum(c[1] for c in chosen)
                deletes, bound, whole = con.execute(files_bound_sql("f", [rows, None])).fetchone()
                assert deletes == 0 and size <= bound <= whole + 1, (files, chosen)
                if k == 6:
                    assert bound == pytest.approx(whole)
