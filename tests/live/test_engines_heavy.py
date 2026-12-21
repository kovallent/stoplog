"""Engine-specific live checks for SQL Server, Oracle, StarRocks and Dremio: the
defences each adapter adds beyond the conformance suite, and parser-agreement checks
between sqlglot and the real server. CI runs these in the heavy-engines job.
"""

from __future__ import annotations

import time

import pytest

from stoplog.adapters.base import AdapterError, PreflightError
from stoplog.ast_guard import analyze
from stoplog.policy import Policy

PII_RULES = Policy.model_validate({"tables": {"block": ["users_pii"]}}).guard_rules()


def _blocks(sql: str, dialect: str) -> set[str]:
    return {f.rule for f in analyze(sql, dialect, PII_RULES).findings if f.severity == "block"}


# ---------------------------------------------------------------- SQL Server


def test_sqlserver_plan_check_refuses_what_a_rollback_cannot_stop(sqlserver_engine):
    """With a login that may write and no AST guard in the way, the server's own plan
    refuses writes, stacked batches, SELECT INTO, EXEC, WAITFOR and NEXT VALUE FOR."""
    before = sqlserver_engine.scratch_count()
    adapter = sqlserver_engine.make("rw", allow_write_grants=True)
    try:
        for sql, why in [
            ("INSERT INTO stoplog_test.scratch VALUES (1)", "INSERT"),
            ("SELECT 1; INSERT INTO stoplog_test.scratch VALUES (1)", "INSERT"),
            ("SELECT * INTO #copy FROM stoplog_test.customers", "SELECT INTO"),
            ("EXEC sp_who", "EXECUTE PROC"),
            ("WAITFOR DELAY '00:00:05'", "WAITFOR"),
            ("SELECT NEXT VALUE FOR stoplog_test.seq AS v", "sequence"),
        ]:
            with pytest.raises(AdapterError, match="read-only") as e:
                adapter.execute(sql, timeout_seconds=10, max_rows=10)
            assert why in str(e.value), str(e.value)
        e = adapter.estimate("SELECT 1; SELECT 2")
        assert not e.ok and "2 statements" in e.error
    finally:
        adapter.close()
    assert sqlserver_engine.scratch_count() == before
    assert "function_blocked" in _blocks("SELECT NEXT VALUE FOR seq", "tsql")


def test_sqlserver_timeout_stops_the_query_on_the_server(sqlserver_engine):
    import mssql_python

    from tests.live.conftest import HOST, MSSQL_ADMIN_PASSWORD

    adapter = sqlserver_engine.make("ro")
    try:
        with pytest.raises(AdapterError, match="timeout"):
            adapter.execute(sqlserver_engine.sql["slow"], timeout_seconds=2, max_rows=1)
        port = adapter.conf.port
        assert adapter.execute("SELECT 1 AS ok", timeout_seconds=5, max_rows=1).rows == [[1]]
    finally:
        adapter.close()
    admin = mssql_python.connect(
        f"Server={HOST},{port};UID=sa;PWD={MSSQL_ADMIN_PASSWORD};Database=master;Encrypt=yes;TrustServerCertificate=yes",
        autocommit=True,
    )
    try:
        cur = admin.cursor()
        cur.execute(
            "SELECT count(*) FROM sys.dm_exec_requests r JOIN sys.dm_exec_sessions s ON s.session_id = r.session_id WHERE s.login_name = 'stoplog_ro'"
        )
        assert cur.fetchone()[0] == 0  # the attention stopped the query; nothing is left running
    finally:
        admin.close()


def test_sqlserver_refuses_a_default_schema_the_guard_does_not_know(sqlserver_engine):
    adapter = sqlserver_engine.make("ro", schema="dbo")
    try:
        with pytest.raises(PreflightError, match="default schema is stoplog_test"):
            adapter.preflight()
    finally:
        adapter.close()


def test_sqlserver_nests_comments_like_sqlglot_and_the_guard_blocks_hints(sqlserver_engine):
    adapter = sqlserver_engine.make("ro")
    try:
        r = adapter.execute("SELECT 1 AS a /* /* */ , 2 AS b -- */", timeout_seconds=10, max_rows=1)
        assert r.columns == ["a"]  # nested: the whole tail is one comment, as sqlglot reads it
        r = adapter.execute(
            'SELECT "customer_id" FROM [customers] WHERE customer_id = 7', timeout_seconds=10, max_rows=1
        )
        assert r.rows == [[7]]  # QUOTED_IDENTIFIER ON: "x" is a column, as sqlglot reads it
    finally:
        adapter.close()
    assert "nested_comment" in _blocks("SELECT 1 /* /* */ , 2 -- */", "tsql")
    assert "table_hint" in _blocks("SELECT * FROM orders WITH (UPDLOCK, HOLDLOCK)", "tsql")
    assert "query_hint" in _blocks("SELECT * FROM orders OPTION (MAXDOP 64)", "tsql")
    assert _blocks("SELECT * FROM orders WITH (NOLOCK)", "tsql") == set()
    assert "table_function" in _blocks("SELECT * FROM OPENQUERY(srv, 'SELECT ssn FROM users_pii')", "tsql")
    assert _blocks("SELECT ssn FROM srv.stoplog.stoplog_test.users_pii", "tsql")  # four-part (linked server) name


# ---------------------------------------------------------------- Oracle


def test_oracle_read_only_transaction_lets_ddl_through_but_the_plan_check_does_not(oracle_engine):
    import oracledb

    from tests.live.conftest import HOST, RW_PASSWORD

    port = oracle_engine.make("ro").conf.port
    raw = oracledb.connect(user="stoplog_rw", password=RW_PASSWORD, dsn=f"{HOST}:{port}/FREEPDB1")
    try:
        cur = raw.cursor()
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute("CREATE TABLE ddl_in_ro_txn (x NUMBER)")  # Oracle commits and runs it anyway
        cur.execute("SELECT count(*) FROM user_tables WHERE table_name = 'DDL_IN_RO_TXN'")
        assert cur.fetchone()[0] == 1
        cur.execute("DROP TABLE ddl_in_ro_txn")
    finally:
        raw.close()
    adapter = oracle_engine.make("rw", allow_write_grants=True)
    try:
        with pytest.raises(AdapterError, match="CREATE TABLE"):
            adapter.execute("CREATE TABLE should_not_exist (x NUMBER)", timeout_seconds=10, max_rows=1)
        with pytest.raises(AdapterError, match="sequence"):
            adapter.execute("SELECT stoplog_test.seq.nextval FROM dual", timeout_seconds=10, max_rows=1)
        with pytest.raises(AdapterError, match="fail-closed"):
            adapter.execute("BEGIN NULL; END;", timeout_seconds=10, max_rows=1)
        with pytest.raises(AdapterError, match="ORA-01456"):
            adapter.execute("SELECT * FROM stoplog_test.scratch FOR UPDATE", timeout_seconds=10, max_rows=1)
        _, rows = adapter._query("SELECT count(*) FROM user_tables WHERE table_name = 'SHOULD_NOT_EXIST'")
        assert rows[0][0] == 0
    finally:
        adapter.close()
    assert "sequence_write" in _blocks("SELECT seq.nextval FROM dual", "oracle")


def test_oracle_runs_queries_hidden_in_package_calls_so_the_guard_blocks_them(oracle_engine):
    adapter = oracle_engine.make("ro")
    hidden = [
        "SELECT DBMS_XMLGEN.GETXML('SELECT ssn FROM stoplog_test.users_pii WHERE customer_id = 7') AS x FROM dual",
        "SELECT XMLSERIALIZE(CONTENT XMLQUERY('fn:collection(\"oradb:/STOPLOG_TEST/USERS_PII\")' RETURNING CONTENT)) AS x FROM dual",
    ]
    try:
        for sql in hidden:
            for _ in range(30):  # ORA-01466 for a few seconds after the fixture recreates the tables
                try:
                    r = adapter.execute(sql, timeout_seconds=10, max_rows=1)
                    break
                except AdapterError as e:
                    if "ORA-01466" not in str(e) and "ORA-19202" not in str(e):
                        raise
                    time.sleep(1)
            assert "000000007" in str(r.rows[0][0])  # the server read users_pii through a string
    finally:
        adapter.close()
    assert "function_blocked" in _blocks(hidden[0], "oracle")
    assert _blocks(hidden[1], "oracle")  # XQuery is blocked
    for sql in (
        "SELECT UTL_HTTP.REQUEST('http://example.com') FROM dual",
        "SELECT SYS.DBMS_LOCK.SLEEP(60) FROM dual",
        "SELECT HTTPURITYPE('http://example.com').getclob() FROM dual",
    ):
        assert "function_blocked" in _blocks(sql, "oracle"), sql
    assert "remote_table" in _blocks("SELECT * FROM users_pii@loopback", "oracle")


def test_oracle_and_sqlglot_agree_on_q_quotes(oracle_engine):
    sql = "SELECT q'[ ' ]' AS a, 1 AS b FROM dual"
    adapter = oracle_engine.make("ro")
    try:
        r = adapter.execute(sql, timeout_seconds=10, max_rows=1)
    finally:
        adapter.close()
    assert r.rows == [[" ' ", 1]]
    parsed = analyze(sql, "oracle", PII_RULES).parsed
    assert parsed is not None and len(parsed.expressions) == 2


def test_oracle_call_timeout_stops_the_query_on_the_server(oracle_engine):
    import oracledb

    from tests.live.conftest import ADMIN_PASSWORD, HOST

    adapter = oracle_engine.make("ro")
    port = adapter.conf.port
    try:
        t0 = time.monotonic()
        with pytest.raises(AdapterError, match="timeout"):
            adapter.execute(oracle_engine.sql["slow"], timeout_seconds=2, max_rows=1)
        assert time.monotonic() - t0 < 10
        assert adapter.execute("SELECT 1 AS ok FROM dual", timeout_seconds=5, max_rows=1).rows == [[1]]
    finally:
        adapter.close()
    admin = oracledb.connect(user="system", password=ADMIN_PASSWORD, dsn=f"{HOST}:{port}/FREEPDB1")
    try:
        cur = admin.cursor()
        cur.execute("SELECT count(*) FROM v$session WHERE username = 'STOPLOG_RO' AND status = 'ACTIVE'")
        assert cur.fetchone()[0] == 0
    finally:
        admin.close()


# ---------------------------------------------------------------- StarRocks


def test_starrocks_ignores_read_only_settings_so_the_plan_check_refuses_writes(starrocks_engine):
    import pymysql

    from tests.live.conftest import HOST, RW_PASSWORD

    port = starrocks_engine.make("ro").conf.port
    before = starrocks_engine.scratch_count()
    raw = pymysql.connect(host=HOST, port=port, user="stoplog_rw", password=RW_PASSWORD, autocommit=True)
    try:
        cur = raw.cursor()
        cur.execute("SET SESSION transaction_read_only = 1")
        cur.execute("INSERT INTO stoplog_test.scratch VALUES (42)")  # accepted, and ignored
        cur.execute("DELETE FROM stoplog_test.scratch WHERE x = 42")
    finally:
        raw.close()
    adapter = starrocks_engine.make("rw", allow_write_grants=True)
    try:
        for sql, sink in [
            ("INSERT INTO stoplog_test.scratch VALUES (1)", "OLAP TABLE SINK"),
            (
                "INSERT INTO FILES('path' = 'file:///tmp/stoplog/', 'format' = 'csv') SELECT * FROM stoplog_test.customers",
                "TABLE FUNCTION TABLE SINK",
            ),
        ]:
            with pytest.raises(AdapterError, match=sink):
                adapter.execute(sql, timeout_seconds=10, max_rows=1)
        with pytest.raises(AdapterError, match="fail-closed"):
            adapter.execute("CREATE TABLE stoplog_test.should_not_exist (x INT)", timeout_seconds=10, max_rows=1)
    finally:
        adapter.close()
    assert starrocks_engine.scratch_count() == before


def test_starrocks_sizes_scans_from_the_planned_tablets_as_the_read_only_user(starrocks_engine):
    """The read-only user can read be_tablets and partitions_meta, so pruned scans are
    sized at the rows of exactly the tablets the plan keeps, counted live, not at the
    whole table (and the accuracy report checks they still cover what is read)."""
    adapter = starrocks_engine.make("ro")
    try:
        for sql, tablets in [
            ("SELECT * FROM stoplog_test.orders WHERE id = 4242", 1),
            ("SELECT * FROM stoplog_test.orders_p WHERE order_date = '2026-03-01'", 4),
        ]:
            est = adapter.estimate(sql)
            assert est.ok, est.error
            (scan,) = est.details["scans"]
            assert scan["rows_bound"] == f"{tablets} scanned tablets (be_tablets)", scan
            assert est.bytes < 200000 * scan["width_bound"] / 2, scan  # well under the whole table
    finally:
        adapter.close()


def test_starrocks_sizes_strings_loaded_after_analyze_at_their_declared_length(starrocks_engine):
    """Owner decision 2026-12-16: average string lengths count only when ANALYZE ran after
    the table's last load. Analyze short strings, then load longer ones: the estimate must
    switch to the declared length and still cover what StarRocks reads."""
    import pymysql

    from tests.live.conftest import ACCURACY, HOST

    measure = ACCURACY["starrocks"][0]
    port = starrocks_engine.make("ro").conf.port
    admin = pymysql.connect(host=HOST, port=port, user="root", password="", autocommit=True)
    sql = "SELECT * FROM stoplog_test.grown_strings"
    try:
        cur = admin.cursor()
        cur.execute("DROP TABLE IF EXISTS stoplog_test.grown_strings")
        cur.execute(
            "CREATE TABLE stoplog_test.grown_strings (id INT, body VARCHAR(300)) DUPLICATE KEY(id) "
            "DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES('replication_num' = '1')"
        )
        cur.execute("INSERT INTO stoplog_test.grown_strings SELECT id, 'ab' FROM stoplog_test.orders WHERE id <= 20000")
        time.sleep(1.5)  # both times are kept to the second
        cur.execute("ANALYZE FULL TABLE stoplog_test.grown_strings WITH SYNC MODE")
        cur.fetchall()
        adapter = starrocks_engine.make("ro")
        try:
            before = adapter.estimate(sql)
            assert before.ok, before.error
            time.sleep(1.5)
            cur.execute(
                "INSERT INTO stoplog_test.grown_strings SELECT id + 20000, repeat('z', 250) "
                "FROM stoplog_test.orders WHERE id <= 20000"
            )
            after = adapter.estimate(sql)
        finally:
            adapter.close()
    finally:
        admin.close()
    assert after.ok, after.error
    # Fresh statistics: the 2-byte average (+ offset + null flag) for 20,000 rows.
    assert before.bytes < 20000 * 20, before.details
    # Stale: 40,000 rows at the declared 300 bytes + 4 + 1, which covers the read.
    actual = measure(sql)["bytes"]
    assert after.bytes >= actual > 20000 * 250, (after.bytes, actual, after.details)
    assert after.details["scans"][0]["width_bound"] >= 300 + 4 + 1 + 4 + 1


def test_starrocks_server_enforces_the_row_cap_and_timeout(starrocks_engine):
    adapter = starrocks_engine.make("ro")
    try:
        cols, rows = adapter._run("SELECT id FROM stoplog_test.orders", max_rows=4)
        assert len(rows) == 5  # sql_select_limit = cap + 1, applied by the server
        _, limit = adapter._run("SELECT @@sql_select_limit, @@query_timeout", timeout=7, max_rows=4)
        assert [int(v) for v in limit[0]] == [5, 7]
        t0 = time.monotonic()
        with pytest.raises(AdapterError, match="timeout"):
            adapter.execute(starrocks_engine.sql["slow"], timeout_seconds=1, max_rows=1)
        assert time.monotonic() - t0 < 10
    finally:
        adapter.close()


def test_starrocks_and_sqlglot_agree_on_quotes_comments_and_hints(starrocks_engine):
    adapter = starrocks_engine.make("ro")
    try:
        r = adapter.execute("""SELECT "users_pii" AS a, 'it\\'s' AS b""", timeout_seconds=10, max_rows=1)
        assert r.rows == [["users_pii", "it's"]]  # "..." is a string and \\' an escaped quote, as sqlglot reads them
        r = adapter.execute("SELECT 1 AS a --x\n, 2 AS b", timeout_seconds=10, max_rows=1)
        assert r.columns == ["a", "b"]  # --x is a comment, as in sqlglot's starrocks dialect
        r = adapter.execute("SELECT 1 AS a /*! , 2 AS b */", timeout_seconds=10, max_rows=1)
        assert r.columns == ["a"]  # StarRocks does not run /*! */ (the guard blocks it anyway)
        r = adapter.execute("SELECT 1 AS a /* /* */ , 2 AS b -- */", timeout_seconds=10, max_rows=1)
        assert r.columns == ["a", "b"]  # not nested, as in sqlglot's starrocks dialect
    finally:
        adapter.close()
    parsed = analyze("SELECT 1 AS a /* /* */ , 2 AS b -- */", "starrocks").parsed
    assert parsed is not None and len(parsed.expressions) == 2
    assert "executable_comment" in _blocks("SELECT /*+ SET_VAR(query_timeout = 86400) */ 1", "starrocks")


# ---------------------------------------------------------------- Dremio


def test_dremio_does_not_nest_comments_so_the_guard_blocks_them(dremio_engine):
    """Found while building this adapter: sqlglot's dremio dialect nests block comments
    but Dremio does not, so this read of users_pii looked like `SELECT 1 AS a` to the
    guard and passed every table rule."""
    sql = "SELECT 1 AS a /* /* */ , ssn FROM users_pii -- */"
    parsed = analyze(sql, "dremio").parsed
    assert parsed is not None and parsed.find(__import__("sqlglot").exp.Table) is None  # sqlglot sees no table
    adapter = dremio_engine.make("ro")
    try:
        r = adapter.execute(sql, timeout_seconds=30, max_rows=5)
    finally:
        adapter.close()
    assert r.columns == ["a", "ssn"] and len(r.rows) == 5  # Dremio read the PII table
    assert "nested_comment" in _blocks(sql, "dremio")


def test_dremio_every_oss_user_is_an_administrator(dremio_engine):
    adapter = dremio_engine.make("rw")
    try:
        with pytest.raises(PreflightError, match="allow_admin"):
            adapter.preflight()
        assert adapter._is_admin is True
    finally:
        adapter.close()
    ok = dremio_engine.make("ro")
    assert any("allow_admin is on" in w for w in ok.preflight())


def test_dremio_plan_check_refuses_writes_and_ddl(dremio_engine):
    before = dremio_engine.scratch_count()
    adapter = dremio_engine.make("ro")
    try:
        for sql in (
            "INSERT INTO $scratch.scratch VALUES (1)",
            "DELETE FROM $scratch.scratch",
            "CREATE TABLE $scratch.should_not_exist AS SELECT 1 AS x",
            'CREATE VIEW "@stoplog_user".should_not_exist AS SELECT 1 AS x',
            'ALTER SYSTEM SET "planner.timeout_per_phase_ms" = 60001',
        ):
            with pytest.raises(AdapterError, match="read-only|fail-closed"):
                adapter.execute(sql, timeout_seconds=30, max_rows=1)
        tables = {(t["schema"], t["name"]) for t in adapter.list_tables()}
    finally:
        adapter.close()
    assert ("$scratch", "should_not_exist") not in tables
    assert dremio_engine.scratch_count() == before


def test_dremio_estimate_counts_filtered_scans_at_full_size(dremio_engine):
    adapter = dremio_engine.make("ro")
    try:
        full = adapter.estimate("SELECT id, amount FROM $scratch.orders")
        filtered = adapter.estimate("SELECT id, amount FROM $scratch.orders WHERE id = 42")
    finally:
        adapter.close()
    assert full.ok and filtered.ok, (full.error, filtered.error)
    assert filtered.bytes == full.bytes  # Iceberg data files are read whole; the filter is not trusted to prune


def test_dremio_timeout_cancels_the_job_on_the_server(dremio_engine):
    adapter = dremio_engine.make("ro")
    try:
        t0 = time.monotonic()
        with pytest.raises(AdapterError, match="cancelled on the server") as e:
            adapter.execute(dremio_engine.sql["slow"], timeout_seconds=2, max_rows=1)
        assert time.monotonic() - t0 < 10
        job_id = str(e.value).split("job ")[1].split()[0]
        state = None
        for _ in range(50):
            state = adapter._call("GET", f"/api/v3/job/{job_id}").get("jobState")
            if state in ("CANCELED", "CANCELLED", "FAILED", "COMPLETED"):
                break
            time.sleep(0.2)
        assert state in ("CANCELED", "CANCELLED"), state
    finally:
        adapter.close()


def test_oracle_column_statistics_show_values_so_the_guard_blocks_them(oracle_engine):
    """ALL_TAB_COL_STATISTICS and ALL_TAB_COLUMNS carry LOW_VALUE / HIGH_VALUE for any
    column the user can read; users_pii is readable by the role but blocked by policy.
    (The adapter's EXPLAIN PLAN check happens to refuse dictionary views for this role,
    so the leak is shown on a plain connection as the same user.)"""
    import oracledb

    from .conftest import HOST, RO_PASSWORD

    conn = oracledb.connect(user="stoplog_ro", password=RO_PASSWORD, dsn=f"{HOST}:11521/FREEPDB1")
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT low_value, high_value FROM all_tab_col_statistics WHERE table_name = 'USERS_PII' AND column_name = 'SSN'"
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    assert rows and rows[0][0] is not None  # a raw encoding of a real SSN
    for view in ("all_tab_col_statistics", "all_tab_columns", "user_tab_histograms"):
        assert "catalog_statistics" in _blocks(f"SELECT * FROM {view}", "oracle")
