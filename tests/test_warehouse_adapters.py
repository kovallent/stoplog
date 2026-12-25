"""Snowflake, BigQuery and Databricks adapters against MOCKED clients.

No real warehouse credentials are used here. These tests pin down the SQL each adapter
sends, how it reads dry-run output, and that unsafe identities are refused. They do
not prove behaviour against a live warehouse; see docs/TESTING.md.
"""

from __future__ import annotations

import json
import math
from types import SimpleNamespace

import pytest

from stoplog.adapters.base import AdapterError, PreflightError
from stoplog.adapters.bigquery import BigQueryAdapter
from stoplog.adapters.databricks import (
    DatabricksAdapter,
    parse_explain_cost,
    plan_problem,
    scan_bytes,
    single_query_problem,
)
from stoplog.adapters.snowflake import SnowflakeAdapter
from stoplog.config import BigQueryConnection, DatabricksConnection, SnowflakeConnection, load_connection
from stoplog.engine import Guard


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.description = None
        self._rows: list = []
        self.sfqid = "01abc"
        self.query_id = "dbq-1"

    def execute(self, sql, params=None, **kw):
        self.conn.log.append((sql, params))
        if kw:
            self.conn.log.append(("kwargs", kw))
        for pattern, (cols, rows) in self.conn.responses.items():
            if sql.startswith(pattern):
                if isinstance(rows, Exception):
                    raise rows
                self.description = [(c,) for c in cols]
                self._rows = list(rows)
                return self
        self.description, self._rows = [], []
        return self

    def fetchall(self):
        return self._rows

    def fetchmany(self, n):
        return self._rows[:n]

    def close(self):
        pass


class FakeConn:
    def __init__(self, responses, name=None):
        self.responses = responses
        self.log: list = []
        self.name = name

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        pass


# ---------------------------------------------------------------- Snowflake


def sf_conf(**kw):
    base = dict(
        type="snowflake",
        account="acme",
        user="agent",
        role="AGENT_RO",
        warehouse="AGENT_WH",
        warehouse_size="X-SMALL",
        credit_usd=3.0,
    )
    base.update(kw)
    return SnowflakeConnection.model_validate(base)


SF_SESSION = "SELECT CURRENT_SECONDARY_ROLES()"
NO_SECONDARY = '{"roles":"","value":""}'


SF_WH_COLS = [
    "name",
    "state",
    "type",
    "size",
    "resource_constraint",
    "enable_query_acceleration",
    "query_acceleration_max_scale_factor",
]


def sf_warehouses(*rows):
    """A SHOW WAREHOUSES answer. Each row: (name, type, size[, resource_constraint[, qas, scale]])."""
    out = []
    for r in rows:
        name, kind, size, *rest = r
        constraint = rest[0] if rest else "STANDARD_GEN_1"
        qas = rest[1] if len(rest) > 1 else "false"
        scale = rest[2] if len(rest) > 2 else 8
        out.append((name, "SUSPENDED", kind, size, constraint, qas, scale))
    return (SF_WH_COLS, out)


#: Every test warehouse, standard generation 1 X-Small unless a test says otherwise.
SF_WAREHOUSES = sf_warehouses(
    *[(n, "STANDARD", "X-Small") for n in ("AGENT_WH", "CAPPED", "AGENT_CAPPED_XS", "HEAVY_WH")]
)


def sf_adapter(responses, session=(NO_SECONDARY, "AGENT_RO"), **kw):
    """A Snowflake adapter on fake connections. Each connection first answers the
    adapter's session check (secondary roles, current role) with `session`."""
    conns: dict = {}
    merged = {SF_SESSION: (["S", "R"], [session]), "SHOW WAREHOUSES LIKE": SF_WAREHOUSES, **responses}

    def connect(wh):
        conns[wh] = FakeConn(merged, wh)
        return conns[wh]

    return SnowflakeAdapter(sf_conf(**kw), connect), conns


def sf_log(conn):
    """The statements a fake connection received after its session check."""
    log = conn.log
    assert log[0] == ("USE SECONDARY ROLES NONE", None) and log[1][0].startswith(SF_SESSION), log[:2]
    return log[2:]


SF_OK = {
    "SELECT CURRENT_ROLE()": (["R", "W"], [("AGENT_RO", "AGENT_WH")]),
    'SHOW GRANTS TO ROLE "AGENT_RO"': (
        ["created_on", "privilege", "granted_on", "name"],
        [
            ("x", "USAGE", "WAREHOUSE", "AGENT_WH"),
            ("x", "SELECT", "TABLE", "DB.S.ORDERS"),
            ("x", "USAGE", "ROLE", "READER"),
        ],
    ),
    'SHOW GRANTS TO ROLE "READER"': (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "SELECT", "VIEW", "DB.S.V")],
    ),
}


def test_snowflake_role_is_required():
    with pytest.raises(Exception):
        SnowflakeConnection.model_validate(dict(type="snowflake", account="a", user="u", warehouse="w"))


def test_snowflake_preflight_accepts_read_only_role():
    ad, _ = sf_adapter(SF_OK)
    assert ad.preflight() == []


@pytest.mark.parametrize("role", ["ACCOUNTADMIN", "SYSADMIN", "SECURITYADMIN", "accountadmin", '"ORGADMIN"'])
def test_snowflake_preflight_refuses_admin_roles_before_connecting(role):
    ad, conns = sf_adapter({}, role=role)
    with pytest.raises(PreflightError, match="admin"):
        ad.preflight()
    assert conns == {}  # refused by name: no sign-in with an admin role at all


def test_snowflake_preflight_refuses_admin_session_role():
    ad, _ = sf_adapter({"SELECT CURRENT_ROLE()": (["R", "W"], [("ACCOUNTADMIN", "W")])})
    with pytest.raises(PreflightError, match="admin"):
        ad.preflight()


def test_snowflake_every_connection_turns_secondary_roles_off():
    ad, conns = sf_adapter(SF_OK)
    ad.preflight()
    ad.execute("SELECT 1", timeout_seconds=5, max_rows=1, warehouse="CAPPED")
    for conn in conns.values():
        sf_log(conn)  # USE SECONDARY ROLES NONE, then the check, before anything else


@pytest.mark.parametrize(
    "secondary", ['{"roles":"STOPLOG_RW","value":"STOPLOG_RW"}', '{"roles":"ALL","value":""}', "not json", None, "{}"]
)
def test_snowflake_active_secondary_roles_fail_closed(secondary):
    ad, _ = sf_adapter(SF_OK, session=(secondary, "AGENT_RO"))
    with pytest.raises(AdapterError, match="fail-closed"):
        ad.execute("SELECT 1", timeout_seconds=5, max_rows=1)
    e = ad.estimate("SELECT 1")
    assert not e.ok and "fail-closed" in e.error
    with pytest.raises(PreflightError, match="fail-closed"):
        ad.preflight()


def test_snowflake_session_on_another_role_fails_closed():
    ad, _ = sf_adapter(SF_OK, session=(NO_SECONDARY, "STOPLOG_RW"))
    with pytest.raises(AdapterError, match="not AGENT_RO"):
        ad.execute("SELECT 1", timeout_seconds=5, max_rows=1)


def test_snowflake_secondary_roles_command_error_fails_closed():
    ad, _ = sf_adapter({"USE SECONDARY ROLES": ([], RuntimeError("unsupported"))})
    with pytest.raises(AdapterError, match="secondary roles"):
        ad.execute("SELECT 1", timeout_seconds=5, max_rows=1)


def test_snowflake_refuses_write_grants_on_public():
    resp = dict(SF_OK)
    resp['SHOW GRANTS TO ROLE "PUBLIC"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "INSERT", "TABLE", "DB.S.LOG")],
    )
    ad, _ = sf_adapter(resp)
    with pytest.raises(PreflightError, match="INSERT on TABLE DB.S.LOG"):
        ad.preflight()


def test_snowflake_refuses_write_grants_through_database_roles():
    resp = dict(SF_OK)
    resp['SHOW GRANTS TO ROLE "READER"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "USAGE", "DATABASE_ROLE", "DB.WRITER")],
    )
    resp['SHOW GRANTS TO DATABASE ROLE "DB"."WRITER"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "UPDATE", "TABLE", "DB.S.ORDERS")],
    )
    ad, _ = sf_adapter(resp)
    with pytest.raises(PreflightError, match="UPDATE"):
        ad.preflight()


@pytest.mark.parametrize(
    "priv", ["CREATE TABLE", "APPLY TAG", "MANAGE WAREHOUSES", "EXECUTE ALERT", "WRITE", "IMPORT SHARE", "OWNERSHIP"]
)
def test_snowflake_refuses_other_write_privileges(priv):
    resp = dict(SF_OK)
    resp['SHOW GRANTS TO ROLE "READER"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", priv, "SCHEMA", "DB.S")],
    )
    ad, _ = sf_adapter(resp)
    with pytest.raises(PreflightError, match=priv):
        ad.preflight()


@pytest.mark.parametrize("priv", ["SELECT", "USAGE", "IMPORTED PRIVILEGES", "MONITOR", "READ", "REFERENCE_USAGE"])
def test_snowflake_accepts_read_privileges(priv):
    resp = dict(SF_OK)
    resp['SHOW GRANTS TO ROLE "READER"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", priv, "DATABASE", "DB")],
    )
    ad, _ = sf_adapter(resp)
    assert ad.preflight() == []


def test_snowflake_connection_per_thread():
    import threading

    opened: list = []

    def connect(wh):
        c = FakeConn({SF_SESSION: (["S", "R"], [(NO_SECONDARY, "AGENT_RO")])}, wh)
        opened.append(c)
        return c

    ad = SnowflakeAdapter(sf_conf(), connect)
    ad.estimate("SELECT 1")
    ad.estimate("SELECT 2")
    t = threading.Thread(target=lambda: ad.estimate("SELECT 3"))
    t.start()
    t.join()
    assert len(opened) == 2  # one for this thread (reused), one for the other thread


def test_snowflake_preflight_refuses_inherited_write_grants():
    resp = dict(SF_OK)
    resp['SHOW GRANTS TO ROLE "READER"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "DELETE", "TABLE", "DB.S.ORDERS")],
    )
    ad, _ = sf_adapter(resp)
    with pytest.raises(PreflightError, match="DELETE"):
        ad.preflight()


def test_snowflake_preflight_refuses_inherited_admin_role():
    resp = dict(SF_OK)
    resp['SHOW GRANTS TO ROLE "READER"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "USAGE", "ROLE", "SYSADMIN")],
    )
    resp['SHOW GRANTS TO ROLE "SYSADMIN"'] = (["created_on", "privilege", "granted_on", "name"], [])
    ad, _ = sf_adapter(resp)
    with pytest.raises(PreflightError, match="SYSADMIN"):
        ad.preflight()


def test_snowflake_preflight_fails_closed_on_error():
    ad, _ = sf_adapter({"SELECT CURRENT_ROLE()": ([], RuntimeError("network"))})
    with pytest.raises(PreflightError, match="fail-closed"):
        ad.preflight()


def test_snowflake_estimate_from_explain_json():
    plan = {
        "GlobalStats": {"partitionsTotal": 1000, "partitionsAssigned": 40, "bytesAssigned": 200 * 1024**3},
        "Operations": [],
    }
    ad, conns = sf_adapter({"EXPLAIN USING JSON": (["plan"], [(json.dumps(plan),)])})
    e = ad.estimate("SELECT id FROM orders")
    assert e.ok and e.source == "snowflake.explain" and e.accuracy == "heuristic"
    # 40 of 1000 partitions assigned: bytesAssigned plus the 1% scan overhead, no pruning margin by default.
    assert e.bytes == math.ceil(200 * 1024**3 * 1.01) and e.details["bytes_assigned"] == 200 * 1024**3
    assert e.details["pruned_scan_factor"] == 1.0 and e.details["scan_overhead_factor"] == 1.01
    assert e.details["partitions_assigned"] == 40 and e.details["bytes_accuracy"] == "planner_estimate"
    # 202 GiB at 512 MiB/s per credit-hour on X-SMALL (1 credit/h): 404 s ≈ 0.112 credits ≈ $0.34
    assert e.usd == pytest.approx(0.3367, rel=0.01)
    # The old 4x margin is still available as an option.
    ad4, _ = sf_adapter({"EXPLAIN USING JSON": (["plan"], [(json.dumps(plan),)])}, pruned_scan_factor=4.0)
    assert ad4.estimate("SELECT id FROM orders").bytes == math.ceil(800 * 1024**3 * 1.01)
    assert sf_log(conns[None])[0][0] == "EXPLAIN USING JSON SELECT id FROM orders"


@pytest.mark.parametrize(
    "assigned, p_assigned, p_total, factor, expected",
    [
        (100, 10, 10, 4.0, 100),  # no pruning: bytesAssigned as is
        (100, 1, 24, 4.0, 400),  # pruned: widened 4x
        (100, 20, 24, 4.0, 120),  # capped at the whole table (24/20 of assigned)
        (100, 1, 24, 1.0, 100),  # factor 1 turns widening off
        (0, 0, 24, 4.0, 0),  # everything pruned
        (100, 0, 0, 4.0, 100),  # no partition stats
    ],
)
def test_snowflake_pruned_scan_bytes(assigned, p_assigned, p_total, factor, expected):
    from stoplog.adapters.snowflake import _pruned_scan_bytes

    assert _pruned_scan_bytes(assigned, p_assigned, p_total, factor)[0] == expected


@pytest.mark.parametrize(
    "gs",
    [
        {"bytesAssigned": -1},
        {"bytesAssigned": 10, "partitionsTotal": -3, "partitionsAssigned": 1},
        {"bytesAssigned": "lots"},
    ],
)
def test_snowflake_malformed_explain_stats_fail_the_estimate(gs):
    ad, _ = sf_adapter({"EXPLAIN USING JSON": (["plan"], [(json.dumps({"GlobalStats": gs}),)])})
    assert not ad.estimate("SELECT 1").ok


def test_snowflake_estimate_errors_are_failed_estimates():
    ad, _ = sf_adapter({"EXPLAIN USING JSON": ([], RuntimeError("SQL compilation error: Object 'X' does not exist"))})
    e = ad.estimate("SELECT * FROM x")
    assert not e.ok and "does not exist" in e.error


def test_snowflake_execute_sets_timeout_tag_and_routes():
    ad, conns = sf_adapter({"SELECT id": (["ID"], [(1,), (2,), (3,)])})
    r = ad.execute("SELECT id FROM t LIMIT 2", timeout_seconds=45, max_rows=2, tags={"agent_id": "a1"})
    log = sf_log(conns[None])
    assert log[0] == ("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = %s", (45,))
    assert log[1][0] == "ALTER SESSION SET QUERY_TAG = %s" and json.loads(log[1][1][0])["agent_id"] == "a1"
    assert r.rows == [[1], [2]] and r.truncated and r.query_id == "01abc"
    ad.execute("SELECT id FROM t", timeout_seconds=120, max_rows=10, warehouse="AGENT_CAPPED_XS")
    assert "AGENT_CAPPED_XS" in conns  # separate connection bound to the capped warehouse


def test_snowflake_guard_routes_heavy_query(policy_factory):
    plan = {"GlobalStats": {"partitionsTotal": 10, "partitionsAssigned": 10, "bytesAssigned": 2000 * 1024**3}}
    ad, conns = sf_adapter({"EXPLAIN USING JSON": (["plan"], [(json.dumps(plan),)]), "SELECT": (["N"], [(1,)])})
    p = policy_factory(
        routing={"heavy_query_usd": 1.0, "warehouse": "AGENT_CAPPED_XS"}, cost={"approval_usd": 5, "max_usd": 10}
    )
    o = Guard(p, ad).run("SELECT count(*) AS n FROM orders", agent_id="a", session_id="s")
    assert o.status == "routed" and "AGENT_CAPPED_XS" in conns


# ----------------------------------------------------------------- BigQuery


def _tref(table_id, dataset="sales", project="proj"):
    return SimpleNamespace(project=project, dataset_id=dataset, table_id=table_id)


class FakeBQJob:
    def __init__(
        self,
        bytes_processed=0,
        statement_type="SELECT",
        rows=None,
        billed=None,
        tables=None,
        routines=None,
        raise_on_result=None,
    ):
        self.total_bytes_processed = bytes_processed
        self.statement_type = statement_type
        self.total_bytes_billed = billed
        self.referenced_tables = [_tref(t) for t in (tables or [])]
        self._properties = {"statistics": {"query": {"referencedRoutines": routines or []}}}
        self.job_id = "job_1"
        self.cache_hit = False
        self.location = "US"
        self.cancelled = False
        self._rows = rows or []
        self._raise = raise_on_result

    def result(self, max_results=None, timeout=None):
        if self._raise:
            raise self._raise
        return _Iter(self._rows[:max_results])

    def cancel(self):
        self.cancelled = True


class _Iter(list):
    schema = [SimpleNamespace(name="n")]


class FakeBQClient:
    def __init__(
        self, dry=None, real=None, raise_on_dry=None, tables=None, routines=None, datasets=None, table_perms=None
    ):
        self.calls: list = []
        self.dry, self.real, self.raise_on_dry = dry, real, raise_on_dry or None
        self.tables = tables or {}  # "proj.sales.t" -> SimpleNamespace(table_type, clustering_fields, schema)
        self.routines = routines or {}
        self.datasets = datasets or {}  # "proj.sales" -> list of access entries
        self.table_perms = table_perms or {}  # "proj.sales.t" -> granted permissions

    def query(self, sql, job_config=None):
        self.calls.append((sql, job_config))
        if job_config.dry_run:
            if self.raise_on_dry:
                raise self.raise_on_dry
            return self.dry
        return self.real

    def get_table(self, key):
        return self.tables.get(key) or SimpleNamespace(table_type="TABLE", clustering_fields=None, schema=[])

    def get_routine(self, key):
        return self.routines[key]

    def get_dataset(self, key):
        return SimpleNamespace(access_entries=self.datasets.get(key, []))

    def list_tables(self, ds, max_results=None):
        p, d = ds.split(".")
        return [_tref(k.split(".")[-1], d, p) for k in self.table_perms if k.startswith(ds + ".")] or [
            _tref("orders", d, p)
        ]

    def test_iam_permissions(self, table, permissions):
        return {"permissions": [x for x in self.table_perms.get(table, []) if x in permissions]}


class FakeHTTP:
    def __init__(self, granted=(), status=200):
        self.granted, self.status, self.calls = list(granted), status, []

    def post(self, url, json=None, timeout=None):
        self.calls.append((url, json))
        granted = [p for p in self.granted if p in json["permissions"]]
        return SimpleNamespace(status_code=self.status, text="denied", json=lambda: {"permissions": granted})


def bq_adapter(client, http=None, identity="stoplog-ro@proj.iam.gserviceaccount.com", **kw):
    # Skip per test, not per module: a module-level importorskip here used to skip
    # the Snowflake and Databricks tests below it too.
    bigquery = pytest.importorskip("google.cloud.bigquery")
    conf = BigQueryConnection.model_validate(
        {"type": "bigquery", "project": "proj", "default_dataset": "sales", "credentials_file": "/dev/null", **kw}
    )
    return BigQueryAdapter(conf, client, bigquery, http=http, identity=identity)


def test_bigquery_dry_run_estimate_is_exact():
    client = FakeBQClient(dry=FakeBQJob(bytes_processed=2 * 1024**4, tables=["events"]))
    e = bq_adapter(client).estimate("SELECT * FROM events")
    assert e.accuracy == "exact" and e.bytes == 2 * 1024**4 and e.usd == pytest.approx(12.5, rel=1e-4)
    cfg = client.calls[0][1]
    assert cfg.dry_run is True and cfg.use_query_cache is False
    assert cfg.default_dataset.dataset_id == "sales"


def test_bigquery_minimum_billing_is_per_referenced_table():
    one = bq_adapter(FakeBQClient(dry=FakeBQJob(bytes_processed=1, tables=["a"]))).estimate("SELECT 1 FROM a")
    three = bq_adapter(FakeBQClient(dry=FakeBQJob(bytes_processed=3, tables=["a", "b", "c"]))).estimate(
        "SELECT 1 FROM a, b, c"
    )
    assert one.details["billed_bytes_upper"] >= 10 * 1024**2
    assert three.details["billed_bytes_upper"] >= 30 * 1024**2
    assert three.usd > 2.5 * one.usd


def test_bigquery_backstop_covers_the_per_table_minimum(policy_factory):
    """Three tiny tables bill at least 30 MB; a backstop of estimate + 10 MiB would fail
    the job, so the ceiling starts from the billed upper bound."""
    real = FakeBQJob(billed=30 * 1024**2, rows=[SimpleNamespace(values=lambda: [1])])
    client = FakeBQClient(dry=FakeBQJob(bytes_processed=3000, tables=["orders", "customers", "regions"]), real=real)
    o = Guard(policy_factory(), bq_adapter(client)).run(
        "SELECT count(*) AS n FROM orders o JOIN customers c ON o.customer_id = c.customer_id JOIN regions r ON r.id = c.region_id",
        agent_id="a",
        session_id="s",
    )
    assert o.executed, o.reasons
    assert client.calls[-1][1].maximum_bytes_billed >= 30 * 1024**2


def test_bigquery_clustered_and_external_tables_are_not_exact():
    tables = {
        "proj.sales.events": SimpleNamespace(table_type="TABLE", clustering_fields=["user_id"], schema=[]),
        "proj.sales.ext": SimpleNamespace(table_type="EXTERNAL", clustering_fields=None, schema=[]),
    }
    c = bq_adapter(FakeBQClient(dry=FakeBQJob(bytes_processed=10**9, tables=["events"]), tables=tables)).estimate(
        "SELECT 1 FROM events"
    )
    assert c.accuracy == "upper_bound" and c.details["clustered_tables"] == ["sales.events"]
    x = bq_adapter(FakeBQClient(dry=FakeBQJob(bytes_processed=10**9, tables=["ext"]), tables=tables)).estimate(
        "SELECT 1 FROM ext"
    )
    assert x.accuracy == "heuristic"


def test_bigquery_information_schema_and_unreadable_tables_lower_the_tier():
    """Found live: dry runs list INFORMATION_SCHEMA views as referenced tables, and
    get_table on them is a 404. That must not fail the estimate."""

    class NoMeta(FakeBQClient):
        def get_table(self, key):
            raise RuntimeError("404 Not found: Dataset proj:sales.INFORMATION_SCHEMA")

    meta = FakeBQJob(bytes_processed=0, tables=[])
    meta.referenced_tables = [_tref("TABLES", "sales.INFORMATION_SCHEMA")]
    e = bq_adapter(NoMeta(dry=meta)).estimate("SELECT table_name FROM sales.INFORMATION_SCHEMA.TABLES")
    assert e.ok and e.accuracy == "upper_bound" and e.details["billed_bytes_upper"] >= 10 * 1024**2
    e = bq_adapter(NoMeta(dry=FakeBQJob(bytes_processed=10, tables=["orders"]))).estimate("SELECT 1 FROM orders")
    assert e.ok and e.accuracy == "heuristic"


def test_bigquery_upper_bound_estimates_keep_the_byte_backstop(policy_factory):
    tables = {"proj.sales.events": SimpleNamespace(table_type="TABLE", clustering_fields=["user_id"], schema=[])}
    real = FakeBQJob(billed=10 * 1024**2, rows=[SimpleNamespace(values=lambda: [7])])
    client = FakeBQClient(dry=FakeBQJob(bytes_processed=1024**3, tables=["events"]), real=real, tables=tables)
    o = Guard(policy_factory(), bq_adapter(client)).run(
        "SELECT count(*) AS n FROM events", agent_id="a", session_id="s"
    )
    assert o.executed and client.calls[-1][1].maximum_bytes_billed is not None


@pytest.mark.parametrize(
    "routine, why",
    [
        (SimpleNamespace(remote_function_options=object(), language="SQL"), "remote function"),
        (SimpleNamespace(remote_function_options=None, language="PYTHON"), "PYTHON routine"),
    ],
)
def test_bigquery_remote_and_python_routines_fail_the_estimate(routine, why, policy_factory):
    ref = {"projectId": "proj", "datasetId": "sales", "routineId": "enrich"}
    client = FakeBQClient(
        dry=FakeBQJob(bytes_processed=100, tables=["orders"], routines=[ref]), routines={"proj.sales.enrich": routine}
    )
    e = bq_adapter(client).estimate("SELECT sales.enrich(note) AS x FROM orders")
    assert not e.ok and why in e.error
    o = Guard(policy_factory(), bq_adapter(client)).run(
        "SELECT sales.enrich(note) AS x FROM orders", agent_id="a", session_id="s"
    )
    assert o.status == "blocked" and not o.executed


def test_bigquery_sql_and_javascript_udfs_are_allowed():
    refs = [
        {"projectId": "proj", "datasetId": "sales", "routineId": "f"},
        {"projectId": "proj", "datasetId": "sales", "routineId": "g"},
    ]
    client = FakeBQClient(
        dry=FakeBQJob(bytes_processed=100, tables=["orders"], routines=refs),
        routines={
            "proj.sales.f": SimpleNamespace(remote_function_options=None, language="SQL"),
            "proj.sales.g": SimpleNamespace(remote_function_options=None, language="JAVASCRIPT"),
        },
    )
    e = bq_adapter(client).estimate("SELECT sales.f(id), sales.g(id) FROM orders")
    assert e.ok and e.details["routines"] == 2


def test_bigquery_dry_run_error_fails():
    e = bq_adapter(FakeBQClient(raise_on_dry=RuntimeError("Not found: Table proj:sales.x"))).estimate("SELECT 1 FROM x")
    assert not e.ok and "Not found" in e.error


def test_bigquery_execute_sets_byte_cap_timeout_and_labels():
    real = FakeBQJob(billed=20 * 1024**2)
    real._rows = _Iter([SimpleNamespace(values=lambda: [1]), SimpleNamespace(values=lambda: [2])])
    client = FakeBQClient(dry=FakeBQJob(), real=real)
    r = bq_adapter(client).execute(
        "SELECT n FROM t", timeout_seconds=30, max_rows=1, tags={"agent_id": "Claude Desktop"}, max_bytes_billed=12345
    )
    assert client.calls[0][1].dry_run is True  # the statement type is checked first
    cfg = client.calls[1][1]
    assert int(cfg.maximum_bytes_billed) == 12345 and int(cfg.job_timeout_ms) == 30000
    assert cfg.labels["agent_id"] == "claude_desktop"
    assert r.rows == [[1]] and r.truncated and r.actual_bytes == 20 * 1024**2 and r.actual_usd is not None


def test_bigquery_execute_reuses_the_estimate_statement_type():
    client = FakeBQClient(dry=FakeBQJob(bytes_processed=100, tables=["t"]), real=FakeBQJob(billed=0))
    ad = bq_adapter(client)
    ad.estimate("SELECT n FROM t")
    ad.execute("SELECT n FROM t", timeout_seconds=30, max_rows=1)
    assert [bool(c[1].dry_run) for c in client.calls] == [True, False]


@pytest.mark.parametrize("stype", ["SCRIPT", "DROP_TABLE", "CREATE_TABLE_AS_SELECT", "INSERT", None])
def test_bigquery_execute_refuses_anything_but_select(stype):
    """BigQuery runs `SELECT 1; DROP TABLE t` as a script, so the adapter refuses any
    non-SELECT statement type itself, under the AST guard."""
    client = FakeBQClient(dry=FakeBQJob(statement_type=stype), real=FakeBQJob())
    with pytest.raises(AdapterError, match="not SELECT"):
        bq_adapter(client).execute("SELECT 1; DROP TABLE t", timeout_seconds=30, max_rows=1)
    assert all(c[1].dry_run for c in client.calls)


def test_bigquery_execute_allows_writes_only_with_allow_write_grants():
    client = FakeBQClient(dry=FakeBQJob(statement_type="INSERT"), real=FakeBQJob(billed=0))
    bq_adapter(client, allow_write_grants=True).execute("INSERT INTO t VALUES (1)", timeout_seconds=30, max_rows=1)
    assert [bool(c[1].dry_run) for c in client.calls] == [False]


def test_bigquery_client_timeout_cancels_the_job():
    from concurrent.futures import TimeoutError as FutureTimeout

    real = FakeBQJob(raise_on_result=FutureTimeout())
    client = FakeBQClient(dry=FakeBQJob(), real=real)
    with pytest.raises(AdapterError, match="timeout"):
        bq_adapter(client).execute("SELECT n FROM t", timeout_seconds=1, max_rows=1)
    assert real.cancelled


def test_bigquery_guard_blocks_non_select_statement_type(policy_factory):
    client = FakeBQClient(dry=FakeBQJob(bytes_processed=100, statement_type="SCRIPT"))
    ad = bq_adapter(client)
    o = Guard(policy_factory(), ad).run("SELECT 1 AS a", agent_id="a", session_id="s")
    assert o.status == "blocked" and len(client.calls) == 1  # only the dry run


def test_bigquery_guard_end_to_end_with_backstop(policy_factory):
    real = FakeBQJob(billed=10 * 1024**2)
    real._rows = _Iter([SimpleNamespace(values=lambda: [7])])
    client = FakeBQClient(dry=FakeBQJob(bytes_processed=1024**3, tables=["orders"]), real=real)
    o = Guard(policy_factory(), bq_adapter(client)).run(
        "SELECT count(*) AS n FROM `proj.sales.orders`", agent_id="a", session_id="s"
    )
    assert o.status == "rewritten" and o.result.rows == [[7]]
    real_cfg = client.calls[1][1]
    billed = 1024**3 + 11 * 1024**2
    assert real_cfg.maximum_bytes_billed == int(billed * 1.2) + 10 * 1024**2


def test_bigquery_cannot_route(policy_factory):
    client = FakeBQClient(dry=FakeBQJob(bytes_processed=1024**4))
    p = policy_factory(routing={"heavy_query_usd": 1, "warehouse": "x"}, cost={"approval_usd": 9, "max_usd": 10})
    assert Guard(p, bq_adapter(client)).run("SELECT 1 AS a", agent_id="a", session_id="s").status == "blocked"


# BigQuery preflight: real IAM checks (mocked here, live in tests/live/test_bigquery.py)


def test_bigquery_preflight_accepts_a_read_only_identity():
    http = FakeHTTP(granted=["bigquery.jobs.create"])
    warnings = bq_adapter(FakeBQClient(), http=http).preflight()
    assert http.calls and "proj:testIamPermissions" in http.calls[0][0]
    assert all("can write" not in w for w in warnings)


@pytest.mark.parametrize("perm", ["bigquery.tables.updateData", "bigquery.datasets.create", "bigquery.tables.delete"])
def test_bigquery_preflight_refuses_project_write_permissions(perm):
    with pytest.raises(PreflightError, match=perm.replace(".", r"\.")):
        bq_adapter(FakeBQClient(), http=FakeHTTP(granted=["bigquery.jobs.create", perm])).preflight()


def test_bigquery_preflight_write_permissions_allowed_explicitly():
    w = bq_adapter(
        FakeBQClient(),
        http=FakeHTTP(granted=["bigquery.jobs.create", "bigquery.tables.create"]),
        allow_write_grants=True,
    ).preflight()
    assert any("allow_write_grants is on" in x for x in w)


@pytest.mark.parametrize("perm", ["resourcemanager.projects.setIamPolicy", "iam.serviceAccounts.actAs"])
def test_bigquery_preflight_refuses_admin_permissions_even_with_allow_write_grants(perm):
    with pytest.raises(PreflightError, match="admin"):
        bq_adapter(
            FakeBQClient(), http=FakeHTTP(granted=["bigquery.jobs.create", perm]), allow_write_grants=True
        ).preflight()


def test_bigquery_preflight_refuses_table_write_permissions():
    client = FakeBQClient(table_perms={"proj.sales.orders": ["bigquery.tables.updateData"]})
    with pytest.raises(PreflightError, match=r"table sales\.orders: bigquery\.tables\.updateData"):
        bq_adapter(client, http=FakeHTTP(granted=["bigquery.jobs.create"])).preflight()


@pytest.mark.parametrize(
    "entry",
    [
        SimpleNamespace(role="WRITER", entity_type="userByEmail", entity_id="stoplog-ro@proj.iam.gserviceaccount.com"),
        SimpleNamespace(
            role="roles/bigquery.dataEditor",
            entity_type="iamMember",
            entity_id="serviceAccount:stoplog-ro@proj.iam.gserviceaccount.com",
        ),
        SimpleNamespace(role="OWNER", entity_type="specialGroup", entity_id="allAuthenticatedUsers"),
    ],
)
def test_bigquery_preflight_refuses_dataset_acl_writes(entry):
    """An empty dataset has no table to test, so its access list is read too."""
    client = FakeBQClient(datasets={"proj.sales": [entry]})
    with pytest.raises(PreflightError, match="dataset proj.sales"):
        bq_adapter(client, http=FakeHTTP(granted=["bigquery.jobs.create"])).preflight()


def test_bigquery_preflight_warns_on_group_writers():
    client = FakeBQClient(
        datasets={
            "proj.sales": [SimpleNamespace(role="WRITER", entity_type="groupByEmail", entity_id="eng@example.com")]
        }
    )
    w = bq_adapter(client, http=FakeHTTP(granted=["bigquery.jobs.create"])).preflight()
    assert any("eng@example.com" in x for x in w)


def test_bigquery_preflight_fails_closed_when_iam_cannot_be_tested():
    with pytest.raises(PreflightError, match="fail-closed"):
        bq_adapter(FakeBQClient(), http=FakeHTTP(status=403)).preflight()
    with pytest.raises(PreflightError, match="fail-closed"):
        bq_adapter(FakeBQClient(), http=None).preflight()


def test_bigquery_preflight_needs_job_create():
    with pytest.raises(PreflightError, match="jobUser"):
        bq_adapter(FakeBQClient(), http=FakeHTTP(granted=[])).preflight()


# --------------------------------------------------------------- Databricks

EXPLAIN_COST = """== Optimized Logical Plan ==
Aggregate [status#1], [status#1, count(1) AS n#2L], Statistics(sizeInBytes=1.2 KiB, rowCount=3)
+- Project [status#1], Statistics(sizeInBytes=1.5 GiB)
   +- Relation main.sales.orders[order_id#0L,status#1] parquet, Statistics(sizeInBytes=12.0 GiB, rowCount=9.1E+8)

== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
"""


def test_parse_explain_cost_sums_leaf_relations():
    total, leaves = parse_explain_cost(EXPLAIN_COST)
    assert leaves == [12 * 1024**3] and total == 12 * 1024**3
    join = EXPLAIN_COST.replace(
        "   +- Relation main.sales.orders",
        "   +- Relation main.sales.customers[c#3] parquet, Statistics(sizeInBytes=2.0 GiB)\n   +- Relation main.sales.orders",
    )
    assert parse_explain_cost(join)[0] == 14 * 1024**3


PHYSICAL = """== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- == Initial Plan ==
   ColumnarToRow
   +- PhotonResultStage
      +- PhotonGroupingAgg(keys=[status#1], functions=[count(1)])
         +- PhotonShuffleExchangeSource
            +- PhotonShuffleMapStage
               +- PhotonShuffleExchangeSink hashpartitioning(status#1, 200)
                  +- PhotonScan parquet main.sales.orders[status#1] DataFilters: [], ReadSchema: struct<status:string>
"""
SELECT_PLAN = EXPLAIN_COST.split("== Physical Plan ==")[0] + PHYSICAL
PRIVS = "\nSELECT 'metastore'"
MEMBER = "SELECT is_account_group_member"


def db_adapter(responses, **kw):
    conns: dict = {}
    merged = {
        "EXPLAIN COST": (["plan"], [(SELECT_PLAN,)]),
        "EXPLAIN ": (["plan"], [(PHYSICAL,)]),
        "SELECT current_user()": (["u", "a"], [("sp-agent", False)]),
        PRIVS: (["l", "o", "g", "p"], []),
        MEMBER: (["a", "w"], [(False, False)]),
    }
    merged = {**responses, **{k: v for k, v in merged.items() if k not in responses}}

    def connect(path):
        conns[path] = FakeConn(merged, path)
        return conns[path]

    base = {
        "type": "databricks",
        "server_hostname": "h",
        "http_path": "/main",
        "access_token": "t",
        "routing_http_path": "/capped",
    }
    conf = DatabricksConnection.model_validate({**base, **kw})
    return DatabricksAdapter(conf, connect), conns


def test_databricks_estimate():
    ad, conns = db_adapter({})
    e = ad.estimate("SELECT status, count(*) FROM orders GROUP BY status")
    assert e.ok and e.accuracy == "heuristic" and e.bytes == 12 * 1024**3
    # 12 GiB / 500 MiB/s = 24.6 s at 12 DBU/h × $0.70 ≈ $0.057
    assert e.usd == pytest.approx(0.0573, rel=0.02)
    assert conns["/main"].log[0][0].startswith("EXPLAIN COST SELECT")


DAY = "[isnotnull(d#7), (d#7 = 2026-03-01)]"


def _scan_plan(*filters, table="main.sales.orders", extra=""):
    """EXPLAIN FORMATTED text in the live shape, one scan for each filter list."""
    head = "== Physical Plan ==\nAdaptiveSparkPlan (9)\n+- PhotonAgg (8)\n"
    scans = [
        f"({i}) PhotonScan parquet {table}\nOutput [1]: [status#1]\nLocation: PreparedDeltaFileIndex [s3://b/x]\n"
        f"PartitionFilters: {f}\nReadSchema: struct<status:string>\n"
        for i, f in enumerate(filters, 1)
    ]
    return head + "\n\n" + "\n".join(scans) + extra


def _delta(size=10 * 1024**3, files=100, parts='["d"]', features='["appendOnly"]', stats=None):
    cols = ["format", "sizeInBytes", "numFiles", "partitionColumns", "tableFeatures", "statistics"]
    return (cols, [("delta", size, files, parts, features, stats)])


def _bound_adapter(query_plan, lookup_plan=None, lookup=(2, 1_000_000, 524_288), leaves=1, detail=None, **kw):
    leaf = "   +- Relation main.sales.orders[order_id#0L,status#1] parquet, Statistics(sizeInBytes=12.0 GiB)\n"
    cost = "== Optimized Logical Plan ==\nJoin Inner, Statistics(sizeInBytes=1.5 GiB)\n" + leaf * leaves + PHYSICAL
    ad, conns = db_adapter(
        {
            "EXPLAIN COST": (["plan"], [(cost,)]),
            "EXPLAIN FORMATTED SELECT COUNT(*) AS files": (["plan"], [(lookup_plan or _scan_plan(DAY),)]),
            "EXPLAIN FORMATTED": (["plan"], [(query_plan,)]),
            "DESCRIBE DETAIL": detail or _delta(),
            "SELECT COUNT(*) AS files": (["f", "b", "o"], lookup if isinstance(lookup, Exception) else [lookup]),
        },
        catalog="main",
        schema="sales",
        **kw,
    )
    return ad, conns


ONE_DAY = "SELECT COUNT(status) FROM orders WHERE d = '2026-03-01'"
WHOLE = scan_bytes(10 * 1024**3, 100, 0)


def _lookups(conns):
    return [q for q, _ in conns["/main"].log if str(q).startswith("SELECT COUNT(*) AS files")]


def test_databricks_table_is_priced_by_its_files_and_their_footers():
    ad, conns = _bound_adapter(_scan_plan("[]"))
    e = ad.estimate("SELECT COUNT(status) FROM orders")
    assert e.ok and e.bytes == WHOLE > 10 * 1024**3 and not _lookups(conns)
    # Tiny files are read at most twice.
    assert scan_bytes(1000, 10, 0) == 2010


def test_databricks_partition_filter_is_priced_by_the_files_it_leaves():
    ad, conns = _bound_adapter(_scan_plan(DAY.replace("#7", "#99")))
    e = ad.estimate(ONE_DAY)
    assert e.ok and e.bytes == 1_010_000 + 524_288
    (lookup,) = _lookups(conns)
    assert "FROM `main`.`sales`.`orders` WHERE d = '2026-03-01' GROUP BY" in lookup
    log = [q for q, _ in conns["/main"].log]
    i = log.index(lookup)
    assert log[i - 1] == "SET STATEMENT_TIMEOUT = 5" and log[i + 1] == "RESET STATEMENT_TIMEOUT"
    assert e.details["tables"][0]["lookups"][0]["files"] == 2


@pytest.mark.parametrize(
    "case, sql, kw",
    [
        ("the scan has no partition filter", ONE_DAY, {"query_plan": _scan_plan("[]")}),
        ("the lookup prunes on something the scan does not", ONE_DAY, {"query_plan": _scan_plan("[isnotnull(d#7)]")}),
        ("the lookup prunes nothing", ONE_DAY, {"lookup_plan": _scan_plan("[]")}),
        (
            "the lookup's plan has another filter, such as a row filter",
            ONE_DAY,
            {"lookup_plan": _scan_plan(DAY, extra="\n\n(2) PhotonFilter\nInput [1]: [x#1]\n")},
        ),
        (
            "the lookup's scan filters on data",
            ONE_DAY,
            {"lookup_plan": _scan_plan(DAY).replace("ReadSchema", "DataFilters: [(x#1 = 2)]\nReadSchema")},
        ),
        ("the filter list is shortened", ONE_DAY, {"query_plan": _scan_plan("[isnotnull(d#7), ... 3 more fields]")}),
        ("the lookup fails or times out", ONE_DAY, {"lookup": RuntimeError("STATEMENT_TIMEOUT")}),
        ("lookups are off", ONE_DAY, {"lookup_timeout_seconds": 0}),
        ("the table is small", ONE_DAY, {"lookup_min_bytes": 11 * 1024**3}),
        ("not partitioned", ONE_DAY, {"detail": _delta(parts="[]")}),
        ("a literal could imitate the plan", ONE_DAY + " AND status <> 'x), (d#7 = 1'", {}),
    ],
)
def test_databricks_partition_filter_keeps_the_full_size_without_proof(case, sql, kw):
    ad, _ = _bound_adapter(**{"query_plan": _scan_plan(DAY), **kw})
    e = ad.estimate(sql)
    assert e.ok and e.bytes == WHOLE, case


def test_databricks_each_scan_needs_its_own_proof():
    sql = "SELECT COUNT(a.status) FROM orders a JOIN orders b ON a.id = b.id WHERE a.d = '2026-03-01'"
    ad, _ = _bound_adapter(_scan_plan(DAY, "[]"), leaves=2)
    assert ad.estimate(sql).bytes == 1_534_288 + WHOLE
    # A scan missing from the physical plan (a reused exchange) counts at the full size.
    ad, _ = _bound_adapter(_scan_plan(DAY), leaves=2)
    assert ad.estimate(sql).bytes == 1_534_288 + WHOLE


@pytest.mark.parametrize(
    "features, stats, vectors",
    [
        ('["deletionVectors"]', None, 2),  # not counted: any file may have one
        (None, None, 2),
        ('["deletionVectors"]', '{"numDeletionVectors": 1}', 1),
        ('["deletionVectors"]', {"numDeletionVectors": 0}, 0),
        ('["appendOnly"]', None, 0),
    ],
)
def test_databricks_deletion_vectors_are_counted(features, stats, vectors):
    """Live, a file with a deletion vector read about 2 MiB more."""
    ad, _ = _bound_adapter(_scan_plan(DAY), detail=_delta(features=features, stats=stats))
    assert ad.estimate(ONE_DAY).bytes == 1_534_288 + vectors * 2 * 1024**2


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(status) FROM orders_view WHERE d = '2026-03-01'",
        "SELECT COUNT(o.status) FROM orders o, orders_view v WHERE o.d = '2026-03-01'",
        "WITH orders AS (SELECT * FROM v2) SELECT COUNT(status) FROM orders WHERE d = '2026-03-01'",
    ],
)
def test_databricks_views_keep_the_larger_size(sql):
    """A view can read an older, larger version than the one DESCRIBE DETAIL sees."""
    ad, conns = _bound_adapter(_scan_plan(DAY))
    e = ad.estimate(sql)
    assert e.ok and e.bytes == 12 * 1024**3 and not _lookups(conns)


@pytest.mark.parametrize("version", ["VERSION AS OF 3", "TIMESTAMP AS OF '2026-01-01'"])
def test_databricks_older_versions_are_sized_by_their_own_files(version):
    sql = f"SELECT COUNT(status) FROM orders {version} WHERE d = '2026-03-01'"
    plans = {"query_plan": _scan_plan(DAY), "lookup_plan": _scan_plan("[]")}
    ad, conns = _bound_adapter(**plans)
    e = ad.estimate(sql)
    assert e.ok and e.bytes == 1_534_288, e.error
    (lookup,) = _lookups(conns)
    assert "`orders` " in lookup and "AS OF" in lookup and " WHERE " not in lookup
    # Read at two versions, every scan costs the larger one.
    ad, _ = _bound_adapter(**plans, leaves=2)
    e = ad.estimate(f"SELECT COUNT(a.status) FROM orders a JOIN orders {version} b ON a.id = b.id")
    assert e.ok and e.bytes == 2 * WHOLE
    for kw in (
        {"lookup_timeout_seconds": 0},
        {"lookup": RuntimeError("STATEMENT_TIMEOUT")},
        {"lookup_plan": _scan_plan("[]", extra="\n\n(2) PhotonFilter\nInput [1]: [x#1]\n")},
    ):
        ad, _ = _bound_adapter(**{**plans, **kw})
        assert not ad.estimate(sql).ok


def _versions(n):
    return "SELECT COUNT(a0.status) FROM " + " CROSS JOIN ".join(f"orders VERSION AS OF {i} a{i}" for i in range(n))


def test_databricks_older_versions_count_toward_the_lookup_limit():
    plans = {"query_plan": _scan_plan(DAY), "lookup_plan": _scan_plan("[]")}
    ad, conns = _bound_adapter(**plans, leaves=4)
    e = ad.estimate(_versions(4))
    assert e.ok and len(_lookups(conns)) == 4, e.error
    # One more and nothing is looked up: no estimate, so cost rules block the query.
    ad, conns = _bound_adapter(**plans, leaves=5)
    e = ad.estimate(_versions(5))
    assert not e.ok and "5 older table versions" in e.error and not _lookups(conns)


@pytest.mark.parametrize("versions, partition_lookups", [(3, 1), (4, 0)])
def test_databricks_older_versions_and_partition_filters_share_the_lookup_limit(versions, partition_lookups):
    leaf = "   +- Relation main.sales.{}[d#7] parquet, Statistics(sizeInBytes=12.0 GiB)\n"
    cost = "== Optimized Logical Plan ==\nJoin Inner, Statistics(sizeInBytes=1.5 GiB)\n"
    cost += leaf.format("orders") * versions + leaf.format("days") + PHYSICAL
    ad, conns = db_adapter(
        {
            "EXPLAIN COST": (["plan"], [(cost,)]),
            "DESCRIBE DETAIL": _delta(),
            "SELECT COUNT(*) AS files": (["f", "b", "o"], [(2, 1_000_000, 524_288)]),
        },
        catalog="main",
        schema="sales",
    )
    days = {"table": "main.sales.days", "partition": frozenset({"p"}), "filtered": False}
    every_file = {"table": "main.sales.orders", "partition": frozenset(), "filtered": False}
    ad._scans = lambda sql: [
        every_file if "VERSION AS OF" in sql and sql.startswith("SELECT COUNT(*) AS files") else days
    ]
    sql = _versions(versions) + " CROSS JOIN days x WHERE x.d = '2026-03-01'"
    e = ad.estimate(sql)
    assert e.ok, e.error
    looked = _lookups(conns)
    assert len([q for q in looked if "VERSION AS OF" in q]) == versions
    assert len([q for q in looked if "`days`" in q]) == partition_lookups


def test_databricks_detail_failure_keeps_the_plan_size():
    ad, _ = _bound_adapter(_scan_plan(DAY), detail=(["x"], RuntimeError("denied")))
    assert ad.estimate(ONE_DAY).bytes == 12 * 1024**3
    ad, _ = _bound_adapter(_scan_plan(DAY), detail=(["format"], [("parquet",)]))
    assert ad.estimate(ONE_DAY).bytes == 12 * 1024**3


def test_databricks_missing_stats_fail_closed():
    plan = SELECT_PLAN.replace("12.0 GiB, rowCount=9.1E+8", "8.0 EiB")
    ad, _ = db_adapter({"EXPLAIN COST": (["plan"], [(plan,)])})
    e = ad.estimate("SELECT 1 FROM orders")
    assert not e.ok and "ANALYZE TABLE" in e.error


def test_databricks_planning_error_fails():
    ad, _ = db_adapter(
        {"EXPLAIN COST": (["plan"], [("Error occurred during query planning: \n[TABLE_OR_VIEW_NOT_FOUND] x",)])}
    )
    assert not ad.estimate("SELECT 1 FROM x").ok


def test_parse_explain_cost_reads_scientific_sizes():
    plan = "== Optimized Logical Plan ==\nRelation t[a#1] parquet, Statistics(sizeInBytes=1.5E+3 B, rowCount=10)\n"
    assert parse_explain_cost(plan)[0] == 1500


@pytest.mark.parametrize(
    "line, why",
    [
        ("+- BatchEvalPython [py_add_one(id#1L)#5L], [pythonUDF0#6L]", "EvalPython"),
        ("+- ArrowEvalPython [py_add_one(id#1L)#5L]", "EvalPython"),
        # Live Photon plan for a Unity Catalog Python UDF: no "Python" anywhere
        (
            "+- PhotonScalarUDF [workspace.s.py_add_one(customer_id#21072L)], [UDF_py_add_one_0#21077L]",
            "PhotonScalarUDF",
        ),
        ("+- PhotonProject [UDF_py_add_one_0#21077L AS x#21062L]", "UDF_py_add_one_0"),
        ("+- Project [ai_query(databricks-meta-llama, t#1) AS x#2]", "ai_query"),
        ("+- Project [AI_GEN(t#1) AS x#2]", "AI_GEN"),
        ("+- Project [http_request(conn, GET, /) AS x#2]", "http_request"),
    ],
)
def test_databricks_plan_check_refuses_code_and_model_calls(line, why):
    plan = PHYSICAL + "      " + line + "\n"
    problem = plan_problem(plan)
    assert problem and why.lower() in problem.lower(), problem
    ad, _ = db_adapter({"EXPLAIN COST": (["plan"], [(SELECT_PLAN + line,)])})
    e = ad.estimate("SELECT f(x) FROM t")
    assert not e.ok and why.lower() in e.error.lower()


@pytest.mark.parametrize(
    "plan",
    [
        "== Physical Plan ==\nExecute DropTableCommand\n   +- DropTableCommand `x`, false\n",
        "== Physical Plan ==\nAppendData org.apache.spark.sql.delta.WriteIntoDelta\n+- PhotonScan parquet t[a#1]\n",
        "== Physical Plan ==\nExecute AtomicCreateTableAsSelect\n+- PhotonScan parquet t[a#1]\n",
        "== Physical Plan ==\n*(1) Execute SetCommand\n",
        "== Analyzed Logical Plan ==\nProject [1 AS a]\n",  # no physical plan
    ],
)
def test_databricks_plan_check_refuses_commands_and_writes(plan):
    assert plan_problem(plan), plan
    ad, conns = db_adapter({"EXPLAIN ": (["plan"], [(plan,)])})
    with pytest.raises(AdapterError, match="refusing"):
        ad.execute("SELECT 1 AS a", timeout_seconds=30, max_rows=10)
    assert [q for q, _ in conns["/main"].log] == ["EXPLAIN SELECT 1 AS a"]  # nothing else ran


def test_databricks_plan_check_passes_plain_queries():
    assert plan_problem(SELECT_PLAN) is None and plan_problem(PHYSICAL) is None
    # a column that merely looks like an operator or a function name is not one
    assert plan_problem(PHYSICAL.replace("status#1", "write_count#1").replace("orders[", "ai_scores[")) is None


def test_databricks_execute_checks_the_plan_sets_timeout_and_routes():
    ad, conns = db_adapter({"SELECT 1": (["n"], [(1,)])})
    r = ad.execute("SELECT 1 AS n", timeout_seconds=30, max_rows=10)
    assert r.rows == [[1]] and r.query_id == "dbq-1"
    assert [q for q, _ in conns["/main"].log] == [
        "EXPLAIN SELECT 1 AS n",
        "SET STATEMENT_TIMEOUT = 30",
        "SELECT 1 AS n",
    ]
    ad.execute(
        "SELECT 1 AS n",
        timeout_seconds=90,
        max_rows=10,
        warehouse="capped",
        tags={"agent_id": "a 1", "session_id": None},
    )
    assert [q for q, _ in conns["/capped"].log] == [
        "EXPLAIN SELECT 1 AS n",
        "SET STATEMENT_TIMEOUT = 90",
        "SELECT 1 AS n",
        "kwargs",
    ]
    assert conns["/capped"].log[-1][1] == {"query_tags": {"app": "stoplog", "agent_id": "a 1"}}


def test_databricks_execute_refuses_when_explain_fails():
    ad, conns = db_adapter({"EXPLAIN ": (["plan"], RuntimeError("[PARSE_SYNTAX_ERROR] at 'x'"))})
    with pytest.raises(AdapterError, match="fail-closed"):
        ad.execute("SELECT 1 AS a", timeout_seconds=30, max_rows=10)
    assert len(conns["/main"].log) == 1


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1 AS a; CREATE TABLE t AS SELECT 2 AS b",
        "BEGIN CREATE TABLE t AS SELECT 2 AS b; END",
        "EXECUTE IMMEDIATE 'CREATE TABLE t AS SELECT 2 AS b'",
        "CREATE TABLE t AS SELECT 2 AS b",
        "INSERT INTO t VALUES (1)",
        "SET STATEMENT_TIMEOUT = 0",
        "SELECT FROM WHERE",
    ],
)
def test_databricks_never_sends_anything_but_one_query_to_explain(sql):
    """Live: EXPLAIN of one of these created a table. Nothing reaches the warehouse."""
    ad, conns = db_adapter({})
    with pytest.raises(AdapterError, match="refus"):
        ad.execute(sql, timeout_seconds=30, max_rows=10)
    e = ad.estimate(sql)
    assert not e.ok and "refusing to send to EXPLAIN" in e.error
    assert conns.get("/main") is None or conns["/main"].log == []


@pytest.mark.parametrize(
    "sql",
    [
        "WITH t AS (SELECT 1 AS a) SELECT a FROM t UNION ALL SELECT 2",
        "SELECT * FROM (SELECT 1 AS a) s",
        "(SELECT 1 AS a)",
    ],
)
def test_databricks_single_query_check_passes_queries(sql):
    assert single_query_problem(sql) is None


def test_databricks_preflight_reads_underscored_privileges_and_warns_on_marketplace():
    rows = [
        ("catalog", "workspace", "sp-agent", "USE_CATALOG"),
        ("schema", "workspace.s", "sp-agent", "USE_SCHEMA"),
        ("catalog", "samples", "account users", "READ_VOLUME"),
        ("metastore", None, "account users", "USE_MARKETPLACE_ASSETS"),
    ]
    ad, _ = db_adapter({PRIVS: (["l", "o", "g", "p"], rows), MEMBER: (["a", "w"], [(True, False)])})
    warnings = ad.preflight()
    assert warnings == [
        "sp-agent holds metastore: USE MARKETPLACE ASSETS (via account users); not a data write, allowed."
    ]
    ad2, _ = db_adapter({PRIVS: (["l", "o", "g", "p"], rows + [("schema", "workspace.s", "sp-agent", "CREATE_TABLE")])})
    with pytest.raises(PreflightError, match="schema workspace.s: CREATE TABLE"):
        ad2.preflight()


def test_databricks_connections_are_per_thread():
    import threading

    made: list = []

    def connect(path):
        made.append(path)
        return FakeConn({"EXPLAIN COST": (["plan"], [(SELECT_PLAN,)])}, path)

    conf = DatabricksConnection.model_validate(
        {"type": "databricks", "server_hostname": "h", "http_path": "/main", "access_token": "t"}
    )
    ad = DatabricksAdapter(conf, connect)
    ad.estimate("SELECT 1")
    t = threading.Thread(target=lambda: ad.estimate("SELECT 1"))
    t.start()
    t.join()
    ad.estimate("SELECT 1")
    assert made == ["/main", "/main"]


def test_databricks_preflight_refuses_admins():
    ad, _ = db_adapter({"SELECT current_user()": (["u", "a"], [("me@corp.com", True)])})
    with pytest.raises(PreflightError, match="admin"):
        ad.preflight()
    ad2, _ = db_adapter({})
    assert ad2.preflight() == []


READ_ONLY_GRANTS = [
    ("catalog", "workspace", "sp-agent", "USE CATALOG"),
    ("schema", "workspace.sales", "sp-agent", "USE SCHEMA"),
    ("schema", "workspace.sales", "sp-agent", "SELECT"),
    ("schema", "workspace.sales", "sp-agent", "EXECUTE"),
    ("table", "workspace.sales.orders", "etl-team", "MODIFY"),
    ("catalog", "workspace", "me@corp.com", "OWNER"),
]


def test_databricks_preflight_accepts_read_only_grants_and_ignores_other_principals():
    ad, conns = db_adapter({PRIVS: (["l", "o", "g", "p"], READ_ONLY_GRANTS)})
    assert ad.preflight() == []
    checked = sorted(p["g"] for q, p in conns["/main"].log if q.startswith(MEMBER))
    assert checked == ["etl-team", "me@corp.com"]


@pytest.mark.parametrize(
    "row, expect",
    [
        (("table", "workspace.sales.orders", "sp-agent", "MODIFY"), r"table workspace\.sales\.orders: MODIFY"),
        (("schema", "workspace.sales", "sp-agent", "ALL PRIVILEGES"), "ALL PRIVILEGES"),
        (("table", "workspace.sales.orders", "sp-agent", "OWNER"), "OWNER"),
        (("metastore", None, "sp-agent", "CREATE CATALOG"), "metastore: CREATE CATALOG"),
        (("volume", "workspace.sales.files", "sp-agent", "WRITE VOLUME"), "WRITE VOLUME"),
        (
            ("schema", "workspace.sales", "sp-agent", "SOME NEW PRIVILEGE"),
            "SOME NEW PRIVILEGE",
        ),  # unknown counts as write
    ],
)
def test_databricks_preflight_refuses_direct_write_privileges(row, expect):
    ad, _ = db_adapter({PRIVS: (["l", "o", "g", "p"], READ_ONLY_GRANTS + [row])})
    with pytest.raises(PreflightError, match=expect):
        ad.preflight()


def test_databricks_preflight_refuses_default_schema_create_through_a_group_with_a_hint():
    rows = READ_ONLY_GRANTS + [("schema", "workspace.default", "workspace users", "CREATE TABLE")]
    ad, _ = db_adapter({PRIVS: (["l", "o", "g", "p"], rows), MEMBER: (["a", "w"], [(True, False)])})
    with pytest.raises(PreflightError) as e:
        ad.preflight()
    msg = str(e.value)
    assert "schema workspace.default: CREATE TABLE (via workspace users)" in msg and "REVOKE CREATE TABLE" in msg


def test_databricks_preflight_fails_closed_when_privileges_cannot_be_read():
    ad, _ = db_adapter({PRIVS: (["l"], RuntimeError("PERMISSION_DENIED"))})
    with pytest.raises(PreflightError, match="fail-closed"):
        ad.preflight()
    ad2, _ = db_adapter(
        {PRIVS: (["l", "o", "g", "p"], [("table", "t", "grp", "MODIFY")]), MEMBER: (["a"], RuntimeError("boom"))}
    )
    with pytest.raises(PreflightError, match="fail-closed"):
        ad2.preflight()


def test_databricks_allow_write_grants_warns():
    ad, _ = db_adapter({PRIVS: (["l", "o", "g", "p"], [("table", "t", "sp-agent", "MODIFY")])}, allow_write_grants=True)
    assert any("can write" in w for w in ad.preflight())


@pytest.mark.parametrize(
    "extra, ok",
    [
        ({"access_token": "t"}, True),
        ({"client_id": "id", "client_secret": "s"}, True),
        ({}, False),
        ({"client_id": "id"}, False),
        ({"access_token": "t", "client_id": "id", "client_secret": "s"}, False),
    ],
)
def test_databricks_needs_exactly_one_sign_in(extra, ok):
    base = {"type": "databricks", "server_hostname": "h", "http_path": "/p"}
    if ok:
        DatabricksConnection.model_validate({**base, **extra})
    else:
        with pytest.raises(Exception, match="(?i)sign-in|client_id"):
            DatabricksConnection.model_validate({**base, **extra})


def test_databricks_oauth_credentials_provider_uses_the_sdk():
    from stoplog.adapters.databricks import _credentials_provider

    conf = DatabricksConnection.model_validate(
        {
            "type": "databricks",
            "server_hostname": "dbc-1.cloud.databricks.com",
            "http_path": "/p",
            "client_id": "id",
            "client_secret": "s",
        }
    )
    assert callable(_credentials_provider(conf))
    assert conf.oauth_scopes == ["sql"]  # least privilege, not the SDK's default all-apis


# ------------------------------------------------------------------- config


def test_env_secrets_and_strict_connection_config(tmp_path, monkeypatch):
    f = tmp_path / "p.yaml"
    f.write_text(
        "connection:\n  type: databricks\n  server_hostname: h\n  http_path: /p\n  access_token: env:DBX_TOKEN\n"
    )
    monkeypatch.setenv("DBX_TOKEN", "secret")
    assert load_connection(f).access_token == "secret"
    monkeypatch.delenv("DBX_TOKEN")
    with pytest.raises(Exception, match="DBX_TOKEN"):
        load_connection(f)
    f.write_text("connection:\n  type: duckdb\n  pth: x\n")
    with pytest.raises(Exception):
        load_connection(f)


def test_snowflake_preflight_warns_on_adaptive_warehouse():
    resp = dict(SF_OK)
    resp["SHOW WAREHOUSES LIKE"] = sf_warehouses(("AGENT_WH", "ADAPTIVE", None, None))
    ad, _ = sf_adapter(resp)
    warnings = ad.preflight()
    assert any("ADAPTIVE" in w and "STANDARD" in w and "blocked" in w for w in warnings), warnings


# ------------------------------------------- Snowflake: pricing the warehouse itself

SF_PLAN = {"GlobalStats": {"partitionsTotal": 10, "partitionsAssigned": 10, "bytesAssigned": 200 * 1024**3}}
SF_EXPLAIN = {"EXPLAIN USING JSON": (["plan"], [(json.dumps(SF_PLAN),)])}
#: 202 GiB on a generation 1 X-Small at the default rates, as in test_snowflake_estimate_from_explain_json.
SF_GEN1_USD = 0.3367


def sf_priced(*warehouses, **conf):
    """A Snowflake adapter whose SHOW WAREHOUSES lists exactly `warehouses`."""
    return sf_adapter(
        {**SF_EXPLAIN, "SHOW WAREHOUSES LIKE": sf_warehouses(*warehouses), "SELECT": (["N"], [(1,)])}, **conf
    )


@pytest.mark.parametrize("kind", ["ADAPTIVE", "SNOWPARK-OPTIMIZED", "", None])
def test_snowflake_non_standard_warehouse_fails_the_estimate(kind):
    ad, _ = sf_priced(("AGENT_WH", kind, "X-Small"))
    e = ad.estimate("SELECT id FROM orders")
    assert not e.ok and e.source == "snowflake.warehouse" and "not STANDARD" in e.error


def test_snowflake_adaptive_warehouse_is_blocked_while_cost_rules_are_on(policy_factory):
    ad, conns = sf_priced(("AGENT_WH", "ADAPTIVE", None, None))
    o = Guard(policy_factory(), ad).run("SELECT id FROM orders", agent_id="a", session_id="s")
    assert o.status == "blocked" and "ADAPTIVE" in o.reasons[0]["message"]
    assert not any(q.startswith("SELECT id") for q, _ in sf_log(conns[None])), "the query reached the warehouse"


def test_snowflake_adaptive_warehouse_still_serves_without_cost_rules(policy_factory):
    """Nothing needs a figure, so nothing is priced (and nothing is blocked for it)."""
    ad, conns = sf_priced(("AGENT_WH", "ADAPTIVE", None, None))
    p = policy_factory(
        cost={"approval_usd": None, "max_usd": None}, budgets={"per_session_usd": None, "per_agent_usd": None}
    )
    o = Guard(p, ad).run("SELECT id FROM orders", agent_id="a", session_id="s")
    assert o.status in ("allowed", "rewritten"), o.reasons


def test_snowflake_standard_gen1_warehouse_prices_as_before(policy_factory):
    ad, _ = sf_priced(("AGENT_WH", "STANDARD", "X-Small", "STANDARD_GEN_1"))
    e = ad.estimate("SELECT id FROM orders")
    assert e.ok and e.usd == pytest.approx(SF_GEN1_USD, rel=0.01)
    assert e.details["generation"] == "gen1" and e.details["credit_multiplier"] == 1.0
    # Negative case: a complex but valid SELECT on a standard warehouse runs.
    sql = (
        "WITH r AS (SELECT region, sum(total) AS t FROM orders GROUP BY region) "
        "SELECT r.region, r.t FROM r JOIN (SELECT region FROM r WHERE t > 0 UNION SELECT 'x') u ON u.region = r.region"
    )
    o = Guard(policy_factory(), ad).run(sql, agent_id="a", session_id="s")
    assert o.status in ("allowed", "rewritten"), o.reasons


@pytest.mark.parametrize(
    "constraint, generation",
    [("STANDARD_GEN_2", "gen2"), ("", "unknown (priced as gen2)"), (None, "unknown (priced as gen2)")],
)
def test_snowflake_gen2_and_unknown_generation_cost_more(constraint, generation):
    ad, _ = sf_priced(("AGENT_WH", "STANDARD", "X-Small", constraint))
    e = ad.estimate("SELECT id FROM orders")
    assert e.ok and e.details["generation"] == generation
    assert e.usd == pytest.approx(SF_GEN1_USD * 1.35, rel=0.01)
    ad2, _ = sf_priced(("AGENT_WH", "STANDARD", "X-Small", constraint), gen2_credit_multiplier=1.5)
    assert ad2.estimate("SELECT id FROM orders").usd == pytest.approx(SF_GEN1_USD * 1.5, rel=0.01)


def test_snowflake_gen2_multiplier_cannot_lower_the_estimate():
    with pytest.raises(Exception):
        sf_conf(gen2_credit_multiplier=0.9)


@pytest.mark.parametrize("constraint", ["MEMORY_16X", "MEMORY_1X_x86", "SOMETHING_NEW"])
def test_snowflake_unpriced_resource_constraint_fails_the_estimate(constraint):
    ad, _ = sf_priced(("AGENT_WH", "STANDARD", "X-Small", constraint))
    e = ad.estimate("SELECT id FROM orders")
    assert not e.ok and "resource constraint" in e.error


def test_snowflake_query_acceleration_raises_the_estimate():
    ad, _ = sf_priced(("AGENT_WH", "STANDARD", "X-Small", "STANDARD_GEN_1", "true", 8))
    e = ad.estimate("SELECT id FROM orders")
    assert e.ok and e.details["query_acceleration_factor"] == 9.0
    assert e.usd == pytest.approx(SF_GEN1_USD * 9, rel=0.01)


@pytest.mark.parametrize("scale", [0, None, "unlimited", -1])
def test_snowflake_unbounded_query_acceleration_fails_the_estimate(scale):
    ad, _ = sf_priced(("AGENT_WH", "STANDARD", "X-Small", "STANDARD_GEN_1", "true", scale))
    e = ad.estimate("SELECT id FROM orders")
    assert not e.ok and "Query Acceleration" in e.error


def test_snowflake_prices_the_larger_of_configured_and_actual_size():
    tiny = {"GlobalStats": {"partitionsTotal": 1, "partitionsAssigned": 1, "bytesAssigned": 1024}}
    resp = {"EXPLAIN USING JSON": (["plan"], [(json.dumps(tiny),)])}
    # The warehouse is really LARGE (8 credits/h); the config says X-SMALL. The 60 s
    # minimum is then 8/60 credits, not 1/60.
    ad, _ = sf_adapter({**resp, "SHOW WAREHOUSES LIKE": sf_warehouses(("AGENT_WH", "STANDARD", "Large"))})
    e = ad.estimate("SELECT 1 FROM t")
    assert e.details["warehouse_size"] == "LARGE" and e.usd == pytest.approx(8 * 60 / 3600 * 3.0, rel=0.001)
    # Configured larger than actual: the configured size stands.
    ad, _ = sf_adapter(
        {**resp, "SHOW WAREHOUSES LIKE": sf_warehouses(("AGENT_WH", "STANDARD", "X-Small"))}, warehouse_size="MEDIUM"
    )
    assert ad.estimate("SELECT 1 FROM t").details["warehouse_size"] == "MEDIUM"
    # An unknown reported size fails closed.
    ad, _ = sf_adapter({**resp, "SHOW WAREHOUSES LIKE": sf_warehouses(("AGENT_WH", "STANDARD", "Huge"))})
    assert not ad.estimate("SELECT 1 FROM t").ok


def test_snowflake_warehouse_lookup_matches_the_exact_name():
    """SHOW WAREHOUSES LIKE treats _ as a wildcard: AGENTXWH must not stand in for AGENT_WH."""
    ad, _ = sf_priced(("AGENTXWH", "STANDARD", "X-Small"), ("AGENT_WH", "ADAPTIVE", None, None))
    assert not ad.estimate("SELECT id FROM orders").ok
    ad, _ = sf_priced(("AGENTXWH", "STANDARD", "X-Small"))
    e = ad.estimate("SELECT id FROM orders")
    assert not e.ok and "not found" in e.error
    ad, _ = sf_priced(("AGENTXWH", "ADAPTIVE", None, None), ("AGENT_WH", "STANDARD", "X-Small"))
    assert ad.estimate("SELECT id FROM orders").ok


def test_snowflake_unreadable_warehouse_fails_closed():
    ad, _ = sf_adapter({**SF_EXPLAIN, "SHOW WAREHOUSES LIKE": ([], RuntimeError("insufficient privileges"))})
    e = ad.estimate("SELECT id FROM orders")
    assert not e.ok and "fail-closed" in e.error


def test_snowflake_warehouse_type_is_read_on_every_estimate():
    """A warehouse converted to ADAPTIVE after startup is caught on the next query."""
    ad, conns = sf_priced(("AGENT_WH", "STANDARD", "X-Small"))
    assert ad.estimate("SELECT id FROM orders").ok
    conns[None].responses["SHOW WAREHOUSES LIKE"] = sf_warehouses(("AGENT_WH", "ADAPTIVE", None, None))
    assert not ad.estimate("SELECT id FROM orders").ok


def test_snowflake_routing_to_an_adaptive_warehouse_is_blocked(policy_factory):
    ad, conns = sf_priced(("AGENT_WH", "STANDARD", "X-Small"), ("HEAVY_WH", "ADAPTIVE", None, None))
    p = policy_factory(
        routing={"heavy_query_usd": 0.1, "warehouse": "HEAVY_WH"}, cost={"approval_usd": 5, "max_usd": 10}
    )
    o = Guard(p, ad).run("SELECT id FROM orders", agent_id="a", session_id="s")
    assert (
        o.status == "blocked"
        and "routing warehouse" in o.reasons[0]["message"]
        and "ADAPTIVE" in o.reasons[0]["message"]
    )
    assert "HEAVY_WH" not in conns or not any(q.startswith("SELECT id") for q, _ in conns["HEAVY_WH"].log)


def test_snowflake_routed_query_is_priced_for_the_routing_warehouse(policy_factory):
    tiny = {"GlobalStats": {"partitionsTotal": 1, "partitionsAssigned": 1, "bytesAssigned": 50 * 1024**3}}
    resp = {
        "EXPLAIN USING JSON": (["plan"], [(json.dumps(tiny),)]),
        "SELECT": (["N"], [(1,)]),
        "SHOW WAREHOUSES LIKE": sf_warehouses(
            ("AGENT_WH", "STANDARD", "X-Small"), ("HEAVY_WH", "STANDARD", "4X-Large")
        ),
    }
    # On X-Small: 100 s at 1 credit/h = $0.08, over the $0.05 routing threshold. On the
    # 4X-Large routing warehouse the 60 s minimum alone is 128/60 credits = $6.40.
    ad, conns = sf_adapter(resp, routing_warehouse_size="4X-LARGE")
    p = policy_factory(
        routing={"heavy_query_usd": 0.05, "warehouse": "HEAVY_WH"},
        cost={"approval_usd": 5, "max_usd": 10},
        budgets={"per_session_usd": None, "per_agent_usd": None},
    )
    o = Guard(p, ad).run("SELECT id FROM orders", agent_id="a", session_id="s")
    assert o.status == "held" and o.estimate["usd"] == pytest.approx(6.4, rel=0.01), (o.status, o.reasons)
    assert o.estimate["details"]["routed"]["warehouse_size"] == "4X-LARGE"
    # Over the hard cap on the routing warehouse: blocked, though cheap on the default one.
    o = Guard(
        policy_factory(
            routing={"heavy_query_usd": 0.05, "warehouse": "HEAVY_WH"}, cost={"approval_usd": 1, "max_usd": 2}
        ),
        ad,
    ).run("SELECT id FROM orders", agent_id="a", session_id="s")
    assert o.status == "blocked" and o.reasons[0]["rule"] == "max_usd"
    assert "HEAVY_WH" not in conns


def test_snowflake_routed_estimate_never_drops_below_the_default_one(policy_factory):
    ad, _ = sf_priced(("AGENT_WH", "STANDARD", "Large"), ("HEAVY_WH", "STANDARD", "X-Small"))
    base = ad.estimate("SELECT id FROM orders")
    routed = ad.estimate_on_warehouse(base, "HEAVY_WH")
    assert routed.ok and routed.usd >= base.usd


def test_snowflake_public_feature_privileges_are_warnings_not_refusals():
    resp = dict(SF_OK)
    resp['SHOW GRANTS TO ROLE "PUBLIC"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [
            ("x", "EXECUTE AGENT TASK", "ACCOUNT", "AC1"),
            ("x", "MANAGE ACCESS ON CHART ARTIFACTS", "ACCOUNT", "AC1"),
            ("x", "USAGE", "DATABASE_ROLE", "SNOWFLAKE.PUBLIC"),
        ],
    )
    resp['SHOW GRANTS TO DATABASE ROLE "SNOWFLAKE"."PUBLIC"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "EXECUTE DATA METRIC FUNCTION", "ACCOUNT", "AC1")],
    )
    ad, _ = sf_adapter(resp)
    warnings = ad.preflight()
    assert len(warnings) == 1 and "EXECUTE AGENT TASK" in warnings[0] and "EXECUTE DATA METRIC FUNCTION" in warnings[0]


def test_snowflake_trial_learning_role_on_public_is_refused_with_a_hint():
    resp = dict(SF_OK)
    resp['SHOW GRANTS TO ROLE "PUBLIC"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "USAGE", "ROLE", "SNOWFLAKE_LEARNING_ROLE")],
    )
    resp['SHOW GRANTS TO ROLE "SNOWFLAKE_LEARNING_ROLE"'] = (
        ["created_on", "privilege", "granted_on", "name"],
        [("x", "CREATE SCHEMA", "DATABASE", "SNOWFLAKE_LEARNING_DB")],
    )
    ad, _ = sf_adapter(resp)
    with pytest.raises(PreflightError, match="REVOKE ROLE SNOWFLAKE_LEARNING_ROLE FROM ROLE PUBLIC"):
        ad.preflight()
