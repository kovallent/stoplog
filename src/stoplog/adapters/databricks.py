"""Databricks SQL warehouse adapter.

- Sign-in: a personal access token, or a service principal with OAuth
  machine-to-machine (``client_id`` and ``client_secret``), which Databricks
  recommends for unattended use. The OAuth flow needs ``databricks-sdk``.
- Pre-flight estimate: ``EXPLAIN COST`` returns the optimized plan with
  ``Statistics(sizeInBytes=...)`` per node. Stoplog sums the leaf relation sizes and
  converts to DBUs with a throughput heuristic, so the tier is ``heuristic``. Spark
  reports ~8 EiB when it has no statistics; that is treated as "no estimate" and
  blocked when cost rules are on (fail-closed). A Delta table is sized from ``DESCRIBE
  DETAIL`` instead (bytes and number of files), plus what a scan reads again of each
  file's footer. A partition filter on a table of at least ``lookup_min_bytes`` is
  measured: a query limited to ``lookup_timeout_seconds`` adds up the sizes of the files
  in those partitions (``_metadata.file_size``; no column is read), used only when the
  warehouse's plans show that it prunes no more than the query does. Run ``ANALYZE
  TABLE ... COMPUTE STATISTICS`` on large tables to get usable estimates.
- Plan check: Databricks has no read-only session, so before running a query the
  adapter asks the warehouse for its plan (``EXPLAIN``) and refuses anything that is
  not a plain query: a command or write node, a Python UDF (runs code), or a model or
  HTTP call (billed per token or per call, outside any estimate), including those
  inside a SQL function, which the plan shows inlined. The estimate applies the same
  check, so a cost-ruled request is blocked before it is held or budgeted.
- Execution: ``SET STATEMENT_TIMEOUT`` per query; the engine's tags (agent, session,
  Stoplog query id) go to the query history as query tags.
- Routing: heavy queries run on ``routing_http_path`` (a capped warehouse).
- Connections: one per thread and warehouse, so a slow query does not hold up
  estimates or schema calls from other requests.
- Preflight: refuses workspace admins (``is_member('admins')``) unless ``allow_admin``,
  and identities that hold a write privilege or own an object (directly or through a
  group) in Unity Catalog, read from ``system.information_schema``, unless
  ``allow_write_grants``. Every workspace user gets ``CREATE TABLE`` and other create
  privileges on the workspace catalog's ``default`` schema by default; that is
  refused too. A check that cannot run refuses (fail-closed).
"""

from __future__ import annotations

import inspect
import json
import math
import re
import threading
import time
from collections.abc import Callable
from typing import Any

from ..cost import CostEstimate, dbu_usd
from .base import Adapter, AdapterError, PerThread, PreflightError, QueryResult, jsonable
from .lookups import charged, constant_conditions

_UNITS = {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3, "TiB": 1024**4, "PiB": 1024**5, "EiB": 1024**6}
_SIZE = re.compile(r"sizeInBytes=([0-9.]+(?:E[+-]?[0-9]+)?)\s*(B|KiB|MiB|GiB|TiB|PiB|EiB)?")
UNKNOWN_STATS_BYTES = 1024**6  # Spark's "no stats" default is Long.MaxValue ≈ 8 EiB

#: Unity Catalog privileges that only read. Anything else (MODIFY, CREATE ...,
#: MANAGE, ALL PRIVILEGES, APPLY TAG, REFRESH, WRITE VOLUME, an unknown name) counts
#: as a write privilege.
READ_PRIVILEGES = frozenset(
    {
        "SELECT",
        "USE CATALOG",
        "USE SCHEMA",
        "EXECUTE",
        "READ VOLUME",
        "BROWSE",
        "READ FILES",
        "USE CONNECTION",
    }
)
#: Privileges that change nothing in the data but are not plain reads: reported as
#: warnings. Every account grants USE MARKETPLACE ASSETS on the metastore to
#: `account users` (browse and request Marketplace listings, outside SQL).
WARN_PRIVILEGES = frozenset({"USE MARKETPLACE ASSETS"})


def _privilege(p) -> str:
    """Unity Catalog's information_schema spells privileges with underscores
    (USE_CATALOG); GRANT and the docs use spaces. Normalize to spaces."""
    return " ".join(str(p or "").replace("_", " ").upper().split())


def single_query_problem(sql: str) -> str | None:
    """Why `sql` is not exactly one plain query, or None. The adapter sends a query to
    the warehouse inside EXPLAIN, and on Databricks EXPLAIN is not inert for every
    statement: live (DBSQL 2026.47), `EXPLAIN EXECUTE IMMEDIATE 'CREATE TABLE ...'` ran
    the CREATE TABLE. So nothing reaches EXPLAIN unless sqlglot reads it as a single
    query with no command or write inside."""
    import sqlglot
    from sqlglot import exp

    try:
        statements = [s for s in sqlglot.parse(sql, read="databricks") if s is not None]
    except Exception as e:
        return f"could not parse the statement ({type(e).__name__})"
    if len(statements) != 1:
        return f"{len(statements)} statements, not one query"
    stmt = statements[0]
    if not isinstance(stmt, exp.Query):
        return f"a {type(stmt).__name__} statement, not a query"
    for node in stmt.walk():
        if isinstance(
            node,
            (
                exp.Command,
                exp.Insert,
                exp.Update,
                exp.Delete,
                exp.Merge,
                exp.Create,
                exp.Drop,
                exp.Alter,
                exp.Set,
                exp.Use,
                exp.Transaction,
                exp.Commit,
                exp.Rollback,
            ),
        ):
            return f"the query contains a {type(node).__name__}"
    return None


#: Every grant and ownership the identity can see in Unity Catalog.
_PRIVILEGES_SQL = """
SELECT 'metastore' AS level, CAST(NULL AS STRING) AS obj, grantee, privilege_type FROM system.information_schema.metastore_privileges
UNION ALL SELECT 'catalog', catalog_name, grantee, privilege_type FROM system.information_schema.catalog_privileges
UNION ALL SELECT 'schema', concat_ws('.', catalog_name, schema_name), grantee, privilege_type FROM system.information_schema.schema_privileges
UNION ALL SELECT 'table', concat_ws('.', table_catalog, table_schema, table_name), grantee, privilege_type FROM system.information_schema.table_privileges
UNION ALL SELECT 'volume', concat_ws('.', volume_catalog, volume_schema, volume_name), grantee, privilege_type FROM system.information_schema.volume_privileges
UNION ALL SELECT 'catalog', catalog_name, catalog_owner, 'OWNER' FROM system.information_schema.catalogs
UNION ALL SELECT 'schema', concat_ws('.', catalog_name, schema_name), schema_owner, 'OWNER' FROM system.information_schema.schemata
UNION ALL SELECT 'table', concat_ws('.', table_catalog, table_schema, table_name), table_owner, 'OWNER' FROM system.information_schema.tables
UNION ALL SELECT 'volume', concat_ws('.', volume_catalog, volume_schema, volume_name), volume_owner, 'OWNER' FROM system.information_schema.volumes
"""

# Plan checks. Operator names are the first word of each plan line.
_OP = re.compile(r"^[\s:+\-|*()]*(?:\(\d+\)\s*)?([A-Za-z][A-Za-z0-9_]*)")
_WRITE_OP = re.compile(
    r"^(Execute|\w*Command|\w*Write\w*|AppendData\w*|Overwrite\w*|ReplaceData|WriteDelta|DeleteFrom\w*|UpdateTable\w*|"
    r"MergeInto\w*|\w*CreateTable\w*|\w*ReplaceTable\w*|CreateView\w*|DropTable\w*|SetCommand|InsertInto\w*)$"
)
#: Code or calls outside the warehouse: Python UDFs and UDTFs, model and HTTP calls.
#: Live, Photon runs a Unity Catalog Python UDF as `PhotonScalarUDF` with an output
#: column `UDF_<name>_0`, with no "Python" anywhere in the plan; a SQL UDF is inlined
#: and shows no UDF node. So any UDF node counts.
_OUTSIDE = re.compile(
    r"(\b\w*EvalPython\w*|\bPythonUDF\w*|\bPythonUDTF\w*|\b\w*Scalar(?:Python)?UDF\w*|\b\w*UDTF\w*|\b\w*AggregateUDF\w*|\bUDF_\w+#|\bai_[a-z_]+\s*\(|\bhttp_request\s*\(|\bvector_search\s*\(|"
    r"\bremote_query\s*\(|\bpython_udf\b|\b\w*ScriptTransformation\w*)",
    re.I,
)


def parse_explain_cost(plan: str) -> tuple[int | None, list[int]]:
    """Return (total leaf bytes, per-leaf sizes) from EXPLAIN COST text, or (None, [])."""
    section = plan
    m = re.search(r"== Optimized Logical Plan ==(.*?)(== Physical Plan ==|$)", plan, re.S)
    if m:
        section = m.group(1)
    leaves = [size for _, size in plan_leaves(plan)]
    if not leaves:
        sizes = [int(float(a) * _UNITS[b or "B"]) for a, b in _SIZE.findall(section)]
        if not sizes:
            return None, []
        leaves = [max(sizes)]
    return sum(leaves), leaves


#: Photon reads the last 256 KiB of a file for its footer, then the columns, which can be
#: the same bytes again (live: a 490,104-byte file read whole counted 750,507). Counted
#: once per 32 MiB, since a large file is read in several splits.
FOOTER_BYTES = 256 * 1024
SPLIT_BYTES = 32 * 1024**2
FILE_MARGIN = 1.01
#: A file with deleted rows also reads its deletion vector, with up to 2 MiB of read-ahead
#: (live: 2,090,924 bytes on top of a 490,126-byte file and its footer).
VECTOR_BYTES = 2 * 1024**2
MAX_LOOKUPS = 4
MAX_LOOKUP_PLANS = 8

_RELATION = re.compile(r"\bRelation ([\w.]+)\[")
_SCAN_BLOCK = re.compile(r"^\(\d+\) (?:PhotonScan|FileScan|Scan) \w+ (\S+)\s*$")
_PLAIN_TEXT = re.compile(r"[\w \-:.,/+%@]*")


def plan_leaves(plan: str) -> list[tuple[str | None, int]]:
    """The table (None when it cannot be read) and size of every leaf of EXPLAIN COST's
    optimized plan."""
    m = re.search(r"== Optimized Logical Plan ==(.*?)(== Physical Plan ==|$)", plan, re.S)
    out: list[tuple[str | None, int]] = []
    for line in (m.group(1) if m else plan).splitlines():
        if not re.search(r"\b(Relation|FileScan|Scan|LocalRelation|HiveTableRelation)\b", line):
            continue
        sm = _SIZE.search(line)
        if sm:
            rel = _RELATION.search(line)
            size = int(float(sm.group(1)) * _UNITS[sm.group(2) or "B"])
            out.append((rel.group(1).lower() if rel else None, size))
    return out


def scan_bytes(size: int, files: int, vectors: int, footers: int | None = None) -> int:
    """The most a scan reads of `files` Delta files of `size` bytes in all, of which at
    most `vectors` have a deletion vector. `footers` is the footer bytes when the size of
    each file is known; otherwise every file could be as large as the rest allow."""
    splits = size // SPLIT_BYTES
    if footers is None:
        footers = min(size, FOOTER_BYTES * (files + splits))
    vectors = min(vectors, files)
    return math.ceil(size * FILE_MARGIN) + footers + (VECTOR_BYTES * (vectors + splits) if vectors else 0)


def plain_plan_text(sql: str) -> bool:
    """Whether every name and string in the query is free of characters that could imitate
    the plan's own punctuation. Only then are partition filters read from its text."""
    import sqlglot
    from sqlglot import exp

    return all(
        _PLAIN_TEXT.fullmatch(str(n.this))
        for n in sqlglot.parse_one(sql, read="databricks").walk()
        if isinstance(n, (exp.Identifier, exp.Literal))
    )


def split_filters(text: str) -> frozenset[str]:
    """A plan's filter list as a set, without the ``#123`` expression ids. Raises
    ValueError when Spark shortened it."""
    if "..." in text or " more fields" in text:
        raise ValueError("shortened filter list")
    out, depth, cur = [], 0, ""
    for ch in text:
        depth += (ch in "([") - (ch in ")]")
        if ch == "," and depth == 0:
            out.append(cur)
            cur = ""
        else:
            cur += ch
    if depth:
        raise ValueError("unbalanced filter list")
    return frozenset(re.sub(r"#\d+L?", "", f).strip() for f in [*out, cur] if f.strip())


def formatted_scans(plan: str) -> list[dict[str, Any]]:
    """Each file scan in EXPLAIN FORMATTED: its table, its partition filters, and any
    other filter it applies."""
    scans = []
    for block in re.split(r"\n\s*\n", plan):
        lines = block.strip().splitlines()
        m = _SCAN_BLOCK.match(lines[0]) if lines else None
        if not m:
            continue
        scan: dict[str, Any] = {"table": m.group(1).lower(), "partition": frozenset(), "other": False}
        for line in lines[1:]:
            name, _, value = line.partition(": ")
            value = value.strip()
            if not name.endswith("Filters") or value in ("", "[]"):
                continue
            if name == "PartitionFilters" and value.startswith("[") and value.endswith("]"):
                scan["partition"] = split_filters(value[1:-1])
            else:
                scan["other"] = True
        scans.append(scan)
    return scans


def plan_problem(plan: str) -> str | None:
    """Why a plan is not a plain query, or None. Works on EXPLAIN and EXPLAIN COST."""
    if "Error occurred during query planning" in plan or "AnalysisException" in plan:
        lines = plan.strip().splitlines()
        return "planning failed: " + (lines[-1][:300] if lines else "")
    m = _OUTSIDE.search(plan)
    if m:
        return f"the plan calls {m.group(1).strip().rstrip('(').strip()}, which runs code or a model outside the warehouse's estimate"
    if "== Physical Plan ==" not in plan:
        return "the warehouse returned no physical plan"
    physical = plan.split("== Physical Plan ==", 1)[1]
    for line in physical.splitlines():
        if "==" in line:  # "+- == Initial Plan ==" and similar headers
            continue
        om = _OP.match(line)
        if om and _WRITE_OP.match(om.group(1)):
            return f"the plan has a {om.group(1)} node, not a plain query"
    return None


def _credentials_provider(conf) -> Callable[[], Any]:
    try:
        from databricks.sdk.core import Config, oauth_service_principal  # type: ignore
    except ImportError as e:  # pragma: no cover
        raise AdapterError("OAuth sign-in needs databricks-sdk: pip install 'stoplog[databricks]'") from e
    host = conf.server_hostname if conf.server_hostname.startswith("https://") else "https://" + conf.server_hostname

    def provider():
        return oauth_service_principal(
            Config(
                host=host, client_id=conf.client_id, client_secret=conf.client_secret, scopes=list(conf.oauth_scopes)
            )
        )

    return provider


def _query_tags(tags: dict | None) -> dict[str, str] | None:
    """Query tags for the query history (``app: stoplog`` plus the engine's tags),
    keys and values cut to a safe length. None when there are no tags."""
    if not tags:
        return None
    out = {"app": "stoplog"}
    for k, v in tags.items():
        key = re.sub(r"[^A-Za-z0-9_\-]", "_", str(k))[:64]
        if key and v is not None:
            out[key] = str(v)[:128]
    return out


def _accepts_query_tags(cur) -> bool:
    """Whether this connector's cursor takes per-query tags (databricks-sql-connector 4.1+)."""
    try:
        params = inspect.signature(cur.execute).parameters
    except (TypeError, ValueError):
        return False
    return "query_tags" in params or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


class DatabricksAdapter(Adapter):
    dialect = "databricks"
    name = "databricks"
    supports_routing = True

    def __init__(self, conf, connect_fn: Callable[[str], Any]):
        self.conf = conf
        self._connect_fn = connect_fn
        self._pools: dict[str, PerThread] = {}
        self._guard = threading.Lock()
        self.default_catalog = conf.catalog or ""
        self.default_db = conf.schema_ or ""

    @classmethod
    def connect(cls, conf) -> DatabricksAdapter:
        try:
            from databricks import sql as dbsql  # type: ignore
        except ImportError as e:  # pragma: no cover
            raise AdapterError("install the Databricks extra: pip install 'stoplog[databricks]'") from e
        provider = _credentials_provider(conf) if conf.client_id else None
        hostname = conf.server_hostname.removeprefix("https://").rstrip("/")

        def connect_fn(http_path: str):
            kw = dict(
                server_hostname=hostname,
                http_path=http_path,
                access_token=conf.access_token,
                credentials_provider=provider,
                catalog=conf.catalog,
                schema=conf.schema_,
                user_agent_entry="stoplog",
            )
            return dbsql.connect(**{k: v for k, v in kw.items() if v is not None})

        return cls(conf, connect_fn)

    def _path(self, warehouse: str | None) -> str:
        if warehouse:
            if not self.conf.routing_http_path:
                raise AdapterError("routing requested but routing_http_path is not configured")
            return self.conf.routing_http_path
        return self.conf.http_path

    def _conn(self, warehouse: str | None = None):
        """This thread's connection to the warehouse, opened on first use."""
        path = self._path(warehouse)
        with self._guard:
            pool = self._pools.setdefault(path, PerThread())
        conn = pool.get()
        if conn is None:
            conn = self._connect_fn(path)
            pool.set(conn)
        return conn

    def _query(self, sql: str, params: dict | None = None, warehouse: str | None = None):
        cur = self._conn(warehouse).cursor()
        try:
            cur.execute(sql, params) if params else cur.execute(sql)
            cols = [d[0] for d in (cur.description or [])]
            return cols, list(cur.fetchall())
        finally:
            cur.close()

    def _plan(self, sql: str, *, cost: bool, warehouse: str | None = None) -> str:
        problem = single_query_problem(sql)
        if problem:
            raise AdapterError(f"refusing to send to EXPLAIN: {problem}")
        _, rows = self._query(("EXPLAIN COST " if cost else "EXPLAIN ") + sql, warehouse=warehouse)
        return "\n".join(str(r[0]) for r in rows)

    # ------------------------------------------------------------------
    def preflight(self) -> list[str]:
        try:
            _, rows = self._query("SELECT current_user(), is_member('admins')")
        except Exception as e:
            raise PreflightError(f"could not verify the Databricks identity (fail-closed): {e}") from e
        user, is_admin = (rows[0][0], bool(rows[0][1])) if rows else ("?", True)
        warnings: list[str] = []
        if is_admin:
            if not self.conf.allow_admin:
                raise PreflightError(
                    f"refusing to serve as workspace admin {user}; use a service principal with SELECT-only grants."
                )
            warnings.append("allow_admin is on: serving as a workspace admin.")
        found = self._write_privileges(str(user))
        writes = [w for w in found if w.split(": ", 1)[1].split(" (via ")[0] not in WARN_PRIVILEGES]
        warnings += [f"{user} holds {w}; not a data write, allowed." for w in found if w not in writes]
        if writes:
            listed = "; ".join(writes[:12]) + (f"; and {len(writes) - 12} more" if len(writes) > 12 else "")
            if not self.conf.allow_write_grants:
                hint = ""
                if any(".default:" in w for w in writes):
                    hint = (
                        " Every workspace user gets CREATE privileges on the workspace catalog's default schema; revoke them, "
                        "for example REVOKE CREATE TABLE, CREATE VOLUME, CREATE MODEL, CREATE FUNCTION, CREATE MATERIALIZED VIEW "
                        "ON SCHEMA <catalog>.default FROM `<grantee>`."
                    )
                raise PreflightError(
                    f"refusing to serve as {user}, which can write: {listed}. Use an identity with only "
                    f"USE CATALOG, USE SCHEMA, SELECT and EXECUTE.{hint}"
                )
            warnings.append(f"allow_write_grants is on: {user} can write ({listed}).")
        return warnings

    def _write_privileges(self, user: str) -> list[str]:
        """Write privileges and ownerships that apply to `user`, directly or through a
        group, as "level obj: PRIVILEGE (via grantee)"."""
        try:
            _, rows = self._query(_PRIVILEGES_SQL)
        except Exception as e:
            raise PreflightError(
                f"could not read Unity Catalog privileges from system.information_schema (fail-closed): {str(e)[:300]}"
            ) from e
        candidates = [
            (lvl, obj, g, _privilege(p)) for lvl, obj, g, p in rows if g and _privilege(p) not in READ_PRIVILEGES
        ]
        mine: dict[str, bool] = {}
        for g in {g for _, _, g, _ in candidates}:
            if g == user:
                mine[g] = True
                continue
            try:
                _, r = self._query("SELECT is_account_group_member(:g), is_member(:g)", {"g": g})
            except Exception as e:
                raise PreflightError(f"could not check whether {user} is in {g} (fail-closed): {str(e)[:300]}") from e
            mine[g] = bool(r and (r[0][0] or r[0][1]))
        out = []
        for lvl, obj, g, p in sorted(candidates, key=lambda x: (x[0], str(x[1]), str(x[3]))):
            if mine.get(g):
                out.append(f"{lvl}{' ' + obj if obj else ''}: {p}" + ("" if g == user else f" (via {g})"))
        return out

    def _detail(self, table: str) -> dict[str, Any] | None:
        """Size, file count and partition columns of a Delta table from its transaction
        log, or None when it is not one or cannot be read."""
        name = ".".join(f"`{p}`" for p in table.split("."))
        try:
            cols, rows = self._query(f"DESCRIBE DETAIL {name}")
            d = dict(zip(cols, rows[0]))
            if str(d.get("format")).lower() != "delta":
                return None
            size, files = int(d["sizeInBytes"]), int(d["numFiles"])
            if size < 0 or files < 0:
                return None

            def value(key: str) -> Any:  # the connector can return arrays and maps as JSON text
                v = d.get(key)
                return json.loads(v) if isinstance(v, str) else v

            parts = [str(c).lower() for c in value("partitionColumns") or []]
            counted = dict(value("statistics") or {}).get("numDeletionVectors")
            features = value("tableFeatures")
            # Without a count, any file of a table that supports deletion vectors may have one.
            possible = features is None or "deletionVectors" in features
            vectors = int(counted) if counted is not None else files if possible else 0
        except Exception:
            return None
        return {
            "name": name,
            "size": size,
            "files": files,
            "partitions": parts,
            "vectors": vectors,
            "vectors_possible": possible or vectors > 0,
            "bytes": scan_bytes(size, files, vectors),
        }

    def _scans(self, sql: str) -> list[dict[str, Any]]:
        problem = single_query_problem(sql)
        if problem:
            raise AdapterError(f"refusing to send to EXPLAIN: {problem}")
        _, rows = self._query("EXPLAIN FORMATTED " + sql)
        plan = "\n".join(str(r[0]) for r in rows)
        if plan_problem(plan):
            raise AdapterError("the plan is not a plain query")
        scans = formatted_scans(plan)
        for scan in scans:
            # A row filter above the scan could hide files from a lookup.
            scan["filtered"] = scan["other"] or bool(re.search(r"^\(\d+\) \w*Filter\b", plan, re.M))
        return scans

    @staticmethod
    def _lookup_sql(detail: dict[str, Any], conditions: list[Any], version: str = "") -> str:
        from sqlglot import exp

        source = f"{detail['name']} {version}".strip()
        if conditions:
            source += " WHERE " + exp.and_(*conditions).sql(dialect="databricks")
        return (
            f"SELECT COUNT(*) AS files, COALESCE(SUM(s), 0) AS bytes, "
            f"COALESCE(SUM(LEAST(s, {FOOTER_BYTES}) * CEIL(s / {SPLIT_BYTES})), 0) AS footers FROM "
            f"(SELECT _metadata.file_path AS p, MAX(_metadata.file_size) AS s FROM {source} "
            f"GROUP BY _metadata.file_path) AS f"
        )

    def _seconds_usd(self, seconds: float) -> float:
        return self.conf.dbu_per_hour * seconds / 3600 * self.conf.dbu_usd

    def _run_lookup(self, sql: str) -> tuple[int, int, int]:
        limit = int(self.conf.lookup_timeout_seconds)
        cur = self._conn().cursor()
        try:
            cur.execute(f"SET STATEMENT_TIMEOUT = {limit}")
            try:
                with charged(self._seconds_usd(limit)) as charge:
                    started = time.monotonic()
                    try:
                        cur.execute(sql)
                        files, size, footers = cur.fetchall()[0]
                    finally:
                        # At least 1 second, like a query. Time past the limit was spent
                        # waiting for the warehouse, not running.
                        charge.usd = self._seconds_usd(min(limit, max(1.0, time.monotonic() - started)))
            finally:
                cur.execute("RESET STATEMENT_TIMEOUT")
        finally:
            cur.close()
        return int(files), int(size), math.ceil(footers)

    def _partition_bounds(
        self, sql: str, tables: dict[str, dict[str, Any]], max_lookups: int
    ) -> dict[str, list[dict[str, Any]]]:
        """For each table, the scans of it whose partition filters could be measured: the
        files left and the most the scan reads of them. Runs at most `max_lookups` lookups.

        The proof is in the warehouse's own plans. A lookup whose partition filters are
        all among the scan's keeps every file the scan keeps, and with no other filter in
        its plan it reports every one of them."""
        out: dict[str, list[dict[str, Any]]] = {}
        if not tables or not plain_plan_text(sql):
            return out
        plans = lookups = 0
        proven: dict[tuple[str, tuple[str, ...]], frozenset[str] | None] = {}
        measured: dict[str, dict[str, Any]] = {}

        def filters_of(detail: dict[str, Any], conditions: list[Any]) -> frozenset[str] | None:
            nonlocal plans
            key = (detail["name"], tuple(c.sql() for c in conditions))
            if key not in proven:
                if plans >= MAX_LOOKUP_PLANS:
                    return None
                plans += 1
                found = self._scans(self._lookup_sql(detail, conditions))
                ok = len(found) == 1 and not found[0]["filtered"] and found[0]["partition"]
                proven[key] = found[0]["partition"] if ok else None
            return proven[key]

        for scan in self._scans(sql):
            detail = tables.get(scan["table"])
            bound = None
            if detail and scan["partition"]:
                conditions = constant_conditions(sql, set(detail["partitions"]), "databricks", functions=True)

                def fits(cs, scan=scan, detail=detail):
                    f = filters_of(detail, cs)
                    return f is not None and f <= scan["partition"]

                if conditions and not fits(conditions):
                    conditions = [c for c in conditions if fits([c])]
                    if len(conditions) > 1 and not fits(conditions):
                        conditions = []
                if conditions:
                    lookup = self._lookup_sql(detail, conditions)
                    if lookup not in measured and lookups < max_lookups:
                        lookups += 1
                        files, size, footers = self._run_lookup(lookup)
                        measured[lookup] = {
                            "files": files,
                            "bytes": scan_bytes(size, files, detail["vectors"], footers),
                            "lookup": lookup,
                        }
                    bound = measured.get(lookup)
            if detail:
                if bound is None or bound["bytes"] >= detail["bytes"]:
                    bound = {"files": detail["files"], "bytes": detail["bytes"]}
                out.setdefault(scan["table"], []).append(bound)
        return out

    def _named_tables(self, sql: str) -> dict[str, set[str]]:
        """Full names of the tables the query itself names, each with the versions it is
        read at ("" for the current one). A table reached through a view is not in it."""
        import sqlglot
        from sqlglot import exp

        tree = sqlglot.parse_one(sql, read="databricks")
        ctes = {c.alias.lower() for c in tree.find_all(exp.CTE)}
        out: dict[str, set[str]] = {}
        for t in tree.find_all(exp.Table):
            if not isinstance(t.this, exp.Identifier):
                continue
            old = t.args.get("version") or t.args.get("when")
            version = old.sql(dialect="databricks") if old else ""
            if "@" in t.name:
                raise AdapterError(f"write {t.name!r} as VERSION AS OF or TIMESTAMP AS OF")
            if not t.db and t.name.lower() in ctes:
                continue
            catalog, db = t.catalog or self.conf.catalog, t.db or self.conf.schema_
            if catalog and db:
                out.setdefault(f"{catalog}.{db}.{t.name}".lower(), set()).add(version)
            elif version:
                raise AdapterError(f"name the table read {version} in full (catalog.schema.table)")
        return out

    def _version_bytes(self, detail: dict[str, Any], version: str) -> int:
        """The most a scan of an older version reads. DESCRIBE DETAIL has only the current
        version, so the older one's files are always looked up; without that, no estimate."""
        if self.conf.lookup_timeout_seconds <= 0:
            raise AdapterError(f"a table read {version} is sized by a lookup, and lookup_timeout_seconds is 0")
        lookup = self._lookup_sql(detail, [], version)
        found = self._scans(lookup)
        if len(found) != 1 or found[0]["filtered"] or found[0]["partition"]:
            raise AdapterError(f"the files of the table {version} cannot be listed")
        files, size, footers = self._run_lookup(lookup)
        return scan_bytes(size, files, files if detail["vectors_possible"] else 0, footers)

    def _size_leaves(self, sql: str, plan: str) -> tuple[list[int], list[dict[str, Any]]]:
        """The plan's leaf sizes with every Delta table priced by its files."""
        leaves = plan_leaves(plan)
        found = {n: d for n in dict.fromkeys(n for n, _ in leaves if n) if (d := self._detail(n))}
        named = self._named_tables(sql)
        # A view in the query may read one of the same tables at another version.
        no_views = set(named) <= {n for n, _ in leaves}
        current = {n for n, versions in named.items() if versions == {""} and no_views}
        # An older version has no size without its lookup, so those come out of the limit
        # first, and a query that needs more of them than it allows gets no estimate.
        needed = sum(len(named.get(n, set()) - {""}) for n in found if n not in current)
        if needed > MAX_LOOKUPS:
            raise AdapterError(
                f"the query reads {needed} older table versions, and at most {MAX_LOOKUPS} are looked up per query"
            )
        measured: dict[str, list[dict[str, Any]]] = {}
        if self.conf.lookup_timeout_seconds > 0 and needed < MAX_LOOKUPS:
            big = {
                n: d
                for n, d in found.items()
                if n in current and d["partitions"] and d["size"] >= self.conf.lookup_min_bytes
            }
            try:
                measured = self._partition_bounds(sql, big, MAX_LOOKUPS - needed)
            except Exception:
                measured = {}  # timed out or unclear: the full size stays
        sizes = [size for n, size in leaves if n not in found]
        tables = []
        for n, d in found.items():
            planned = [size for name, size in leaves if name == n]
            scans = measured.get(n, [])
            if n in current:
                # A scan the physical plan reuses, or does not show, counts at the full size.
                mine = [s["bytes"] for s in scans] + [d["bytes"]] * max(0, len(planned) - len(scans))
            else:
                old = [self._version_bytes(d, v) for v in sorted(named.get(n, set()) - {""})]
                # Through a view the version is not known: at least the current one and the plan's.
                sure = bool(old) and no_views
                least = max([*old, *([] if sure and "" not in named[n] else [d["bytes"]])])
                mine = [least if sure else max(least, size) for size in planned]
            sizes += mine
            entry = {
                "table": n,
                "table_bytes": d["size"],
                "table_files": d["files"],
                "deletion_vectors": d["vectors"],
                "scan_bytes": mine,
            }
            if looked := [s for s in scans if "lookup" in s]:
                entry["lookups"] = looked
            tables.append(entry)
        return sizes, tables

    def estimate(self, sql: str) -> CostEstimate:
        try:
            plan = self._plan(sql, cost=True)
        except Exception as e:
            return CostEstimate.failed("databricks.explain_cost", f"{type(e).__name__}: {str(e)[:300]}")
        problem = plan_problem(plan)
        if problem:
            return CostEstimate.failed("databricks.explain_cost", problem)
        total, leaves = parse_explain_cost(plan)
        if total is None:
            return CostEstimate.failed("databricks.explain_cost", "EXPLAIN COST returned no size statistics")
        try:
            tables: list[dict[str, Any]] = []
            if plan_leaves(plan):
                leaves, tables = self._size_leaves(sql, plan)
        except Exception as e:
            return CostEstimate.failed(
                "databricks.explain_cost", f"could not size the tables: {type(e).__name__}: {str(e)[:300]}"
            )
        total = sum(leaves)
        if any(b >= UNKNOWN_STATS_BYTES for b in leaves):
            return CostEstimate.failed(
                "databricks.explain_cost",
                "table statistics are missing (Spark reported ~8 EiB); run ANALYZE TABLE ... COMPUTE STATISTICS",
            )
        usd, details = dbu_usd(
            total,
            dbu_per_hour=self.conf.dbu_per_hour,
            dbu_usd=self.conf.dbu_usd,
            scan_bytes_per_second=self.conf.scan_bytes_per_second,
        )
        details.update(
            leaf_bytes=leaves,
            tables=tables[:50],
            note="Bytes of the files each table scan can read; USD assumes a scan throughput.",
        )
        return CostEstimate(
            bytes=total, usd=usd, accuracy="heuristic", source="databricks.explain_cost", details=details
        )

    def execute(
        self, sql, *, timeout_seconds, max_rows, warehouse=None, tags=None, max_bytes_billed=None
    ) -> QueryResult:
        try:
            plan = self._plan(sql, cost=False, warehouse=warehouse)
        except Exception as e:
            raise AdapterError(
                f"Databricks could not plan the query; refusing to run it (fail-closed): {str(e)[:300]}"
            ) from e
        problem = plan_problem(plan)
        if problem:
            raise AdapterError(f"refusing to run on Databricks: {problem}")
        cur = self._conn(warehouse).cursor()
        try:
            cur.execute(f"SET STATEMENT_TIMEOUT = {int(timeout_seconds)}")
            qtags = _query_tags(tags) if _accepts_query_tags(cur) else None
            cur.execute(sql, query_tags=qtags) if qtags else cur.execute(sql)
            cols = [d[0] for d in (cur.description or [])]
            rows = cur.fetchmany(max_rows + 1)
            qid = getattr(cur, "query_id", None)
        except Exception as e:
            qid = getattr(cur, "query_id", None)
            raise AdapterError(f"Databricks error{f' (statement {qid})' if qid else ''}: {str(e)[:300]}") from e
        finally:
            cur.close()
        return QueryResult(
            columns=cols,
            rows=[[jsonable(v) for v in r] for r in rows[:max_rows]],
            truncated=len(rows) > max_rows,
            warehouse=warehouse or self.conf.http_path,
            query_id=qid,
        )

    def list_tables(self) -> list[dict]:
        prefix = f"`{self.conf.catalog}`." if self.conf.catalog else ""
        _, rows = self._query(
            f"SELECT table_catalog, table_schema, table_name FROM {prefix}information_schema.tables "
            "WHERE table_schema <> 'information_schema' ORDER BY 1, 2, 3"
        )
        return [{"database": c, "schema": s, "name": t} for c, s, t in rows]

    def describe_table(self, table: str) -> list[dict]:
        parts = [p.strip("`") for p in table.split(".")]
        name = parts[-1]
        schema = parts[-2] if len(parts) >= 2 else self.default_db
        catalog = parts[-3] if len(parts) >= 3 else self.conf.catalog
        prefix = f"`{catalog.replace('`', '``')}`." if catalog else ""
        _, rows = self._query(
            f"SELECT column_name, data_type FROM {prefix}information_schema.columns "
            "WHERE table_schema = :schema AND table_name = :name ORDER BY ordinal_position",
            {"schema": schema, "name": name},
        )
        return [{"name": c, "type": t} for c, t in rows]

    def close(self) -> None:
        with self._guard:
            pools = list(self._pools.values())
        for p in pools:
            p.close_all()
