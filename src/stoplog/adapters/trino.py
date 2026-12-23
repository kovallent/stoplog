"""Trino adapter (also Starburst; tested against open-source Trino only).

- Pre-flight estimate: ``EXPLAIN (TYPE IO, FORMAT JSON)`` plans the query without
  running it and reports, per input table, the estimated rows and bytes the scan
  outputs after predicate pushdown and column pruning. Those output bytes are not a
  bound on file-based connectors: Trino reads a small file whole, whatever columns the
  query needs (measured: 2.8x the output bytes). So an Iceberg scan is sized from the
  table's own file list (``"t$files"``): the most bytes that files holding the planned
  rows can have. Hive, Delta Lake and Hudi scans are sized at every column's width.
  Bytes are the sum over input tables, and the tier is ``heuristic``. A connector without statistics reports ``NaN``; that is treated
  as "no estimate" and blocked when cost rules are on (fail-closed). Trino does not
  bill per query (Starburst Galaxy bills compute); the USD figure is a scan-price proxy.
- Read-only at two layers: every query runs inside ``START TRANSACTION READ ONLY``
  and is rolled back afterwards, so the engine itself refuses writes.
- Run-time backstops: session properties ``query_max_execution_time`` and
  ``query_max_run_time``, and with ``hard_scan_cap`` ``query_max_scan_physical_bytes``
  just above the estimate. ``client_tags`` and ``source`` carry the Stoplog query id.
- Preflight: Trino has no grant listing that covers every access-control plugin, so
  Stoplog asks the engine. For every visible catalog it validates (``EXPLAIN (TYPE
  VALIDATE)``, which checks access without running anything) a ``CREATE TABLE ... AS``
  in one schema and an ``INSERT`` into up to ``preflight_max_tables`` tables. If any of these
  would be allowed, the user can write and Stoplog refuses to start unless
  ``allow_write_grants``. With Trino's default allow-all access control every user
  can write, so a real access-control configuration is required.
"""

from __future__ import annotations

import json
import math
import threading
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from ..cost import CostEstimate, bytes_to_usd
from .base import Adapter, AdapterError, PreflightError, QueryResult, jsonable

_ESTIMATE_CACHE = 256
SCAN_CAP_SLACK = 16 * 1024**2
#: Errors from a write probe that mean "this user cannot write here".
_SAFE_PROBE_ERRORS = (
    "PERMISSION_DENIED",
    "ACCESS_DENIED",
    "Access Denied",
    "NOT_SUPPORTED",
    "does not support",
    "READ_ONLY",
)
PROBE_TABLE = "stoplog_preflight_probe"

#: Connectors whose tables have a ``$files`` metadata table (``lakehouse`` only for its
#: Iceberg tables; the lookup fails for the others, which are then sized by width).
FILE_LIST_CONNECTORS = {"iceberg", "lakehouse"}
#: Connectors that read files. A connector Stoplog cannot identify counts as one.
FILE_CONNECTORS = FILE_LIST_CONNECTORS | {"hive", "delta_lake", "hudi", ""}
#: Bytes Trino may read again per file and per 32 MiB of it (footer, page index,
#: dictionaries: 53 KB per file measured), and the margin on the file sizes.
FILE_REREAD_BYTES = 64 * 1024
FILE_REREAD_SPAN = 32 * 1024**2
FILE_MARGIN = 1.01
#: Added per scan sized by column widths, for file headers and footers on small tables.
WIDTH_SCAN_SLACK = 1024**2


def files_bound_sql(table: str, row_counts: list[int | None]) -> str:
    """The most bytes a scan of the Iceberg table `table` (quoted, without ``$files``)
    can read, one column per row count; None means the whole table.

    The plan says how many rows the files left after pruning hold, not which files they
    are. Taking files in order of bytes per row until that many rows are covered (the
    last one pro rata) gives at least the size of any set of files with that many rows.
    Row-level delete files can be read once per data file, and the rows they hold may
    have been subtracted from the planned count, so both are added."""
    size = (
        f"(file_size_in_bytes * DOUBLE '{FILE_MARGIN}' + least(file_size_in_bytes, BIGINT '{FILE_REREAD_BYTES}') "
        f"* ceil(greatest(file_size_in_bytes, 1) / DOUBLE '{FILE_REREAD_SPAN}'))"
    )
    cols = []
    for n in row_counts:
        if n is None:
            cols.append("sum(s)")
        else:
            left = f"(BIGINT '{int(n)}' + (SELECT r FROM del) - prior)"
            cols.append(
                f"sum(CASE WHEN r = 0 THEN s WHEN {left} <= 0 THEN 0 ELSE s * least(1, {left} / CAST(r AS double)) END)"
            )
    return (
        f"WITH f AS (SELECT content, {size} AS s, record_count AS r FROM {table}), "
        "del AS (SELECT coalesce(sum(s), 0) AS s, coalesce(sum(r), 0) AS r FROM f WHERE content <> 0), "
        "d AS (SELECT s, r, coalesce(sum(r) OVER (ORDER BY s / greatest(r, 1) DESC, s DESC, r "
        "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS prior FROM f WHERE content = 0) "
        "SELECT (SELECT s FROM del) * count(*), " + ", ".join(cols) + " FROM d"
    )


def _q(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _num(v: Any) -> float | None:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) or math.isinf(f) else f


class TrinoAdapter(Adapter):
    dialect = "trino"
    name = "trino"
    supports_routing = False

    def __init__(self, conf, run_fn: Callable[..., tuple[list[str], list[list], str | None]]):
        """`run_fn(sql, *, properties, tags, read_only, max_rows)` runs one statement and
        returns (columns, rows, query_id). Injected for tests."""
        self.conf = conf
        self._run = run_fn
        self._estimates: OrderedDict[str, int] = OrderedDict()
        self._connectors: dict[str, str] | None = None
        self._lock = threading.Lock()
        self.default_catalog = conf.catalog
        self.default_db = conf.schema_ or ""

    @classmethod
    def connect(cls, conf) -> TrinoAdapter:
        try:
            from trino import constants
            from trino.auth import BasicAuthentication
            from trino.client import ClientSession, TrinoQuery, TrinoRequest
            from trino.transaction import NO_TRANSACTION
        except ImportError as e:  # pragma: no cover
            raise AdapterError("install the Trino extra: pip install 'stoplog[trino]'") from e

        auth = BasicAuthentication(conf.user, conf.password) if conf.password else None

        def run_fn(
            sql: str,
            *,
            properties: dict | None = None,
            tags: list[str] | None = None,
            read_only: bool = False,
            max_rows: int | None = None,
        ):
            session = ClientSession(
                user=conf.user,
                catalog=conf.catalog,
                schema=conf.schema_,
                source="stoplog",
                properties=dict(properties or {}),
                client_tags=list(tags or []),
            )

            def request() -> TrinoRequest:
                return TrinoRequest(
                    host=conf.host,
                    port=conf.port,
                    client_session=session,
                    http_scheme=conf.http_scheme,
                    auth=auth,
                    verify=conf.verify,
                )

            req = request()
            tx = None
            if read_only:
                req.transaction_id = NO_TRANSACTION
                resp = req.post("START TRANSACTION READ ONLY")
                tx = resp.headers.get(constants.HEADER_STARTED_TRANSACTION)
                status = req.process(resp)
                while status.next_uri:
                    resp = req.get(status.next_uri)
                    tx = tx or resp.headers.get(constants.HEADER_STARTED_TRANSACTION)
                    status = req.process(resp)
                if not tx or tx == NO_TRANSACTION:
                    raise AdapterError("Trino did not start a read-only transaction (fail-closed)")
                req.transaction_id = tx
            query = TrinoQuery(req, sql)
            try:
                rows: list[list] = []
                for row in query.execute():
                    rows.append(row)
                    if max_rows is not None and len(rows) > max_rows:
                        query.cancel()
                        break
                cols = [c["name"] for c in (query.columns or [])]
                return cols, rows, query.query_id
            finally:
                if tx:
                    try:
                        list(TrinoQuery(req, "ROLLBACK").execute())
                    except Exception:
                        pass

        return cls(conf, run_fn)

    # ------------------------------------------------------------------
    def _meta(self, sql: str) -> tuple[list[str], list[list]]:
        cols, rows, _ = self._run(sql, properties={"query_max_execution_time": "60s"}, read_only=self.conf.read_only)
        return cols, rows

    # ------------------------------------------------------------------
    def preflight(self) -> list[str]:
        warnings: list[str] = []
        try:
            _, who = self._meta("SELECT current_user")
            _, catalogs = self._meta("SHOW CATALOGS")
        except Exception as e:
            raise PreflightError(f"could not verify the Trino user (fail-closed): {e}") from e
        user = who[0][0] if who else "?"
        if self.conf.allow_write_grants:
            warnings.append("allow_write_grants is on: write access was not probed.")
        else:
            problems = []
            for (catalog,) in catalogs:
                if str(catalog) == "system":
                    continue  # built-in metadata; its procedures need CALL, which the AST guard blocks
                problems += self._probe_catalog(str(catalog))
            if problems:
                raise PreflightError(
                    f"user {user} can write (set allow_write_grants: true only if intended): "
                    + "; ".join(problems[:10])
                )
        warnings.append("Trino has no grant listing; write access was probed with EXPLAIN (TYPE VALIDATE).")
        if not self.conf.read_only:
            warnings.append("read_only is off: queries do not run in a read-only transaction.")
        return warnings

    def _probe(self, statement: str) -> bool:
        """True if the user may run `statement` (validated, never executed)."""
        try:
            self._run("EXPLAIN (TYPE VALIDATE) " + statement, properties={"query_max_execution_time": "60s"})
            return True
        except Exception as e:
            msg = str(e)
            if any(s in msg for s in _SAFE_PROBE_ERRORS):
                return False
            raise PreflightError(f"could not probe write access with {statement!r} (fail-closed): {msg[:300]}") from e

    def _probe_catalog(self, catalog: str) -> list[str]:
        problems = []
        try:
            _, schemas = self._meta(f"SHOW SCHEMAS FROM {_q(catalog)}")
        except Exception as e:
            if any(s in str(e) for s in _SAFE_PROBE_ERRORS):
                return []
            raise PreflightError(f"could not list schemas in {catalog} (fail-closed): {e}") from e
        names = [str(s[0]) for s in schemas if s[0] != "information_schema"]
        if not names:
            return []
        # A plain CREATE TABLE is not access-checked by EXPLAIN (TYPE VALIDATE); a CTAS is.
        if self._probe(f"CREATE TABLE {_q(catalog)}.{_q(names[0])}.{_q(PROBE_TABLE)} AS SELECT 1 AS x WITH NO DATA"):
            problems.append(f"CREATE TABLE in {catalog}.{names[0]}")
        try:
            _, tables = self._meta(
                f"SELECT table_schema, table_name FROM {_q(catalog)}.information_schema.tables "
                f"WHERE table_schema <> 'information_schema' AND table_type = 'BASE TABLE' "
                f"ORDER BY 1, 2 LIMIT {int(self.conf.preflight_max_tables)}"
            )
        except Exception as e:
            if any(s in str(e) for s in _SAFE_PROBE_ERRORS):
                return problems
            raise PreflightError(f"could not list tables in {catalog} (fail-closed): {e}") from e
        for schema, table in tables:
            fq = f"{_q(catalog)}.{_q(schema)}.{_q(table)}"
            if self._probe(f"INSERT INTO {fq} SELECT * FROM {fq} WHERE false"):
                problems.append(f"INSERT into {catalog}.{schema}.{table}")
                break
        return problems

    # ------------------------------------------------------------------
    def _table_references(self, sql: str) -> dict[str, int]:
        """catalog.schema.table -> how many times the SQL reads it (CTE names excluded)."""
        from ..ast_guard import analyze

        counts: dict[str, int] = {}
        for t in analyze(sql, self.dialect).tables:
            if t.is_function or t.is_path:
                continue
            key = ".".join((t.catalog or self.conf.catalog, t.db or (self.conf.schema_ or ""), t.name)).lower()
            counts[key] = counts.get(key, 0) + 1
        return counts

    def _connector(self, catalog: str) -> str:
        """The catalog's connector name, or "" when it cannot be read (then sized as files)."""
        if self._connectors is None:
            try:
                _, rows = self._meta("SELECT catalog_name, connector_name FROM system.metadata.catalogs")
                self._connectors = {str(c).lower(): str(n or "").lower() for c, n in rows}
            except Exception:
                return ""
        return self._connectors.get(catalog.lower(), "")

    def _time_travels(self, sql: str) -> bool:
        """Whether the query reads an older snapshot (``FOR VERSION / TIMESTAMP AS OF``),
        which the current file list does not describe."""
        import sqlglot
        from sqlglot import exp

        return any(True for _ in sqlglot.parse_one(sql, read=self.dialect).find_all(exp.Version))

    def _physical_bytes(self, name: tuple[str, str, str], scans: list[dict[str, Any]], *, current: bool) -> None:
        """Raise each scan's bytes from what it outputs to what it can read from files."""
        catalog, schema, table = name
        connector = self._connector(catalog)
        if connector not in FILE_CONNECTORS:
            return
        # The planner may report fractional rows; count them up.
        rows = [None if sc["rows"] is None else math.ceil(sc["rows"]) for sc in scans]
        if current and connector in FILE_LIST_CONNECTORS | {""}:
            try:
                _, out = self._meta(files_bound_sql(f"{_q(catalog)}.{_q(schema)}.{_q(table + '$files')}", rows))
                deletes, *sizes = out[0]
                bounds = [_num(v if v is not None else 0) for v in sizes]
                extra = _num(deletes)
                if extra is not None and len(bounds) == len(scans) and all(b is not None and b >= 0 for b in bounds):
                    for sc, b in zip(scans, bounds):
                        sc["output_bytes"], sc["bytes"] = sc["bytes"], math.ceil((b or 0) + extra)
                        sc["sized_by"] = "file list"
                    return
            except Exception:
                pass  # not an Iceberg table, or its file list is not readable: use widths
        _, out = self._meta(f"EXPLAIN (TYPE IO, FORMAT JSON) SELECT * FROM {_q(catalog)}.{_q(schema)}.{_q(table)}")
        full = [i.get("estimate") or {} for i in json.loads(out[0][0]).get("inputTableColumnInfos") or []]
        full_bytes = sum(_num(e.get("outputSizeInBytes")) or math.inf for e in full) if full else 0
        full_rows = sum(_num(e.get("outputRowCount")) or 0 for e in full)
        for sc, n in zip(scans, rows):
            if n is None or (n > 0 and (full_rows <= 0 or not math.isfinite(full_bytes))):
                raise ValueError(
                    f"no column statistics for every column of {catalog}.{schema}.{table}, so what a scan reads "
                    "from its files cannot be bounded; run ANALYZE (fail-closed)"
                )
            by_width = math.ceil(n * full_bytes / full_rows) if n else 0
            sc["output_bytes"], sc["bytes"] = sc["bytes"], max(sc["bytes"], by_width) + WIDTH_SCAN_SLACK
            sc["sized_by"] = "all column widths"

    def estimate(self, sql: str) -> CostEstimate:
        try:
            _, rows = self._meta("EXPLAIN (TYPE IO, FORMAT JSON) " + sql)
            doc = json.loads(rows[0][0])
        except Exception as e:
            return CostEstimate.failed("trino.explain_io", f"{type(e).__name__}: {str(e)[:300]}")
        inputs = doc.get("inputTableColumnInfos") or []
        per_table: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        scans: list[dict[str, Any]] = []
        for info in inputs:
            t = info.get("table") or {}
            st = t.get("schemaTable") or {}
            key = (str(t.get("catalog")), str(st.get("schema")), str(st.get("table")))
            name = ".".join(key)
            est = info.get("estimate") or {}
            nbytes, nrows = _num(est.get("outputSizeInBytes")), _num(est.get("outputRowCount"))
            if nbytes is None:
                return CostEstimate.failed(
                    "trino.explain_io",
                    f"no size statistics for {name} (the connector reported NaN); run ANALYZE or use a connector with statistics",
                )
            scan = {"table": name, "rows": nrows, "bytes": int(nbytes)}
            per_table.setdefault(key, []).append(scan)
            scans.append(scan)
        # EXPLAIN (TYPE IO) lists each table (and constraint) once, even when the query
        # scans it several times (a self-join, a UNION ALL of the same table). Count the
        # references in the SQL and scale up, so a repeated scan is never under-counted.
        refs = self._table_references(sql)
        total = 0
        try:
            current = not self._time_travels(sql)
            for key, found in per_table.items():
                self._physical_bytes(key, found, current=current)
                sizes = [sc["bytes"] for sc in found]
                n = refs.get(".".join(key).lower(), 0)
                total += max(sum(sizes), max(sizes) * n)
                if n > len(sizes):
                    for sc in found:
                        sc["references"] = n
        except Exception as e:
            return CostEstimate.failed("trino.explain_io", f"{type(e).__name__}: {str(e)[:300]}")
        if doc.get("outputTableColumnInfos") or doc.get("outputTable"):
            stype = "WRITE"
        else:
            stype = "SELECT"
        with self._lock:
            self._estimates[sql] = total
            self._estimates.move_to_end(sql)
            while len(self._estimates) > _ESTIMATE_CACHE:
                self._estimates.popitem(last=False)
        return CostEstimate(
            bytes=total,
            usd=bytes_to_usd(total, self.conf.usd_per_tib),
            accuracy="heuristic",
            source="trino.explain_io",
            statement_type=stype,
            details={
                "scans": scans,
                "usd_per_tib": self.conf.usd_per_tib,
                "note": "Rows from EXPLAIN (TYPE IO), sized by what their files can hold (file-based connectors) or by scan output. Trino does not bill per query; USD is a scan-price proxy.",
            },
        )

    def execute(
        self, sql, *, timeout_seconds, max_rows, warehouse=None, tags=None, max_bytes_billed=None
    ) -> QueryResult:
        if warehouse:
            raise AdapterError("Trino adapter cannot route to another cluster")
        props = {
            "query_max_execution_time": f"{int(timeout_seconds)}s",
            "query_max_run_time": f"{int(timeout_seconds) + 30}s",
        }
        with self._lock:
            est = self._estimates.get(sql)
        cap = None
        if self.conf.hard_scan_cap and est is not None:
            cap = int(est * 1.2) + SCAN_CAP_SLACK
            props["query_max_scan_physical_bytes"] = f"{cap}B"
        client_tags = ["stoplog"] + [f"{k}={v}"[:100] for k, v in sorted((tags or {}).items())]
        try:
            cols, rows, qid = self._run(
                sql, properties=props, tags=client_tags, read_only=self.conf.read_only, max_rows=max_rows
            )
        except AdapterError:
            raise
        except Exception as e:
            msg = str(e)[:400]
            if "EXCEEDED_TIME_LIMIT" in msg or "exceeded maximum execution time" in msg.lower():
                msg = f"statement timeout after {timeout_seconds}s ({msg})"
            elif "EXCEEDED_SCAN_LIMIT" in msg:
                msg = f"scanned more than {cap} bytes, the cap set from the estimate ({msg})"
            raise AdapterError(f"Trino error: {msg}") from e
        return QueryResult(
            columns=cols,
            rows=[[jsonable(v) for v in r] for r in rows[:max_rows]],
            truncated=len(rows) > max_rows,
            warehouse=self.conf.catalog,
            query_id=qid,
            details={"query_max_scan_physical_bytes": cap} if cap is not None else {},
        )

    def list_tables(self) -> list[dict]:
        _, rows = self._meta(
            f"SELECT table_catalog, table_schema, table_name FROM {_q(self.conf.catalog)}.information_schema.tables "
            "WHERE table_schema <> 'information_schema' ORDER BY 1, 2, 3"
        )
        return [{"database": c, "schema": s, "name": t} for c, s, t in rows]

    def describe_table(self, table: str) -> list[dict]:
        parts = [p.strip('"') for p in table.split(".")]
        name = parts[-1].lower()
        schema = (parts[-2] if len(parts) >= 2 else self.default_db).lower()
        catalog = parts[-3] if len(parts) >= 3 else self.conf.catalog
        lit = lambda s: "'" + s.replace("'", "''") + "'"  # noqa: E731
        _, rows = self._meta(
            f"SELECT column_name, data_type FROM {_q(catalog)}.information_schema.columns "
            f"WHERE table_schema = {lit(schema)} AND table_name = {lit(name)} ORDER BY ordinal_position"
        )
        return [{"name": c, "type": t} for c, t in rows]
