"""ClickHouse adapter (self-hosted or ClickHouse Cloud, over HTTP with clickhouse-connect).

- Pre-flight estimate: ``EXPLAIN ESTIMATE`` returns, per MergeTree table, the parts,
  rows and marks left after primary-key and partition pruning (granule-level, so an
  upper bound on rows read). Bytes are rows x the table's average uncompressed bytes
  per row over all columns (``system.tables.total_bytes_uncompressed``; ClickHouse's own ``read_bytes`` counts
  uncompressed), so the tier is ``heuristic``. ClickHouse does not bill per
  query (Cloud bills compute time); the USD figure is a scan-price proxy.
- Fail closed: a referenced table that ``EXPLAIN ESTIMATE`` cannot see (Memory, Log,
  engines over other systems) has no estimate, so the estimate fails.
- Read-only at two layers: every query is sent with ``readonly=1``, which refuses
  writes and any setting change inside the query (``SETTINGS`` is also blocked by the
  AST guard).
- Run-time backstops: ``max_execution_time``, ``max_result_rows`` and, when
  ``hard_row_cap`` is on, ``max_rows_to_read`` set just above the estimate with
  ``read_overflow_mode = 'throw'``: a true server-side cap. ``log_comment`` carries the
  Stoplog query id into ``system.query_log``.
- Preflight: refuses a user with write, DDL, access-management, SYSTEM, KILL, or
  file/URL/remote-source grants, unless ``allow_write_grants``.
"""

from __future__ import annotations

import json
import re
import threading
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from ..cost import CostEstimate, bytes_to_usd
from .base import Adapter, AdapterError, PerThread, PreflightError, QueryResult, jsonable

#: Grant keywords that let the user change data, schema, access or the server.
WRITE_GRANTS = (
    "ALL",
    "INSERT",
    "ALTER",
    "CREATE",
    "DROP",
    "UNDROP",
    "TRUNCATE",
    "OPTIMIZE",
    "BACKUP",
    "KILL",
    "SYSTEM",
    "ROLE ADMIN",
    "ACCESS MANAGEMENT",
    "SET DEFINER",
    "MOVE PARTITION",
    "CREATE USER",
    "ALTER USER",
    "DROP USER",
    "CREATE ROLE",
    "ALTER ROLE",
    "DROP ROLE",
    "CREATE ROW POLICY",
    "ALTER ROW POLICY",
    "DROP ROW POLICY",
    "CREATE QUOTA",
    "ALTER QUOTA",
    "DROP QUOTA",
    "CREATE SETTINGS PROFILE",
    "ALTER SETTINGS PROFILE",
    "DROP SETTINGS PROFILE",
    "ALLOW SQL SECURITY NONE",
    "DISPLAYSECRETSINSHOWANDSELECT",
    "INTROSPECTION",
    # Sources: table functions and engines that reach files, URLs and other systems.
    "SOURCES",
    "FILE",
    "URL",
    "REMOTE",
    "MONGO",
    "REDIS",
    "MYSQL",
    "POSTGRES",
    "SQLITE",
    "ODBC",
    "JDBC",
    "HDFS",
    "S3",
    "HIVE",
    "AZURE",
    "KAFKA",
    "NATS",
    "RABBITMQ",
    "TABLE ENGINE",
)
_ESTIMATE_CACHE = 256
#: Column types that can hold many strings in one row.
NESTED_STRINGS = re.compile(r"^(Array|Map|Tuple|Nested|Variant|Dynamic|JSON|Object)\b.*(String|Dynamic|JSON|Object|$)")
ROW_CAP_SLACK = 100_000


def _grant_problems(lines: list[str]) -> list[str]:
    problems = []
    for line in lines:
        m = re.match(r"\s*GRANT\s+(.*?)\s+ON\s+(\S+)\s+TO\s", line, re.I | re.S)
        if not m:
            if re.match(r"\s*GRANT\s+\S+\s+TO\s", line, re.I):
                continue  # a role grant; SHOW GRANTS FINAL already lists that role's privileges
            problems.append(f"unrecognised grant line: {line[:120]}")
            continue
        privs, target = m.group(1), m.group(2)
        for p in [p.strip().upper() for p in re.sub(r"\([^)]*\)", "", privs).split(",")]:
            if p in WRITE_GRANTS or any(p.startswith(w + " ") for w in ("CREATE", "DROP", "ALTER", "SYSTEM", "KILL")):
                problems.append(f"{p} on {target}")
    return problems


def expression_reads(sql: str) -> tuple[bool, list[tuple[str, str]]]:
    """Whether `sql` has a subquery outside FROM (a scalar subquery, ``IN (SELECT ...)``,
    ``IN table``, ``EXISTS``), and every table it reads as (database or "", name), once
    per read: a CTE's tables are repeated for each use, as ClickHouse runs it.

    ClickHouse runs such subqueries while it analyses a query, so even ``EXPLAIN`` reads
    their tables in full, and ``EXPLAIN ESTIMATE`` does not count them."""
    import sqlglot
    from sqlglot import exp

    tree = sqlglot.parse_one(sql, read="clickhouse")
    queries = (exp.Select, exp.SetOperation)
    found = False
    for q in tree.find_all(*queries):
        parent = q.parent
        while isinstance(parent, (exp.Subquery, exp.SetOperation)):
            parent = parent.parent
        if parent is None or isinstance(parent, (exp.From, exp.Join)):
            continue
        if isinstance(parent, exp.CTE) and not parent.args.get("scalar"):
            continue
        found = True

    ctes = {c.alias: c for c in tree.find_all(exp.CTE)}
    tables = [t for t in tree.find_all(exp.Table) if isinstance(t.this, exp.Identifier)]
    named: list[tuple[Any, tuple[str, str]]] = [(t, (t.db, t.name)) for t in tables]
    for node in tree.find_all(exp.In):
        right = node.args.get("field") or (node.expressions[0] if len(node.expressions) == 1 else None)
        if isinstance(right, exp.Column) and isinstance(right.this, exp.Identifier):
            found = True
            named.append((node, (right.table, right.name)))

    uses: dict[str, int] = {}

    def times(node: Any) -> int:
        n = 1
        cte = node.find_ancestor(exp.CTE)
        while cte is not None:
            name = cte.alias
            if name not in uses:
                uses[name] = 1  # a CTE that names itself does not recurse here
                uses[name] = max(1, sum(times(t) for t in tables if not t.db and t.name == name))
            n *= uses[name]
            cte = cte.find_ancestor(exp.CTE)
        return n

    reads = [ref for node, ref in named if ref[0] or ref[1] not in ctes for _ in range(min(times(node), 1000))]
    return found, reads


class ClickHouseAdapter(Adapter):
    dialect = "clickhouse"
    name = "clickhouse"
    supports_routing = False

    def __init__(self, conf, client_fn: Callable[[], Any]):
        """`client_fn()` returns a clickhouse-connect client (injected for tests)."""
        self.conf = conf
        self._client_fn = client_fn
        self._conns = PerThread()
        self._lock = threading.Lock()  # guards shared caches only
        self._estimates: OrderedDict[str, int] = OrderedDict()
        self.default_catalog = ""
        self.default_db = conf.database

    @classmethod
    def connect(cls, conf) -> ClickHouseAdapter:
        try:
            import clickhouse_connect  # type: ignore
        except ImportError as e:  # pragma: no cover
            raise AdapterError("install the ClickHouse extra: pip install 'stoplog[clickhouse]'") from e

        def client_fn():
            return clickhouse_connect.get_client(
                host=conf.host,
                port=conf.port,
                username=conf.username,
                password=conf.password or "",
                database=conf.database,
                secure=conf.secure,
                client_name="stoplog",
                autogenerate_session_id=False,
            )

        return cls(conf, client_fn)

    @property
    def _client(self) -> Any:
        return self._conns.get()

    @_client.setter
    def _client(self, conn: Any) -> None:
        self._conns.set(conn)

    # ------------------------------------------------------------------
    def _c(self):
        if self._client is None:
            self._client = self._client_fn()
        return self._client

    def _settings(self, **extra) -> dict:
        s = {"readonly": 1} if self.conf.read_only else {}
        s.update(extra)
        return s

    def _query(self, sql: str, params: dict | None = None, **settings) -> tuple[list[str], list[tuple]]:
        r = self._c().query(sql, parameters=params, settings=self._settings(max_execution_time=30, **settings))
        return list(r.column_names), [tuple(x) for x in r.result_rows]

    # ------------------------------------------------------------------
    def preflight(self) -> list[str]:
        warnings: list[str] = []
        try:
            _, who = self._query("SELECT currentUser()")
            # FINAL merges in the grants of every role granted to the user.
            _, grants = self._query("SHOW GRANTS FINAL")
        except Exception as e:
            raise PreflightError(f"could not verify the ClickHouse user and grants (fail-closed): {e}") from e
        user = who[0][0] if who else "?"
        lines = [str(g[0]) for g in grants]
        if self.conf.allow_write_grants:
            warnings.append("allow_write_grants is on: the user's write grants were not checked.")
        else:
            problems = _grant_problems(lines)
            if problems:
                raise PreflightError(
                    f"user {user} has write, admin or external-source grants (set allow_write_grants: true only if intended): "
                    + "; ".join(problems[:10])
                )
        if not self.conf.read_only:
            warnings.append("read_only is off: queries are not sent with readonly=1.")
        return warnings

    # ------------------------------------------------------------------
    def _referenced_tables(self, sql: str) -> list[tuple[str, str]]:
        from ..ast_guard import analyze

        a = analyze(sql, self.dialect)
        return sorted({(t.db or self.conf.database, t.name) for t in a.tables if not t.is_function and not t.is_path})

    def _uncompressed_bytes(self, tables: list[tuple[str, str]]) -> dict[tuple[str, str], int]:
        """What a full read of each table counts in ``read_bytes``: its uncompressed size,
        plus string offsets. In memory a string takes 8 bytes for its end, where the disk
        format takes 1 or more for its length (live: a table of short strings read 1.97x
        its uncompressed size)."""
        if not tables:
            return {}
        _, rows = self._query(
            # Not system.columns for the size (compact parts track no per-column sizes) and
            # not system.parts (needs its own grant): system.tables, visible with SELECT.
            "SELECT database, name, toInt64(ifNull(total_bytes_uncompressed, 0)), toInt64(ifNull(total_rows, 0)) "
            "FROM system.tables WHERE (database, name) IN {t:Array(Tuple(String, String))}",
            {"t": tables},
        )
        _, cols = self._query(
            "SELECT database, table, type, toInt64(data_uncompressed_bytes) FROM system.columns "
            "WHERE (database, table) IN {t:Array(Tuple(String, String))}",
            {"t": tables},
        )
        types: dict[tuple[str, str], list[tuple[str, int]]] = {}
        for d, n, typ, size in cols:
            types.setdefault((d, n), []).append((str(typ), int(size)))
        out = {}
        for d, n, raw, nrows in rows:
            mine = types.get((d, n), [])
            strings = sum(t in ("String", "Nullable(String)") for t, _ in mine)
            extra = 8 * strings * int(nrows)
            nested = [size for t, size in mine if NESTED_STRINGS.search(t)]
            if nested:
                # Any number of strings per row, each at least 1 byte on disk.
                known = all(size > 0 for _, size in mine)
                extra += 7 * (sum(nested) if known else int(raw))
            out[(d, n)] = int(raw) + extra
        return out

    def _whole_table_reads(self, sql: str) -> dict[tuple[str, str], tuple[int, int]] | None:
        """For a query whose subqueries ClickHouse would run during ``EXPLAIN``: the rows and
        bytes of every table it reads, in full, once per read. None for any other query.
        Views are followed through their definitions. Raises ValueError when a table has
        no known size."""
        found, reads = expression_reads(sql)
        sized: dict[tuple[str, str], tuple[int, int]] = {}
        pending = [((db or self.conf.database, name), 0) for db, name in reads]
        cache: dict[tuple[str, str], tuple] = {}
        full: dict[tuple[str, str], tuple[int, int]] = {}
        while pending:
            key, depth = pending.pop()
            if depth > 10 or len(sized) > 500:
                raise ValueError("views nested too deeply to size (fail-closed)")
            if key not in cache:
                _, rows = self._query(
                    "SELECT engine, total_rows, toInt64(ifNull(total_bytes, 0)), as_select FROM system.tables "
                    "WHERE database = {d:String} AND name = {n:String}",
                    {"d": key[0], "n": key[1]},
                )
                cache[key] = rows[0] if rows else ()
            if not cache[key]:
                continue  # an array column after IN; an unknown table fails in the query itself
            engine, nrows, stored, definition = cache[key]
            if engine == "View":
                if not definition:
                    raise ValueError(f"the definition of view {key[0]}.{key[1]} is not readable (fail-closed)")
                inner_found, inner = expression_reads(str(definition))
                found = found or inner_found
                pending += [((db or key[0], name), depth + 1) for db, name in inner]
                continue
            if not str(engine).endswith("MergeTree") or nrows is None:
                if found:
                    raise ValueError(f"cannot size {key[0]}.{key[1]} (engine {engine}) read by a subquery")
                sized.setdefault(key, (0, 0))  # left to EXPLAIN ESTIMATE's own checks
                continue
            have = sized.get(key, (0, 0))
            sized[key] = (have[0] + int(nrows), have[1] + int(stored))
            full[key] = (int(nrows), int(stored))
        if not found:
            return None
        raw = self._uncompressed_bytes(sorted(full))
        for key, (nrows, stored) in full.items():
            reads_of = sized[key][0] // nrows if nrows else 1
            sized[key] = (sized[key][0], reads_of * max(stored, raw.get(key, 0)))
        return sized

    def _remember_rows(self, sql: str, nrows: int) -> None:
        with self._lock:
            self._estimates[sql] = nrows
            self._estimates.move_to_end(sql)
            while len(self._estimates) > _ESTIMATE_CACHE:
                self._estimates.popitem(last=False)

    def estimate(self, sql: str) -> CostEstimate:
        try:
            whole = self._whole_table_reads(sql)
        except Exception as e:
            return CostEstimate.failed("clickhouse.system_tables", f"{type(e).__name__}: {str(e)[:300]}")
        if whole is not None:
            # Never sent to EXPLAIN: that would run the subqueries before any decision.
            nrows, nbytes = sum(r for r, _ in whole.values()), sum(b for _, b in whole.values())
            self._remember_rows(sql, nrows)
            return CostEstimate(
                bytes=nbytes,
                usd=bytes_to_usd(nbytes, self.conf.usd_per_tib),
                accuracy="heuristic",
                source="clickhouse.system_tables",
                details={
                    "rows": nrows,
                    "scans": [{"table": ".".join(k), "rows": r, "bytes": b} for k, (r, b) in sorted(whole.items())][
                        :50
                    ],
                    "usd_per_tib": self.conf.usd_per_tib,
                    "note": "The query has a subquery outside FROM, which ClickHouse would run during EXPLAIN, so every table is priced at its full uncompressed size. ClickHouse does not bill per query; USD is a scan-price proxy.",
                },
            )
        try:
            _, rows = self._query("EXPLAIN ESTIMATE " + sql)
            tables = self._referenced_tables(sql)
            meta: dict[tuple[str, str], tuple[str, int, int]] = {}
            raw: dict[tuple[str, str], int] = {}
            if tables:
                _, mrows = self._query(
                    "SELECT database, name, engine, toInt64(ifNull(total_rows, 0)), toInt64(ifNull(total_bytes, 0)) "
                    "FROM system.tables WHERE (database, name) IN {t:Array(Tuple(String, String))}",
                    {"t": tables},
                )
                meta = {(d, n): (e, r, b) for d, n, e, r, b in mrows}
            raw = self._uncompressed_bytes(tables)
        except Exception as e:
            return CostEstimate.failed(
                "clickhouse.explain_estimate", f"{type(e).__name__}: {str(e).splitlines()[0][:300] if str(e) else ''}"
            )

        for t in tables:
            engine = meta.get(t, ("?", 0, 0))[0]
            if not (engine.endswith("MergeTree") or engine in ("View", "MaterializedView")):
                return CostEstimate.failed(
                    "clickhouse.explain_estimate",
                    f"cannot estimate {t[0]}.{t[1]} (engine {engine}); EXPLAIN ESTIMATE covers MergeTree tables only",
                )
        if tables and not rows:
            return CostEstimate.failed(
                "clickhouse.explain_estimate", "EXPLAIN ESTIMATE returned no rows for a query that reads tables"
            )

        scans = []
        nrows = nbytes = 0
        for database, table, parts, trows, marks in rows:
            _e, total_rows, total_bytes = meta.get((database, table), ("", 0, 0))
            if (database, table) not in meta:
                # A table reached through a view: look up its size too.
                try:
                    _, extra = self._query(
                        "SELECT toInt64(ifNull(total_rows, 0)), toInt64(ifNull(total_bytes, 0)) FROM system.tables "
                        "WHERE database = {d:String} AND name = {n:String}",
                        {"d": database, "n": table},
                    )
                    total_rows, total_bytes = extra[0] if extra else (0, 0)
                    raw.update(self._uncompressed_bytes([(database, table)]))
                except Exception as e:
                    return CostEstimate.failed("clickhouse.explain_estimate", f"could not size {database}.{table}: {e}")
            # ClickHouse counts bytes read uncompressed (read_bytes, max_bytes_to_read), so
            # size each row at the larger of its uncompressed and stored bytes, all columns.
            per_row = (max(total_bytes, raw.get((database, table), 0)) / total_rows) if total_rows else 0
            b = int(int(trows) * per_row)
            nrows += int(trows)
            nbytes += b
            scans.append(
                {
                    "table": f"{database}.{table}",
                    "parts": int(parts),
                    "rows": int(trows),
                    "marks": int(marks),
                    "bytes": b,
                }
            )

        self._remember_rows(sql, nrows)
        return CostEstimate(
            bytes=nbytes,
            usd=bytes_to_usd(nbytes, self.conf.usd_per_tib),
            accuracy="heuristic",
            source="clickhouse.explain_estimate",
            details={
                "rows": nrows,
                "scans": scans,
                "usd_per_tib": self.conf.usd_per_tib,
                "note": "Rows after index pruning x average uncompressed bytes per row. ClickHouse does not bill per query; USD is a scan-price proxy.",
            },
        )

    def execute(
        self, sql, *, timeout_seconds, max_rows, warehouse=None, tags=None, max_bytes_billed=None
    ) -> QueryResult:
        if warehouse:
            raise AdapterError("ClickHouse adapter cannot route to another warehouse")
        settings: dict = {
            "max_execution_time": int(timeout_seconds),
            "timeout_overflow_mode": "throw",
            "max_result_rows": int(max_rows) + 1,
            "result_overflow_mode": "break",
            "log_comment": json.dumps({"app": "stoplog", **(tags or {})})[:1000],
        }
        with self._lock:
            est_rows = self._estimates.get(sql)
        cap = None
        if self.conf.hard_row_cap and est_rows is not None:
            cap = int(est_rows * 1.2) + ROW_CAP_SLACK
            settings.update(max_rows_to_read=cap, read_overflow_mode="throw")
        try:
            r = self._c().query(sql, settings=self._settings(**settings))
            cols, rows = list(r.column_names), list(r.result_rows)
            qid = getattr(r, "query_id", None)
        except Exception as e:
            msg = str(e).replace("\n", " ")[:400]
            if "TIMEOUT_EXCEEDED" in msg or "Timeout exceeded" in msg:
                msg = f"statement timeout after {timeout_seconds}s ({msg})"
            elif "TOO_MANY_ROWS" in msg and cap is not None:
                msg = f"read more than {cap} rows, the cap set from the estimate ({msg})"
            raise AdapterError(f"ClickHouse error: {msg}") from e
        return QueryResult(
            columns=cols,
            rows=[[jsonable(v) for v in row] for row in rows[:max_rows]],
            truncated=len(rows) > max_rows,
            warehouse=self.conf.database,
            query_id=qid if isinstance(qid, str) else None,
            details={"max_rows_to_read": cap} if cap is not None else {},
        )

    def list_tables(self) -> list[dict]:
        _, rows = self._query(
            "SELECT database, name, toInt64(ifNull(total_rows, 0)) FROM system.tables "
            "WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') AND NOT is_temporary ORDER BY 1, 2"
        )
        return [{"database": "", "schema": d, "name": t, "rows": n} for d, t, n in rows]

    def describe_table(self, table: str) -> list[dict]:
        parts = [p.strip('`"') for p in table.split(".")]
        name = parts[-1]
        database = parts[-2] if len(parts) >= 2 else self.conf.database
        _, rows = self._query(
            "SELECT name, type FROM system.columns WHERE database = {d:String} AND table = {t:String} ORDER BY position",
            {"d": database, "t": name},
        )
        return [{"name": c, "type": t} for c, t in rows]

    def close(self) -> None:
        self._conns.close_all()
