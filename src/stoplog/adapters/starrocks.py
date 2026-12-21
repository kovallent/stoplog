"""StarRocks adapter (MySQL protocol, PyMySQL). Tested against StarRocks 3.5 in Docker
(the all-in-one image); CelerData and shared-data clusters are untested.

- Pre-flight estimate: ``EXPLAIN COSTS`` (plans only). Each OLAP scan is sized at the rows
  of exactly the tablets the plan lists (``tabletList``), counted live on the backends
  (``information_schema.be_tablets``, replicas at their partition's visible version), x
  (column width + an offset per string column + a null flag per column). The plan's
  cardinality is after predicates and under-counts what is read, so it is not used as a
  bound. Without live counts, duplicate- and primary-key tables fall back to the whole
  table's rows and aggregate- and unique-key tables (read before their versions merge)
  fail closed. Columns without statistics are sized at their declared type. It is an
  estimate built partly on statistics (string widths), so the tier is ``heuristic``;
  StarRocks does not bill per query, so USD is a scan-price proxy.
- Read-only. StarRocks has no read-only session or transaction (``SET
  transaction_read_only`` is accepted and ignored). So before anything runs, the
  server's own plan must end in a ``RESULT SINK`` only: an ``INSERT`` plans an ``OLAP
  TABLE SINK``, ``INSERT INTO FILES`` a table-function sink, and DDL cannot be
  explained at all, so all of them are refused. Preflight refuses identities that may
  write.
- Run-time backstops, enforced by the server: ``query_timeout`` (seconds) and
  ``sql_select_limit`` (the row cap plus one), set on the session before each query.
- Parser agreement: StarRocks reads ``"..."`` as a string, backslash escapes in
  strings, and ``--x`` as a comment, as sqlglot's starrocks dialect does. It does not
  run ``/*! */`` comments and does not nest block comments; the guard blocks both, and
  ``/*+ SET_VAR(...) */`` hints, which could lift the time limit.
- Preflight: refuses root and the built-in admin roles, and any privilege other than
  SELECT or USAGE, granted directly or through roles (expanded recursively).
"""

from __future__ import annotations

import math
import re
import threading
from collections.abc import Callable
from datetime import datetime
from typing import Any

from ..cost import CostEstimate, bytes_to_usd
from .base import Adapter, AdapterError, PerThread, PreflightError, QueryResult, jsonable
from .mysql import grant_problems

SAFE_PRIVILEGES = {"SELECT", "USAGE"}
ADMIN_ROLES = {"root", "cluster_admin", "db_admin", "user_admin", "security_admin"}
SYSTEM_DATABASES = ("information_schema", "_statistics_", "sys", "starrocks_monitor")
_SCAN = re.compile(r"^\s*\|?\s*(\d+):(\w*SCAN\w*|\w*ScanNode)\b", re.I)
_SINK = re.compile(r"^\s*([A-Z][A-Z _]*SINK)\b")


def parse_explain_costs(text: str) -> dict:
    """Scan nodes and sinks from EXPLAIN COSTS text."""
    lines = text.splitlines()
    scans: list[dict] = []
    sinks: list[str] = []
    cur: dict | None = None
    for line in lines:
        m = _SINK.match(line)
        if m:
            sinks.append(m.group(1).strip())
        m = _SCAN.match(line)
        if m:
            cur = {
                "node": f"{m.group(1)}:{m.group(2)}",
                "table": None,
                "rows": None,
                "width": None,
                "tablet_ids": None,
                "_stats": [],
            }
            scans.append(cur)
            continue
        if cur is None:
            continue
        if re.match(r"^\s*\|?\s*\d+:\w+", line) or line.startswith("PLAN FRAGMENT"):
            cur = None
            continue
        t = re.search(r"\btable:\s*([^,\s]+)", line)
        if t and cur["table"] is None:
            cur["table"] = t.group(1)
        w = re.search(r"avgRowSize=([0-9.]+)", line)
        if w:
            cur["width"] = float(w.group(1))
        r = re.search(r"partitionsRatio=(\d+)/(\d+),\s*tabletsRatio=(\d+)/(\d+)", line)
        if r:
            cur["partitions"] = (int(r.group(1)), int(r.group(2)))
            cur["tablets"] = (int(r.group(3)), int(r.group(4)))
        tl = re.search(r"\btabletList=([0-9,\s]*)$", line)
        if tl and cur["tablet_ids"] is None:
            cur["tablet_ids"] = [int(x) for x in re.findall(r"\d+", tl.group(1))]
        c = re.search(r"\bcardinality:\s*([0-9.]+)", line)
        if c and cur["rows"] is None:
            cur["rows"] = float(c.group(1))
        st = re.match(r"^\s*\*\s*(\S+)-->\[(.*)\]\s*(\w+)\s*$", line)
        if st:
            vals = [v.strip() for v in st.group(2).split(",")]
            try:
                size = float(vals[3])
            except (IndexError, ValueError):
                size = None
            cur["_stats"].append({"name": st.group(1), "size": size, "kind": st.group(3)})
    for sc in scans:
        stats = sc.pop("_stats")
        kinds = [c["kind"] for c in stats]
        sc["columns"] = len(kinds)
        sc["column_stats"] = stats
        # A native table with no statistics yet (just created or loaded, ANALYZE not run or
        # failed) is planned as one row with UNKNOWN columns, whatever it holds. Treat that
        # as no row estimate so a cost rule fails closed instead of pricing a full scan at ~0.
        sc["no_stats"] = (
            sc["node"].endswith("OlapScanNode")
            and bool(kinds)
            and all(k == "UNKNOWN" for k in kinds)
            and (sc["rows"] or 0) <= 1
        )
    return {"scans": scans, "sinks": sinks}


_FIXED = {
    "tinyint": 1,
    "boolean": 1,
    "smallint": 2,
    "int": 4,
    "integer": 4,
    "bigint": 8,
    "largeint": 16,
    "float": 4,
    "double": 8,
    "date": 4,
    "datetime": 8,
    "time": 8,
}
_VARIABLE = ("char", "varchar", "string", "varbinary", "binary", "json", "array", "map", "struct", "bitmap", "hll")
_OFFSET = 4  # bytes per row per variable-length column (measured: BytesRead counts a uint32 offset)


def _type_width(typ: str) -> float | None:
    """Bytes per value of a declared column type: exact for fixed-width types, the declared
    length plus the offset for CHAR(n) and VARCHAR(n); None when a type has no bound."""
    t = typ.strip().lower()
    base = re.match(r"[a-z_0-9]+", t)
    if not base:
        return None
    b = base.group(0)
    if b in _FIXED:
        return float(_FIXED[b])
    if b.startswith("decimal"):
        m = re.search(r"\(\s*(\d+)", t)
        p = int(m.group(1)) if m else 38
        return 4.0 if p <= 9 else 8.0 if p <= 18 else 16.0 if p <= 38 else 32.0
    if b in ("char", "varchar"):
        m = re.search(r"\(\s*(\d+)\s*\)", t)
        return float(int(m.group(1)) + _OFFSET) if m else None
    return None


def _as_time(v: Any) -> datetime | None:
    if isinstance(v, datetime):
        return v
    try:
        return datetime.strptime(str(v).strip()[:19], "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


def _scan_width(scan: dict, types: dict[str, str], fresh: set[str] | None = None) -> tuple[float | None, str]:
    """Bytes a scan reads per row: each column's width, plus an offset for variable-length
    columns and a null flag per column (measured live: BytesRead counts both). Fixed-width
    columns use their declared size. A string column uses its average length only when its
    statistics are fresh (collected after the table's last load); otherwise, and when its
    statistics are UNKNOWN (the plan then assumes 1 byte), it uses its declared length,
    and fails when it has none."""
    cols = scan.get("column_stats") or []
    if not cols:
        width = max(scan["width"], 1.0)
        return width + max(1, int(width)), "no column statistics: plan width"
    total = 0.0
    for c in cols:
        typ = types.get(c["name"].lower())
        known = c["kind"] != "UNKNOWN" and c["size"] is not None
        base = re.match(r"[a-z_0-9]+", typ or "")
        b = base.group(0) if base else ""
        if typ and (b in _FIXED or b.startswith("decimal")):
            w = max(_type_width(typ) or 0.0, c["size"] if known else 0.0)
        elif typ and b in _VARIABLE:
            if known and c["name"].lower() in (fresh or set()):
                w = c["size"] + _OFFSET
            else:
                # No statistics, or statistics older than the last load (longer strings may
                # have arrived since): the declared length bounds every value.
                w = _type_width(typ)
                if w is None:
                    state = "statistics older than its last load" if known else "no statistics"
                    return None, f"column {c['name']} ({typ}) has {state} and no declared length"
        elif known:
            w = c["size"]
        else:
            return None, f"column {c['name']} has no statistics and no known type"
        total += w + 1  # null flag
    return max(total, max(scan["width"], 1.0)), "columns"


class StarRocksAdapter(Adapter):
    dialect = "starrocks"
    name = "starrocks"
    supports_routing = False

    def __init__(self, conf, connect_fn: Callable[[], Any]):
        self.conf = conf
        self._connect_fn = connect_fn
        self._conns = PerThread()
        self._lock = threading.Lock()
        self.default_catalog = conf.catalog or "default_catalog"
        self.default_db = conf.database

    @classmethod
    def connect(cls, conf) -> StarRocksAdapter:
        try:
            import pymysql  # type: ignore
        except ImportError as e:  # pragma: no cover
            raise AdapterError("install the StarRocks extra: pip install 'stoplog[starrocks]'") from e

        def connect_fn():
            kw: dict = dict(
                host=conf.host,
                port=conf.port,
                user=conf.user,
                password=conf.password or "",
                database=conf.database,
                connect_timeout=conf.connect_timeout,
                autocommit=True,
                charset="utf8mb4",
                program_name="stoplog",
            )
            if conf.ssl_ca:
                kw["ssl"] = {"ca": conf.ssl_ca}
            conn = pymysql.connect(**kw)
            if conf.catalog:
                cur = conn.cursor()
                cur.execute(f"SET CATALOG `{conf.catalog.replace('`', '')}`")
                cur.execute(f"USE `{conf.database.replace('`', '')}`")
                cur.close()
            return conn

        return cls(conf, connect_fn)

    # ------------------------------------------------------------------
    def _conn(self):
        conn = self._conns.get()
        if conn is None or not getattr(conn, "open", True):
            conn = self._connect_fn()
            self._conns.set(conn)
        return conn

    def _run(
        self, sql: str, params: tuple | None = None, *, timeout: float | None = None, max_rows: int | None = None
    ) -> tuple[list[str], list[tuple]]:
        import pymysql  # type: ignore

        conn = self._conn()
        try:
            conn.ping(reconnect=False)
        except Exception:
            self._conns.set(None)
            conn = self._conn()
        cur = conn.cursor()
        try:
            cur.execute("SET query_timeout = %s", (max(1, int(timeout or self.conf.metadata_timeout_seconds)),))
            cur.execute(
                "SET sql_select_limit = %s", (int(max_rows + 1) if max_rows is not None else 9223372036854775807,)
            )
            cur.execute(sql, params) if params else cur.execute(sql)
            cols = [d[0] for d in (cur.description or [])]
            if not cur.description:
                rows: list = []
            elif max_rows is not None:
                rows = list(cur.fetchmany(max_rows + 1))
            else:
                rows = list(cur.fetchall())
            return cols, rows
        except pymysql.err.OperationalError:
            self._conns.set(None)
            raise
        finally:
            try:
                cur.close()
            except Exception:
                self._conns.set(None)

    def _explain(self, sql: str) -> dict:
        _, rows = self._run("EXPLAIN COSTS " + sql)
        return parse_explain_costs("\n".join(str(r[0]) for r in rows))

    def _table_rows(self, sql: str) -> tuple[dict[str, float], dict[str, list[tuple[str, str]]]]:
        """Unfiltered row count of every table the query names, keyed by bare table name
        (EXPLAIN COSTS names a scan's table without its database), and each name's
        (database, table) pairs. Two tables with the same bare name in different databases
        take the larger count. This is the fallback when the scanned tablets cannot be
        counted (see _tablet_rows)."""
        from ..ast_guard import analyze

        out: dict[str, float] = {}
        refs: dict[str, list[tuple[str, str]]] = {}
        for t in analyze(sql, self.dialect).tables:
            if t.is_function or t.is_path:
                continue
            parts = [p for p in (t.catalog, t.db or self.default_db, t.name) if p]
            ref = ".".join("`" + p.replace("`", "``") + "`" for p in parts)
            plan = self._explain(f"SELECT * FROM {ref}")
            rows = [sc["rows"] for sc in plan["scans"] if sc["rows"] is not None]
            if not rows:
                raise ValueError(f"no row estimate for {'.'.join(parts)} (fail-closed)")
            key = t.name.lower()
            out[key] = max(out.get(key, 0.0), max(rows))
            if not t.catalog or t.catalog == "default_catalog":
                refs.setdefault(key, []).append((t.db or self.default_db or "", t.name))
        return out, refs

    def _tablet_rows(self, tables: list[tuple[str, str]], scan: dict) -> tuple[float | None, str]:
        """Rows in exactly the tablets the plan scans, counted live on the backends.

        EXPLAIN lists the surviving tablets (``tabletList``). ``information_schema.be_tablets``
        is read from the backends when queried, and ``NUM_ROW`` counts every row in a
        replica's rowsets, before aggregate or unique keys are merged and before deletes
        are applied: what a scan reads at most. A replica counts only if it has reached its
        partition's visible version (``partitions_meta``); a tablet with no such replica,
        or a list that does not match the plan, gives None, and the caller falls back.
        (``SHOW TABLET`` and ``SHOW PARTITIONS`` are not used: their counts are refreshed
        every ``tablet_stat_update_interval_second``, 300 s by default, so they trail loads.)
        """
        ids = scan.get("tablet_ids")
        ratio = scan.get("tablets")
        if not ids or not tables:
            return None, "no tablet list in the plan"
        if not ratio or ratio[0] != len(ids):
            return None, f"tablet list ({len(ids)}) does not match tabletsRatio {ratio}"
        try:
            visible: dict[int, int] = {}
            for db, name in tables:
                _, prow = self._run(
                    "SELECT PARTITION_ID, VISIBLE_VERSION FROM information_schema.partitions_meta "
                    "WHERE DB_NAME = %s AND TABLE_NAME = %s",
                    (db, name),
                )
                for pid, ver in prow:
                    visible[int(pid)] = max(visible.get(int(pid), 0), int(ver))
            rows_by_tablet: dict[int, float] = {}
            want = sorted(set(ids))
            for i in range(0, len(want), 1000):
                chunk = want[i : i + 1000]
                # Tablet id 0 is never assigned. It keeps the list at two values or more:
                # StarRocks 3.5 answers a one-value filter on TABLET_ID after a 5 s wait.
                _, trows = self._run(
                    "SELECT TABLET_ID, PARTITION_ID, MAX_VERSION, NUM_ROW FROM information_schema.be_tablets "
                    f"WHERE TABLET_ID IN (0, {', '.join(['%s'] * len(chunk))})",
                    tuple(chunk),
                )
                for tid, pid, maxv, n in trows:
                    need = visible.get(int(pid))
                    if need is None or maxv is None or n is None or int(maxv) < need:
                        continue  # not this table's partition, or a replica behind the visible version
                    rows_by_tablet[int(tid)] = max(rows_by_tablet.get(int(tid), 0.0), float(n))
        except Exception as e:
            return None, f"be_tablets: {type(e).__name__}: {str(e)[:120]}"
        missing = [t for t in want if t not in rows_by_tablet]
        if missing:
            return None, f"be_tablets: no up-to-date replica of {len(missing)} of {len(want)} tablets"
        return sum(rows_by_tablet.values()), f"{len(want)} scanned tablets (be_tablets)"

    def _table_info(self, tables: list[tuple[str, str]]) -> tuple[set[str], dict[str, str], set[str]]:
        """The tables' key models (``tables_config``), column types (``DESC``) and the
        columns whose statistics are fresh (see _fresh_columns)."""
        models: set[str] = set()
        types: dict[str, str] = {}
        fresh: set[str] | None = None
        for db, name in tables:
            _, mrows = self._run(
                "SELECT TABLE_MODEL FROM information_schema.tables_config WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
                (db, name),
            )
            models |= {str(r[0]).upper() for r in mrows}
            ref = ".".join("`" + p.replace("`", "``") + "`" for p in (db, name) if p)
            _, crows = self._run(f"DESC {ref}")
            cols = set()
            for r in crows:
                col, typ = str(r[0]).lower(), str(r[1]).lower()
                cols.add(col)
                if col not in types or (_type_width(typ) or 0) > (_type_width(types[col]) or 0):
                    types[col] = typ
            f = self._fresh_columns(db, name, cols)
            fresh = f if fresh is None else fresh & f  # same bare name in two databases: both fresh
        return models, types, fresh or set()

    def _fresh_columns(self, db: str, name: str, columns: set[str]) -> set[str]:
        """Columns whose statistics were collected after the table's last load: a finished
        ANALYZE job (``information_schema.analyze_status``) that started after the newest
        partition version (``partitions_meta.VISIBLE_VERSION_TIME``), strictly later, since
        both are kept to the second. Only those columns' average string lengths are used;
        the rest are sized at their declared length. Anything unreadable counts as stale."""
        try:
            _, prow = self._run(
                "SELECT MAX(VISIBLE_VERSION_TIME) FROM information_schema.partitions_meta "
                "WHERE DB_NAME = %s AND TABLE_NAME = %s",
                (db, name),
            )
            _, jobs = self._run(
                "SELECT Columns, StartTime FROM information_schema.analyze_status WHERE Catalog = 'default_catalog' "
                "AND `Database` = %s AND `Table` = %s AND Status IN ('FINISH', 'SUCCESS')",
                (db, name),
            )
        except Exception:
            return set()
        last = _as_time(prow[0][0]) if prow else None
        if last is None:
            return set()
        fresh: set[str] = set()
        for cols, started in jobs:
            t = _as_time(started)
            if t is None or t <= last:
                continue
            listed = str(cols or "").strip().lower()
            fresh |= columns if listed in ("all", "*") else {c.strip().strip("`") for c in listed.split(",")} & columns
        return fresh

    # ------------------------------------------------------------------
    def preflight(self) -> list[str]:
        warnings: list[str] = []
        try:
            _, who = self._run("SELECT current_user()")
            _, grants = self._run("SHOW GRANTS")
        except Exception as e:
            raise PreflightError(f"could not verify the StarRocks user (fail-closed): {e}") from e
        user = str(who[0][0]) if who else "?"
        if user.strip("'").split("'@")[0] == "root":
            raise PreflightError("refusing to serve as root; create a user with SELECT grants only.")
        if self.conf.allow_write_grants:
            warnings.append("allow_write_grants is on: the user's grants were not checked.")
        else:
            problems, roles = grant_problems([str(g[-1]) for g in grants], SAFE_PRIVILEGES)
            seen: set[str] = set()
            while roles:
                role = roles.pop().strip("'`")
                if role in seen or len(seen) > 50:
                    continue
                seen.add(role)
                if role in ADMIN_ROLES:
                    problems.append(f"role {role}")
                    continue
                try:
                    _, rg = self._run(f"SHOW GRANTS FOR ROLE `{role.replace('`', '')}`")
                except Exception as e:
                    raise PreflightError(f"could not read the grants of role {role} (fail-closed): {e}") from e
                p2, r2 = grant_problems([str(g[-1]) for g in rg], SAFE_PRIVILEGES)
                problems += [f"{p} (via role {role})" for p in p2]
                roles += r2
            if problems:
                raise PreflightError(
                    f"user {user} has write or admin privileges (set allow_write_grants: true only if intended): "
                    + "; ".join(problems[:10])
                )
        if not self.conf.read_only:
            warnings.append("read_only is off: queries are run without checking the plan's sinks.")
        warnings.append(
            "StarRocks has no read-only session: Stoplog refuses any plan that writes, and the public role's grants are not visible to this user."
        )
        return warnings

    # ------------------------------------------------------------------
    def estimate(self, sql: str) -> CostEstimate:
        try:
            plan = self._explain(sql)
        except Exception as e:
            return CostEstimate.failed("starrocks.explain_costs", f"{type(e).__name__}: {str(e)[:300]}")
        try:
            table_rows, table_refs = self._table_rows(sql) if plan["scans"] else ({}, {})
        except Exception as e:
            return CostEstimate.failed(
                "starrocks.explain_costs", f"could not size the scanned tables: {type(e).__name__}: {str(e)[:300]}"
            )
        total = 0
        scans = []
        for s in plan["scans"]:
            if s["rows"] is None or s["width"] is None:
                return CostEstimate.failed(
                    "starrocks.explain_costs",
                    f"scan {s['node']} on {s['table']} has no row or width estimate (fail-closed)",
                )
            if s["no_stats"]:
                return CostEstimate.failed(
                    "starrocks.explain_costs",
                    f"scan {s['node']} on {s['table']} has no statistics yet, so StarRocks plans it as one row "
                    f"whatever it holds (fail-closed); run ANALYZE TABLE {s['table']}",
                )
            name = (s["table"] or "").split(".")[-1].strip("`").lower()
            full = table_rows.get(name)
            olap = s["node"].endswith("OlapScanNode")
            if full is None and olap:
                return CostEstimate.failed(
                    "starrocks.explain_costs",
                    f"scan {s['node']} on {s['table']} is not a table the query names (fail-closed)",
                )
            tables = table_refs.get(name, [])
            models: set[str] = set()
            types: dict[str, str] = {}
            fresh: set[str] = set()
            if olap or any(c["kind"] == "UNKNOWN" for c in s["column_stats"]):
                try:
                    models, types, fresh = self._table_info(tables)
                except Exception as e:
                    return CostEstimate.failed(
                        "starrocks.explain_costs",
                        f"could not read the model or columns of {s['table']} (fail-closed): {type(e).__name__}: {str(e)[:200]}",
                    )
            bound = "table"
            pruned: float | None = full
            if olap:
                counted, how = self._tablet_rows(tables, s)
                if counted is not None:
                    pruned, bound = counted, how
                elif not models or models - {"DUP_KEYS", "PRIMARY_KEYS"}:
                    # Aggregate and unique keys merge rows at read time: the scan reads every
                    # loaded version until compaction (measured: up to 4x the rows the plan counts),
                    # and nothing but the tablet counts bounds that.
                    return CostEstimate.failed(
                        "starrocks.explain_costs",
                        f"scan {s['node']} on {s['table']} ({', '.join(sorted(models)) or 'unknown key model'}) reads "
                        f"unmerged rows that only live tablet counts bound, and those are unavailable: {how} (fail-closed)",
                    )
                else:
                    bound = f"table ({how})"
            rows = max(s["rows"], pruned or 0.0)
            width, why = _scan_width(s, types, fresh)
            if width is None:
                return CostEstimate.failed(
                    "starrocks.explain_costs", f"scan {s['node']} on {s['table']}: {why} (fail-closed)"
                )
            b = math.ceil(rows * width * 1.01)  # + page and header bytes (measured: +0.01%)
            total += b
            scans.append({**s, "table_rows": full, "rows_bound": bound, "width_bound": width, "bytes": b})
        writes = [k for k in plan["sinks"] if k != "RESULT SINK"]
        return CostEstimate(
            bytes=total,
            usd=bytes_to_usd(total, self.conf.usd_per_tib),
            accuracy="heuristic",
            source="starrocks.explain_costs",
            statement_type="INSERT" if writes else "SELECT",
            details={
                "scans": scans[:50],
                "sinks": plan["sinks"][:10],
                "usd_per_tib": self.conf.usd_per_tib,
                "note": "Rows in the scanned tablets (or the whole table) x (column width + offsets for "
                "variable-length columns + a null flag per column) per scan. StarRocks does not bill per query; "
                "USD is a scan-price proxy.",
            },
        )

    def execute(
        self, sql, *, timeout_seconds, max_rows, warehouse=None, tags=None, max_bytes_billed=None
    ) -> QueryResult:
        if warehouse:
            raise AdapterError("StarRocks adapter cannot route to another warehouse")
        if self.conf.read_only:
            try:
                plan = self._explain(sql)
            except Exception as e:
                raise AdapterError(f"StarRocks could not plan the query (fail-closed): {str(e)[:300]}") from e
            sinks = plan["sinks"]
            if not sinks or any(k != "RESULT SINK" for k in sinks):
                raise AdapterError(
                    f"read-only: StarRocks plans this with {', '.join(sinks) or 'no result sink'}, not only a RESULT SINK; refused"
                )
        try:
            cols, rows = self._run(sql, timeout=timeout_seconds, max_rows=max_rows)
        except Exception as e:
            msg = str(e)[:300]
            if "reached its timeout" in msg or "timeout" in msg.lower() and "query" in msg.lower():
                msg = f"statement timeout after {timeout_seconds}s ({msg})"
            raise AdapterError(f"StarRocks error: {msg}") from e
        return QueryResult(
            columns=cols,
            rows=[[jsonable(v) for v in r] for r in rows[:max_rows]],
            truncated=len(rows) > max_rows,
            warehouse=self.conf.database,
        )

    def list_tables(self) -> list[dict]:
        marks = ", ".join(["%s"] * len(SYSTEM_DATABASES))
        _, rows = self._run(
            "SELECT table_schema, table_name, COALESCE(table_rows, 0) FROM information_schema.tables "
            f"WHERE table_schema NOT IN ({marks}) ORDER BY 1, 2",
            SYSTEM_DATABASES,
        )
        return [{"database": self.default_catalog, "schema": s, "name": t, "rows": int(n or 0)} for s, t, n in rows]

    def describe_table(self, table: str) -> list[dict]:
        parts = [p.strip("`") for p in table.split(".")]
        name = parts[-1]
        schema = parts[-2] if len(parts) >= 2 else self.conf.database
        _, rows = self._run(
            "SELECT column_name, column_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (schema, name),
        )
        return [{"name": c, "type": t} for c, t in rows]

    def close(self) -> None:
        self._conns.close_all()
