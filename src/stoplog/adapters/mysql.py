"""MySQL and MariaDB adapter (PyMySQL). The flavor is read from ``VERSION()``.

- Pre-flight estimate (owner decision 2026-12-15): ``EXPLAIN FORMAT=JSON`` (plans only)
  names the tables a query reads, and each is priced at its full size, ``DATA_LENGTH +
  INDEX_LENGTH`` plus 10% for statistics that trail the table: the most distinct pages
  any plan can touch. Only a ``const`` or ``system`` access (one row by a unique key,
  read once) is priced by its B-tree descent (``innodb_pages``). The optimizer's row
  counts are guesses, not bounds: on a skewed key, a page model built on them was 36x
  low. A range or constant lookup on one index (``WHERE order_date >= '...'``) on a table
  of at least ``lookup_min_bytes`` is measured instead (``range_lookups``): a capped,
  index-only ``COUNT(*)`` over the same index range, checked against the server's own
  description of the range, gives the index entries and pages it holds. No proof, no
  time left or no gain keeps the full size. The tier stays ``heuristic``; neither engine bills per query, so USD is a
  scan-price proxy.
- Read-only at two layers: every query runs in ``START TRANSACTION READ ONLY`` and is
  rolled back afterwards.
- Run-time backstops: ``max_execution_time`` (MySQL, milliseconds, SELECT only) or
  ``max_statement_time`` (MariaDB, seconds), set on the session before each query.
- Parser agreement: the session pins ``sql_mode`` without ``ANSI_QUOTES`` and
  ``NO_BACKSLASH_ESCAPES``, which is how sqlglot's mysql dialect reads quotes and
  backslashes. The AST guard also blocks ``/*! ... */`` comments (MySQL runs them) and
  ``/*+ ... */`` hints (which can lift the time limit).
- Preflight: refuses users holding anything other than SELECT, SHOW VIEW, SHOW
  DATABASES or USAGE, directly or through granted roles, unless ``allow_write_grants``.
"""

from __future__ import annotations

import json
import math
import re
import threading
from collections.abc import Callable
from typing import Any

from ..cost import CostEstimate, bytes_to_usd
from .base import Adapter, AdapterError, PerThread, PreflightError, QueryResult, jsonable

SAFE_PRIVILEGES = {"SELECT", "SHOW VIEW", "SHOW DATABASES", "USAGE"}
#: Access types that read a whole index or table each time they run.
FULL_ACCESS = {"ALL", "index"}
#: Access types that read at most one row, by a unique key, once per query: the only
#: ones priced below the whole table.
SINGLE_ROW_ACCESS = {"const", "system"}
#: Access types whose index range can be measured when it comes from constants alone.
MEASURED_ACCESS = {"range", "ref"}
#: Comparisons a lookup may repeat; anything else in the query is left out of it.
MAX_LOOKUPS = 4
#: InnoDB recalculates persistent statistics once 10% of a table's rows have changed, so
#: DATA_LENGTH and INDEX_LENGTH can trail the table by about that much.
STALE_STATS_MARGIN = 1.10


def _rows_after(t: dict, prefix: float, flavor: str) -> float:
    """Rows the join has produced after this table access (the next access's runs)."""
    if flavor == "mysql" and t.get("rows_produced_per_join") is not None:
        return max(float(t["rows_produced_per_join"]), 1.0)
    rows = float(t.get("rows") or t.get("rows_examined_per_scan") or 1)
    filtered = float(t.get("filtered") or 100) / 100
    return max(prefix * rows * filtered, 1.0)


def innodb_pages(t: dict, executions: float, meta: tuple[int, int, int], page: int, flavor: str) -> tuple[int, float]:
    """Pages one run of a table access reads, and how many times it runs.

    A full scan reads the whole clustered index (DATA_LENGTH), or for a covering
    secondary-index scan the secondary indexes (INDEX_LENGTH). Any other access descends
    the B-tree, reads its rows' pages, and for a non-covering secondary key descends the
    clustered index once per row. A scan behind a join buffer (hash join) runs once.
    """
    data, index, table_rows = meta
    data_pages = max(1, math.ceil(data / page))
    index_pages = max(1, math.ceil(index / page))
    depth = 1 + max(1, math.ceil(math.log(max(data_pages, 2), 100)))
    access = t.get("access_type")
    covering = bool(t.get("using_index"))
    primary = str(t.get("key") or "").upper() == "PRIMARY"
    if flavor == "mariadb" and t.get("loops") is not None:
        runs = max(float(t["loops"]), 1.0)
    else:
        runs = max(executions, 1.0)
    if t.get("using_join_buffer") or t.get("block-nl-join") or "join_buffer" in str(t.get("join_type", "")).lower():
        runs = 1.0
    if access in FULL_ACCESS:
        if access == "index" and covering and not primary:
            return index_pages + 1, runs
        return data_pages + (index_pages if access == "index" and not primary else 0) + 1, runs
    rows = float(t.get("rows_examined_per_scan") or t.get("rows") or 1)
    avg = data / table_rows if table_rows else 0
    pages = depth + math.ceil(rows * avg / page) + 1
    if not primary and not covering:
        pages += math.ceil(rows) * depth
    return min(pages, data_pages + index_pages + depth * max(1, math.ceil(rows))), runs


#: Declared character bytes a row may hold and still be certain to stay on its B-tree page
#: (InnoDB moves long columns to pages of their own once a row passes about half a page).
MAX_INLINE_ROW_BYTES = 7000


def _quote(ident: str) -> str:
    return "`" + ident.replace("`", "``") + "`"


def constant_conditions(sql: str, columns: set[str], dialect: str = "mysql") -> list[Any]:
    """The query's comparisons (=, <, <=, >, >=, BETWEEN, IN, LIKE) between one of
    `columns` and literals, with table qualifiers removed, wherever they appear. They are
    only candidates for a lookup: whether they describe what the query's own index access
    reads is decided by the server's description of both ranges."""
    import sqlglot
    from sqlglot import exp

    kinds = (exp.EQ, exp.LT, exp.LTE, exp.GT, exp.GTE, exp.Between, exp.In, exp.Like)
    allowed = (exp.Literal, exp.Neg, exp.Cast, exp.DataType, exp.Identifier, exp.Date, exp.Boolean, exp.Paren)
    out: list[Any] = []
    for node in sqlglot.parse_one(sql, read=dialect).find_all(*kinds):
        cols = list(node.find_all(exp.Column))
        if len(cols) != 1 or cols[0].name.lower() not in columns or node.args.get("query"):
            continue
        if any(not isinstance(n, (*kinds, exp.Column, *allowed)) for n in node.walk()):
            continue
        if any(isinstance(n, kinds) and n is not node for n in node.walk()):
            continue
        node = node.copy()
        for c in node.find_all(exp.Column):
            c.set("table", None)
            c.set("db", None)
            c.set("catalog", None)
        # DATE '...' parses as a cast; the server compares the plain string the same way.
        for cast in list(node.find_all(exp.Cast)):
            if isinstance(cast.this, exp.Literal) and cast.this.is_string:
                cast.replace(cast.this)
        if node not in out:
            out.append(node)
    return out


#: Strict, predictable parsing: no ANSI_QUOTES ("..." stays a string) and backslash
#: escapes on, matching sqlglot's mysql dialect.
SQL_MODE = "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"
_UNITS = {"": 1, "K": 1024, "M": 1024**2, "G": 1024**3, "T": 1024**4, "P": 1024**5}


def parse_size(v: Any) -> int:
    """MySQL EXPLAIN sizes: 123, "13K", "1.5G"."""
    if isinstance(v, (int, float)):
        return int(v)
    m = re.fullmatch(r"\s*([0-9.]+)\s*([KMGTP]?)i?B?\s*", str(v))
    if not m:
        raise ValueError(f"unrecognised size {v!r}")
    return int(float(m.group(1)) * _UNITS[m.group(2)])


def _split_privileges(text: str) -> list[str]:
    text = re.sub(r"\([^)]*\)", "", text)  # column lists: SELECT (a, b)
    return [p.strip().upper() for p in text.split(",") if p.strip()]


def grant_problems(lines: list[str], safe: set[str] | None = None) -> tuple[list[str], list[str]]:
    """Return (problems, granted roles) from SHOW GRANTS output (MySQL, MariaDB and
    StarRocks share the format). `safe` is the set of privileges that are not problems."""
    safe = SAFE_PRIVILEGES if safe is None else safe
    problems, roles = [], []
    for line in lines:
        m = re.match(r"\s*GRANT\s+(.*?)\s+ON\s+(.+?)\s+TO\s", line, re.I | re.S)
        if m:
            privs, target = m.group(1), m.group(2)
            if privs.upper().startswith("PROXY"):
                problems.append(f"PROXY on {target}")
                continue
            for p in _split_privileges(privs):
                if p not in safe:
                    problems.append(f"{p} on {target}")
            if re.search(r"WITH\s+GRANT\s+OPTION", line, re.I):
                problems.append(f"GRANT OPTION on {target}")
            continue
        m = re.match(r"\s*GRANT\s+(.+?)\s+TO\s", line, re.I | re.S)
        if m:  # role grant: GRANT `r`@`%` TO `u`@`%`  (MariaDB: GRANT `r` TO `u`@`%`)
            roles += [r.strip() for r in m.group(1).split(",")]
            continue
        problems.append(f"unrecognised grant line: {line[:120]}")
    return problems, roles


class MySQLAdapter(Adapter):
    dialect = "mysql"
    name = "mysql"
    supports_routing = False

    def __init__(self, conf, connect_fn: Callable[[], Any]):
        self.conf = conf
        self._connect_fn = connect_fn
        self._conns = PerThread()
        self._lock = threading.Lock()  # guards shared caches only
        self.flavor = "mysql"
        self.version = ""
        self.default_catalog = ""
        self.default_db = conf.database

    @classmethod
    def connect(cls, conf) -> MySQLAdapter:
        try:
            import pymysql  # type: ignore
        except ImportError as e:  # pragma: no cover
            raise AdapterError("install the MySQL extra: pip install 'stoplog[mysql]'") from e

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
            return pymysql.connect(**kw)

        return cls(conf, connect_fn)

    @property
    def _conn_obj(self) -> Any:
        return self._conns.get()

    @_conn_obj.setter
    def _conn_obj(self, conn: Any) -> None:
        self._conns.set(conn)

    # ------------------------------------------------------------------
    def _conn(self):
        if self._conn_obj is None or not getattr(self._conn_obj, "open", True):
            conn = self._connect_fn()
            cur = conn.cursor()
            cur.execute("SELECT VERSION()")
            self.version = str(cur.fetchone()[0])
            self.flavor = "mariadb" if "mariadb" in self.version.lower() else "mysql"
            cur.execute("SET SESSION sql_mode = %s", (SQL_MODE,))
            if self.flavor == "mysql":
                # information_schema.TABLES sizes are cached for a day by default; read
                # the storage engine's current statistics instead.
                cur.execute("SET SESSION information_schema_stats_expiry = 0")
            if self.conf.read_only:
                cur.execute("SET SESSION TRANSACTION READ ONLY")
            cur.close()
            self._conn_obj = conn
        return self._conn_obj

    def _set_timeout(self, cur, seconds: float) -> None:
        if self.flavor == "mariadb":
            cur.execute("SET SESSION max_statement_time = %s", (float(seconds),))
        else:
            cur.execute("SET SESSION max_execution_time = %s", (int(seconds * 1000),))

    def _run(
        self,
        sql: str,
        params: tuple | None = None,
        *,
        timeout: float = 30,
        max_rows: int | None = None,
        read_only: bool | None = None,
    ) -> tuple[list[str], list[tuple]]:
        import pymysql  # type: ignore

        read_only = self.conf.read_only if read_only is None else read_only
        conn = self._conn()
        try:
            conn.ping(reconnect=False)
        except Exception:
            self._conn_obj = None
            conn = self._conn()
        cur = conn.cursor(pymysql.cursors.SSCursor) if max_rows is not None else conn.cursor()
        try:
            self._set_timeout(cur, timeout)
            cur.execute("START TRANSACTION READ ONLY" if read_only else "START TRANSACTION")
            try:
                cur.execute(sql, params) if params else cur.execute(sql)
                cols = [d[0] for d in (cur.description or [])]
                if not cur.description:
                    rows: list = []
                elif max_rows is not None:
                    rows = list(cur.fetchmany(max_rows + 1))
                else:
                    rows = list(cur.fetchall())
            finally:
                try:
                    cur.close()  # drains an unbuffered result
                except Exception:
                    self._conn_obj = None
                if self._conn_obj is not None:
                    c2 = conn.cursor()
                    c2.execute("ROLLBACK")
                    c2.close()
            return cols, rows
        except Exception:
            try:
                conn.rollback()
            except Exception:
                self._conn_obj = None
            raise

    # ------------------------------------------------------------------
    def preflight(self) -> list[str]:
        warnings: list[str] = []
        try:
            _, who = self._run("SELECT CURRENT_USER()")
            _, grants = self._run("SHOW GRANTS")
        except Exception as e:
            raise PreflightError(f"could not verify the {self.flavor} user (fail-closed): {e}") from e
        user = who[0][0] if who else "?"
        lines = [str(g[0]) for g in grants]
        if self.conf.allow_write_grants:
            warnings.append("allow_write_grants is on: the user's grants were not checked.")
        else:
            problems, roles = grant_problems(lines)
            if roles and self.flavor == "mysql":
                # A user may read its own roles' privileges only through USING.
                try:
                    _, rg = self._run("SHOW GRANTS FOR CURRENT_USER() USING " + ", ".join(roles))
                except Exception as e:
                    raise PreflightError(f"could not read the privileges of roles {roles} (fail-closed): {e}") from e
                p2, _r2 = grant_problems([str(g[0]) for g in rg])
                problems += [f"{p} (via roles)" for p in p2 if p not in problems]
            seen: set[str] = set()
            while roles and self.flavor == "mariadb":
                role = roles.pop()
                if role in seen or len(seen) > 50:
                    continue
                seen.add(role)
                try:
                    _, rg = self._run(f"SHOW GRANTS FOR {role}")
                except Exception as e:
                    raise PreflightError(f"could not read grants of role {role} (fail-closed): {e}") from e
                p2, r2 = grant_problems([str(g[0]) for g in rg])
                problems += [f"{p} (via role {role})" for p in p2]
                roles += r2
            if problems:
                raise PreflightError(
                    f"user {user} has write or admin privileges (set allow_write_grants: true only if intended): "
                    + "; ".join(problems[:10])
                )
        if not self.conf.read_only:
            warnings.append("read_only is off: queries do not run in a read-only transaction.")
        if self.flavor == "mysql":
            warnings.append("max_execution_time applies to SELECT statements only on MySQL.")
        return warnings

    # ------------------------------------------------------------------
    def estimate(self, sql: str) -> CostEstimate:
        try:
            _, rows = self._run("EXPLAIN FORMAT=JSON " + sql)
            plan = json.loads(rows[0][0])
        except Exception as e:
            return CostEstimate.failed(f"{self.flavor}.explain", f"{type(e).__name__}: {str(e)[:300]}")
        accesses: list[tuple[dict, float]] = []

        def walk(node: Any, executions: float = 1.0) -> None:
            if isinstance(node, dict):
                t = node.get("table")
                if isinstance(t, dict) and "table_name" in t:
                    accesses.append((t, executions))
                for k, v in node.items():
                    if k == "nested_loop" and isinstance(v, list):
                        prefix = executions
                        for item in v:
                            walk(item, prefix)
                            t = item.get("table") if isinstance(item, dict) else None
                            if isinstance(t, dict):
                                prefix = _rows_after(t, prefix, self.flavor)
                    else:
                        walk(v, executions)
            elif isinstance(node, list):
                for v in node:
                    walk(v, executions)

        walk(plan)
        scans = []
        total = 0
        ranges: Any = None
        lookups = 0
        try:
            if self.flavor == "mysql":
                cost = float((plan.get("query_block", {}).get("cost_info") or {}).get("query_cost", 0) or 0)
            else:
                cost = float(plan.get("query_block", {}).get("cost") or 0)
            meta, page = self._table_meta(sql, [t for t, _ in accesses])
            # Each table access in the plan: the whole table if it may read more than one
            # row, else its B-tree descent (never more than the whole table). A table the
            # plan reads twice (a self-join, a UNION) is counted twice, like a repeated scan
            # on every other engine; the runs of a nested loop are not multiplied, since
            # they come from row guesses and one access touches at most the whole table.
            for t, _executions in accesses:
                name = str(t.get("table_name"))
                if name.startswith("<") or "materialized" in name:  # derived tables: inner tables are counted
                    continue
                access = t.get("access_type")
                if access is None:
                    if t.get("message"):
                        continue  # e.g. "no matching row", impossible WHERE
                    raise ValueError(f"no access type for {name}")
                if name.lower() not in meta:
                    raise ValueError(f"cannot size table {name} (fail-closed)")
                m = meta[name.lower()]
                if m["stale"]:
                    raise ValueError(m["stale"])
                full = math.ceil(math.ceil((m["data"] + m["index"]) / page) * STALE_STATS_MARGIN) + 1
                if access in SINGLE_ROW_ACCESS:
                    lookup, _ = innodb_pages(t, 1.0, (m["data"], m["index"], m["rows"]), page, self.flavor)
                    pages, priced_as = min(lookup, full), "unique-key lookup"
                else:
                    pages, priced_as = full, "whole table"
                    found = None
                    if (
                        access in MEASURED_ACCESS
                        and self.conf.lookup_timeout_seconds > 0
                        and full * page >= self.conf.lookup_min_bytes
                        and lookups < MAX_LOOKUPS
                        # Not worth measuring when even the planner expects more rows than pages.
                        and float(t.get("rows_examined_per_scan") or t.get("rows") or 0) < full
                    ):
                        try:
                            if ranges is None:
                                ranges = self._index_ranges(sql)
                            lookups += 1
                            found = self.range_lookup(sql, t, m, full, page, ranges, self.conf.lookup_timeout_seconds)
                        except Exception:
                            found = None  # timed out or unclear: the full size stays
                    if found is not None and found["pages"] < full:
                        pages, priced_as = found["pages"], f"measured index range ({found['entries']} entries)"
                b = int(pages * page)
                total += b
                scans.append(
                    {
                        "table": ".".join(m["id"]),
                        "access": access,
                        "key": t.get("key"),
                        "priced_as": priced_as,
                        "pages": pages,
                        "bytes": b,
                    }
                )
        except (TypeError, ValueError, KeyError) as e:
            return CostEstimate.failed(f"{self.flavor}.explain", f"could not read EXPLAIN output: {e}")
        except Exception as e:
            return CostEstimate.failed(
                f"{self.flavor}.explain", f"could not size the scanned tables: {type(e).__name__}: {str(e)[:300]}"
            )
        return CostEstimate(
            bytes=total,
            usd=bytes_to_usd(total, self.conf.usd_per_tib),
            accuracy="heuristic",
            source=f"{self.flavor}.explain",
            details={
                "query_cost": cost,
                "scans": scans[:50],
                "usd_per_tib": self.conf.usd_per_tib,
                "note": f"Each table read, at its full size (+10% for trailing statistics) or its measured index range; one-row unique-key lookups at their B-tree pages. {'MySQL' if self.flavor == 'mysql' else 'MariaDB'} does not bill per query; USD is a scan-price proxy.",
            },
        )

    # ------------------------------------------------------------------ measured ranges
    def _index_ranges(self, sql: str) -> dict[tuple[str, str], set[tuple[str, ...]]]:
        """(table alias, index) -> the constant ranges the server says it will read, one
        tuple per access. MySQL 8.3+ lists them in EXPLAIN's JSON format 2, MariaDB in the
        optimizer trace. An access that is not a plain range is recorded as ()."""
        found: dict[tuple[str, str], set[tuple[str, ...]]] = {}
        conn = self._conn()
        if self.flavor == "mysql":
            cur = conn.cursor()
            try:
                cur.execute("SET SESSION explain_json_format_version = 2")
                try:
                    _, rows = self._run("EXPLAIN FORMAT=JSON " + sql)
                finally:
                    cur.execute("SET SESSION explain_json_format_version = 1")
            finally:
                cur.close()

            def walk(node: Any) -> None:
                if isinstance(node, list):
                    for v in node:
                        walk(v)
                elif isinstance(node, dict):
                    if node.get("access_type") == "index" and node.get("index_name"):
                        kind = node.get("index_access_type")
                        ranges: tuple[str, ...] = ()
                        if kind == "index_range_scan" and isinstance(node.get("ranges"), list):
                            ranges = tuple(str(r) for r in node["ranges"])
                        elif kind == "index_lookup" and node.get("lookup_condition"):
                            ranges = ("lookup: " + str(node["lookup_condition"]),)
                        key = (str(node.get("table_name")).lower(), str(node["index_name"]).lower())
                        found.setdefault(key, set()).add(ranges)
                    for v in node.values():
                        walk(v)

            walk(json.loads(rows[0][0]))
            return found
        cur = conn.cursor()
        try:
            cur.execute("SET SESSION optimizer_trace = 'enabled=on'")
            try:
                cur.execute("EXPLAIN FORMAT=JSON " + sql)
                cur.fetchall()
                cur.execute(
                    "SELECT trace, missing_bytes_beyond_max_mem_size, insufficient_privileges "
                    "FROM information_schema.optimizer_trace"
                )
                trace, missing, denied = cur.fetchone()
            finally:
                cur.execute("SET SESSION optimizer_trace = 'enabled=off'")
        finally:
            cur.close()
        if missing or denied:
            return {}

        def walk_trace(node: Any, table: str = "") -> None:
            if isinstance(node, list):
                for v in node:
                    walk_trace(v, table)
            elif isinstance(node, dict):
                table = str(node["table"]).lower() if isinstance(node.get("table"), str) else table
                if isinstance(node.get("ranges"), list) and node.get("index"):
                    ranges = tuple(str(r) for r in node["ranges"])
                    found.setdefault((table, str(node["index"]).lower()), set()).add(ranges)
                for v in node.values():
                    walk_trace(v, table)

        walk_trace(json.loads(trace))
        return found

    def _index_info(self, schema: str, table: str, key: str) -> dict[str, Any] | None:
        """Columns of an index and how deep the clustered index can be, or None when a
        row may span pages of its own (long columns) or the index covers only a prefix."""
        _, cols = self._run(
            "SELECT LOWER(column_name), LOWER(data_type), COALESCE(character_octet_length, 0) "
            "FROM information_schema.columns WHERE LOWER(table_schema) = %s AND LOWER(table_name) = %s",
            (schema, table),
        )
        _, stats = self._run(
            "SELECT LOWER(index_name), seq_in_index, LOWER(column_name), sub_part, index_type "
            "FROM information_schema.statistics WHERE LOWER(table_schema) = %s AND LOWER(table_name) = %s "
            "ORDER BY 1, 2",
            (schema, table),
        )
        size = {c: int(n) for c, _, n in cols}
        types = {c: str(t) for c, t, _ in cols}
        if any(re.search(r"text|blob|json|geometry|point|polygon|linestring|vector", t) for t in types.values()):
            return None
        if sum(size.values()) > MAX_INLINE_ROW_BYTES:
            return None
        mine = [r for r in stats if r[0] == key]
        if not mine or any(r[3] is not None or r[2] is None or str(r[4]).upper() != "BTREE" for r in mine):
            return None
        primary = [str(r[2]) for r in stats if r[0] == "primary"]
        if not primary:
            return None
        return {"columns": [str(r[2]) for r in mine], "pk_bytes": sum((size.get(c) or 16) + 2 for c in primary)}

    def _count_range(self, table: str, key: str, where: str, seconds: float) -> tuple[int, int]:
        """Index entries and pages an index-only count over the range reads. The entries
        are the engine's own (session handler) count, so a condition the index cannot
        fully apply does not hide any. Pages: MariaDB counts them for the statement; on
        MySQL the server-wide counter is read around it, which can only add other
        sessions' reads."""
        count = f"SELECT COUNT(*) FROM {table} FORCE INDEX ({key}) WHERE {where}"
        if self.flavor == "mariadb":
            _, rows = self._run("ANALYZE FORMAT=JSON " + count, timeout=seconds)
            block = json.loads(rows[0][0])["query_block"]
            t = block["nested_loop"][0]["table"]
            used = str(t.get("key", "")).lower()
            if used != key.strip("`").lower() or not (t.get("using_index") or used == "primary"):
                raise ValueError("the lookup did not use the index alone")
            if t.get("index_condition") or t.get("rowid_filter") or float(t["r_loops"]) != 1:
                raise ValueError("the lookup's entries were not counted before filtering")
            return math.ceil(float(t["r_rows"])), int(t["r_engine_stats"]["pages_accessed"])
        # Not Handler_read_rnd*: those count SHOW STATUS reading its own result.
        handlers = (
            "SHOW SESSION STATUS WHERE Variable_name IN ('Handler_read_first', 'Handler_read_key', "
            "'Handler_read_last', 'Handler_read_next', 'Handler_read_prev')"
        )
        pages = "SHOW GLOBAL STATUS LIKE 'Innodb_buffer_pool_read_requests'"
        h0 = sum(int(v) for _, v in self._run(handlers)[1])
        p0 = int(self._run(pages)[1][0][1])
        self._run(count, timeout=seconds)
        p1 = int(self._run(pages)[1][0][1])
        h1 = sum(int(v) for _, v in self._run(handlers)[1])
        if p1 < p0 or h1 < h0:
            raise ValueError("the server's counters went backwards")
        return h1 - h0, p1 - p0

    def range_lookup(
        self, sql: str, t: dict, m: dict, full: int, page: int, ranges: Any, seconds: float
    ) -> dict | None:
        """The most pages this index access can read, measured, or None when the range
        cannot be shown to be the one the query reads. `ranges` is ``_index_ranges(sql)``."""
        from sqlglot import exp

        alias, key = str(t.get("table_name")).lower(), str(t.get("key") or "").lower()
        mine = ranges.get((alias, key))
        if not mine or len(mine) != 1 or () in mine or any("more" in r for r in next(iter(mine))):
            return None
        if t.get("access_type") == "ref" and (not t.get("ref") or any(r != "const" for r in t["ref"])):
            return None
        schema, table = m["id"]
        info = self._index_info(schema, table, key)
        parts = [str(p).lower() for p in t.get("used_key_parts") or []]
        if info is None or not parts or parts != info["columns"][: len(parts)]:
            return None
        found = constant_conditions(sql, set(parts))
        if not found:
            return None
        where = exp.and_(*found).sql(dialect="mysql")
        name = f"`{schema.replace('`', '``')}`.`{table.replace('`', '``')}`"
        index = f"`{str(t['key']).replace('`', '``')}`"
        probe = f"SELECT COUNT(*) FROM {name} AS {_quote(str(t['table_name']))} FORCE INDEX ({index}) WHERE {where}"
        if self._index_ranges(probe).get((alias, key)) != mine:
            return None
        entries, index_pages = self._count_range(name, index, where, seconds)
        fanout = max(2, page // 2 // (info["pk_bytes"] + 16))
        depth = 1 + max(1, math.ceil(math.log(max(full, 2), fanout)))
        rows_pages = 0 if key == "primary" or t.get("using_index") else entries * depth
        # The optimizer also dives into each candidate index at both ends of each range.
        dives = 2 * depth * len(next(iter(mine))) * max(1, len(t.get("possible_keys") or []))
        return {"entries": entries, "index_pages": index_pages, "pages": index_pages + rows_pages + dives}

    def _table_meta(self, sql: str, accesses: list[dict]) -> tuple[dict[str, dict[str, Any]], int]:
        """Per table name or alias in the plan: the table it is (``id``), DATA_LENGTH,
        INDEX_LENGTH, TABLE_ROWS, and ``stale``, a reason its sizes cannot be trusted (or
        empty). Also the InnoDB page size."""
        import sqlglot
        from sqlglot import exp

        aliases: dict[str, set[tuple[str, str]]] = {}
        for tbl in sqlglot.parse_one(sql, read="mysql").find_all(exp.Table):
            if tbl.name:
                aliases.setdefault(tbl.alias_or_name.lower(), set()).add((tbl.db.lower(), tbl.name.lower()))
        names = {str(t.get("table_name")).lower() for t in accesses}
        wanted = {n for a in names for _, n in aliases.get(a, {("", a)})}
        _, prow = self._run("SELECT @@innodb_page_size, DATABASE(), @@innodb_stats_auto_recalc")
        page, current = int(prow[0][0] or 16384), str(prow[0][1] or "").lower()
        auto_recalc = str(prow[0][2]).upper() in ("1", "ON")
        if not wanted:
            return {}, page
        marks = ", ".join(["%s"] * len(wanted))
        _, rows = self._run(
            "SELECT LOWER(table_schema), LOWER(table_name), COALESCE(data_length, 0), COALESCE(index_length, 0), "
            "COALESCE(table_rows, 0), COALESCE(engine, ''), COALESCE(create_options, '') "
            f"FROM information_schema.tables WHERE LOWER(table_name) IN ({marks})",
            tuple(sorted(wanted)),
        )
        sizes: dict[tuple[str, str], dict[str, Any]] = {}
        for d, n, data, index, nrows, engine, options in rows:
            opts = str(options).lower().replace(" ", "")
            stale = ""
            if str(engine).lower() == "innodb" and (
                "stats_auto_recalc=0" in opts or (not auto_recalc and "stats_auto_recalc=1" not in opts)
            ):
                stale = (
                    f"statistics of {d}.{n} are not recalculated automatically (STATS_AUTO_RECALC off), so its "
                    "size can trail the table without limit; turn auto-recalculation on (fail-closed)"
                )
            sizes[(d, n)] = {
                "id": (d, n),
                "data": int(data),
                "index": int(index),
                "rows": int(nrows),
                "stale": stale,
            }
        meta: dict[str, dict[str, Any]] = {}
        for a in names:
            cands = []
            for db, n in aliases.get(a, {("", a)}):
                hits = [v for (d, nn), v in sizes.items() if nn == n and d == (db or current)]
                if not hits and not db:  # a table inside a view: any schema, the largest
                    hits = [v for (d, nn), v in sizes.items() if nn == n]
                cands += hits
            if cands:
                meta[a] = max(cands, key=lambda v: v["data"] + v["index"])
        return meta, page

    def execute(
        self, sql, *, timeout_seconds, max_rows, warehouse=None, tags=None, max_bytes_billed=None
    ) -> QueryResult:
        if warehouse:
            raise AdapterError(f"{self.flavor} adapter cannot route to another warehouse")
        try:
            cols, rows = self._run(sql, timeout=timeout_seconds, max_rows=max_rows)
        except Exception as e:
            msg = str(e)[:300]
            if any(
                s in msg
                for s in (
                    "3024",
                    "maximum statement execution time exceeded",
                    "1969",
                    "Query execution was interrupted",
                )
            ):
                msg = f"statement timeout after {timeout_seconds}s ({msg})"
            raise AdapterError(f"{self.flavor} error: {msg}") from e
        return QueryResult(
            columns=cols,
            rows=[[jsonable(v) for v in r] for r in rows[:max_rows]],
            truncated=len(rows) > max_rows,
            warehouse=self.conf.database,
        )

    def list_tables(self) -> list[dict]:
        _, rows = self._run(
            "SELECT table_schema, table_name, COALESCE(table_rows, 0) FROM information_schema.tables "
            "WHERE table_schema NOT IN ('mysql', 'sys', 'performance_schema', 'information_schema') ORDER BY 1, 2"
        )
        return [{"database": "", "schema": s, "name": t, "rows": int(n)} for s, t, n in rows]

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
