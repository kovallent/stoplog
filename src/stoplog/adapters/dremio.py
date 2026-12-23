"""Dremio adapter (REST API v3, standard library only). Tested against Dremio OSS 26 in
Docker; Dremio Enterprise and Dremio Cloud are untested.

- Pre-flight estimate: ``EXPLAIN PLAN FOR`` (plans only). Each scan reports its row
  estimate and the columns it reads; Stoplog multiplies rows by a width per column type.
  Dremio reports a scan's rows after pushed-down filters, which would under-count what
  the scan reads, so a filtered scan is planned again without its filter (``SELECT
  <the same columns> FROM <table>``) and counted at full size. When the filter prunes
  identity partitions of an Iceberg table, the scan is counted at the rows of the
  partitions it leaves (``pruned_partition_rows``), read from the table's metadata
  (``table_files``), which touches no data file. Dremio's ``io`` cost is 0
  for Iceberg tables, so it is not used. The tier is ``heuristic``; Dremio does not
  bill per query, so USD is a scan-price proxy.
- Read-only. Dremio has no read-only session, and Dremio OSS has no access control at
  all (``GRANT`` fails: every user can create views and write tables where a source
  allows it). So before anything runs, the server must be able to ``EXPLAIN`` the
  statement (DDL such as ``CREATE TABLE`` / ``CREATE VIEW`` cannot be explained) and the
  plan must not write to a table (``iceberg_operation``, ``TableModify`` or
  ``IcebergManifestWriter``). Every Dremio plan has a ``Writer`` for the job's own
  result store, which is not a table write.
- Run-time backstop: the job is cancelled on the server (``POST /job/{id}/cancel``) once
  the statement timeout passes. Dremio OSS has no server-side per-query time limit.
- Parser agreement: Dremio does not nest block comments, while sqlglot's dremio
  dialect does, so ``/* /* */ ...`` hid SQL from the guard that Dremio ran. The guard
  now blocks nested comments in every dialect.
- Preflight: refuses administrators unless ``allow_admin: true``. Dremio OSS makes
  every user an administrator (any user can create users and sources and run ``ALTER
  SYSTEM``), so on OSS the flag is required and the AST guard and plan check are the
  only defences. On editions with access control, Stoplog cannot read the user's
  privileges yet, so a non-admin user needs ``allow_write_grants: true``.
"""

from __future__ import annotations

import json
import math
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from typing import Any

from ..cost import CostEstimate, bytes_to_usd
from .base import Adapter, AdapterError, PreflightError, QueryResult, jsonable

_NODE = re.compile(r"^(\d\d-\d\d)(\s+)(\w+)(\(.*?)?\s*:\s*rowType = RecordType\((.*)\): rowcount = ([0-9.Ee+-]+)")
_WRITE_MARKERS = re.compile(
    r"iceberg_operation=|\bTableModify\b|\bIcebergManifestWriter\b|\bDeltaLakeWriter\b|\bCopyInto\w*\b"
)
_TYPE_WIDTH = [
    (re.compile(r"^(TINYINT|BOOLEAN)"), 1),
    (re.compile(r"^SMALLINT"), 2),
    (re.compile(r"^(INTEGER|INT|FLOAT|REAL|TIME\b)"), 4),
    # Dremio holds DATE as Arrow DateMilli (8 bytes); measured live against sys.jobs_recent.
    (re.compile(r"^(BIGINT|DOUBLE|TIMESTAMP|DATE)"), 8),
    (re.compile(r"^DECIMAL"), 16),
    (re.compile(r"^(VARCHAR|CHAR|VARBINARY|BINARY)"), 32),
]
#: Leaves that read no table data.
_NON_DATA_LEAVES = {"Values", "Empty", "IcebergManifestList", "IcebergManifestScan"}


#: Column types whose stored width Stoplog can only guess (32 bytes for strings).
_VARIABLE_WIDTH = re.compile(r"\b(VARCHAR|CHAR|VARBINARY|BINARY|ARRAY|MAP|RecordType|ROW|ANY)\b", re.I)
#: On every scan: validity bitmaps are rounded up per column and batch, which a table of a
#: few rows shows (3 rows read 100 bytes against 99 estimated).
SCAN_MARGIN = 1.01
SCAN_SLACK_BYTES = 4096
#: Partitions read from a table's metadata per estimate; a table with more keeps its full size.
MAX_PARTITIONS = 10_000


def _row_width(row_type: str) -> int:
    width = 0
    depth = 0
    field = ""
    fields = []
    for ch in row_type:  # split on top-level commas only (types contain "(10, 2)")
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            fields.append(field.strip())
            field = ""
        else:
            field += ch
    if field.strip():
        fields.append(field.strip())
    for f in fields:
        t = f.upper()
        for pat, w in _TYPE_WIDTH:
            if pat.match(t):
                width += w
                break
        else:
            width += 16
    # Plus Arrow's validity bitmap: one bit per column per row.
    return max(width + math.ceil(len(fields) / 8), 1)


def parse_plan(text: str) -> list[dict]:
    """Nodes of a Dremio EXPLAIN PLAN text: id, op, args, rows, width and depth (the
    indentation, which nests children under their parent)."""
    nodes = []
    for line in text.splitlines():
        m = _NODE.match(line)
        if m:
            nodes.append(
                {
                    "id": m.group(1),
                    "op": m.group(3),
                    "args": m.group(4) or "",
                    "rows": float(m.group(6)),
                    "width": _row_width(m.group(5)),
                    "variable": bool(_VARIABLE_WIDTH.search(m.group(5))),
                    "depth": len(m.group(2)),
                }
            )
    return nodes


def scans_of(nodes: list[dict]) -> list[dict]:
    """Nodes that read table data. Raises ValueError on a leaf it does not understand."""
    out = []
    for i, n in enumerate(nodes):
        is_leaf = i + 1 >= len(nodes) or nodes[i + 1]["depth"] <= n["depth"]
        if n["op"] == "TableFunction":
            if (
                "Table Function Type=[DATA_FILE_SCAN]" in n["args"]
                or "Table Function Type=[EASY_DATA_FILE_SCAN]" in n["args"]
            ):
                out.append(n)
            continue
        if n["op"].endswith("Scan") or n["op"].endswith("ScanPrel") or n["op"] in ("JdbcPrel",):
            if n["op"] not in _NON_DATA_LEAVES:
                out.append(n)
            continue
        if is_leaf and n["op"] not in _NON_DATA_LEAVES:
            raise ValueError(f"unrecognised plan leaf {n['op']} (fail-closed)")
    return out


_COMPARE = {
    "==": lambda a, b: a == b,
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
}
_REF = r'ref\(name="([^"\\]+)"\)'
_FILTER_TOKEN = re.compile(
    rf"\s*(?:(?P<open>\()|(?P<close>\))|(?P<bool>and|or)\b|not_null\({_REF}\)|{_REF}\s*(?P<op>==|<=|>=|<|>)\s*(?P<num>-?\d+)(?![\w.\"]))"
)
_PARTITION_VALUE = re.compile(r"(\w+)=([^,={}]*)")


def compile_partition_filter(text: str) -> tuple[Callable[[dict[str, int]], bool], set[str]]:
    """Dremio's ``ManifestList Filter Expression`` (Iceberg's own notation, over
    partition columns) as a test on a partition's integer values (Iceberg keeps dates and
    timestamps as integers), and the columns it names. A partition the test rejects
    cannot match. The grammar has no negation, so a comparison on a column with no
    integer value counts as true: it can only keep a partition. Raises ValueError on
    anything outside the grammar."""
    tokens = []
    pos = 0
    text = text.strip()
    while pos < len(text):
        m = _FILTER_TOKEN.match(text, pos)
        if not m:
            raise ValueError("unrecognised partition filter")
        tokens.append(m)
        pos = m.end()
    names: set[str] = set()
    i = 0

    def term():
        nonlocal i
        if i >= len(tokens):
            raise ValueError("truncated partition filter")
        t = tokens[i]
        i += 1
        if t["open"]:
            inner = expr()
            if i >= len(tokens) or not tokens[i]["close"]:
                raise ValueError("unbalanced partition filter")
            i += 1
            return inner
        if t["close"] or t["bool"]:
            raise ValueError("unrecognised partition filter")
        if t["op"]:
            name, compare, bound = t.group(5), _COMPARE[t["op"]], int(t["num"])
            names.add(name)
            return lambda row: name not in row or compare(row[name], bound)
        names.add(t.group(4))
        return lambda row: True

    def expr():
        nonlocal i
        left = term()
        kinds = set()
        while i < len(tokens) and tokens[i]["bool"]:
            kind = tokens[i]["bool"]
            kinds.add(kind)
            if len(kinds) > 1:  # Dremio parenthesises mixed operators
                raise ValueError("ambiguous partition filter")
            i += 1
            right = term()
            if kind == "and":
                left = lambda row, a=left, b=right: a(row) and b(row)  # noqa: E731
            else:
                left = lambda row, a=left, b=right: a(row) or b(row)  # noqa: E731
        return left

    test = expr()
    if i != len(tokens):
        raise ValueError("unrecognised partition filter")
    return test, names


def partition_values(text: str) -> dict[str, str]:
    """``{order_date=20456, region=eu}`` as a dict. Raises ValueError unless it reads one way."""
    body = text.strip()
    if not (body.startswith("{") and body.endswith("}")):
        raise ValueError("unrecognised partition")
    out: dict[str, str] = {}
    for part in body[1:-1].split(", "):
        m = _PARTITION_VALUE.fullmatch(part)
        if not m or m.group(1) in out:
            raise ValueError("unrecognised partition")
        out[m.group(1)] = m.group(2)
    return out


def _args_field(args: str, start: str, end: str) -> str | None:
    """The text between `start` and `end`, if each appears exactly once after it."""
    if args.count(start) != 1:
        return None
    rest = args.split(start, 1)[1]
    return rest.split(end, 1)[0] if end in rest else None


class DremioAdapter(Adapter):
    dialect = "dremio"
    name = "dremio"
    supports_routing = False

    def __init__(self, conf, transport: Callable[..., Any] | None = None):
        self.conf = conf
        self._transport = transport or self._http
        self._lock = threading.Lock()
        self._token: str | None = None
        self._is_admin: bool | None = None
        self._full_scan_cache: dict[str, tuple[float, int]] = {}
        self.default_catalog = ""
        self.default_db = ".".join(conf.context or [])

    @classmethod
    def connect(cls, conf) -> DremioAdapter:
        return cls(conf)

    # ------------------------------------------------------------------ HTTP
    def _http(self, method: str, path: str, body: Any = None, *, auth: str | None = None, timeout: float = 30) -> Any:
        url = f"{self.conf.scheme}://{self.conf.host}:{self.conf.port}{path}"
        headers = {"Content-Type": "application/json", "User-Agent": "stoplog"}
        if auth:
            headers["Authorization"] = auth
        req = urllib.request.Request(
            url, data=json.dumps(body).encode() if body is not None else None, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")[:300]
            try:
                detail = json.loads(detail).get("errorMessage", detail)
            except Exception:
                pass
            raise AdapterError(f"Dremio HTTP {e.code}: {detail}") from e

    def _login(self) -> str:
        with self._lock:
            if self._token is None:
                r = self._transport(
                    "POST",
                    "/apiv2/login",
                    {"userName": self.conf.user, "password": self.conf.password or ""},
                    timeout=self.conf.connect_timeout,
                )
                self._token = "_dremio" + str(r["token"])
                self._is_admin = bool(r.get("admin"))
            return self._token

    def _call(self, method: str, path: str, body: Any = None, timeout: float = 30) -> Any:
        token = self._login()
        try:
            return self._transport(method, path, body, auth=token, timeout=timeout)
        except AdapterError as e:
            if "HTTP 401" not in str(e):
                raise
            with self._lock:  # session expired: log in again once
                self._token = None
            return self._transport(method, path, body, auth=self._login(), timeout=timeout)

    def _job(self, sql: str, timeout: float) -> str:
        body: dict = {"sql": sql}
        if self.conf.context:
            body["context"] = list(self.conf.context)
        job_id = str(self._call("POST", "/api/v3/sql", body)["id"])
        deadline = time.monotonic() + timeout
        delay = 0.05
        while True:
            st = self._call("GET", f"/api/v3/job/{job_id}")
            state = st.get("jobState")
            if state == "COMPLETED":
                return job_id
            if state in ("FAILED", "CANCELED", "CANCELLED"):
                raise AdapterError(
                    f"Dremio job {state.lower()}: {str(st.get('errorMessage') or st.get('cancellationReason') or '')[:300]}"
                )
            if time.monotonic() >= deadline:
                try:
                    self._call("POST", f"/api/v3/job/{job_id}/cancel")
                except Exception:
                    pass
                raise AdapterError(f"statement timeout after {timeout:g}s: Dremio job {job_id} cancelled on the server")
            time.sleep(delay)
            delay = min(delay * 1.5, 0.5)

    def _results(self, job_id: str, limit: int) -> tuple[list[str], list[list]]:
        cols: list[str] = []
        rows: list[list] = []
        offset = 0
        while len(rows) < limit:
            page = self._call(
                "GET", f"/api/v3/job/{job_id}/results?offset={offset}&limit={min(500, limit - len(rows))}"
            )
            if not cols:
                cols = [c["name"] for c in page.get("schema", [])]
            batch = page.get("rows", [])
            rows += [[r.get(c) for c in cols] for r in batch]
            offset += len(batch)
            if not batch or offset >= int(page.get("rowCount", 0)):
                break
        return cols, rows

    def _query(self, sql: str, limit: int = 10_000) -> tuple[list[str], list[list]]:
        return self._results(self._job(sql, self.conf.metadata_timeout_seconds), limit)

    def _explain(self, sql: str) -> str:
        _, rows = self._query("EXPLAIN PLAN FOR " + sql, limit=10)
        if not rows or not rows[0] or not isinstance(rows[0][0], str):
            raise AdapterError("EXPLAIN PLAN returned no plan (fail-closed)")
        return str(rows[0][0])

    # ------------------------------------------------------------------
    def preflight(self) -> list[str]:
        try:
            self._login()
        except Exception as e:
            raise PreflightError(f"could not log in to Dremio (fail-closed): {e}") from e
        warnings: list[str] = []
        if self._is_admin:
            if not self.conf.allow_admin:
                raise PreflightError(
                    f"refusing to serve as {self.conf.user}: a Dremio administrator. Dremio OSS makes every user an "
                    "administrator (no access control); set allow_admin: true only if intended. Stoplog then relies on the "
                    "AST guard and its plan check, which refuses any query Dremio cannot EXPLAIN or whose plan writes."
                )
            warnings.append(
                f"allow_admin is on: {self.conf.user} is a Dremio administrator (as every Dremio OSS user is); "
                "only the AST guard and the plan check stand between the agent and writes."
            )
        elif not self.conf.allow_write_grants:
            raise PreflightError(
                f"Stoplog cannot read what Dremio user {self.conf.user} may write. Set allow_write_grants: true only if "
                "intended; Stoplog then refuses any query whose plan writes."
            )
        else:
            warnings.append("allow_write_grants is on: the user's Dremio privileges were not checked.")
        if not self.conf.read_only:
            warnings.append("read_only is off: queries are run without the plan check.")
        return warnings

    # ------------------------------------------------------------------
    def _full_scan_bytes(self, node: dict) -> int:
        table = re.search(r"table=\[(.+?)\](?:,|\))", node["args"])
        cols = re.search(r"columns=\[(.*?)\]", node["args"])
        if not table or not cols:
            raise ValueError(f"cannot size filtered scan {node['id']} (fail-closed)")
        col_list = ", ".join(
            '"' + c.strip().strip("`").replace('"', '""') + '"' for c in cols.group(1).split(",") if c.strip()
        )
        sql = f"SELECT {col_list or '1'} FROM {table.group(1)}"
        now = time.monotonic()
        hit = self._full_scan_cache.get(sql)
        if hit and now - hit[0] < 60:
            return hit[1]
        nodes = parse_plan(self._explain(sql))
        scans = [n for n in scans_of(nodes) if "filters=" not in n["args"]]
        if not scans:
            raise ValueError(f"no unfiltered scan when re-planning {table.group(1)} (fail-closed)")
        b = int(sum(n["rows"] * n["width"] for n in scans))
        self._full_scan_cache[sql] = (now, b)
        if len(self._full_scan_cache) > 256:
            self._full_scan_cache.pop(next(iter(self._full_scan_cache)))
        return b

    def pruned_partition_rows(self, nodes: list[dict], scan: dict) -> tuple[int, int] | None:
        """The rows in the data files `scan` can read, and how many files, once Dremio has pruned an Iceberg
        table's identity partitions, or None when that cannot be shown.

        Dremio drops a partition predicate from the scan's own filters only when it prunes
        partitions by it exactly, and prints it on the table's ``IcebergManifestList``
        node. The table's metadata lists every file's partition and row count (before
        deletes). Files of delete rows count too."""
        i = nodes.index(scan)
        lists = []
        for n in nodes[i + 1 :]:
            if n["depth"] <= scan["depth"]:
                break
            if n["op"] == "IcebergManifestList":
                lists.append(n)
        table = _args_field(scan["args"], "table=[", "]")
        if not table or not lists:
            return None
        texts, snapshots = set(), set()
        for n in lists:
            if _args_field(n["args"], "table=[", "]") != table:
                return None
            snapshots.add(_args_field(n["args"], "snapshot=[", "]"))
            texts.add(_args_field(n["args"], "ManifestList Filter Expression =[", "], manifestContent="))
        if len(texts) != 1 or len(snapshots) != 1 or None in texts | snapshots:
            return None
        text = str(texts.pop())
        # A literal could imitate the plan's punctuation; only integers are read anyway.
        if not text or "'" in table:
            return None
        test, names = compile_partition_filter(text)
        if any(f"`{n}`" in (_args_field(scan["args"], "filters=[", "], columns=") or "") for n in names):
            return None  # Dremio still filters rows on it: pruning alone is not exact
        # Only the current snapshot's files are listed.
        now = parse_plan(self._explain(f"SELECT 1 FROM {table}"))
        current = {_args_field(n["args"], "snapshot=[", "]") for n in now if n["op"] == "IcebergManifestList"}
        if current != snapshots:
            return None
        _, rows = self._query(
            'SELECT "partition", spec_id, SUM(record_count) AS n, COUNT(*) AS nfiles FROM '
            f"TABLE(table_files('{table}')) GROUP BY \"partition\", spec_id",
            limit=MAX_PARTITIONS + 1,
        )
        if not rows or len(rows) > MAX_PARTITIONS or len({str(r[1]) for r in rows}) != 1:
            return None  # too many to list, or files written under different partition specs
        fields: set[tuple[str, ...]] = set()
        total = files = 0
        for part, _spec, n, k in rows:
            values = partition_values(str(part))
            fields.add(tuple(values))
            ints = {k: int(v) for k, v in values.items() if re.fullmatch(r"-?\d+", v)}
            if test(ints):
                total += int(n)
                files += int(k)
        if len(fields) != 1 or not names & set(fields.pop()):
            return None
        return total, files

    def estimate(self, sql: str) -> CostEstimate:
        try:
            text = self._explain(sql)
        except Exception as e:
            return CostEstimate.failed("dremio.explain", f"{type(e).__name__}: {str(e)[:300]}")
        try:
            nodes = parse_plan(text)
            if not nodes:
                raise ValueError("could not read the plan (fail-closed)")
            total = 0
            scans = []
            for n in scans_of(nodes):
                if "filters=" in n["args"]:
                    b = self._full_scan_bytes(n)
                else:
                    b = int(n["rows"] * n["width"])
                kept = None
                if not n["variable"]:  # a string's real width is unknown: keep the full size
                    try:
                        kept = self.pruned_partition_rows(nodes, n)
                    except Exception:
                        pass  # no provable bound: the full size stays
                if kept is not None:
                    # One more row per file: each batch rounds its validity bitmaps up.
                    b = min(b, sum(kept) * n["width"])
                b = math.ceil(b * SCAN_MARGIN) + SCAN_SLACK_BYTES
                total += b
                t = re.search(r"table=\[(.+?)\]", n["args"])
                scans.append(
                    {"node": n["id"], "op": n["op"], "table": t.group(1) if t else None, "rows": n["rows"], "bytes": b}
                    | ({"partition_rows": kept[0]} if kept is not None else {})
                )
        except Exception as e:
            return CostEstimate.failed("dremio.explain", f"{type(e).__name__}: {str(e)[:300]}")
        writes = bool(_WRITE_MARKERS.search(text))
        return CostEstimate(
            bytes=total,
            usd=bytes_to_usd(total, self.conf.usd_per_tib),
            accuracy="heuristic",
            source="dremio.explain",
            statement_type="WRITE" if writes else "SELECT",
            details={
                "scans": scans[:50],
                "usd_per_tib": self.conf.usd_per_tib,
                "note": "Planner rows x column widths per scan, filtered scans at full size, or at the rows of the Iceberg partitions left after pruning. Dremio does not bill per query; USD is a scan-price proxy.",
            },
        )

    def execute(
        self, sql, *, timeout_seconds, max_rows, warehouse=None, tags=None, max_bytes_billed=None
    ) -> QueryResult:
        if warehouse:
            raise AdapterError("Dremio adapter cannot route to another warehouse")
        if self.conf.read_only:
            try:
                text = self._explain(sql)
            except Exception as e:
                raise AdapterError(f"Dremio could not plan the query (fail-closed): {str(e)[:300]}") from e
            m = _WRITE_MARKERS.search(text)
            if m:
                raise AdapterError(f"read-only: Dremio plans a table write ({m.group(0).rstrip('=')}); refused")
        try:
            job_id = self._job(sql, max(1, int(timeout_seconds)))
            cols, rows = self._results(job_id, max_rows + 1)
        except AdapterError as e:
            raise AdapterError(f"Dremio error: {e}") from e
        return QueryResult(
            columns=cols,
            rows=[[jsonable(v) for v in r] for r in rows[:max_rows]],
            truncated=len(rows) > max_rows,
            query_id=job_id,
            warehouse=".".join(self.conf.context or []) or None,
        )

    def list_tables(self) -> list[dict]:
        _, rows = self._query(
            'SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA."TABLES" '
            "WHERE TABLE_TYPE <> 'SYSTEM_TABLE' AND TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'sys') ORDER BY 1, 2"
        )
        return [{"database": "", "schema": s, "name": t, "rows": None} for s, t in rows]

    def describe_table(self, table: str) -> list[dict]:
        parts = [p.strip('"') for p in table.split(".")]
        name = parts[-1]
        schema = ".".join(parts[:-1]) if len(parts) >= 2 else self.default_db

        def lit(v: str) -> str:
            return "'" + v.replace("'", "''") + "'"

        _, rows = self._query(
            "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
            f"WHERE TABLE_SCHEMA = {lit(schema)} AND TABLE_NAME = {lit(name)} ORDER BY ORDINAL_POSITION"
        )
        return [{"name": c, "type": t} for c, t in rows]

    def close(self) -> None:
        pass
