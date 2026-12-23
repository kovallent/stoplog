"""Deterministic SQL inspection and safe rewrites, built on sqlglot.

Everything here is pure and deterministic: the same SQL, dialect and rules always
produce the same findings. No network, no LLM, no warehouse access.

Security invariants (see CLAUDE.md):
- Fail closed: a parse error, an unknown statement or anything ambiguous is a finding
  that blocks execution.
- The whole tree is inspected, including CTEs, subqueries, set operations and joins,
  not just the outer statement.
"""

from __future__ import annotations

import fnmatch
import logging
import re
import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass, field, replace

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.tokens import TokenType

# sqlglot logs a warning and falls back to exp.Command for syntax it does not
# understand. We block Command, so silence the noise rather than the behaviour.
logging.getLogger("sqlglot").setLevel(logging.ERROR)

#: Statement kinds Stoplog understands. Anything else is reported as "unknown".
READ_KINDS = {"select"}
WRITE_KINDS = {
    "insert",
    "update",
    "delete",
    "merge",
    "create",
    "drop",
    "alter",
    "truncate",
    "grant",
    "revoke",
    "copy",
    "select_into",
}

# Root expression types that are read queries.
_QUERY_ROOTS: tuple[type[exp.Query], ...] = (exp.Select, exp.SetOperation, exp.Subquery)

# Node type -> statement kind, for anything that writes, changes state or runs
# something we cannot inspect. Checked at EVERY depth of the tree.
_STATEMENT_NODES: list[tuple[type[exp.Expr], str]] = [
    (exp.Insert, "insert"),
    (exp.Update, "update"),
    (exp.Delete, "delete"),
    (exp.Merge, "merge"),
    (exp.Create, "create"),
    (exp.Drop, "drop"),
    (exp.Alter, "alter"),
    (exp.TruncateTable, "truncate"),
    (exp.Grant, "grant"),
    (exp.Revoke, "revoke"),
    (exp.Copy, "copy"),
    (exp.Into, "select_into"),
]
_OPAQUE_NODES: list[tuple[type[exp.Expr], str]] = [
    (exp.Command, "command"),
    (exp.Attach, "attach"),
    (exp.Detach, "detach"),
    (exp.Pragma, "pragma"),
    (exp.Set, "set"),
    (exp.Use, "use"),
    (exp.Transaction, "transaction"),
    (exp.Commit, "commit"),
    (exp.Rollback, "rollback"),
    (exp.Execute, "execute"),
    (exp.Export, "export"),
    (exp.LoadData, "load_data"),
    (exp.Put, "put"),
    (exp.Get, "get"),
    (exp.Install, "install"),
    (exp.Kill, "kill"),
    (exp.Cache, "cache"),
    (exp.Refresh, "refresh"),
    (exp.Comment, "comment"),
    (exp.Undrop, "undrop"),
    (exp.Analyze, "analyze"),
    (exp.Optimize, "optimize"),
    (exp.Show, "show"),
    (exp.Describe, "describe"),
    (exp.Lock, "row_lock"),  # SELECT ... FOR UPDATE takes locks
]
for _name, _kind in (
    ("ExecuteSql", "execute"),
    ("ExecuteImmediate", "execute"),
    ("LockingStatement", "lock"),
    ("QueryTransform", "script"),
):
    if hasattr(exp, _name):
        _OPAQUE_NODES.append((getattr(exp, _name), _kind))


# Comments that some engines execute or obey, which sqlglot (rightly) treats as
# comments. Checked on the raw text, so a match inside a string literal also blocks:
# that over-blocks, never under-blocks.
_MYSQL_FAMILY = {"mysql", "doris", "starrocks", "singlestore"}
_EXECUTABLE_COMMENTS: dict[str, tuple[re.Pattern[str], str]] = {
    **{
        d: (
            re.compile(r"/\*\s*(M?!|\+)"),
            "MySQL runs the text inside /*! ... */ comments and obeys /*+ ... */ optimizer hints "
            "(which can lift the time limit); they are not allowed.",
        )
        for d in _MYSQL_FAMILY
    },
    "postgres": (
        re.compile(r"/\*\s*\+"),
        "/*+ ... */ hints are read by pg_hint_plan, whose Set(...) hint changes settings; they are not allowed.",
    ),
}


#: A block comment that opens another one before it closes. Postgres, SQL Server and
#: ClickHouse nest comments and sqlglot does too, but Dremio (and others) end the comment
#: at the first ``*/``, so the rest runs on the server while sqlglot still reads it as a
#: comment. Agents never need nested comments; any ``/*`` inside a comment blocks.
_NESTED_COMMENT = re.compile(r"/\*(?:(?!\*/).)*?/\*", re.S)

#: Characters that engines read differently from sqlglot, found by sending probes to the
#: real servers (tests/live/test_lexer_agreement.py): Postgres and SQL Server stop reading
#: at a NUL byte, so text the guard checked (a WHERE, a LIMIT) never reaches the planner;
#: Oracle ends a ``--`` comment only at a line feed, so after a lone carriage return the
#: server still reads a comment where sqlglot reads code, and a string the guard saw can
#: become code. Other C0 controls, DEL, the Unicode line separators and a byte-order mark
#: have no use in a query. Tab, line feed and CRLF stay allowed.
_UNSAFE_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\x85\u2028\u2029\ufeff]|\r(?!\n)")

#: Catalog views and tables that hold sampled column values: most common values,
#: histogram bounds, min/max. They show values of every column the identity can read,
#: so they would leak blocked tables and columns. Matched like table block patterns
#: (unknown schema matches). Owner decision 2026-12-14: blocked by default
#: (`tables.allow_catalog_statistics: true` lifts it). SQL Server's DBCC SHOW_STATISTICS
#: and sys.dm_db_stats_histogram(), Trino's SHOW STATS and Databricks' DESCRIBE are
#: already blocked as opaque statements or table functions.
CATALOG_STATISTICS = [
    # Postgres
    "pg_stats",
    "pg_stats_ext",
    "pg_stats_ext_exprs",
    "pg_statistic",
    "pg_statistic_ext",
    "pg_statistic_ext_data",
    # MySQL histograms; MariaDB engine-independent statistics
    "information_schema.column_statistics",
    "mysql.column_stats",
    "mysql.column_stats*",
    # Oracle (ALL_, DBA_, USER_ and CDB_ prefixes): low/high values and histogram endpoints
    "*_tab_col_statistics",
    "*_tab_histograms",
    "*_part_col_statistics",
    "*_part_histograms",
    "*_subpart_col_statistics",
    "*_subpart_histograms",
    "*_tab_columns",
    "*_histograms",
    "*_tab_cols",
    "*_tab_cols_v$",
    "*_stat_extensions",
    # StarRocks statistics database (named tables: a `_statistics_.*` pattern would also
    # match every unqualified table, whose schema is unknown)
    "_statistics_.column_statistics",
    "_statistics_.histogram_statistics",
    "_statistics_.external_column_statistics",
    "_statistics_.external_histogram_statistics",
]

#: SQL Server table hints that only relax locking. Every other table hint (UPDLOCK,
#: XLOCK, HOLDLOCK, TABLOCKX, INDEX(...), ...) is blocked, like SELECT ... FOR UPDATE.
_SAFE_TABLE_HINTS = {"nolock", "readuncommitted", "readcommitted", "noexpand"}


#: Oracle's built-in packages, in a dotted name.
_ORACLE_PACKAGE = re.compile(r"(^|\.)(dbms_\w+|utl_\w+|owa_\w+|htp|htf)\.")

#: Reserved T-SQL words that are a statement on their own, so never an unquoted alias.
_TSQL_STATEMENT_WORDS = {
    "begin",
    "break",
    "checkpoint",
    "commit",
    "continue",
    "reconfigure",
    "return",
    "revert",
    "rollback",
    "shutdown",
}

#: Functions whose first argument names a table (or a dictionary) in a string.
_STRING_TABLE_FUNCTIONS = ("joinget*", "dictget*", "dicthas", "dictisin", "dict_mapping")


@dataclass(frozen=True)
class TableRef:
    """A table read by the query, as written (catalog/db may be empty)."""

    name: str
    db: str = ""
    catalog: str = ""
    is_function: bool = False  # table-valued function such as read_csv(...)
    is_path: bool = False  # quoted file path used as a table: FROM 'x.csv'
    is_wildcard: bool = False  # BigQuery wildcard table: every table whose name matches

    @property
    def qualified(self) -> str:
        return ".".join(p for p in (self.catalog, self.db, self.name) if p)


@dataclass
class Finding:
    """One rule result. severity "block" stops execution; "info" is recorded only."""

    rule: str
    message: str
    severity: str = "block"

    def to_dict(self) -> dict:
        return {"rule": self.rule, "message": self.message, "severity": self.severity}


@dataclass
class Analysis:
    sql: str
    dialect: str
    parsed: exp.Expr | None = None
    statement_count: int = 0
    kinds: set[str] = field(default_factory=set)
    tables: list[TableRef] = field(default_factory=list)
    functions: set[str] = field(default_factory=set)
    has_star: bool = False
    findings: list[Finding] = field(default_factory=list)
    #: The rules this analysis ran with, so a rewrite can be checked against the same ones.
    rules: GuardRules | None = field(default=None, repr=False, compare=False)

    @property
    def is_read_only(self) -> bool:
        return bool(self.kinds) and self.kinds <= READ_KINDS

    @property
    def blocked(self) -> bool:
        return any(f.severity == "block" for f in self.findings)

    def block(self, rule: str, message: str) -> None:
        self.findings.append(Finding(rule, message, "block"))

    def info(self, rule: str, message: str) -> None:
        self.findings.append(Finding(rule, message, "info"))


@dataclass
class GuardRules:
    """The subset of policy the AST guard needs. Built from `policy.Policy`."""

    allowed_kinds: set[str] = field(default_factory=lambda: {"select"})
    allow_multiple_statements: bool = False
    table_allow: list[str] = field(default_factory=list)  # empty = all tables allowed
    table_block: list[str] = field(default_factory=list)
    column_block: list[str] = field(default_factory=list)  # "table.column" globs
    function_block: list[str] = field(default_factory=list)
    allow_table_functions: list[str] = field(default_factory=list)
    block_cartesian_joins: bool = True
    allow_recursive_ctes: bool = False
    allow_catalog_statistics: bool = False
    required_filters: dict[str, list[str]] = field(default_factory=dict)  # table glob -> columns
    default_catalog: str = ""
    default_db: str = ""


# ---------------------------------------------------------------------------
# Name matching
# ---------------------------------------------------------------------------


def _norm(s: str) -> str:
    return (s or "").strip().lower()


def _fold(s: str) -> str:
    """The name a server may read `s` as, for block lists. Servers compare names more
    loosely than ``lower()``: SQL Server ignores character width and invisible characters
    (``[ｓｓｎ]`` reads ``ssn``), and Trino, Dremio and MariaDB match some letters by
    their upper case (``"emaıl"`` reads ``email``), all seen live. Accents are dropped
    too, for accent-insensitive collations. This only ever makes more names match."""
    s = _norm(s)
    if s.isascii():
        return s
    decomposed = unicodedata.normalize("NFKD", s)
    kept = "".join(c for c in decomposed if unicodedata.category(c) not in ("Cf", "Cn", "Co", "Mn"))
    return kept.upper().casefold().strip()


def _name_matches(name: str, pattern: str) -> bool:
    """Block-list match: the name as written, or as a server may fold it."""
    n, p = _norm(name), _norm(pattern)
    return fnmatch.fnmatchcase(n, p) or fnmatch.fnmatchcase(_fold(n), _fold(p))


def _globs_overlap(a: str, b: str) -> bool:
    """Whether some name matches both globs (``*`` and ``?``; ``[...]`` counts as any one
    character). A BigQuery wildcard table (`` `ds.users_*` ``) reads every such name."""

    def tokens(g: str) -> list[str]:
        return ["*" if t == "*" else "?" if t == "?" or len(t) > 1 else t for t in re.findall(r"\[[^\]]+\]|.", g, re.S)]

    x, y = tokens(a), tokens(b)
    row = [True] + [False] * len(y)
    for j, t in enumerate(y):
        row[j + 1] = row[j] and t == "*"
    for s in x:
        new = [row[0] and s == "*"] + [False] * len(y)
        for j, t in enumerate(y):
            if s == "*" or t == "*":
                new[j + 1] = row[j] or row[j + 1] or new[j]
            else:
                new[j + 1] = row[j] and (s == t or "?" in (s, t))
        row = new
    return row[-1]


def table_matches(ref: TableRef, pattern: str, rules: GuardRules, *, unknown_matches: bool) -> bool:
    """Match a table reference against a glob such as `users_pii`, `analytics.*` or
    `prod.analytics.events`.

    Pattern parts align from the right. Parts missing from the reference are filled
    from the connection defaults. If a part is still unknown, `unknown_matches`
    decides: True for block lists (conservative) and False for allow lists.
    """
    pparts = [_norm(p) for p in pattern.split(".")]
    rparts = [_norm(ref.catalog or rules.default_catalog), _norm(ref.db or rules.default_db), _norm(ref.name)]
    rparts = rparts[-len(pparts) :] if len(pparts) <= 3 else rparts
    if len(pparts) > 3:
        return False
    unknown = False
    last = len(rparts) - 1
    for i, (pp, rp) in enumerate(zip(pparts, rparts)):
        if not rp:
            unknown = unknown or pp != "*"
            continue
        if fnmatch.fnmatchcase(rp, pp):
            continue
        if not unknown_matches:
            return False  # allow lists match the name as written
        if _name_matches(rp, pp):
            continue
        if i == last and ref.is_wildcard and _globs_overlap(rp, pp):
            continue
        # `users_pii$files`, `$partitions` (Iceberg metadata tables): the table's own rules apply.
        if i == last and "$" in rp[1:] and _name_matches(rp[: rp.index("$", 1)], pp):
            continue
        return False
    # Every known part matched; an unknown part decides by `unknown_matches`. (Before
    # 2026-12-14 an unknown part returned at once, so `analytics.users_pii` in a block
    # list blocked every unqualified table when the default schema was unknown.)
    return unknown_matches if unknown else True


def _any_match(ref: TableRef, patterns: Iterable[str], rules: GuardRules, *, unknown_matches: bool) -> bool:
    return any(table_matches(ref, p, rules, unknown_matches=unknown_matches) for p in patterns)


# ---------------------------------------------------------------------------
# Analysis
# ---------------------------------------------------------------------------


#: `format.\`path\`` reads files directly on Databricks.
_PATH_FORMATS = {"avro", "binaryfile", "csv", "delta", "iceberg", "json", "orc", "parquet", "text", "xml"}


def _table_ref(t: exp.Table, dialect: str = "") -> TableRef:
    this = t.this
    if isinstance(this, exp.Func) or (this is not None and not isinstance(this, exp.Identifier)):
        fname = this.sql_name() if isinstance(this, exp.Func) else type(this).__name__
        if isinstance(this, exp.Anonymous):
            fname = str(this.this)
        return TableRef(name=_norm(fname), is_function=True)
    name = t.name
    is_path = (
        isinstance(this, exp.Identifier)
        and this.quoted
        and any(c in name for c in "/\\")
        or (
            isinstance(this, exp.Identifier)
            and this.quoted
            and name.lower().endswith(
                (".csv", ".parquet", ".json", ".jsonl", ".ndjson", ".tsv", ".txt", ".db", ".duckdb")
            )
        )
        or (isinstance(this, exp.Identifier) and this.quoted and ":" in name and _norm(t.db) in _PATH_FORMATS)
    )
    db = t.db
    if not db and dialect == "postgres" and _norm(name).startswith("pg_"):
        db = "pg_catalog"  # searched before the connection's schema, and the prefix is reserved
    return TableRef(
        name=name, db=db, catalog=t.catalog, is_path=bool(is_path), is_wildcard=dialect == "bigquery" and "*" in name
    )


def _function_name(f: exp.Func) -> str:
    if isinstance(f, exp.Anonymous):
        # A quoted name such as BigQuery's `ai.generate`(...) matches like the bare one.
        return _norm(str(f.this).replace('"', "").replace("`", "").replace("[", "").replace("]", ""))
    return _norm(f.sql_name())


def _qualified_function_name(f: exp.Func) -> str | None:
    """`pkg.func` for a package- or schema-qualified call such as Oracle's
    ``SYS.DBMS_XMLGEN.GETXML(...)`` (sqlglot parses it as Dot(SYS.DBMS_XMLGEN, GETXML)),
    so block lists can name the package. None for an unqualified call."""
    parent = f.parent
    if isinstance(parent, exp.Dot) and parent.expression is f and not isinstance(parent.this, exp.Func):
        prefix = parent.this.sql(dialect="").replace('"', "").replace("`", "").replace("[", "").replace("]", "")
        return _norm(f"{prefix}.{_function_name(f)}")
    return None


def _statement_kind(root: exp.Expr) -> str:
    if isinstance(root, _QUERY_ROOTS):
        return "select"
    for typ, kind in _STATEMENT_NODES + _OPAQUE_NODES:
        if isinstance(root, typ):
            return kind
    return "unknown"


def _scopes(root: exp.Expr) -> list[Scope] | None:
    try:
        return list(traverse_scope(root))
    except Exception:  # sqlglot raises several error types for odd trees
        return None


def _is_single_row_subquery(node: exp.Expr) -> bool:
    """A CROSS JOIN against an un-grouped aggregate subquery returns one row: not cartesian."""
    if not isinstance(node, exp.Subquery):
        return False
    inner = node.this
    if not isinstance(inner, exp.Select) or inner.args.get("group") or inner.args.get("joins"):
        return False
    return bool(inner.expressions) and all(e.find(exp.AggFunc) is not None for e in inner.expressions)


def _join_alias(join: exp.Join) -> str:
    return _norm(join.this.alias_or_name)


def _links_join(where: exp.Expr | None, alias: str) -> bool:
    """Does WHERE contain `alias.col = other.col` for an explicitly qualified other side?"""
    if where is None:
        return False
    for eq in where.find_all(exp.EQ):
        left, right = eq.this, eq.expression
        if not (isinstance(left, exp.Column) and isinstance(right, exp.Column)):
            continue
        lt, rt = _norm(left.table), _norm(right.table)
        if lt and rt and lt != rt and alias in (lt, rt):
            return True
    return False


def _check_cartesian(select: exp.Select, analysis: Analysis) -> None:
    for join in select.args.get("joins") or []:
        if join.args.get("on") or join.args.get("using"):
            continue
        kind = _norm(join.args.get("kind") or "")
        if kind in ("semi", "anti", "array"):
            continue
        target = join.this
        if isinstance(target, (exp.Unnest, exp.Lateral)) or isinstance(getattr(target, "this", None), exp.Func):
            continue  # UNNEST / LATERAL FLATTEN / table functions correlate with the left side
        if _is_single_row_subquery(target):
            continue
        alias = _join_alias(join)
        if _links_join(select.args.get("where"), alias):
            # Implicit join: FROM a, b WHERE a.id = b.id. sqlglot's BigQuery, ClickHouse
            # and Databricks dialects record a comma join as CROSS, and CROSS JOIN b
            # WHERE a.id = b.id is the same inner join, so both count.
            continue
        analysis.block(
            "cartesian_join",
            f"Join to '{target.sql()}' has no join condition (cartesian product). "
            "Add an ON clause, or qualify both sides of the WHERE equality (a.id = b.id).",
        )


_RESTRICTING_COMPARISONS = (exp.EQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Like, exp.ILike)


def _refs_column(node: exp.Expr | None, alias: str, column: str) -> bool:
    """Does `node` reference alias.column in this scope (not inside a nested query)?"""
    if node is None:
        return False
    stack = [node]
    while stack:
        n = stack.pop()
        if isinstance(n, exp.Column):
            if _norm(n.name) == _norm(column) and _norm(n.table) in ("", alias):
                return True
            continue
        if isinstance(n, (exp.Select, exp.Subquery, exp.SetOperation)):
            continue  # a nested query is its own scope
        stack.extend(n.iter_expressions())
    return False


def _restricts(node: exp.Expr, alias: str, column: str) -> bool:
    """Is `node` a predicate that, whenever it is true, limits rows by `column`?

    A conjunct (``AND``) restricts if any part restricts. A disjunction (``OR``)
    restricts only if every branch restricts and the branches together do not cover
    every value, so ``event_date IS NOT NULL OR 1=1`` and ``event_date < x OR
    event_date >= x`` do not count. A comparison counts when the column is on one side
    only, so ``event_date = event_date`` does not count. ``NOT``, ``<>``, ``IS NOT
    NULL`` and a ``LIKE`` pattern of wildcards only keep almost every row and do not
    count.
    """
    while isinstance(node, exp.Paren):
        node = node.this
    if node.args.get("negate"):
        return False  # sqlglot writes some NOT forms (Postgres IS NOT NULL) as negate=True
    if isinstance(node, exp.And):
        return any(_restricts(c, alias, column) for c in node.flatten())
    if isinstance(node, exp.Or):
        branches = list(node.flatten())
        return all(_restricts(c, alias, column) for c in branches) and not _covers_every_value(branches, alias, column)
    if isinstance(node, (exp.Like, exp.ILike)):
        pattern = node.expression
        if isinstance(pattern, exp.Literal) and pattern.is_string and set(pattern.this) <= {"%", "_"}:
            return False  # LIKE '%' matches every non-null value
    if isinstance(node, _RESTRICTING_COMPARISONS):
        left = _refs_column(node.this, alias, column)
        right = _refs_column(node.expression, alias, column)
        return left != right
    if isinstance(node, exp.Between):
        return (
            _refs_column(node.this, alias, column)
            and not _refs_column(node.args.get("low"), alias, column)
            and not _refs_column(node.args.get("high"), alias, column)
        )
    if isinstance(node, exp.In):
        others = [v for k, v in node.args.items() if k != "this" and isinstance(v, exp.Expression)]
        others += list(node.expressions)
        return _refs_column(node.this, alias, column) and not any(_refs_column(o, alias, column) for o in others)
    if isinstance(node, exp.Is):
        return isinstance(node.expression, exp.Null) and _refs_column(node.this, alias, column)
    return False


def _constant(node: exp.Expr | None) -> tuple[str, object] | None:
    """A comparable constant: a number, or a string (dates written as ISO strings, or
    DATE '...' / CAST('...' AS DATE), order correctly as strings)."""
    while isinstance(node, (exp.Paren, exp.Cast)):
        node = node.this
    if isinstance(node, exp.Neg) and isinstance(node.this, exp.Literal) and not node.this.is_string:
        inner = _constant(node.this)
        return ("num", -inner[1]) if inner else None  # type: ignore[operator]
    if isinstance(node, exp.Literal):
        if node.is_string:
            return ("str", node.this)
        try:
            return ("num", float(node.this))
        except ValueError:
            return None
    return None


def _interval(node: exp.Expr, alias: str, column: str) -> tuple[str, object, object] | None:
    """The values of `column` a simple comparison keeps, as (kind, low, high) with None
    for an open end, or None when the branch is not `column <op> constant`."""
    while isinstance(node, exp.Paren):
        node = node.this
    ops = {exp.GT: "gt", exp.GTE: "gt", exp.LT: "lt", exp.LTE: "lt", exp.EQ: "eq"}
    for typ, op in ops.items():
        if type(node) is typ:
            col, const, flipped = node.this, node.expression, False
            if not _is_the_column(col, alias, column):
                col, const, flipped = node.expression, node.this, True
                if not _is_the_column(col, alias, column):
                    return None
            c = _constant(const)
            if c is None:
                return None
            if op == "eq":
                return (c[0], c[1], c[1])
            if flipped:
                op = "lt" if op == "gt" else "gt"
            return (c[0], c[1], None) if op == "gt" else (c[0], None, c[1])
    if isinstance(node, exp.Between) and _is_the_column(node.this, alias, column):
        lo, hi = _constant(node.args.get("low")), _constant(node.args.get("high"))
        if lo and hi and lo[0] == hi[0]:
            return (lo[0], lo[1], hi[1])
    return None


def _is_the_column(node: exp.Expr, alias: str, column: str) -> bool:
    while isinstance(node, (exp.Paren, exp.Cast)):
        node = node.this
    return isinstance(node, exp.Column) and _norm(node.name) == _norm(column) and _norm(node.table) in ("", alias)


def _covers_every_value(branches: list[exp.Expr], alias: str, column: str) -> bool:
    """True when OR-ed comparisons of `column` with constants keep every value (or all
    but single points, as ``x < c OR x > c`` does): a tautology that prunes nothing.
    ``IS NULL`` branches only add the nulls. Branches of any other shape make the
    answer False (the OR is judged branch by branch)."""
    intervals = []
    for b in branches:
        inner = b
        while isinstance(inner, exp.Paren):
            inner = inner.this
        if isinstance(inner, exp.Is) and not inner.args.get("negate") and isinstance(inner.expression, exp.Null):
            continue
        iv = _interval(b, alias, column)
        if iv is None:
            return False
        intervals.append(iv)
    if not intervals or len({k for k, _, _ in intervals}) != 1:
        return False
    # Ends as sortable keys: (0,) is minus infinity, (2,) plus infinity, (1, v) a value.
    spans = sorted(((0,) if lo is None else (1, lo), (2,) if hi is None else (1, hi)) for _, lo, hi in intervals)
    if spans[0][0] != (0,):
        return False
    reach = spans[0][1]
    for lo, hi in spans[1:]:
        if lo > reach:  # a gap wider than a single point
            return False
        reach = max(reach, hi)
    return reach == (2,)


def _where_refs(select: exp.Select, alias: str, column: str) -> bool:
    """True if the WHERE clause restricts rows by `column` (see `_restricts`)."""
    where = select.args.get("where")
    if where is None:
        return False
    return _restricts(where.this, alias, column)


def _describe_char(c: str) -> str:
    if c.startswith("\r"):
        return "a carriage return without a line feed"
    return f"the control character U+{ord(c[0]):04X}"


def _unicode_escape(sql: str, dialect: str) -> bool:
    """A Unicode-escape string or name (``U&'...'``, ``U&"..."``) that sqlglot does not decode.

    Postgres, Trino and Dremio (Calcite) read ``U&"\\0073sn"`` as the name ``ssn``. Outside
    Postgres, sqlglot reads it as a column ``U`` AND-ed with a column ``\\0073sn``, so the
    column rules never see ``ssn``. sqlglot's tokenizer splits such text into ``U``, ``&``
    and a quoted token with nothing between them; a tokenizer error is left to the parser.
    """
    if "&" not in sql:
        return False
    try:
        tokens = sqlglot.Dialect.get_or_raise(dialect).tokenize(sql)
    except Exception:
        return False
    for u, amp, quoted in zip(tokens, tokens[1:], tokens[2:]):
        if (
            u.token_type == TokenType.VAR
            and u.text.upper() == "U"
            and amp.token_type == TokenType.AMP
            and quoted.token_type in (TokenType.STRING, TokenType.IDENTIFIER)
            and u.end + 1 == amp.start
            and amp.end + 1 == quoted.start
        ):
            return True
    return False


def analyze(sql: str, dialect: str, rules: GuardRules | None = None) -> Analysis:
    """Parse and inspect `sql`. Never raises for bad SQL: problems become findings."""
    rules = rules or GuardRules()
    a = Analysis(sql=sql, dialect=dialect, rules=rules)

    if not sql or not sql.strip():
        a.block("parse_error", "Empty SQL.")
        return a
    bad = _UNSAFE_CHARS.search(sql)
    if bad:
        a.block(
            "control_character",
            f"The SQL contains {_describe_char(bad.group())} at position {bad.start()}. Engines disagree with the "
            "guard on where such text ends, so it is not allowed; use spaces, tabs and line feeds.",
        )
    lexical = _EXECUTABLE_COMMENTS.get(_norm(dialect))
    if lexical and lexical[0].search(sql):
        a.block("executable_comment", lexical[1])
    if _NESTED_COMMENT.search(sql):
        a.block(
            "nested_comment",
            "A block comment opens another comment before it closes. Engines disagree on where such a comment "
            "ends, so the server could run text the guard read as a comment; not allowed.",
        )
    if _unicode_escape(sql, dialect):
        a.block(
            "unicode_escape",
            "U&'...' and U&\"...\" Unicode-escape strings and names are not read the same way by the guard and "
            "the server (an escaped name can spell a blocked column); write the characters themselves.",
        )
    try:
        statements = [s for s in sqlglot.parse(sql, read=dialect) if s is not None]
    except SqlglotError as e:
        msg = re.sub(r"\x1b\[[0-9;]*m", "", str(e)).splitlines()[0][:300]
        a.block("parse_error", f"SQL could not be parsed as {dialect}; blocked (fail-closed): {msg}")
        return a
    except Exception as e:  # defensive: any parser crash is a block, never a pass
        a.block("parse_error", f"Parser failure; blocked (fail-closed): {type(e).__name__}")
        return a

    a.statement_count = len(statements)
    if not statements:
        a.block("parse_error", "No SQL statement found.")
        return a
    if len(statements) > 1 and not rules.allow_multiple_statements:
        a.block("multiple_statements", f"{len(statements)} statements in one call; send one statement at a time.")

    for root in statements:
        _analyze_statement(root, a, rules)

    a.parsed = statements[0] if len(statements) == 1 else None
    return a


def _analyze_statement(root: exp.Expr, a: Analysis, rules: GuardRules) -> None:
    root_kind = _statement_kind(root)
    a.kinds.add(root_kind)

    # 1. Every node, at every depth: writes, DDL and opaque commands.
    for node in root.walk():
        for typ, kind in _STATEMENT_NODES:
            if isinstance(node, typ):
                a.kinds.add(kind)
        for typ, kind in _OPAQUE_NODES:
            if isinstance(node, typ):
                a.kinds.add(kind)
        # ClickHouse `SELECT ... SETTINGS max_execution_time = 0` would override the
        # limits Stoplog sets; `FORMAT` changes what the client receives.
        if isinstance(node, exp.Query) and node.args.get("settings"):
            a.block("query_settings", "Query-level SETTINGS would override Stoplog's limits; not allowed.")
        if isinstance(node, exp.Query) and node.args.get("format") is not None:
            a.block("output_format", "A FORMAT clause is not allowed; Stoplog chooses the result format.")
        # MySQL `SELECT @x := ...` writes a session variable.
        if isinstance(node, exp.PropertyEQ) and isinstance(node.this, (exp.Parameter, exp.SessionParameter)):
            a.block("session_variable", "Assigning to a session or user variable changes session state; not allowed.")
        if isinstance(node, exp.Hint) and _norm(a.dialect) in _MYSQL_FAMILY:
            a.block("executable_comment", "Optimizer hints are not allowed (they can lift the time limit).")
        # SQL Server OPTION (...) query hints (MAXDOP, QUERYTRACEON, USE HINT, ...) change how
        # the server runs the query, beyond what the estimate planned.
        if isinstance(node, exp.Query) and node.args.get("options"):
            a.block(
                "query_hint", "OPTION (...) query hints are not allowed; they change how the server runs the query."
            )
        if isinstance(node, exp.WithTableHint):
            names = {
                _norm(e.name if isinstance(e, (exp.Var, exp.Identifier, exp.Column)) else e.sql())
                for e in node.expressions
            }
            unsafe = sorted(n for n in names if n not in _SAFE_TABLE_HINTS)
            if unsafe:
                a.block("table_hint", f"Table hints {', '.join(unsafe)} take locks or force plans; not allowed.")
        # IDENTIFIER('...') spells a table, column or function name in a string.
        if isinstance(node, exp.DynamicIdentifier) or (
            isinstance(node, exp.Anonymous) and _norm(str(node.this)) == "identifier"
        ):
            a.block("dynamic_identifier", "IDENTIFIER(...) hides a name from the policy; write the name itself.")
        # SQL Server needs no semicolon between statements, so in `SELECT 1 FROM t SHUTDOWN`
        # the last word is a statement; sqlglot reads it as an alias.
        if _norm(a.dialect) == "tsql" and isinstance(node, (exp.Table, exp.Subquery, exp.Alias)):
            word = node.args.get("alias")
            word = word.this if isinstance(word, exp.TableAlias) else word
            if isinstance(word, exp.Identifier) and not word.quoted and _norm(word.name) in _TSQL_STATEMENT_WORDS:
                a.block("multiple_statements", f"SQL Server reads '{word.name}' as a second statement; not allowed.")
        # Oracle and Snowflake `seq.NEXTVAL` advances a sequence: a write that no
        # read-only transaction stops and no rollback undoes.
        if isinstance(node, exp.Column) and node.table and _norm(node.name) == "nextval":
            a.block("sequence_write", f"'{node.sql()}' advances a sequence (a write); not allowed.")

    for kind in sorted(a.kinds):
        if kind == "unknown":
            a.block("unknown_statement", f"Unrecognised statement type '{type(root).__name__}'; blocked (fail-closed).")
        elif kind in WRITE_KINDS or kind in READ_KINDS:
            if kind not in rules.allowed_kinds:
                where = "" if kind == root_kind else " (nested inside the query)"
                a.block("statement_type", f"'{kind.upper()}' statements are not allowed by policy{where}.")
        else:
            a.block("opaque_statement", f"'{kind.upper()}' cannot be inspected or changes session state; blocked.")

    # 2. Tables (via scopes so CTE names are not mistaken for tables).
    scopes = _scopes(root)
    table_nodes: list[tuple[exp.Table, Scope | None]] = []
    if scopes is None:
        # Fallback is the conservative direction: every Table node counts as a real table.
        a.info("scope_fallback", "Could not resolve query scopes; treating every table reference as a real table.")
        table_nodes = [(t, None) for t in root.find_all(exp.Table)]
    else:
        seen: set[int] = set()
        for scope in scopes:
            for _alias, src in scope.sources.items():
                if isinstance(src, exp.Table) and id(src) not in seen:
                    seen.add(id(src))
                    table_nodes.append((src, scope))
        # Tables outside any SELECT scope (e.g. the target of an INSERT or DROP).
        for t in root.find_all(exp.Table):
            if id(t) not in seen and not _is_cte_reference(t, root):
                seen.add(id(t))
                table_nodes.append((t, None))

    for t, _scope in table_nodes:
        ref = _table_ref(t, _norm(a.dialect))
        a.tables.append(ref)
        if "@" in ref.name and not ref.is_function:
            # Oracle `users_pii@remote_link`: a table on another database, which the
            # table rules cannot see (the link may even point back at this one).
            a.block("remote_table", f"'{ref.name}' reads through a database link; not allowed.")
            continue
        if ref.is_path:
            a.block("file_access", f"Reading files directly ('{ref.name}') is not allowed.")
            continue
        if ref.is_function:
            if not any(fnmatch.fnmatchcase(ref.name, _norm(p)) for p in rules.allow_table_functions):
                a.block("table_function", f"Table function '{ref.name}(...)' is not allowed by policy.")
            continue
        # BigQuery has none of these, so its wildcard tables need no overlap with `*_tab_columns`.
        stats_ref = replace(ref, is_wildcard=False)
        if not rules.allow_catalog_statistics and _any_match(
            stats_ref, CATALOG_STATISTICS, rules, unknown_matches=True
        ):
            a.block(
                "catalog_statistics",
                f"'{ref.qualified}' holds sampled column values (statistics), which would expose blocked data; "
                "not allowed by policy.",
            )
            continue
        _check_table_rules(ref, a, rules)
        if "$" in ref.name[1:] and _blocked_columns_for(ref, rules):
            a.block(
                "catalog_statistics",
                f"'{ref.qualified}' is a metadata table that can hold values of blocked columns; not allowed.",
            )

    # 2a. Tables named outside FROM.
    for ref in _tables_outside_from(root, a):
        a.tables.append(ref)
        _check_table_rules(ref, a, rules)
        if _blocked_columns_for(ref, rules):
            a.block("column_blocked", f"Reading '{ref.qualified}' this way would expose blocked columns.")
    for f in root.find_all(exp.Func):
        if not any(fnmatch.fnmatchcase(_function_name(f), p) for p in _STRING_TABLE_FUNCTIONS):
            continue
        arg = f.expressions[0] if f.expressions else f.args.get("this")
        if not (isinstance(arg, exp.Literal) and arg.is_string):
            a.block("table_function", f"'{_function_name(f)}' must name its table as a plain string.")
            continue
        parts = [p.strip('`" ') for p in str(arg.this).split(".")]
        ref = TableRef(name=parts[-1], db=parts[-2] if len(parts) > 1 else "")
        _check_table_rules(ref, a, rules)
        if _blocked_columns_for(ref, rules):
            a.block("column_blocked", f"'{_function_name(f)}' on '{ref.qualified}' could expose blocked columns.")

    # 2b. FROM/JOIN sources that are not plain tables: fail closed on anything unknown.
    for holder in list(root.find_all(exp.From)) + list(root.find_all(exp.Join)):
        source = holder.this
        while isinstance(source, exp.Subquery) and isinstance(source.this, exp.Subquery):
            source = source.this
        if isinstance(source, exp.Subquery) and not isinstance(
            source.this, (*_QUERY_ROOTS, exp.Table, exp.Values, exp.Unnest)
        ):
            # DuckDB `(SUMMARIZE t)`, `(PIVOT t ON c)`, `(UNPIVOT t ON c)` read t's columns
            # outside any SELECT, where the column rules do not look.
            a.block(
                "unknown_source", f"Unrecognised FROM source '{type(source.this).__name__}'; blocked (fail-closed)."
            )
            continue
        if isinstance(source, exp.Final) and isinstance(source.this, exp.Table):
            continue  # ClickHouse `FROM t FINAL`: the table itself is checked above
        if isinstance(holder, exp.Join) and _norm(holder.args.get("kind") or "") == "array":
            continue  # ClickHouse ARRAY JOIN expands an array column of the left side
        if isinstance(source, (exp.Table, exp.Subquery, exp.Unnest, exp.Lateral, exp.Values)):
            continue
        if isinstance(source, exp.TableFromRows):
            fn = source.this
            name = _function_name(fn) if isinstance(fn, exp.Func) else type(fn).__name__.lower()
            if not any(fnmatch.fnmatchcase(name, _norm(p)) for p in rules.allow_table_functions):
                a.block("table_function", f"Table function 'TABLE({name}(...))' is not allowed by policy.")
            continue
        a.block("unknown_source", f"Unrecognised FROM source '{type(source).__name__}'; blocked (fail-closed).")

    # 2c. Recursive CTEs can run until the timeout.
    if not rules.allow_recursive_ctes:
        for w in root.find_all(exp.With):
            if w.args.get("recursive"):
                a.block("recursive_cte", "Recursive CTEs are not allowed by policy (they can run unbounded).")
                break

    # 3. Functions anywhere in the tree.
    for f in root.find_all(exp.Func):
        if isinstance(f, exp.Table):
            continue
        name = _function_name(f)
        qualified = _qualified_function_name(f)
        a.functions.add(qualified or name)
        for n in filter(None, (name, qualified)):
            if any(_name_matches(n, p) for p in rules.function_block):
                a.block("function_blocked", f"Function '{qualified or name}' is blocked by policy.")
                break

    # Oracle calls a function without arguments without parentheses
    # (``UTL_INADDR.GET_HOST_NAME``), which parses as a column.
    if _norm(a.dialect) == "oracle":
        for c in root.find_all(exp.Column):
            called = _norm(".".join(p.name for p in c.parts))
            if _ORACLE_PACKAGE.search(called) and any(_name_matches(called, p) for p in rules.function_block):
                a.block("function_blocked", f"Function '{called}' is blocked by policy.")

    # 4. Per-scope checks: columns, stars, cartesian joins, required filters.
    if scopes is not None:
        for scope in scopes:
            _check_scope(scope, a, rules)
        if rules.column_block or rules.required_filters:
            _check_aliased_joins(root, a, rules)
            checked = {id(scope.expression) for scope in scopes}
            if any(id(sel) not in checked for sel in root.find_all(exp.Select)):
                a.block("scope_unresolved", "Column and filter rules could not be verified for this query; blocked.")
        if rules.column_block and not isinstance(root, _QUERY_ROOTS):
            _check_statement_columns(root, [t for t, _ in table_nodes if t.find_ancestor(exp.Select) is None], a, rules)
    else:
        if rules.column_block or rules.required_filters:
            a.block("scope_unresolved", "Column and filter rules could not be verified for this query; blocked.")
        for sel in root.find_all(exp.Select):
            if rules.block_cartesian_joins:
                _check_cartesian(sel, a)


def _check_table_rules(ref: TableRef, a: Analysis, rules: GuardRules) -> None:
    if _any_match(ref, rules.table_block, rules, unknown_matches=True):
        a.block("table_blocked", f"Table '{ref.qualified}' is blocked by policy.")
    elif rules.table_allow and not _any_match(ref, rules.table_allow, rules, unknown_matches=False):
        a.block("table_not_allowed", f"Table '{ref.qualified}' is not in the policy allowlist.")


def _tables_outside_from(root: exp.Expr, a: Analysis) -> list[TableRef]:
    """ClickHouse ``x IN users_pii`` reads the table `users_pii`, though it parses as a
    column. A name the query defines itself (an alias, a CTE) is not a table."""
    if _norm(a.dialect) != "clickhouse":
        return []
    own = {_norm(n.alias) for n in root.find_all(exp.Alias, exp.CTE)}
    out = []
    for node in root.find_all(exp.In):
        right = node.args.get("field") or (node.expressions[0] if len(node.expressions) == 1 else None)
        while isinstance(right, exp.Paren):
            right = right.this
        if isinstance(right, exp.Column) and isinstance(right.this, exp.Identifier):
            ref = TableRef(name=right.name, db=right.table)
            if ref.db or _norm(ref.name) not in own:
                out.append(ref)
    return out


def _check_aliased_joins(root: exp.Expr, a: Analysis, rules: GuardRules) -> None:
    """``(customers c JOIN orders o ON ...) AS z`` renames c and o to z, and can rename
    their columns (``AS z(a, b)``), so rules on the tables inside cannot be followed."""
    for sub in root.find_all(exp.Subquery):
        inner = sub.this
        while isinstance(inner, exp.Subquery):
            inner = inner.this
        if not sub.args.get("alias") or not isinstance(inner, exp.Table):
            continue
        for t in [inner, *(n for n in _own_nodes(inner) if isinstance(n, exp.Table))]:
            ref = _table_ref(t, _norm(a.dialect))
            if not ref.is_function and (_blocked_columns_for(ref, rules) or _filters_for(ref, rules)):
                a.block(
                    "aliased_join",
                    f"An alias on a parenthesised join hides which columns of '{ref.qualified}' are read; "
                    "alias each table instead.",
                )


def _filters_for(ref: TableRef, rules: GuardRules) -> bool:
    return any(table_matches(ref, p, rules, unknown_matches=True) for p in rules.required_filters)


def _check_statement_columns(root: exp.Expr, tables: list[exp.Table], a: Analysis, rules: GuardRules) -> None:
    """Blocked columns read by a write outside any SELECT: ``UPDATE ... FROM``, ``MERGE``
    and ``RETURNING``. Any mention of a blocked column's name blocks."""
    refs = [r for r in (_table_ref(t, _norm(a.dialect)) for t in tables) if not r.is_function]
    protected = [(r, cols) for r in refs if (cols := _blocked_columns_for(r, rules))]
    for n in _own_nodes(root):
        names = [p.name for p in n.parts] if isinstance(n, exp.Column) else []
        for ref, cols in protected:
            if (isinstance(n, exp.Star) and not isinstance(n.parent, exp.Count)) or any(
                _name_matches(x, c) for x in names for c in cols
            ):
                a.block("column_blocked", f"This statement reads blocked columns of '{ref.qualified}'.")
                return


def _is_cte_reference(t: exp.Table, root: exp.Expr) -> bool:
    if t.db or t.catalog:
        return False
    names = {_norm(c.alias) for c in root.find_all(exp.CTE)}
    return _norm(t.name) in names


def _blocked_columns_for(ref: TableRef, rules: GuardRules) -> list[str]:
    out = []
    for pat in rules.column_block:
        if "." not in pat:
            continue
        tpat, cpat = pat.rsplit(".", 1)
        if table_matches(ref, tpat, rules, unknown_matches=True):
            out.append(cpat)
    return out


#: DuckDB and ClickHouse `COLUMNS('regex')` and DuckDB `#3` pick table columns by
#: pattern or position, so the guard cannot tell which columns they read.
_EXPANDING_NODES = tuple(getattr(exp, n) for n in ("Columns", "PositionalColumn") if hasattr(exp, n))


def _is_star(node: exp.Expr) -> str | None:
    """'' for `*`, the qualifier for `t.*`, None for anything else."""
    if isinstance(node, exp.Star):
        return ""
    if isinstance(node, exp.Column) and isinstance(node.this, exp.Star):
        return _norm(node.table)
    return None


def _own_nodes(expr: exp.Expr):
    """Every node of a SELECT that belongs to its own scope: nested queries are skipped
    (they are scopes of their own and are checked separately)."""
    stack = list(expr.iter_expressions())
    while stack:
        n = stack.pop()
        if isinstance(n, (exp.Select, exp.Subquery, exp.SetOperation, exp.With, exp.CTE)):
            continue
        yield n
        stack.extend(n.iter_expressions())


def _is_bare_order_alias(col: exp.Column, select: exp.Select) -> bool:
    """`ORDER BY x` where x is an output name of this SELECT: it sorts by that output
    column, not by a table column. Only a bare name counts; `ORDER BY lower(x)` reads
    the table column in Postgres and others."""
    ordered = col.parent
    return (
        not col.table
        and isinstance(ordered, exp.Ordered)
        and isinstance(ordered.parent, exp.Order)
        and ordered.parent.parent is select
        and _norm(col.name) in {_norm(n) for n in select.named_selects}
    )


def _column_owner(parts: list[str], known: set[str]) -> list[tuple[str | None, str]]:
    """The (source, column) readings of a dotted name such as ``c.email``, ``email.x``
    (a field of the struct ``email``), ``c.email.x`` or ``ds.customers.email``. A source
    of None means any source may own the column."""
    if len(parts) == 1:
        return [(None, parts[0])]
    out: list[tuple[str | None, str]] = [(p, col) for p, col in zip(parts, parts[1:]) if p in known]
    # No part is a source of this query: a struct, or a table named with its schema.
    return out or [(None, p) for p in parts]


def _check_columns(scope: Scope, expr: exp.Select, table_sources: dict, a: Analysis, rules: GuardRules) -> None:
    """Blocked columns, read in any clause of this scope or through anything that
    expands to every column of a table (stars, whole-row references, COLUMNS(...),
    positional references, NATURAL and USING joins)."""
    blocked = {alias: _blocked_columns_for(ref, rules) for alias, (_s, ref) in table_sources.items()}
    with_blocked = {alias: cols for alias, cols in blocked.items() if cols}

    # Unqualified names can also reach the tables of enclosing scopes (correlation).
    outer: dict[str, list[str]] = {}
    known = {_norm(alias) for alias in scope.sources}
    parent = scope.parent
    while parent is not None:
        for alias, src in parent.sources.items():
            if _norm(alias) in known:
                continue  # shadowed by a nearer source
            if isinstance(src, exp.Table) and not _table_ref(src).is_function:
                cols = _blocked_columns_for(_table_ref(src, _norm(a.dialect)), rules)
                if cols:
                    outer.setdefault(_norm(alias), cols)
        known |= {_norm(alias) for alias in parent.sources}
        parent = parent.parent
    if not with_blocked and not outer:
        return

    def hit(col_name: str, cols: list[str]) -> bool:
        return any(_name_matches(col_name, c) for c in cols)

    def report(col_name: str, alias: str) -> None:
        a.block("column_blocked", f"Column '{col_name}' of '{table_sources[alias][1].qualified}' is blocked by policy.")

    def expose(what: str, alias: str, cols: list[str]) -> None:
        a.block(
            "column_blocked",
            f"{what} on '{table_sources[alias][1].qualified}' would expose blocked columns ({', '.join(cols)}); "
            "list the columns you need.",
        )

    # sqlglot's scope.columns leaves out unqualified names in HAVING and QUALIFY (they may
    # be output aliases); engines such as Postgres read them as table columns, so every
    # column node of the scope is checked, plus correlated references from subqueries.
    columns = {id(c): c for c in scope.columns}
    for n in _own_nodes(expr):
        if isinstance(n, exp.Column):
            columns.setdefault(id(n), n)
    for col in columns.values():
        if _is_star(col) is not None:
            continue
        if isinstance(col.this, exp.Parameter):
            continue  # Snowflake `c.$2`: see the positional check below
        parts = [_norm(p.name) for p in col.parts]
        if len(parts) > 1:
            for owner, name in _column_owner(parts, known):
                for alias, cols in blocked.items():
                    if owner in (None, alias) and hit(name, cols):
                        report(name, alias)
                for alias, cols in outer.items():
                    if owner in (None, alias) and hit(name, cols):
                        a.block("column_blocked", f"Column '{name}' of '{alias}' in an enclosing query is blocked.")
            continue  # qualified by a CTE/derived table: inspected in its own scope
        if _is_bare_order_alias(col, expr):
            continue
        for alias, cols in blocked.items():
            if hit(col.name, cols):
                report(col.name, alias)
        for alias, cols in outer.items():
            if hit(col.name, cols):
                a.block(
                    "column_blocked",
                    f"Column '{col.name}' may resolve to a blocked column of '{alias}' in an enclosing query.",
                )
        # A bare table name or alias is the whole row in Postgres, DuckDB and BigQuery
        # (`SELECT c FROM customers c`, `row_to_json(c)`, `(c).email`).
        if _norm(col.name) in with_blocked:
            expose(f"The whole-row reference '{col.name}'", _norm(col.name), with_blocked[_norm(col.name)])
        if _norm(col.name) in outer:
            a.block(
                "column_blocked",
                f"The whole-row reference '{col.name}' would expose blocked columns of an enclosing query.",
            )

    for n in _own_nodes(expr):
        # Snowflake `$2` and SQL Server `$IDENTITY` read a table column without its name.
        unnamed = isinstance(n, exp.Parameter) and isinstance(n.this, exp.Literal) and not n.this.is_string
        if _norm(a.dialect) == "tsql" and isinstance(n, exp.Column) and n.name.startswith("$"):
            unnamed = True
        if unnamed:
            a.block("column_blocked", f"'{n.sql()}' may read a blocked column; name the column.")
        star = _is_star(n)
        if star is not None:
            if isinstance(n.parent, exp.Count) or (isinstance(n, exp.Star) and isinstance(n.parent, exp.Column)):
                continue  # count(*) reads no column values
            for alias, cols in with_blocked.items():
                if star in ("", alias) or star not in known:
                    expose("SELECT *" if n.parent is expr else f"'{n.parent.sql()}'", alias, cols)
            for alias in outer:  # `c.*` inside a LATERAL or correlated subquery
                if star and (star == alias or star not in known):
                    a.block("column_blocked", f"'{n.sql()}' would expose blocked columns of an enclosing query.")
        elif isinstance(n, _EXPANDING_NODES):
            for alias, cols in with_blocked.items():
                expose(f"'{n.sql()}'", alias, cols)
        elif isinstance(n, exp.Join):
            if _norm(n.args.get("method") or "") == "natural" or _norm(n.args.get("kind") or "") == "natural":
                for alias, cols in with_blocked.items():
                    expose("A NATURAL JOIN", alias, cols)
            for ident in n.args.get("using") or []:
                name = ident.name if hasattr(ident, "name") else str(ident)
                for alias, cols in with_blocked.items():
                    if hit(name, cols):
                        report(name, alias)


def _check_scope(scope: Scope, a: Analysis, rules: GuardRules) -> None:
    expr = scope.expression
    if not isinstance(expr, exp.Select):
        return
    table_sources = {
        _norm(alias): (src, _table_ref(src, _norm(a.dialect)))
        for alias, src in scope.sources.items()
        if isinstance(src, exp.Table) and not _table_ref(src).is_function
    }

    if rules.column_block or rules.required_filters:
        # `customers "C" JOIN orders c`: two sources whose names differ only in case.
        if len({_norm(alias) for alias in scope.sources}) != len(scope.sources):
            a.block("ambiguous_alias", "Two tables have aliases that differ only in case; give them distinct names.")
        for src, ref in table_sources.values():
            table_alias = src.args.get("alias")
            if isinstance(table_alias, exp.TableAlias) and table_alias.args.get("columns"):
                if _blocked_columns_for(ref, rules) or _filters_for(ref, rules):
                    a.block(
                        "renamed_columns",
                        f"A column list on the alias of '{ref.qualified}' renames its columns, which hides them from "
                        "the policy; use the table's own column names.",
                    )

    # Columns
    if rules.column_block:
        _check_columns(scope, expr, table_sources, a, rules)

    if any(
        isinstance(p, exp.Star) or (isinstance(p, exp.Column) and isinstance(p.this, exp.Star))
        for p in expr.expressions
    ):
        a.has_star = True

    if rules.block_cartesian_joins:
        _check_cartesian(expr, a)

    # Required filters (e.g. partition column on a large fact table)
    for alias, (_src, ref) in table_sources.items():
        for tpat, cols in rules.required_filters.items():
            if table_matches(ref, tpat, rules, unknown_matches=True):
                if not any(_where_refs(expr, alias, c) for c in cols):
                    a.block(
                        "required_filter",
                        f"Queries on '{ref.qualified}' must filter on {' or '.join(cols)} in WHERE, "
                        "in a condition every returned row must meet (an OR counts only if each branch filters on it).",
                    )


# ---------------------------------------------------------------------------
# Rewrites
# ---------------------------------------------------------------------------


@dataclass
class Rewrite:
    sql: str
    changed: bool
    notes: list[str] = field(default_factory=list)
    error: str | None = None


def _limit_bounds_rows(limit: exp.Expr) -> bool:
    """Whether a LIMIT/FETCH/TOP clause caps the number of rows returned.

    A percentage (`TOP 10 PERCENT`, `FETCH FIRST 10 PERCENT ROWS`, DuckDB `LIMIT 10%`)
    scales with the table, `WITH TIES` returns every row that ties with the last one
    (all of them, if the sort key is constant), and ClickHouse `LIMIT n BY col` caps rows
    per group, not in total. None of them is a row cap, so the query gets an outer LIMIT.
    """
    opts = limit.args.get("limit_options")
    if opts is not None and (opts.args.get("percent") or opts.args.get("with_ties")):
        return False
    return not limit.args.get("expressions")  # LIMIT n BY ...


def _wrap_with_limit(root: exp.Query, max_rows: int) -> exp.Expr:
    return exp.select("*").from_(root.copy().subquery("stoplog_limited")).limit(max_rows)


def _render(analysis: Analysis, tree: exp.Expr, max_rows: int, notes: list[str]) -> Rewrite:
    """Generate the rewritten SQL and check it before anything runs it.

    Decision (2026-12-15): Stoplog sends the warehouse the SQL it checked. It runs the
    agent's text verbatim when no rewrite is needed. When it must rewrite (the LIMIT), it
    runs the SQL that sqlglot generates, because that is the only way to change the
    query, and then treats that text as new input: comments are dropped (they are the
    main place engines and sqlglot read text differently, and sqlglot re-wraps `--`
    comments as `/* */`), and the generated text must parse back to a query that
    generates the same text, pass
    every guard rule again, and already carry the row cap. Any difference blocks, so a
    sqlglot generator bug cannot turn a checked query into an unchecked one.
    """
    dialect = analysis.dialect
    try:
        sql = tree.sql(dialect=dialect, comments=False)
    except Exception as e:  # generator failure: block, never fall back to the original
        return Rewrite(
            analysis.sql, False, error=f"Could not generate the LIMIT rewrite ({type(e).__name__}); blocked."
        )
    problem = _check_rewrite(sql, dialect, analysis.rules, max_rows)
    if problem:
        return Rewrite(
            analysis.sql,
            False,
            error=f"The LIMIT rewrite did not survive re-checking ({problem}); blocked (fail-closed).",
        )
    return Rewrite(sql, True, notes)


#: Nodes that sqlglot re-spells with a different meaning on the server, found by running
#: original and rewrite side by side (tests/live/test_rewrite_agreement.py). A rewrite
#: of a query that contains one is blocked; the same query under the cap runs verbatim.
#: Trino reads ``0x41`` as the integer 65, but sqlglot reads a hex string and writes
#: ``X'41'``, which Trino reads as varbinary.
_REWRITE_HAZARDS: dict[str, tuple[type[exp.Expr], ...]] = {
    "trino": (exp.HexString,),
}


def _check_rewrite(sql: str, dialect: str, rules: GuardRules | None, max_rows: int) -> str | None:
    again = analyze(sql, dialect, rules)
    if again.blocked:
        return "rule " + ", ".join(sorted({f.rule for f in again.findings if f.severity == "block"}))
    if again.statement_count != 1 or not again.is_read_only or again.parsed is None:
        return "not a single read query"
    if any(node.comments for node in again.parsed.walk()):
        return "a comment appeared in the generated SQL"
    hazards = _REWRITE_HAZARDS.get(_norm(dialect))
    hazard = again.parsed.find(*hazards) if hazards else None
    if hazard is not None:
        return f"{hazard.key} literals are re-spelled with another meaning in {dialect}"
    # The generated text must parse back to a tree that generates the same text. Trees are
    # not compared directly, because sqlglot parses some forms into a different but
    # equivalent node (a LIMIT it printed as FETCH FIRST, a $$ string it printed quoted).
    try:
        regenerated = again.parsed.sql(dialect=dialect, comments=False)
    except Exception as e:
        return f"could not regenerate ({type(e).__name__})"
    if regenerated != sql:
        return "parses back to a different query"
    second = enforce_limit(again, max_rows, _check=False)
    if second.error or second.changed:
        return "row cap not in place"
    return None


def enforce_limit(analysis: Analysis, max_rows: int, *, _check: bool = True) -> Rewrite:
    """Inject or clamp the OUTERMOST LIMIT of a read query.

    Only the outer query is touched, so CTEs, subqueries and aggregations keep their
    meaning; the result is the same rows, truncated. The original SQL is returned
    verbatim when no change is needed, so sqlglot never regenerates SQL unnecessarily.
    A rewrite is re-checked before it is returned (see `_render`).
    """
    root = analysis.parsed
    if root is None or not isinstance(root, _QUERY_ROOTS):
        return Rewrite(analysis.sql, False, error="LIMIT can only be enforced on a single read query.")
    if max_rows <= 0:
        return Rewrite(analysis.sql, False)

    def done(tree: exp.Expr, note: str) -> Rewrite:
        if not _check:
            return Rewrite(analysis.sql, True, [note])
        return _render(analysis, tree, max_rows, [note])

    target = root
    while isinstance(target, exp.Subquery) and not target.args.get("limit"):
        target = target.this  # (SELECT ...) -> SELECT ...

    existing = target.args.get("limit")
    if existing is None:
        new: exp.Expr
        if target is root:
            new = root.copy().limit(max_rows)
        else:
            new = _wrap_with_limit(root, max_rows)
        return done(new, f"Added LIMIT {max_rows}.")

    if not _limit_bounds_rows(existing):
        return done(
            _wrap_with_limit(root, max_rows), f"Added LIMIT {max_rows} around a LIMIT that does not cap total rows."
        )

    if isinstance(existing, exp.Fetch):
        count = existing.args.get("count")
    else:
        count = existing.expression
    if not (isinstance(count, exp.Literal) and not count.is_string and count.this.isdigit()):
        return Rewrite(analysis.sql, False, error="LIMIT is not an integer literal; cannot verify the row cap.")
    n = int(count.this)
    if n <= max_rows:
        return Rewrite(analysis.sql, False)
    new = root.copy()
    t = new
    while isinstance(t, exp.Subquery) and not t.args.get("limit"):
        t = t.this
    lim = t.args["limit"]
    if isinstance(lim, exp.Fetch):
        lim.set("count", exp.Literal.number(max_rows))
    else:
        lim.set("expression", exp.Literal.number(max_rows))
    return done(new, f"Lowered LIMIT {n} to {max_rows}.")
