"""Typed policy schema (pydantic) and the deterministic decision engine.

A missing policy file is not "no rules": every default below is the strict setting.
Unknown keys, wrong types and contradictory settings are rejected at load time, so an
ambiguous policy can never start a server (fail-closed).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from .ast_guard import READ_KINDS, WRITE_KINDS, Analysis, Finding, GuardRules
from .cost import CostEstimate


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class StatementRules(_Strict):
    allow: list[str] = Field(default_factory=lambda: ["select"])
    #: Allowed write statements still need a human approval unless this is False.
    writes_require_approval: bool = True
    allow_multiple_statements: bool = False

    @field_validator("allow")
    @classmethod
    def _known(cls, v: list[str]) -> list[str]:
        v = [s.lower() for s in v]
        unknown = set(v) - READ_KINDS - WRITE_KINDS
        if unknown:
            raise ValueError(f"unknown statement kinds: {sorted(unknown)}; known: {sorted(READ_KINDS | WRITE_KINDS)}")
        return v


def _check_parts(patterns, most: int, shape: str) -> None:
    """A pattern with more parts than a name can have would never match: a silent no-op."""
    bad = [p for p in patterns if len(p.split(".")) > most or not all(part.strip() for part in p.split("."))]
    if bad:
        raise ValueError(f"names have at most {most} parts, {shape}, none empty (got {bad})")


class TableRules(_Strict):
    allow: list[str] = Field(default_factory=list)
    block: list[str] = Field(default_factory=list)
    #: table glob -> columns; at least one must appear in WHERE (partition pruning).
    required_filters: dict[str, list[str]] = Field(default_factory=dict)
    #: Catalog views that hold sampled column values (Postgres pg_stats, Oracle
    #: histograms, MariaDB column_stats, ...) are blocked unless this is True: they
    #: leak values of every column the identity can read, blocked tables included.
    allow_catalog_statistics: bool = False

    @field_validator("allow", "block", "required_filters")
    @classmethod
    def _at_most_three_parts(cls, v):
        _check_parts(v, 3, "database.schema.table")
        return v


class ColumnRules(_Strict):
    block: list[str] = Field(default_factory=list)

    @field_validator("block")
    @classmethod
    def _qualified(cls, v: list[str]) -> list[str]:
        bad = [c for c in v if "." not in c]
        if bad:
            raise ValueError(f"column rules must be 'table.column' (got {bad})")
        _check_parts(v, 4, "database.schema.table.column")
        return v


DEFAULT_FUNCTION_BLOCK = [
    # DuckDB / local file and network access
    "read_*",
    "glob",
    "parquet_scan",
    "sniff_csv",
    "httpfs_*",
    # Postgres side effects and file access
    "pg_sleep*",
    "pg_terminate_backend",
    "pg_cancel_backend",
    "pg_read_file",
    "pg_read_binary_file",
    "pg_ls_*",
    "pg_stat_file",
    "lo_*",
    "dblink*",
    "set_config",
    # Postgres: queries hidden in strings, locks, notifications, sequences, admin
    "*_to_xml*",
    "*_to_xmlschema",
    "pg_notify",
    "pg_advisory*",
    "pg_try_advisory*",
    "nextval",
    "setval",
    "pg_reload_conf",
    "pg_rotate_logfile",
    "pg_switch_wal",
    "pg_promote",
    "pg_create_*",
    "pg_drop_*",
    "pg_logical_*",
    "pg_replication_*",
    "pg_stat_reset*",
    "pg_file_*",
    "pg_import_*",
    "pg_export_snapshot",
    "pg_log_backend_memory_contexts",
    # Postgres: run a query given as a string (built in, tablefunc, xml2, pgRouting), so
    # they can read any table the identity can
    "ts_stat",
    "ts_rewrite",
    "crosstab*",
    "connectby",
    "xpath_table",
    "pgr_*",
    # Postgres extensions that reach the network or schedule work (pgsql-http, pg_net,
    # pg_cron, and the AWS extensions on RDS and Aurora)
    "http",
    "http_*",
    "net.http_*",
    "cron.*",
    "aws_lambda.*",
    "aws_s3.*",
    "aws_commons.*",
    # ClickHouse: per-row sleeps and the scalar file() reader
    "sleepeachrow",
    "file",
    "catboostevaluate",
    # StarRocks: plan, profile and storage inspection of a query or table given as a string
    "get_query_dump*",
    "get_query_profile",
    "inspect_*",
    "lookup_string",
    # MySQL / MariaDB: named locks and common command-execution UDFs
    "get_lock",
    "release_lock",
    "release_all_locks",
    "master_pos_wait",
    "source_pos_wait",
    "wait_for_executed_gtid_set",
    "master_gtid_wait",
    "sys_exec",
    "sys_eval",
    # Snowflake system functions (SYSTEM$CANCEL_ALL_QUERIES, SYSTEM$WAIT, ...)
    "system$*",
    "get_ddl",
    # Snowflake: links to staged files that work outside the warehouse
    "get_presigned_url",
    "build_scoped_file_url",
    "build_stage_file_url",
    # Oracle packages, matched on the qualified name (DBMS_XMLGEN.GETXML runs a query
    # hidden in a string; UTL_HTTP and the URI types reach the network; DBMS_LOCK and
    # DBMS_SESSION sleep), and XQuery, whose fn:collection("oradb:/...") reads tables
    "dbms_*",
    "*.dbms_*",
    "utl_*",
    "*.utl_*",
    "owa_*",
    "*.owa_*",
    "htp.*",
    "htf.*",
    "*.htp.*",
    "httpuritype",
    "dburitype",
    "xdburitype",
    "*.httpuritype",
    "*.dburitype",
    "*.xdburitype",
    "xmlquery",
    "xmlexists",
    "existsnode",
    # SQL Server: NEXT VALUE FOR advances a sequence; xp_/sp_ procedures in functions
    "next_value_for",
    "xp_*",
    "sp_*",
    "*.xp_*",
    "*.sp_*",
    "openrowset",
    "openquery",
    "opendatasource",
    # Generative AI calls inside SQL: billed per token or per call on top of the scan,
    # so no dry run or EXPLAIN prices them, and one SELECT can call a model once per row.
    # BigQuery AI.* (AI.GENERATE, AI.IF, AI.SCORE, AI.EMBED, ...) and ML.GENERATE_*;
    # BigQuery ObjectRef OBJ.* (OBJ.GET_ACCESS_URL hands out signed read/write URLs);
    # Snowflake Cortex (SNOWFLAKE.CORTEX.*, AI_COMPLETE, AI_FILTER, ...); Databricks
    # ai_query and ai_* functions, and http_request, which calls external endpoints.
    "ai.*",
    "*.ai.*",
    "ai_*",
    "ml.generate_*",
    "*.ml.generate_*",
    "obj.*",
    "*.obj.*",
    "cortex.*",
    "*.cortex.*",
    # Databricks: secret()/try_secret() read secret-scope values (the output redaction
    # matches the whole value, so substring() or hashing leaks it); reflect(),
    # try_reflect() and java_method() call JVM methods.
    "secret",
    "try_secret",
    "reflect",
    "try_reflect",
    "java_method",
    # Environment and secrets
    "getenv",
    "current_setting",
    # Generic
    "sleep",
    "benchmark",
    "load_file",
    "xp_cmdshell",
]


class FunctionRules(_Strict):
    block: list[str] = Field(default_factory=lambda: list(DEFAULT_FUNCTION_BLOCK))
    #: Table-valued functions (FROM f(...)) are blocked unless listed here.
    allow_table_functions: list[str] = Field(default_factory=list)


class LimitRules(_Strict):
    max_rows: int = Field(default=1000, ge=1)
    block_cartesian_joins: bool = True
    allow_recursive_ctes: bool = False
    statement_timeout_seconds: int = Field(default=60, ge=1, le=172800)
    max_concurrent_queries: int = Field(default=4, ge=1)
    max_result_bytes: int = Field(default=1_000_000, ge=1024)


class CostRules(_Strict):
    """Per-query cost gates. USD values are in the warehouse's own currency of account."""

    #: Above this, hold for human approval.
    approval_usd: float | None = Field(default=1.0, ge=0)
    #: Above this, block outright (approval cannot override).
    max_usd: float | None = Field(default=10.0, ge=0)
    approval_bytes: int | None = Field(default=None, ge=0)
    max_bytes: int | None = Field(default=None, ge=0)
    #: With any cost rule set, a query whose cost cannot be estimated is blocked.
    require_estimate: bool = True
    #: Estimates below this accuracy are treated as "unknown" (exact > upper_bound > heuristic).
    min_accuracy: Literal["exact", "upper_bound", "heuristic"] = "heuristic"

    @model_validator(mode="after")
    def _ordered(self) -> CostRules:
        if self.approval_usd is not None and self.max_usd is not None and self.approval_usd > self.max_usd:
            raise ValueError("cost.approval_usd must be <= cost.max_usd")
        if self.approval_bytes is not None and self.max_bytes is not None and self.approval_bytes > self.max_bytes:
            raise ValueError("cost.approval_bytes must be <= cost.max_bytes")
        return self

    @property
    def active(self) -> bool:
        return any(v is not None for v in (self.approval_usd, self.max_usd, self.approval_bytes, self.max_bytes))


class BudgetRules(_Strict):
    """Running spend limits that accumulate across queries."""

    per_session_usd: float | None = Field(default=25.0, ge=0)
    per_agent_usd: float | None = Field(default=100.0, ge=0)
    agent_window_hours: float = Field(default=24.0, gt=0)
    #: JSON file that keeps agent spend across restarts. None = in memory only.
    state_file: str | None = ".stoplog/budgets.json"

    @property
    def active(self) -> bool:
        return self.per_session_usd is not None or self.per_agent_usd is not None


class RoutingRules(_Strict):
    """Send heavy queries to a separate, capped warehouse instead of the default one."""

    heavy_query_usd: float | None = Field(default=None, ge=0)
    heavy_query_bytes: int | None = Field(default=None, ge=0)
    warehouse: str | None = None
    statement_timeout_seconds: int = Field(default=120, ge=1, le=172800)

    @model_validator(mode="after")
    def _needs_target(self) -> RoutingRules:
        if (self.heavy_query_usd is not None or self.heavy_query_bytes is not None) and not self.warehouse:
            raise ValueError("routing.warehouse is required when a routing threshold is set")
        return self

    @property
    def active(self) -> bool:
        return bool(self.warehouse) and (self.heavy_query_usd is not None or self.heavy_query_bytes is not None)


class ApprovalRules(_Strict):
    store_dir: str = ".stoplog/approvals"
    ttl_minutes: int = Field(default=60, ge=1)
    #: Optional URL that receives a JSON notification for each hold (notification only).
    webhook_url: str | None = None


class AuditRules(_Strict):
    path: str = "stoplog-audit.jsonl"
    stderr: bool = False


class Policy(_Strict):
    version: Literal[1] = 1
    statements: StatementRules = Field(default_factory=StatementRules)
    tables: TableRules = Field(default_factory=TableRules)
    columns: ColumnRules = Field(default_factory=ColumnRules)
    functions: FunctionRules = Field(default_factory=FunctionRules)
    limits: LimitRules = Field(default_factory=LimitRules)
    cost: CostRules = Field(default_factory=CostRules)
    budgets: BudgetRules = Field(default_factory=BudgetRules)
    routing: RoutingRules = Field(default_factory=RoutingRules)
    approvals: ApprovalRules = Field(default_factory=ApprovalRules)
    audit: AuditRules = Field(default_factory=AuditRules)

    def guard_rules(self, *, default_catalog: str = "", default_db: str = "") -> GuardRules:
        return GuardRules(
            allowed_kinds=set(self.statements.allow),
            allow_multiple_statements=self.statements.allow_multiple_statements,
            table_allow=list(self.tables.allow),
            table_block=list(self.tables.block),
            column_block=list(self.columns.block),
            function_block=list(self.functions.block),
            allow_table_functions=list(self.functions.allow_table_functions),
            block_cartesian_joins=self.limits.block_cartesian_joins,
            allow_recursive_ctes=self.limits.allow_recursive_ctes,
            allow_catalog_statistics=self.tables.allow_catalog_statistics,
            required_filters={k: list(v) for k, v in self.tables.required_filters.items()},
            default_catalog=default_catalog,
            default_db=default_db,
        )

    def fingerprint(self) -> str:
        return hashlib.sha256(json.dumps(self.model_dump(), sort_keys=True).encode()).hexdigest()[:16]


class PolicyError(ValueError):
    pass


class _UniqueKeyLoader(yaml.SafeLoader):
    """YAML keeps the last of two equal keys, so a second ``tables:`` section would
    silently drop the rules in the first one. Refuse the file instead."""

    def construct_mapping(self, node, deep=False):
        seen = set()
        for key_node, _ in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                continue
            key = self.construct_object(key_node, deep=True)
            if key in seen:
                raise yaml.constructor.ConstructorError(
                    None, None, f"duplicate key {key!r}; the earlier one would be ignored", key_node.start_mark
                )
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def load_yaml(path: str | Path):
    """The policy file's YAML, refusing duplicate keys."""
    return yaml.load(Path(path).read_text(encoding="utf-8-sig"), Loader=_UniqueKeyLoader)  # noqa: S506  # a SafeLoader


def load_policy(path: str | Path | None) -> Policy:
    """Load and validate a policy. Any problem raises PolicyError (never a partial policy)."""
    if path is None:
        return Policy()
    p = Path(path)
    try:
        raw = load_yaml(p) or {}
    except (OSError, yaml.YAMLError) as e:
        raise PolicyError(f"cannot read policy {p}: {e}") from e
    if not isinstance(raw, dict):
        raise PolicyError(f"policy {p} must be a YAML mapping")
    raw.pop("connection", None)  # connection settings live beside the policy; see config.py
    try:
        return Policy.model_validate(raw)
    except ValidationError as e:
        raise PolicyError(f"invalid policy {p}:\n{e}") from e


# ---------------------------------------------------------------------------
# Decisions
# ---------------------------------------------------------------------------


class Action(str, Enum):  # noqa: UP042  # StrEnum would change str(Action.X)
    ALLOW = "allow"
    REWRITE = "rewrite"  # allowed, with a changed SQL text
    ROUTE = "route"  # allowed, on the capped heavy-query warehouse
    HOLD = "hold"  # waits for a human approval
    BLOCK = "block"


_ACCURACY_RANK = {"exact": 3, "upper_bound": 2, "heuristic": 1}


@dataclass
class Decision:
    action: Action
    reasons: list[Finding] = field(default_factory=list)
    sql: str = ""  # the SQL that would run (possibly rewritten)
    warehouse: str | None = None  # set when routed
    timeout_seconds: int | None = None

    @property
    def allowed(self) -> bool:
        return self.action in (Action.ALLOW, Action.REWRITE, Action.ROUTE)


def static_decision(policy: Policy, analysis: Analysis) -> Decision | None:
    """Return a BLOCK decision for any AST finding, else None."""
    blocks = [f for f in analysis.findings if f.severity == "block"]
    if blocks:
        return Decision(Action.BLOCK, blocks, analysis.sql)
    return None


def cost_decision(
    policy: Policy,
    analysis: Analysis,
    estimate: CostEstimate | None,
    *,
    sql: str,
    rewritten: bool,
    approved: bool = False,
    can_route: bool = True,
) -> Decision:
    """Combine cost caps, approval thresholds, write approvals and routing.

    Budgets are applied separately (they need running state); see budget.py.
    """
    reasons: list[Finding] = []
    cost = policy.cost
    timeout = policy.limits.statement_timeout_seconds

    usable = (
        estimate is not None
        and estimate.ok
        and (_ACCURACY_RANK[estimate.accuracy] >= _ACCURACY_RANK[cost.min_accuracy])
    )
    needs_estimate = cost.active or policy.budgets.active or policy.routing.active
    if needs_estimate and not usable:
        if cost.require_estimate or policy.budgets.active:
            why = estimate.error if estimate is not None and estimate.error else "no usable cost estimate"
            return Decision(
                Action.BLOCK,
                [Finding("no_estimate", f"Cost rules are active but {why}; blocked (fail-closed).")],
                sql,
            )

    usd = estimate.usd if usable and estimate is not None else None
    nbytes = estimate.bytes if usable and estimate is not None else None

    def over(value: float | int | None, limit: float | int | None) -> bool:
        return value is not None and limit is not None and value > limit

    if over(usd, cost.max_usd):
        return Decision(
            Action.BLOCK,
            [Finding("max_usd", f"Estimated ${usd:,.2f} exceeds the per-query cap ${cost.max_usd:,.2f}.")],
            sql,
        )
    if over(nbytes, cost.max_bytes):
        return Decision(
            Action.BLOCK,
            [
                Finding(
                    "max_bytes", f"Estimated scan {_fmt_bytes(nbytes)} exceeds the cap {_fmt_bytes(cost.max_bytes)}."
                )
            ],
            sql,
        )

    hold: list[Finding] = []
    if over(usd, cost.approval_usd):
        hold.append(
            Finding("approval_usd", f"Estimated ${usd:,.2f} is above the approval threshold ${cost.approval_usd:,.2f}.")
        )
    if over(nbytes, cost.approval_bytes):
        hold.append(
            Finding(
                "approval_bytes",
                f"Estimated scan {_fmt_bytes(nbytes)} is above the approval threshold {_fmt_bytes(cost.approval_bytes)}.",
            )
        )
    writes = analysis.kinds & WRITE_KINDS
    if writes and policy.statements.writes_require_approval:
        hold.append(Finding("write_approval", f"Write statement ({', '.join(sorted(writes))}) requires approval."))
    if hold and not approved:
        return Decision(Action.HOLD, hold, sql)
    reasons.extend(Finding(f.rule, f.message + " Approved.", "info") for f in hold)

    routing = policy.routing
    if routing.active and (over(usd, routing.heavy_query_usd) or over(nbytes, routing.heavy_query_bytes)):
        if not can_route:
            return Decision(
                Action.BLOCK,
                [
                    Finding(
                        "route_unsupported",
                        "Query must be routed to the capped warehouse, but this adapter cannot route; blocked.",
                    )
                ],
                sql,
            )
        reasons.append(Finding("routed", f"Heavy query routed to capped warehouse '{routing.warehouse}'.", "info"))
        return Decision(
            Action.ROUTE, reasons, sql, warehouse=routing.warehouse, timeout_seconds=routing.statement_timeout_seconds
        )

    return Decision(Action.REWRITE if rewritten else Action.ALLOW, reasons, sql, timeout_seconds=timeout)


def _fmt_bytes(n: int | float | None) -> str:
    if n is None:
        return "?"
    n = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if abs(n) < 1024 or unit == "PiB":
            return f"{n:,.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return f"{n:.1f} PiB"
