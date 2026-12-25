"""The governed execution path: inspect -> rewrite -> estimate -> decide -> audit -> execute.

Invariants enforced here:
- Fail closed: any exception anywhere in the path becomes a BLOCK, never an execution.
- Deterministic: no LLM, no randomness in decisions.
- Audit everything: a record is written for every request before anything is returned,
  and for allowed queries a decision record is written *before* execution. If the
  audit write fails, the query is not executed and no rows are returned.
"""

from __future__ import annotations

import json
import re
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from .adapters.base import Adapter, QueryResult
from .adapters.lookups import metered
from .approvals import ApprovalError, ApprovalStore
from .ast_guard import Analysis, Finding, analyze, enforce_limit
from .audit import AuditError, AuditLog
from .budget import BudgetTracker, LookupMeter
from .cost import CostEstimate
from .policy import Action, Decision, Policy, cost_decision, static_decision

#: How long a request waits for a free estimate slot before it is refused.
ESTIMATE_WAIT_S = 30.0


@dataclass
class Outcome:
    query_id: str
    status: str  # allowed | rewritten | routed | held | blocked | error
    original_sql: str
    sql: str
    reasons: list[dict] = field(default_factory=list)
    estimate: dict | None = None
    result: QueryResult | None = None
    approval_id: str | None = None
    warehouse: str | None = None
    budget: dict | None = None
    lookups: dict | None = None  # charged pricing lookups: count and usd
    notes: list[str] = field(default_factory=list)
    guard_ms: float = 0.0
    estimate_ms: float = 0.0
    execute_ms: float = 0.0
    executed: bool = False

    def to_dict(self, *, include_rows: bool = True) -> dict[str, Any]:
        d: dict[str, Any] = {
            "query_id": self.query_id,
            "status": self.status,
            "sql": self.sql,
        }
        if self.sql != self.original_sql:
            d["original_sql"] = self.original_sql
        for k in ("reasons", "estimate", "approval_id", "warehouse", "budget", "lookups", "notes"):
            v = getattr(self, k)
            if v:
                d[k] = v
        if self.result is not None and include_rows:
            d["columns"] = self.result.columns
            d["rows"] = self.result.rows
            d["row_count"] = len(self.result.rows)
            d["truncated"] = self.result.truncated
        return d


def _backstop(e: CostEstimate | None) -> int | None:
    """Hard byte ceiling for the real job: the estimate plus 20% and 10 MiB of slack.
    Only for estimates that bound the bill from above (exact or upper_bound). Where
    the adapter reports an upper bound on bytes billed (BigQuery's 10 MB minimum per
    referenced table), the ceiling starts from that."""
    if e is None or e.bytes is None or e.accuracy not in ("exact", "upper_bound"):
        return None
    base = max(int(e.bytes), int((e.details or {}).get("billed_bytes_upper") or 0))
    return int(base * 1.2) + 10 * 1024**2


def _estimate_dict(e: CostEstimate | None) -> dict | None:
    return e.to_dict() if e is not None else None


class Guard:
    def __init__(
        self,
        policy: Policy,
        adapter: Adapter,
        *,
        audit: AuditLog | None = None,
        budgets: BudgetTracker | None = None,
        approvals: ApprovalStore | None = None,
    ):
        self.policy = policy
        self.adapter = adapter
        self.audit = audit or AuditLog(policy.audit.path, stderr=policy.audit.stderr)
        self.budgets = budgets or BudgetTracker(policy.budgets)
        self.approvals = approvals or ApprovalStore(policy.approvals)
        self.rules = policy.guard_rules(default_catalog=adapter.default_catalog, default_db=adapter.default_db)
        self._slots = threading.BoundedSemaphore(policy.limits.max_concurrent_queries)
        #: Estimates run queries of their own on some warehouses (EXPLAIN, capped lookups),
        #: so they are limited too, apart from the slots that run agents' queries.
        self._estimate_slots = threading.BoundedSemaphore(policy.limits.max_concurrent_queries)
        self._fingerprint = policy.fingerprint()
        analyze("SELECT 1", adapter.dialect, self.rules)  # warm sqlglot's dialect caches

    # ------------------------------------------------------------------
    def _audit(
        self,
        event: str,
        o: Outcome,
        *,
        agent_id: str,
        session_id: str,
        user: str | None,
        tool: str,
        analysis: Analysis | None,
        **extra: Any,
    ) -> None:
        self.audit.write(
            event,
            query_id=o.query_id,
            tool=tool,
            agent_id=agent_id,
            session_id=session_id,
            user=user,
            adapter=self.adapter.name,
            policy=self._fingerprint,
            decision=o.status,
            raw_sql=o.original_sql,
            rewritten_sql=o.sql if o.sql != o.original_sql else None,
            reasons=o.reasons or None,
            tables=sorted({t.qualified for t in analysis.tables}) if analysis else None,
            statement_kinds=sorted(analysis.kinds) if analysis else None,
            estimate=o.estimate,
            approval_id=o.approval_id,
            warehouse=o.warehouse,
            budget=o.budget,
            lookups=o.lookups,
            guard_ms=round(o.guard_ms, 3),
            estimate_ms=round(o.estimate_ms, 3) if o.estimate_ms else None,
            **extra,
        )

    def _finish(self, o: Outcome, status: str, reasons: list[Finding] | None = None) -> Outcome:
        o.status = status
        if reasons:
            o.reasons.extend(f.to_dict() for f in reasons)
        return o

    # ------------------------------------------------------------------
    def run(
        self,
        sql: str,
        *,
        agent_id: str,
        session_id: str,
        user: str | None = None,
        approval_id: str | None = None,
        execute: bool = True,
        tool: str = "query",
        purpose: str | None = None,
    ) -> Outcome:
        """Govern one SQL request. With execute=False this is a dry check (explain).

        Never raises: whatever fails, the caller gets an Outcome with no rows unless the
        query ran and every record about it was written."""
        o = Outcome(
            query_id=uuid.uuid4().hex,
            status="error",
            original_sql=sql if isinstance(sql, str) else repr(sql),
            sql=sql if isinstance(sql, str) else "",
        )
        try:
            return self._govern(
                o,
                sql,
                agent_id=agent_id,
                session_id=session_id,
                user=user,
                approval_id=approval_id,
                execute=execute,
                tool=tool,
                purpose=purpose,
            )
        except Exception as e:  # a failure inside the failure handling itself
            o.result = None
            if o.status not in ("blocked", "error"):
                o.status = "error" if o.executed else "blocked"
            o.reasons.append({"rule": "error", "message": f"{type(e).__name__}: {e}", "severity": "block"})
            try:
                self.audit.write(
                    "error",
                    query_id=o.query_id,
                    tool=tool,
                    agent_id=agent_id,
                    session_id=session_id,
                    decision=o.status,
                    reasons=o.reasons,
                )
            except Exception as ae:
                o.reasons.append({"rule": "audit", "message": str(ae), "severity": "block"})
            return o

    def _refund(self, reservation: Any, o: Outcome) -> None:
        """Release a reservation for a query that never started. A failure here leaves
        the estimate counted, which is the safe direction, and is noted."""
        try:
            self.budgets.settle(reservation, 0.0)
        except Exception as e:
            o.notes.append(f"Budget refund failed; the estimate stays counted: {type(e).__name__}: {e}")

    def _govern(
        self,
        o: Outcome,
        sql: str,
        *,
        agent_id: str,
        session_id: str,
        user: str | None,
        approval_id: str | None,
        execute: bool,
        tool: str,
        purpose: str | None,
    ) -> Outcome:
        analysis: Analysis | None = None
        ctx: dict[str, Any] = dict(agent_id=agent_id, session_id=session_id, user=user, tool=tool)
        reservation = None
        started = False
        try:
            t0 = time.perf_counter()
            analysis = analyze(sql, self.adapter.dialect, self.rules)
            blocked = static_decision(self.policy, analysis)
            if blocked:
                o.guard_ms = (time.perf_counter() - t0) * 1000
                self._finish(o, "blocked", blocked.reasons)
                self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                return o

            run_sql = sql
            rewritten = False
            if analysis.is_read_only:
                rw = enforce_limit(analysis, self.policy.limits.max_rows)
                if rw.error:
                    o.guard_ms = (time.perf_counter() - t0) * 1000
                    self._finish(o, "blocked", [Finding("limit", rw.error)])
                    self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                    return o
                run_sql, rewritten = rw.sql, rw.changed
                o.notes.extend(rw.notes)
            o.sql = run_sql
            o.guard_ms = (time.perf_counter() - t0) * 1000

            approved = False
            if approval_id:
                o.approval_id = approval_id
                try:
                    self.approvals.consume(
                        approval_id, sql=run_sql, agent_id=agent_id, target=self.adapter.target, mark_used=False
                    )
                    approved = True
                except ApprovalError as e:
                    self._finish(o, "blocked", [Finding("approval", str(e))])
                    self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                    return o

            # Pre-flight estimate
            estimate: CostEstimate | None = None
            if self.policy.cost.active or self.policy.budgets.active or self.policy.routing.active:
                t1 = time.perf_counter()
                if not self._estimate_slots.acquire(timeout=ESTIMATE_WAIT_S):
                    self._finish(
                        o,
                        "blocked",
                        [
                            Finding(
                                "concurrency",
                                f"More than {self.policy.limits.max_concurrent_queries} concurrent estimates; retry later.",
                            )
                        ],
                    )
                    self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                    return o
                meter = LookupMeter(self.budgets, agent_id, session_id) if self.policy.budgets.active else None
                try:
                    with metered(meter):
                        estimate = self.adapter.estimate(run_sql)
                except Exception as e:  # adapters should not raise, but fail closed if they do
                    estimate = CostEstimate.failed(self.adapter.name, f"{type(e).__name__}: {e}")
                finally:
                    self._estimate_slots.release()
                o.estimate_ms = (time.perf_counter() - t1) * 1000
                o.estimate = _estimate_dict(estimate)
                if meter and meter.count:
                    o.lookups = {"count": meter.count, "usd": round(meter.usd, 6)}
                refused = meter.refused if meter else None
                if refused and not estimate.error:
                    o.notes.append("No budget was left for a pricing lookup, so the estimate is less precise.")
                if estimate.error:
                    self._finish(
                        o,
                        "blocked",
                        [
                            *([Finding(refused.rule, f"Pricing lookup refused. {refused.message}")] if refused else []),
                            Finding(
                                "dry_run_error", f"Pre-flight dry run failed; blocked (fail-closed): {estimate.error}"
                            ),
                        ],
                    )
                    self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                    return o
                if analysis.is_read_only and estimate.statement_type and estimate.statement_type.upper() != "SELECT":
                    self._finish(
                        o,
                        "blocked",
                        [
                            Finding(
                                "statement_type",
                                f"Warehouse reports statement type {estimate.statement_type}, not SELECT.",
                            )
                        ],
                    )
                    self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                    return o

            decision: Decision = cost_decision(
                self.policy,
                analysis,
                estimate,
                sql=run_sql,
                rewritten=rewritten,
                approved=approved,
                can_route=self.adapter.supports_routing,
            )
            if decision.action == Action.ROUTE and estimate is not None:
                # The estimate priced the default warehouse. Re-price it for the routing
                # warehouse (its own type and size) and decide again on that figure.
                try:
                    if not decision.warehouse:
                        raise ValueError("the routing decision names no warehouse")
                    routed = self.adapter.estimate_on_warehouse(estimate, decision.warehouse)
                except Exception as e:
                    routed = CostEstimate.failed(self.adapter.name, f"{type(e).__name__}: {e}")
                if not isinstance(routed, CostEstimate) or routed.error or not routed.ok:
                    why = routed.error if isinstance(routed, CostEstimate) and routed.error else "no usable estimate"
                    self._finish(
                        o,
                        "blocked",
                        [
                            Finding(
                                "dry_run_error", f"Could not price the routing warehouse; blocked (fail-closed): {why}"
                            )
                        ],
                    )
                    self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                    return o
                if routed is not estimate:
                    if estimate.usd is not None and (routed.usd is None or routed.usd < estimate.usd):
                        routed = CostEstimate(
                            bytes=routed.bytes,
                            usd=estimate.usd,
                            accuracy=routed.accuracy,
                            source=routed.source,
                            details=routed.details,
                            statement_type=routed.statement_type,
                        )
                    estimate = routed
                    o.estimate = _estimate_dict(estimate)
                    decision = cost_decision(
                        self.policy,
                        analysis,
                        estimate,
                        sql=run_sql,
                        rewritten=rewritten,
                        approved=approved,
                        can_route=self.adapter.supports_routing,
                    )
            o.budget = self.budgets.snapshot(agent_id, session_id) if self.policy.budgets.active else None

            if decision.action == Action.BLOCK:
                self._finish(o, "blocked", decision.reasons)
                self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                return o

            if decision.action == Action.HOLD:
                # Do not ask a human to approve something the budget would refuse anyway.
                if self.policy.budgets.active and estimate is not None and estimate.usd is not None:
                    over = self.budgets.check(agent_id, session_id, estimate.usd)
                    if over:
                        self._finish(o, "blocked", [over])
                        self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                        return o
                self._finish(o, "held", decision.reasons)
                if execute:
                    req = self.approvals.create(
                        sql=run_sql,
                        agent_id=agent_id,
                        session_id=session_id,
                        reasons=o.reasons,
                        estimate=o.estimate or {},
                        tables=sorted({t.qualified for t in analysis.tables}),
                        target=self.adapter.target,
                    )
                    o.approval_id = req.id
                    err = self.approvals.notify(req)
                    if err:
                        o.notes.append(f"Approval webhook failed: {err}")
                    o.notes.append(
                        f"Held for human approval. A person must run `stoplog approvals approve {req.id}`; "
                        f"then re-send the same SQL with approval_id='{req.id}'."
                    )
                self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                return o

            status = {Action.ALLOW: "allowed", Action.REWRITE: "rewritten", Action.ROUTE: "routed"}[decision.action]
            o.reasons.extend(f.to_dict() for f in decision.reasons)
            o.warehouse = decision.warehouse
            if decision.action == Action.ROUTE and rewritten:
                o.notes.append("Query was also rewritten.")

            if not execute:
                o.status = status
                o.notes.append("Not executed (explain only).")
                self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                return o

            # Budgets: reserve the estimate before running.
            if self.policy.budgets.active:
                usd = estimate.usd if estimate is not None else None
                if usd is None:
                    self._finish(
                        o,
                        "blocked",
                        [Finding("no_estimate", "Budgets are active but the estimate has no USD value; blocked.")],
                    )
                    self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                    return o
                reservation, over = self.budgets.reserve(agent_id, session_id, usd)
                if over:
                    self._finish(o, "blocked", [over])
                    self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                    return o

            if not self._slots.acquire(blocking=False):
                if reservation:
                    self._refund(reservation, o)
                self._finish(
                    o,
                    "blocked",
                    [
                        Finding(
                            "concurrency",
                            f"More than {self.policy.limits.max_concurrent_queries} concurrent queries; retry later.",
                        )
                    ],
                )
                self._audit("query", o, analysis=analysis, purpose=purpose, **ctx)
                return o
            try:
                if approved and approval_id:
                    self.approvals.consume(
                        approval_id, sql=run_sql, agent_id=agent_id, target=self.adapter.target, mark_used=True
                    )
                o.status = status
                # Audit BEFORE execution. If this fails, nothing runs.
                self._audit("decision", o, analysis=analysis, purpose=purpose, **ctx)
                t2 = time.perf_counter()
                started = True
                result = self.adapter.execute(
                    run_sql,
                    timeout_seconds=decision.timeout_seconds or self.policy.limits.statement_timeout_seconds,
                    max_rows=self.policy.limits.max_rows,
                    warehouse=decision.warehouse,
                    tags={"stoplog_query_id": o.query_id, "agent_id": agent_id, "session_id": session_id},
                    max_bytes_billed=_backstop(estimate),
                )
                o.execute_ms = (time.perf_counter() - t2) * 1000
                o.executed = True
            finally:
                self._slots.release()

            if reservation:
                self.budgets.settle(reservation, result.actual_usd)
                o.budget = self.budgets.snapshot(agent_id, session_id)
            self._truncate(result)
            o.result = result
            self._audit(
                "result",
                o,
                analysis=analysis,
                purpose=purpose,
                rows_returned=len(result.rows),
                truncated=result.truncated,
                actual_bytes=result.actual_bytes,
                actual_usd=result.actual_usd,
                warehouse_query_id=result.query_id,
                execute_ms=round(o.execute_ms, 3),
                **ctx,
            )
            return o

        except AuditError as e:
            # Never return data that was not audited.
            if reservation and not started:
                self._refund(reservation, o)
            o.result = None
            o.status = "error"
            o.reasons.append({"rule": "audit", "message": str(e), "severity": "block"})
            return o
        except Exception as e:
            # A query that never started is refunded; one that started (even if it
            # timed out) keeps its estimated spend, because the warehouse bills it.
            if reservation and not started:
                self._refund(reservation, o)
            o.result = None
            o.status = "error" if started else "blocked"
            o.reasons.append({"rule": "error", "message": f"{type(e).__name__}: {e}", "severity": "block"})
            try:
                self._audit("result" if started else "query", o, analysis=analysis, purpose=purpose, **ctx)
            except AuditError as ae:
                o.reasons.append({"rule": "audit", "message": str(ae), "severity": "block"})
            return o

    def _truncate(self, result: QueryResult) -> None:
        """Keep results inside the agent's context budget. The row cap is applied here
        too, so an adapter that ignores max_rows cannot return more."""
        if (
            not isinstance(result, QueryResult)
            or not isinstance(result.rows, list)
            or not isinstance(result.columns, list)
        ):
            raise TypeError(f"adapter returned a malformed result: {type(result).__name__}")
        if len(result.rows) > self.policy.limits.max_rows:
            result.rows = result.rows[: self.policy.limits.max_rows]
            result.truncated = True
        limit = self.policy.limits.max_result_bytes
        size = 0
        for i, row in enumerate(result.rows):
            size += len(json.dumps(row, default=str))
            if size > limit:
                result.rows = result.rows[:i]
                result.truncated = True
                break

    # ------------------------------------------------------------------
    def list_tables(self, *, agent_id: str, session_id: str) -> list[dict]:
        """Tables visible under policy (blocked tables are hidden). Audited."""
        from .ast_guard import TableRef, _any_match

        out = []
        try:
            tables = self.adapter.list_tables()
        except Exception as e:
            self.audit.write(
                "list_tables",
                tool="list_tables",
                agent_id=agent_id,
                session_id=session_id,
                adapter=self.adapter.name,
                decision="error",
                error=f"{type(e).__name__}: {e}",
            )
            raise
        for t in tables:
            ref = TableRef(name=t["name"], db=t.get("schema", ""), catalog=t.get("database", ""))
            if _any_match(ref, self.rules.table_block, self.rules, unknown_matches=True):
                continue
            if self.rules.table_allow and not _any_match(
                ref, self.rules.table_allow, self.rules, unknown_matches=False
            ):
                continue
            out.append(t)
        self.audit.write(
            "list_tables",
            tool="list_tables",
            agent_id=agent_id,
            session_id=session_id,
            adapter=self.adapter.name,
            returned=len(out),
        )
        return out

    def describe_table(self, table: str, *, agent_id: str, session_id: str) -> list[dict] | str:
        """Columns for a table, honouring table and column rules. Audited."""
        import fnmatch

        import sqlglot
        from sqlglot import exp

        from .ast_guard import _blocked_columns_for, _table_ref

        t = None
        if re.fullmatch(r"[A-Za-z_][\w$]*(\.[A-Za-z_][\w$]*){0,2}", table or ""):
            try:
                t = sqlglot.parse_one(f"SELECT 1 FROM {table}", read=self.adapter.dialect).find(exp.Table)
            except Exception:
                t = None
        if t is None or not isinstance(t.this, exp.Identifier):
            self.audit.write(
                "describe_table",
                tool="describe_table",
                agent_id=agent_id,
                session_id=session_id,
                table=table,
                decision="blocked",
            )
            return "Invalid table name."
        ref = _table_ref(t)
        a = analyze(f"SELECT 1 FROM {table}", self.adapter.dialect, self.rules)
        bad = [f for f in a.findings if f.severity == "block" and f.rule.startswith("table")]
        if bad:
            self.audit.write(
                "describe_table",
                tool="describe_table",
                agent_id=agent_id,
                session_id=session_id,
                table=table,
                decision="blocked",
            )
            return bad[0].message
        hidden = _blocked_columns_for(ref, self.rules)
        try:
            described = self.adapter.describe_table(ref.qualified)
        except Exception as e:
            self.audit.write(
                "describe_table",
                tool="describe_table",
                agent_id=agent_id,
                session_id=session_id,
                table=table,
                decision="error",
                error=f"{type(e).__name__}: {e}",
            )
            raise
        cols = [c for c in described if not any(fnmatch.fnmatchcase(c["name"].lower(), h.lower()) for h in hidden)]
        self.audit.write(
            "describe_table",
            tool="describe_table",
            agent_id=agent_id,
            session_id=session_id,
            table=table,
            decision="allowed",
            hidden_columns=len(hidden) or None,
        )
        return cols
