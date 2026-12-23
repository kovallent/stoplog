"""Running spend budgets per session and per agent.

Spend is *reserved* at the estimate before a query runs, so parallel queries cannot
overrun a budget together, then settled at the actual cost when the warehouse reports
one (BigQuery bytes billed) or kept at the estimate otherwise.
"""

from __future__ import annotations

import json
import os
import secrets
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .ast_guard import Finding
from .cost import _sane
from .policy import BudgetRules


@dataclass
class Reservation:
    agent_id: str
    session_id: str
    usd: float
    ts: float
    id: str = ""
    settled: bool = False


class BudgetTracker:
    def __init__(self, rules: BudgetRules, *, clock=time.time):
        self.rules = rules
        self._clock = clock
        self._lock = threading.Lock()
        self._session: dict[str, float] = {}
        # agent_id -> list of [ts, usd, reservation_id] inside the rolling window.
        # State files written before reservation ids existed hold [ts, usd]; those
        # entries still count toward the window but can no longer be settled.
        self._agent: dict[str, list[list[Any]]] = {}
        self._path = Path(rules.state_file) if rules.state_file else None
        self._load()

    # -- persistence ---------------------------------------------------------
    def _load(self) -> None:
        if not self._path or not self._path.exists():
            return
        try:
            data = json.loads(self._path.read_text())
            self._agent = {k: [list(e) for e in v] for k, v in data.get("agents", {}).items()}
        except (OSError, ValueError) as e:
            # A corrupt budget file must not reset budgets to zero silently.
            raise RuntimeError(f"budget state file {self._path} is unreadable: {e}") from e

    def _save(self) -> None:
        if not self._path:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"agents": self._agent}))
        os.replace(tmp, self._path)

    # -- accounting ----------------------------------------------------------
    def _agent_spend(self, agent_id: str) -> float:
        cutoff = self._clock() - self.rules.agent_window_hours * 3600
        entries = [e for e in self._agent.get(agent_id, []) if e[0] >= cutoff]
        self._agent[agent_id] = entries
        return sum(e[1] for e in entries)

    def snapshot(self, agent_id: str, session_id: str) -> dict:
        with self._lock:
            return {
                "session_spent_usd": round(self._session.get(session_id, 0.0), 6),
                "session_limit_usd": self.rules.per_session_usd,
                "agent_spent_usd": round(self._agent_spend(agent_id), 6),
                "agent_limit_usd": self.rules.per_agent_usd,
                "agent_window_hours": self.rules.agent_window_hours,
            }

    def check(self, agent_id: str, session_id: str, usd: float) -> Finding | None:
        """Would spending `usd` exceed a budget? Does not reserve."""
        with self._lock:
            return self._over(agent_id, session_id, usd)

    def _over(self, agent_id: str, session_id: str, usd: float) -> Finding | None:
        s = self._session.get(session_id, 0.0)
        a = self._agent_spend(agent_id)
        r = self.rules
        if r.per_session_usd is not None and s + usd > r.per_session_usd:
            return Finding(
                "session_budget",
                f"Session budget exceeded: spent ${s:,.2f} + estimated ${usd:,.2f} > ${r.per_session_usd:,.2f}.",
            )
        if r.per_agent_usd is not None and a + usd > r.per_agent_usd:
            return Finding(
                "agent_budget",
                f"Agent budget exceeded: ${a:,.2f} spent in the last {r.agent_window_hours:g}h + "
                f"estimated ${usd:,.2f} > ${r.per_agent_usd:,.2f}.",
            )
        return None

    def reserve(self, agent_id: str, session_id: str, usd: float) -> tuple[Reservation | None, Finding | None]:
        """Reserve `usd`, or return a blocking Finding if a budget would be exceeded."""
        with self._lock:
            over = self._over(agent_id, session_id, usd)
            if over:
                return None, over
            now = self._clock()
            rid = secrets.token_hex(8)
            before = self._session.get(session_id)
            entry = [now, usd, rid]
            self._session[session_id] = (before or 0.0) + usd
            self._agent.setdefault(agent_id, []).append(entry)
            try:
                self._save()
            except BaseException:
                # The caller gets no reservation and will not run the query, so undo it.
                if before is None:
                    self._session.pop(session_id, None)
                else:
                    self._session[session_id] = before
                self._agent[agent_id].remove(entry)
                raise
            return Reservation(agent_id, session_id, usd, now, rid), None

    def settle(self, res: Reservation, actual_usd: float | None) -> None:
        """Replace the reserved amount with the actual one (None keeps the estimate).

        An actual figure that is not a finite, non-negative number (NaN, infinity, a
        negative amount or a string from a misbehaving adapter) also keeps the estimate:
        settling to it would erase spend and let an agent past its budget."""
        with self._lock:
            if res.settled:
                return
            res.settled = True
            if actual_usd is None or not _sane(actual_usd):
                return
            delta = actual_usd - res.usd
            self._session[res.session_id] = max(0.0, self._session.get(res.session_id, 0.0) + delta)
            for e in self._agent.get(res.agent_id, []):
                if len(e) > 2 and e[2] == res.id:
                    e[1] = actual_usd
                    break
            self._save()
