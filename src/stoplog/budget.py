"""Running spend budgets per session and per agent.

Spend is *reserved* at the estimate before a query runs, so parallel queries cannot
overrun a budget together, then settled at the actual cost when the warehouse reports
one (BigQuery bytes billed) or kept at the estimate otherwise.

The per-agent budget is shared by every Stoplog process that uses the same state file
(each stdio client starts its own): a reservation takes a file lock, reads the other
processes' spend, and writes its own before the lock is released.
"""

from __future__ import annotations

import contextlib
import json
import os
import secrets
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .adapters.lookups import Charge
from .ast_guard import Finding
from .cost import _sane
from .policy import BudgetRules

#: Longest wait for another process to finish updating the state file.
LOCK_TIMEOUT_S = 10.0

if os.name == "nt":  # pragma: no cover - exercised by the Windows CI job
    import msvcrt

    def _try_lock(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)  # type: ignore[attr-defined]

    def _unlock(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)  # type: ignore[attr-defined]

else:
    import fcntl

    def _try_lock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)


@contextlib.contextmanager
def _file_lock(path: Path):
    """An exclusive lock between processes, released by the OS if the holder dies."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        deadline = time.monotonic() + LOCK_TIMEOUT_S
        while True:
            try:
                _try_lock(fd)
                break
            except OSError as e:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"budget state file is locked by another process ({path})") from e
                time.sleep(0.01)
        try:
            yield
        finally:
            _unlock(fd)
    finally:
        os.close(fd)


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
        self._seen: tuple[int, int, int] | None = None  # the state file's version in memory
        self._load()

    # -- persistence ---------------------------------------------------------
    def _load(self) -> None:
        """Read other processes' spend, if the file changed since this one last did. A
        file that has gone missing keeps the spend in memory."""
        if not self._path or not self._path.exists():
            return
        try:
            st = self._path.stat()
            version = (st.st_ino, st.st_mtime_ns, st.st_size)
            if version == self._seen:
                return
            data = json.loads(self._path.read_text(encoding="utf-8"))
            self._agent = {k: [list(e) for e in v] for k, v in data.get("agents", {}).items()}
            self._seen = version
        except (OSError, ValueError) as e:
            # A corrupt budget file must not reset budgets to zero silently.
            raise RuntimeError(f"budget state file {self._path} is unreadable: {e}") from e

    def _save(self) -> None:
        if not self._path:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"agents": self._agent}), encoding="utf-8")
        os.replace(tmp, self._path)

    def _shared(self):
        """Hold the state file against other processes (nothing to hold without one)."""
        return _file_lock(self._path.with_suffix(".lock")) if self._path else contextlib.nullcontext()

    # -- accounting ----------------------------------------------------------
    def _agent_spend(self, agent_id: str) -> float:
        cutoff = self._clock() - self.rules.agent_window_hours * 3600
        entries = [e for e in self._agent.get(agent_id, []) if e[0] >= cutoff]
        self._agent[agent_id] = entries
        return sum(e[1] for e in entries)

    def snapshot(self, agent_id: str, session_id: str) -> dict:
        with self._lock, self._shared():  # Windows cannot replace a file being read
            self._load()
            return {
                "session_spent_usd": round(self._session.get(session_id, 0.0), 6),
                "session_limit_usd": self.rules.per_session_usd,
                "agent_spent_usd": round(self._agent_spend(agent_id), 6),
                "agent_limit_usd": self.rules.per_agent_usd,
                "agent_window_hours": self.rules.agent_window_hours,
            }

    def check(self, agent_id: str, session_id: str, usd: float) -> Finding | None:
        """Would spending `usd` exceed a budget? Does not reserve."""
        with self._lock, self._shared():  # Windows cannot replace a file being read
            self._load()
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
        with self._lock, self._shared():
            self._load()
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
            with self._shared():
                self._load()
                for e in self._agent.get(res.agent_id, []):
                    if len(e) > 2 and e[2] == res.id:
                        e[1] = actual_usd
                        break
                self._save()


class LookupRefused(RuntimeError):
    """The budget cannot cover a lookup, so it did not run."""


class LookupMeter:
    """Charges the lookups one estimate runs. Each is reserved at its expected cost before
    it starts and settled at its real one; one that fails keeps the expected cost. They
    stay charged whatever happens to the query (explained, held or blocked)."""

    def __init__(self, budgets: BudgetTracker, agent_id: str, session_id: str):
        self._budgets, self._agent_id, self._session_id = budgets, agent_id, session_id
        self.count = 0
        self.usd = 0.0
        self.refused: Finding | None = None

    @contextlib.contextmanager
    def lookup(self, expected_usd: float) -> Iterator[Charge]:
        if not _sane(expected_usd):
            raise ValueError(f"malformed lookup cost: {expected_usd!r}")
        reservation, over = self._budgets.reserve(self._agent_id, self._session_id, expected_usd)
        if over or reservation is None:
            self.refused = over
            raise LookupRefused(over.message if over else "no reservation")
        self.count += 1
        charge = Charge()
        try:
            yield charge
        finally:
            usd = charge.usd if charge.usd is not None and _sane(charge.usd) else expected_usd
            self.usd += usd
            self._budgets.settle(reservation, usd)
