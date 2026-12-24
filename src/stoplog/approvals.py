"""Cost-aware approval holds.

A held query is written to a file store as a pending request that carries the exact
SQL hash, the cost estimate and the rules that fired. A human approves it out of band
with ``stoplog approvals approve <id>`` (an interactive terminal is required, so an
agent driving a non-interactive shell cannot approve its own request). The agent then
re-sends the same SQL with ``approval_id``. An approval is single-use, bound to the
agent and to the SQL text, and expires.

Single use holds across threads and processes: consuming an approval first creates
``<id>.used`` with ``O_CREAT | O_EXCL``, which exactly one caller can do. A caller that
loses that race is refused. The marker is never removed, so a crash after the claim
leaves the approval used (fail closed), never reusable.

On Windows, replacing or reading a file that another thread has open can raise
``PermissionError`` for a moment, so those steps are retried briefly. The ``.used``
marker, not the JSON status, decides whether an approval is used, so a JSON rewrite
that still fails after the claim does not undo or repeat the single use.
"""

from __future__ import annotations

import getpass
import hashlib
import json
import os
import secrets
import time
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .policy import ApprovalRules


def sql_hash(sql: str) -> str:
    return hashlib.sha256(sql.strip().encode()).hexdigest()


@dataclass
class ApprovalRequest:
    id: str
    sql: str
    sql_sha256: str
    agent_id: str
    session_id: str
    reasons: list[dict]
    estimate: dict
    created_at: float
    expires_at: float
    status: str = "pending"  # pending | approved | denied | used
    decided_by: str | None = None
    decided_at: float | None = None
    note: str | None = None
    tables: list[str] = field(default_factory=list)
    #: The warehouse the query was held for (``Adapter.target``). An approval is only
    #: good there, even when several servers share one approval store.
    target: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


class ApprovalError(Exception):
    pass


# Windows refuses to replace or open a file while another handle has it open without
# FILE_SHARE_DELETE, which a concurrent reader or writer can cause. The conflict is brief.
_SHARING_RETRIES = 50
_SHARING_DELAY_S = 0.01


def _retry_sharing(fn):
    for attempt in range(_SHARING_RETRIES):
        try:
            return fn()
        except PermissionError:
            if attempt == _SHARING_RETRIES - 1:
                raise
            time.sleep(_SHARING_DELAY_S)
    raise AssertionError("unreachable")


class ApprovalStore:
    def __init__(self, rules: ApprovalRules, *, clock=time.time):
        self.rules = rules
        self.dir = Path(rules.store_dir)
        self._clock = clock

    def _path(self, approval_id: str) -> Path:
        if not approval_id.isalnum():
            raise ApprovalError("malformed approval id")
        return self.dir / f"{approval_id}.json"

    def _used_marker(self, approval_id: str) -> Path:
        return self._path(approval_id).with_suffix(".used")

    def _claim(self, approval_id: str) -> bool:
        """Atomically claim an approval for its single use. True for exactly one caller."""
        try:
            fd = os.open(self._used_marker(approval_id), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            return False
        os.close(fd)
        return True

    def _write(self, req: ApprovalRequest) -> None:
        # Owner-only: approval files hold the agent's SQL, and anyone who can write
        # them can approve. (mkdir's mode does not change an existing directory.)
        self.dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        p = self._path(req.id)
        tmp = p.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps(req.to_dict(), indent=2))
        _retry_sharing(lambda: os.replace(tmp, p))

    def get(self, approval_id: str) -> ApprovalRequest:
        p = self._path(approval_id)
        if not p.exists():
            raise ApprovalError(f"approval {approval_id} not found")
        req = ApprovalRequest(**json.loads(_retry_sharing(lambda p=p: p.read_text(encoding="utf-8"))))
        if self._used_marker(approval_id).exists():
            req.status = "used"
        return req

    def create(
        self,
        *,
        sql: str,
        agent_id: str,
        session_id: str,
        reasons: list[dict],
        estimate: dict,
        tables: list[str],
        target: str = "",
    ) -> ApprovalRequest:
        now = self._clock()
        req = ApprovalRequest(
            id=secrets.token_hex(6),
            sql=sql,
            sql_sha256=sql_hash(sql),
            agent_id=agent_id,
            session_id=session_id,
            reasons=reasons,
            estimate=estimate,
            created_at=now,
            expires_at=now + self.rules.ttl_minutes * 60,
            tables=tables,
            target=target,
        )
        self._write(req)
        return req

    def list(self, status: str | None = None) -> list[ApprovalRequest]:
        if not self.dir.exists():
            return []
        out = []
        for p in sorted(self.dir.glob("*.json")):
            try:
                r = ApprovalRequest(**json.loads(_retry_sharing(lambda p=p: p.read_text(encoding="utf-8"))))
            except (ValueError, TypeError):
                continue
            if p.with_suffix(".used").exists():
                r.status = "used"
            if status is None or r.status == status:
                out.append(r)
        return sorted(out, key=lambda r: r.created_at)

    def decide(
        self, approval_id: str, approve: bool, *, by: str | None = None, note: str | None = None
    ) -> ApprovalRequest:
        req = self.get(approval_id)
        if req.status != "pending":
            raise ApprovalError(f"approval {approval_id} is already {req.status}")
        if self._clock() > req.expires_at:
            raise ApprovalError(f"approval {approval_id} has expired")
        req.status = "approved" if approve else "denied"
        req.decided_by = by or getpass.getuser()
        req.decided_at = self._clock()
        req.note = note
        self._write(req)
        return req

    def consume(
        self, approval_id: str, *, sql: str, agent_id: str, target: str = "", mark_used: bool = True
    ) -> ApprovalRequest:
        """Validate an approval and (by default) mark it used. Raises ApprovalError on any mismatch."""
        req = self.get(approval_id)
        if req.status == "pending":
            raise ApprovalError(f"approval {approval_id} is still pending")
        if req.status != "approved":
            raise ApprovalError(f"approval {approval_id} is {req.status}")
        if self._clock() > req.expires_at:
            raise ApprovalError(f"approval {approval_id} has expired")
        if req.sql_sha256 != sql_hash(sql):
            raise ApprovalError("SQL differs from the approved SQL; re-submit for a new approval")
        if req.agent_id != agent_id:
            raise ApprovalError("approval belongs to a different agent")
        if req.target != target:
            raise ApprovalError("approval was given for a different warehouse connection")
        if mark_used:
            if not self._claim(approval_id):
                raise ApprovalError(f"approval {approval_id} is used")
            req.status = "used"
            try:
                self._write(req)
            except OSError:
                # The marker already makes the approval used for every reader (get()
                # checks it first), so a failed status rewrite cannot let it run twice.
                pass
        return req

    def notify(self, req: ApprovalRequest) -> str | None:
        """POST the hold to the webhook. Returns an error string, or None on success."""
        if not self.rules.webhook_url:
            return None
        body = json.dumps({"type": "stoplog.approval_requested", "approval": req.to_dict()}).encode()
        r = urllib.request.Request(self.rules.webhook_url, data=body, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(r, timeout=5) as resp:  # noqa: S310 (operator-configured URL)
                resp.read(1)
            return None
        except Exception as e:  # notification failure never releases a hold
            return f"{type(e).__name__}: {e}"
