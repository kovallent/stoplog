"""`stoplog` command line.

stoplog demo                         30-second local tour (DuckDB, no credentials)
stoplog init [--path policies.yaml]  write a starter policy
stoplog check "SQL" [--policy F]     decide without executing (static + dry run)
stoplog run "SQL" [--policy F]       govern and execute one query
stoplog serve [--policy F]           run the governed MCP server (stdio or HTTP)
stoplog doctor [--policy F]          validate the policy and connection safety
stoplog approvals list|show|approve|deny
stoplog bench [--corpus F]           run the dangerous-SQL benchmark
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import sys
from pathlib import Path

from . import __version__


def _guard(args):
    from .config import build_adapter, load_connection
    from .engine import Guard
    from .policy import load_policy

    policy = load_policy(args.policy)
    conn = load_connection(args.policy)
    adapter = build_adapter(conn)
    adapter.preflight()
    return Guard(policy, adapter)


def _identity(args) -> tuple[str, str]:
    agent = getattr(args, "agent", None) or os.environ.get("STOPLOG_AGENT_ID") or f"cli:{getpass.getuser()}"
    session = getattr(args, "session", None) or os.environ.get("STOPLOG_SESSION_ID") or f"cli-{os.getpid()}"
    return agent, session


def cmd_demo(args) -> int:
    from .demo import run_demo

    return run_demo(args.workdir)


def cmd_init(args) -> int:
    src = Path(__file__).with_name("policies.example.yaml")
    dst = Path(args.path)
    if dst.exists() and not args.force:
        print(f"{dst} exists; use --force to overwrite", file=sys.stderr)
        return 1
    dst.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")
    print(f"wrote {dst}")
    return 0


def cmd_check_or_run(args, execute: bool) -> int:
    guard = _guard(args)
    agent, session = _identity(args)
    o = guard.run(
        args.sql,
        agent_id=agent,
        session_id=session,
        approval_id=getattr(args, "approval_id", None),
        execute=execute,
        tool="cli.run" if execute else "cli.check",
    )
    print(json.dumps(o.to_dict(), indent=2, default=str))
    return 0 if o.status in ("allowed", "rewritten", "routed") else 2


def cmd_serve(args) -> int:
    from .mcp_server import HTTPAuthError, serve

    try:
        serve(args.policy, transport=args.transport, host=args.host, port=args.port, agent_id=args.agent)
    except HTTPAuthError as e:
        print(f"stoplog: {e}", file=sys.stderr)
        return 2
    return 0


def cmd_doctor(args) -> int:
    from .config import build_adapter, load_connection
    from .policy import load_policy

    policy = load_policy(args.policy)
    print(f"policy OK (fingerprint {policy.fingerprint()})")
    print(f"  statements allowed: {policy.statements.allow}")
    print(f"  max rows {policy.limits.max_rows}, timeout {policy.limits.statement_timeout_seconds}s")
    print(
        f"  cost: approval >${policy.cost.approval_usd}, block >${policy.cost.max_usd}; budgets: session ${policy.budgets.per_session_usd}, agent ${policy.budgets.per_agent_usd}/{policy.budgets.agent_window_hours:g}h"
    )
    print(f"  audit: {policy.audit.path}")
    conn = load_connection(args.policy)
    adapter = build_adapter(conn)
    for w in adapter.preflight():
        print(f"  warning: {w}")
    print(f"connection OK ({adapter.name}, routing {'supported' if adapter.supports_routing else 'not supported'})")
    print("Reminder: give agents no other warehouse credentials; Stoplog v0.1 governs only what goes through it.")
    return 0


def _one_line(text: str) -> str:
    """Agent text for a listing: one line, with no character that could draw a fake row
    or reorder the text."""
    text = " ".join(text.split())
    return "".join(c if c.isprintable() else f"\\u{ord(c):04x}" for c in text)


def cmd_approvals(args) -> int:
    from .approvals import ApprovalError, ApprovalStore
    from .policy import load_policy

    policy = load_policy(args.policy)
    store = ApprovalStore(policy.approvals)
    if args.action == "list":
        reqs = store.list(None if args.all else "pending")
        if not reqs:
            print("no pending approvals")
        for r in reqs:
            usd = r.estimate.get("usd")
            print(
                f"{r.id}  {r.status:8}  agent={r.agent_id}  est={f'${usd:.2f}' if usd is not None else '?'} ({r.estimate.get('accuracy', '?')})  {_one_line(r.sql)[:80]}"
            )
        return 0
    if not args.id:
        print("approval id required", file=sys.stderr)
        return 1
    try:
        r = store.get(args.id)
    except ApprovalError as e:
        print(e, file=sys.stderr)
        return 1
    if args.action == "show":
        print(json.dumps(r.to_dict(), indent=2))
        return 0
    # approve / deny: a human at an interactive terminal must confirm.
    print(
        json.dumps(
            {"warehouse": r.target, "sql": r.sql, "estimate": r.estimate, "reasons": r.reasons, "agent": r.agent_id},
            indent=2,
        )
    )
    if not sys.stdin.isatty():
        print(
            "refusing: approvals need an interactive terminal, so an agent cannot approve its own query.",
            file=sys.stderr,
        )
        return 1
    answer = input(f"Type the approval id to {args.action}: ").strip()
    if answer != r.id:
        print("not confirmed", file=sys.stderr)
        return 1
    try:
        r = store.decide(r.id, args.action == "approve", note=args.note)
    except ApprovalError as e:
        print(e, file=sys.stderr)
        return 1
    print(f"{r.id} {r.status} by {r.decided_by}")
    return 0


def cmd_bench(args) -> int:
    from .bench import run_bench

    return run_bench(args.corpus, verbose=args.verbose)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="stoplog", description="Fail-closed MCP gateway with cost guardrails for AI agents on data warehouses."
    )
    p.add_argument("--version", action="version", version=f"stoplog {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("demo", help="run the local DuckDB demo")
    s.add_argument("--workdir", default=".stoplog/demo")
    s.set_defaults(fn=cmd_demo)

    s = sub.add_parser("init", help="write a starter policy file")
    s.add_argument("--path", default="policies.yaml")
    s.add_argument("--force", action="store_true")
    s.set_defaults(fn=cmd_init)

    for name, execute in (("check", False), ("run", True)):
        s = sub.add_parser(name, help=("decide without executing" if not execute else "govern and execute one query"))
        s.add_argument("sql")
        s.add_argument("--policy", default=os.environ.get("STOPLOG_POLICY"))
        s.add_argument("--agent")
        s.add_argument("--session")
        if execute:
            s.add_argument("--approval-id")
        s.set_defaults(fn=lambda a, e=execute: cmd_check_or_run(a, e))

    s = sub.add_parser("serve", help="run the governed MCP server")
    s.add_argument("--policy", default=os.environ.get("STOPLOG_POLICY"))
    s.add_argument("--transport", choices=["stdio", "streamable-http"], default="stdio")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8765)
    s.add_argument("--agent", default=os.environ.get("STOPLOG_AGENT_ID"), help="agent id recorded in audit and budgets")
    s.set_defaults(fn=cmd_serve)

    s = sub.add_parser("doctor", help="validate policy and connection safety")
    s.add_argument("--policy", default=os.environ.get("STOPLOG_POLICY"))
    s.set_defaults(fn=cmd_doctor)

    s = sub.add_parser("approvals", help="review held queries")
    s.add_argument("action", choices=["list", "show", "approve", "deny"])
    s.add_argument("id", nargs="?")
    s.add_argument("--policy", default=os.environ.get("STOPLOG_POLICY"))
    s.add_argument("--all", action="store_true", help="list decided approvals too")
    s.add_argument("--note")
    s.set_defaults(fn=cmd_approvals)

    s = sub.add_parser("bench", help="run the dangerous-SQL benchmark")
    s.add_argument("--corpus", default=None)
    s.add_argument("-v", "--verbose", action="store_true")
    s.set_defaults(fn=cmd_bench)

    args = p.parse_args(argv)
    try:
        return args.fn(args)
    except Exception as e:  # clean error, non-zero exit
        from .adapters.base import PreflightError
        from .config import ConfigError
        from .policy import PolicyError

        if isinstance(e, (PolicyError, ConfigError, PreflightError)):
            print(f"stoplog: {e}", file=sys.stderr)
            return 1
        raise


if __name__ == "__main__":
    raise SystemExit(main())
