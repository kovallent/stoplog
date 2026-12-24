"""Governed MCP server. Every tool goes through the same Guard as the CLI.

Tools:
- ``query_warehouse(sql, approval_id?)``: inspect, estimate, decide, then execute.
- ``explain_query(sql)``: the decision and cost estimate, without executing.
- ``list_tables()`` / ``describe_table(table)``: schema discovery, filtered by policy.
- ``check_approval(approval_id)``: status of a held query.

The agent id is fixed by the operator (``--agent`` or ``STOPLOG_AGENT_ID``), never taken
from the agent, so an agent cannot dodge its own budget by renaming itself. Each stdio
process is one session; over streamable HTTP the MCP session id is used.
"""

from __future__ import annotations

import hmac
import ipaddress
import json
import os
import sys
import uuid
from typing import Any

import anyio
from mcp.server.mcpserver import Context, MCPServer

from .engine import Guard

INSTRUCTIONS = """\
This server runs SQL on a data warehouse under a deterministic, fail-closed policy.
Results: status is allowed, rewritten (a LIMIT was added), routed (run on a capped
warehouse), held (waiting for a human; tell the user the approval id and stop), or
blocked (read the reasons and change the query; do not retry the same SQL).
Use explain_query to see the cost estimate before running something large.
Filter large tables, select only the columns you need, and aggregate in SQL."""


def build_server(guard: Guard, *, agent_id: str | None = None, name: str = "stoplog"):
    agent = agent_id or os.environ.get("STOPLOG_AGENT_ID") or "mcp-agent"
    process_session = f"mcp-{uuid.uuid4().hex[:12]}"
    server = MCPServer(name=name, instructions=INSTRUCTIONS, version=_version())

    def session_of(ctx: Context | None) -> str:
        try:
            headers = ctx.headers if ctx is not None else None
            if headers:
                sid = headers.get("mcp-session-id")
                if sid:
                    return f"http-{sid}"
        except Exception:
            pass
        return process_session

    def dump(obj: Any) -> str:
        return json.dumps(obj, default=str, indent=1)

    @server.tool(
        description="Run one SQL query under Stoplog policy. Read-only by default; large or risky queries are blocked or held for human approval. Pass approval_id only after a person approved a held query."
    )
    async def query_warehouse(sql: str, approval_id: str | None = None, ctx: Context = None) -> str:  # type: ignore[assignment]
        sid = session_of(ctx)
        o = await anyio.to_thread.run_sync(
            lambda: guard.run(sql, agent_id=agent, session_id=sid, approval_id=approval_id, tool="query_warehouse")
        )
        return dump(o.to_dict())

    @server.tool(description="Show the policy decision and pre-flight cost estimate for a query without running it.")
    async def explain_query(sql: str, ctx: Context = None) -> str:  # type: ignore[assignment]
        sid = session_of(ctx)
        o = await anyio.to_thread.run_sync(
            lambda: guard.run(sql, agent_id=agent, session_id=sid, execute=False, tool="explain_query")
        )
        d = o.to_dict(include_rows=False)
        if guard.policy.budgets.active:
            d["budget"] = guard.budgets.snapshot(agent, sid)
        return dump(d)

    def refused(e: Exception) -> str:
        # Schema calls fail closed: no partial listing, and the agent gets the reason.
        return dump({"error": f"{type(e).__name__}: {e}"})

    @server.tool(description="List the tables this agent may query.")
    async def list_tables(ctx: Context = None) -> str:  # type: ignore[assignment]
        sid = session_of(ctx)
        try:
            return dump(await anyio.to_thread.run_sync(lambda: guard.list_tables(agent_id=agent, session_id=sid)))
        except Exception as e:
            return refused(e)

    @server.tool(description="List the columns of a table (blocked columns are hidden).")
    async def describe_table(table: str, ctx: Context = None) -> str:  # type: ignore[assignment]
        sid = session_of(ctx)
        try:
            return dump(
                await anyio.to_thread.run_sync(lambda: guard.describe_table(table, agent_id=agent, session_id=sid))
            )
        except Exception as e:
            return refused(e)

    @server.tool(description="Check whether a held query has been approved or denied by a person.")
    async def check_approval(approval_id: str, ctx: Context = None) -> str:  # type: ignore[assignment]
        sid = session_of(ctx)
        try:
            r = guard.approvals.get(approval_id)
            if r.agent_id != agent:
                raise PermissionError("approval belongs to a different agent")
            status = r.status
            answer = {"approval_id": r.id, "status": r.status, "estimate": r.estimate, "expires_at": r.expires_at}
        except Exception as e:  # unknown, malformed or unreadable approvals all refuse
            status, answer = "error", {"error": str(e) or type(e).__name__}
        try:
            guard.audit.write(
                "check_approval",
                tool="check_approval",
                agent_id=agent,
                session_id=sid,
                approval_id=approval_id,
                status=status,
            )
        except Exception as e:
            return refused(e)
        return dump(answer)

    return server


def _version() -> str:
    from . import __version__

    return __version__


TOKEN_ENV = "STOPLOG_HTTP_TOKEN"
MIN_TOKEN_LENGTH = 32


class HTTPAuthError(RuntimeError):
    """The HTTP server would start without the authentication it needs."""


def is_loopback(host: str) -> bool:
    if host.strip().lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False  # any other hostname may resolve to a public interface


def http_token(host: str, environ: dict | None = None) -> str | None:
    """The bearer token the HTTP server must require, or None on loopback without one.

    Raises HTTPAuthError when a non-loopback bind has no token, or the token is too short.
    """
    env = os.environ if environ is None else environ
    token = (env.get(TOKEN_ENV) or "").strip() or None
    if token is not None and len(token) < MIN_TOKEN_LENGTH:
        raise HTTPAuthError(f"{TOKEN_ENV} must be at least {MIN_TOKEN_LENGTH} characters.")
    if token is None and not is_loopback(host):
        raise HTTPAuthError(
            f"Refusing to serve streamable HTTP on {host} without authentication. "
            f"Set {TOKEN_ENV} (at least {MIN_TOKEN_LENGTH} characters, for example from "
            "`python -c 'import secrets; print(secrets.token_urlsafe(32))'`), or bind to 127.0.0.1."
        )
    return token


class BearerAuth:
    """ASGI middleware: every HTTP request must carry ``Authorization: Bearer <token>``."""

    def __init__(self, app, token: str):
        self.app = app
        self._expected = f"Bearer {token}".encode()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            return await self.app(scope, receive, send)
        if scope["type"] != "http":  # WebSockets: Stoplog serves none
            await send({"type": "websocket.close", "code": 1008})
            return
        got = b""
        for k, v in scope.get("headers", []):
            if k.lower() == b"authorization":
                got = v
                break
        if not hmac.compare_digest(got, self._expected):
            body = b'{"error": "unauthorized"}'
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"www-authenticate", b'Bearer realm="stoplog"'),
                        (b"content-length", str(len(body)).encode()),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body})
            return
        return await self.app(scope, receive, send)


def build_http_app(server, *, host: str, environ: dict | None = None):
    """The streamable HTTP ASGI app, wrapped in bearer auth where required."""
    token = http_token(host, environ)
    if token:
        return BearerAuth(server.streamable_http_app(host=host), token)
    # No token is only allowed on loopback, where the guard against a web page in the
    # user's browser is the Host and Origin check (DNS rebinding). The MCP SDK turns it
    # on only for the exact strings 127.0.0.1, localhost and ::1, so any other loopback
    # spelling (127.0.0.2, [::1], LOCALHOST) would serve unchecked: set it explicitly.
    from mcp.server.transport_security import TransportSecuritySettings

    bound = host.strip().lower()
    names = {
        "127.0.0.1",
        "localhost",
        "[::1]",
        bound if not (":" in bound and not bound.startswith("[")) else f"[{bound}]",
    }
    security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=sorted(f"{n}:*" for n in names),
        allowed_origins=sorted(f"http://{n}:*" for n in names),
    )
    return server.streamable_http_app(host=host, transport_security=security)


def serve(
    policy_path: str | None,
    *,
    transport: str = "stdio",
    host: str = "127.0.0.1",
    port: int = 8765,
    agent_id: str | None = None,
) -> None:
    from .config import build_adapter, load_connection
    from .policy import load_policy

    if transport != "stdio":
        http_token(host)  # refuse an unauthenticated public bind before touching the warehouse
    policy = load_policy(policy_path)
    adapter = build_adapter(load_connection(policy_path))
    # Refuses admin roles and write grants before serving anything.
    for w in adapter.preflight():
        print(f"stoplog: warning: {w}", file=sys.stderr)  # stdout carries the stdio protocol
    guard = Guard(policy, adapter)
    server = build_server(guard, agent_id=agent_id)
    if transport == "stdio":
        server.run("stdio")
    else:
        import uvicorn

        uvicorn.run(build_http_app(server, host=host), host=host, port=port, log_level="info")
