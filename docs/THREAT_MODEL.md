# Threat model

> Written 2026-12-14 for v0.1. It covers what Stoplog defends against, how, what it does not defend against, and the tests that hold each defense in place. Report a vulnerability as described in [`SECURITY.md`](../SECURITY.md).

## What Stoplog protects

Stoplog sits between an AI agent and a data warehouse. It protects:

1. **The warehouse's data and objects** from writes, DDL, session changes and opaque commands that the policy does not allow.
2. **Blocked tables and columns** (for example PII) from being read.
3. **Money**: per-query caps, approval thresholds and running budgets on warehouse spend.
4. **The record**: an audit record for every request, written before an allowed query runs.

## Trust boundaries and actors

| Actor | Trusted? | What it controls |
|---|---|---|
| The agent (MCP client) | **No.** Its SQL may be written by a prompt injection in data, documents or tool output it has read. | The SQL text, `approval_id`, and for HTTP its MCP session. |
| The operator | Yes | The policy file, the connection config, the agent id (`--agent`), the host Stoplog runs on. |
| The approver | Yes | Approving or denying held queries at an interactive terminal. |
| The warehouse | Partly | Its own plans, estimates and results. Stoplog trusts warehouse answers but treats an error, a missing figure or a malformed figure as a refusal. |
| Other software on the host | Out of scope | See "Assumptions" below. |

### Assumptions

- **Stoplog is the agent's only path to the warehouse.** An agent with other credentials (a warehouse password in its environment, another MCP server, a notebook) bypasses Stoplog entirely. This is the largest residual risk and is up to the deployment.
- **The agent cannot write to Stoplog's files.** Anyone who can write the policy, the approval store, the budget state file or the audit log can change decisions or the record. Run Stoplog as its own OS user, and do not give the agent a shell as that user. Approval files are created owner-only (`0700` directory, `0600` files). Windows has no POSIX mode bits, so there the store inherits its directory's ACL: keep `approvals.store_dir` under the Stoplog user's profile, or set an ACL that only that user can read.
- **The warehouse identity is least-privilege.** Adapters refuse admin roles and write grants at startup, and most adapters also run in a read-only session; the AST guard is not the only layer.

## Threats

Each row names the threat, the defense, the residual risk, and the tests that hold it.

### 1. Prompt-injected SQL (writes, exfiltration, cost)

The agent is told by text it has read to run a destructive or expensive statement.

- **Defense:** every statement is parsed with sqlglot and walked in full (every CTE, subquery, set operation, join and scope). DDL, DML, opaque commands, session changes, stacked statements, blocked tables, blocked columns, blocked functions (file and network table functions, AI functions, `xp_cmdshell`, `COPY ... PROGRAM`, and so on), cartesian joins and missing required filters block. Anything sqlglot cannot parse blocks. Writes need an allowlist and, by default, human approval. Most adapters also run a database-level read-only session or check the server's own plan before running anything.
- **Names:** block lists match a table or column under every name the query can give it (alias lists, joins, outer rows, struct fields, positions, wildcard and metadata tables) and in the look-alike letters a server may fold; what cannot be resolved blocks. Reviewed 2026-12-23.
- **Residual:** system views that show other users' query text (`pg_stat_statements`, `system.query_log`, Dremio `sys.jobs_recent`) and user-defined functions are only covered by the identity's grants and the policy's own lists. A policy that allows a table allows every row of it; Stoplog does not judge whether a permitted read is wise. Data the agent may read can still be sent elsewhere by the agent through its other tools.
- **Tests:** `src/stoplog/data/dangerous_sql.yaml` (corpus, each block case with a must-pass twin), `tests/adversarial/` (about 19,000 generated cases), `tests/live/test_conformance.py` (write refusal at the database), `tests/live/test_guard_bypasses.py` (past bypasses, run on the real servers).

### 2. Parser mismatch

The guard and the warehouse read the same text differently (comments, quotes, control characters, dialect quirks), so the guard approves something the warehouse runs differently.

- **Defense:** each adapter parses with its warehouse's sqlglot dialect (`tests/test_rewrite_safety.py` checks each adapter's dialect against its engine). SQL runs verbatim unless the row cap must change; a rewrite has its comments dropped and is re-parsed and re-checked by every rule before it runs, and any difference blocks (see `docs/ARCHITECTURE.md`). Control characters, lone carriage returns and Unicode line separators are blocked in every dialect, and so are `U&` Unicode-escape strings and names wherever sqlglot does not decode them. Live lexer probes run about 100 comment, quote and character forms against every self-hosted engine and the three cloud warehouses; whenever a server runs a probe, the guard must have blocked it or the server must return the columns sqlglot saw.
- **Residual:** sqlglot upgrades can change parsing. `sqlglot` is bounded to the verified major (`>=30.40,<31`), and the weekly `Latest dependencies` workflow runs the whole suite on the newest release; a minor release inside the bound can still change parsing before that run.
- **Tests:** `tests/live/test_lexer_agreement.py`, `tests/live/test_rewrite_agreement.py`, `tests/test_rewrite_safety.py`, the `control_character` corpus cases.

### 3. Agent self-approval

The agent approves its own held query.

- **Defense:** approvals are decided out of band with `stoplog approvals approve`, which refuses to run without an interactive terminal. An approval is single-use (claimed with `O_CREAT | O_EXCL`), bound to the SQL's hash, the agent id and the warehouse connection, and expires (60 minutes by default). The MCP server has no tool that approves.
- **Residual:** the terminal check stops an agent driving a plain shell, but not one that can allocate a pseudo-terminal or write the approval store directly. That is why the agent must not have a shell as Stoplog's OS user (see "Assumptions").
- **Tests:** `tests/test_concurrency.py` (approval races), `tests/test_engine_edges.py` (garbage ids, reuse across sessions), `tests/test_fault_injection.py` (corrupt approval files, a failed single-use claim).

### 4. Budget evasion

The agent spreads spend across many queries or sessions, or the warehouse reports an odd actual cost.

- **Defense:** per-query caps apply to every query. Budgets reserve the estimate before a query runs, so parallel queries cannot overrun together. The per-agent budget is keyed by the operator-set agent id (an agent cannot rename itself) over a rolling window, survives restarts in `budgets.state_file`, and is shared (under a file lock) by every process that uses that file. A corrupt state file stops startup instead of resetting spend. An actual cost that is NaN, infinite, negative or not a number keeps the estimate (found by fault injection on 2026-12-14: it used to reset the session's spend to zero). A query that started and then failed keeps its estimated spend, because the warehouse bills it. The lookups Stoplog runs to price a query are charged too, and none starts without budget for it.
- **Residual:** the per-session budget resets with a new session (a new stdio process, or a new MCP session over HTTP); only the per-agent budget bounds a determined agent. Estimates marked `heuristic` can be wrong in both directions; `min_accuracy` can require better ones. On Snowflake, warehouses the credit model cannot bound from above (adaptive and other non-`STANDARD` types, unknown resource constraints, unlimited query acceleration) fail the estimate and so are blocked while cost rules are on; generation 2 is priced with `gen2_credit_multiplier`, which the operator must keep at or above their real rate.
- **Tests:** `tests/test_engine_edges.py` (budgets at exactly the cap, malformed estimates), `tests/test_concurrency.py` (50 threads on one budget), `tests/test_lookup_budget.py` (lookups), `tests/test_fault_injection.py` (malformed actual costs, budget store failures).

### 5. Faults on the governed path (fail-open by accident)

A dependency fails in a way the code did not expect, and the failure handling lets the query through or returns unaudited rows.

- **Defense:** `Guard.run()` never raises. Any exception before execution blocks; any exception after it returns an error with no rows. A failed or missing estimate blocks when any cost rule is on. The decision record is fsynced before execution, and if it cannot be written nothing runs; if the result record cannot be written the rows are dropped. Any failure inside the audit writer (disk, closed stream, unserializable field) is an audit failure. The engine caps rows at `max_rows` itself, in case an adapter ignores it.
- **Tests:** `tests/test_fault_injection.py` makes every step (parse, static decision, LIMIT rewrite, approval validation and claim, estimate, cost decision, budget check, reserve, settle and snapshot, approval creation and webhook, execution, and the audit record for each event) raise, time out, return nothing or return garbage, in five scenarios (including a routed query, where the routing warehouse is re-priced), and checks six invariants each time.

### 6. Audit tampering

Someone edits or deletes audit records to hide a query.

- **Defense:** records are appended and fsynced; Stoplog never rewrites the log.
- **Residual:** the log is a plain file, so anyone with write access to it can change it without detection. A hash chain and `stoplog audit verify` are on the roadmap (Phase 4, P1). Until then, ship the log to append-only storage, or set `audit.stderr` and collect it outside the host.

### 7. Network exposure of the HTTP server

Someone other than the agent reaches the streamable HTTP endpoint.

- **Defense:** off loopback, the server refuses to start without `STOPLOG_HTTP_TOKEN` (at least 32 characters, compared in constant time), and WebSocket connections are closed. On loopback without a token, the Host and Origin headers are checked on every request, so a web page in the user's browser cannot reach the server through DNS rebinding. The MCP SDK only did this for the exact strings `127.0.0.1`, `localhost` and `::1`; Stoplog now sets it for every loopback bind (found 2026-12-14).
- **Residual:** one shared token, no per-user tokens or OAuth, and no TLS (put a TLS-terminating proxy in front).
- **Tests:** `tests/test_http_auth.py`.

### 8. Denial of service

The agent sends huge or slow requests.

- **Defense:** server-side statement timeouts on every adapter, a concurrency limit on execution and another on estimates, a row cap and a result-size cap, and, over HTTP, the MCP SDK's request body limit (4 MiB).
- **Residual:** `EXPLAIN` and metadata queries are not charged to budgets (the lookups that price a query are, also from `explain_query`). A very large SQL text takes the guard longer to parse. Size limits on SQL and policy input are on the roadmap (Phase 4, P2).

### 9. Admin or write-capable warehouse identities

The operator connects with an identity that can do more than read.

- **Defense:** each adapter's preflight refuses admin roles and write grants at startup, including through inherited, secondary (Snowflake) and database roles, and IAM on BigQuery. `allow_write_grants` and Dremio's `allow_admin` are explicit opt-outs and are reported as warnings.
- **Residual:** preflight checks what each warehouse lets a read-only identity see; Trino's write probe samples tables (see `docs/ARCHITECTURE.md`).

### 10. Supply chain

A compromised dependency or release pipeline ships a malicious Stoplog.

- **Defense:** releases are published by PyPI trusted publishing from a protected environment, with attestations; there is no stored upload token.
- **Residual:** pinning actions by commit SHA, Dependabot and minimal workflow permissions are still open on the roadmap (Phase 3).

## Not in scope

- Agents that reach the warehouse another way (see "Assumptions").
- Malicious operators or approvers.
- Row-level security and on-behalf-of user identity (not in v0.1).
- Confidentiality of data the policy allows the agent to read.
