# Architecture

```
MCP client ─▶ mcp_server.py ─┐
CLI        ─▶ cli.py ────────┼─▶ engine.Guard.run()
                             │     1. ast_guard.analyze()      parse, walk every node and scope
                             │     2. policy.static_decision() block on any finding
                             │     3. ast_guard.enforce_limit() outer LIMIT only; a rewrite is re-checked
                             │     4. approvals.consume()      validate approval_id, if any
                             │     5. adapter.estimate()       EXPLAIN / dry run → CostEstimate; lookups charged to budgets
                             │     6. policy.cost_decision()   cap · hold · route · allow
                             │     7. budget.check/reserve()   session and agent spend
                             │     8. audit "decision"         fsync before execution
                             │     9. adapter.execute()        timeout, row cap, tags, byte backstop
                             │    10. budget.settle(), audit "result"
                             └─▶ adapters/{duckdb,snowflake,bigquery,databricks,postgres,clickhouse,trino,mysql}.py
```

## Decisions and their order

1. Any static finding (statement type, opaque statement, parse error, table/column/function rule, cartesian join, required filter, non-literal LIMIT) blocks.
2. An `approval_id` that is not approved, expired, already used, or bound to other SQL, another agent or another warehouse connection blocks.
3. A dry-run error, a missing estimate while any cost rule is on, or an estimate below `min_accuracy` blocks. A warehouse-reported statement type other than SELECT blocks a read-only query.
4. Estimate above `max_usd` or `max_bytes` blocks, approval or not.
5. Estimate above `approval_usd` or `approval_bytes`, or an allowlisted write, holds. If the budget would refuse the query anyway, it blocks instead, so nobody is asked to approve something that cannot run.
6. Estimate above the routing threshold routes to the capped warehouse; on an adapter that cannot route, it blocks.
7. Budgets reserve the estimate; over budget blocks.
8. Otherwise allow (or rewrite, if the LIMIT changed).

## Which SQL runs: the original or the regenerated

Decided 2026-12-15. Stoplog sends the warehouse SQL it has checked, and changes it only for the row cap.

- **No rewrite needed:** the agent's text runs verbatim, comments included. sqlglot never regenerates it, so the server reads exactly the bytes the guard read, and the lexer probes (`tests/live/test_lexer_agreement.py`) check that both read them the same way.
- **The LIMIT is added or lowered:** the SQL that sqlglot generates runs, because that is the only way to change the query. That text is new input, so before it is used it must: carry no comments (they are dropped: sqlglot re-wraps `--` comments as `/* */`, and comments are where engines and sqlglot disagree most), parse back to a query that generates the same text, pass every guard rule again, and already carry the cap (a second `enforce_limit` changes nothing). Any failure blocks with rule `limit`; Stoplog never falls back to the original text.
- **LIMIT forms that do not cap total rows** get an outer `LIMIT` around the whole query: a percentage (`TOP 10 PERCENT`, `FETCH FIRST 10 PERCENT ROWS`, DuckDB `LIMIT 10%`), `WITH TIES`, and ClickHouse `LIMIT n BY`. Before 2026-12-15 these counted as a cap below `max_rows` and ran unchanged; the engine's own row cap still truncated the result.
- **Why not always the original:** the cap has to be in the SQL so the warehouse stops early. **Why not always regenerated:** each regeneration is a chance for a sqlglot generator bug, and it drops comments the agent may want in query history.
- `tests/live/test_rewrite_agreement.py` runs quote, comment and literal forms that sqlglot re-spells on each real server, original and rewrite, and asserts both return the same rows, and that the uncapped LIMIT forms return at most the cap after the rewrite.

## Identity

The agent id is set by the operator (`--agent` / `STOPLOG_AGENT_ID`), never by the agent. A stdio server process is one session; over streamable HTTP the MCP session id is used. End-user identity (on-behalf-of) is not in v0.1.

## State

- Budgets: in memory, plus `budgets.state_file` (JSON) for per-agent spend across restarts and across processes (each reservation locks and rereads the file). A corrupt state file stops startup rather than resetting budgets.
- Approvals: one JSON file per request under `approvals.store_dir`.
- Audit: append-only JSONL, one `decision` and one `result` record per executed query, one `query` record per blocked or held query, plus records for schema tools.

## Known limits in v0.1

- MCP-only: agents with other credentials can bypass Stoplog.
- Column rules match unqualified columns conservatively: a blocked column name blocks the query if any table in the same scope has that blocked column.
- A required filter must be a condition every returned row meets: a comparison, `BETWEEN`, `IN` or `IS NULL` on the column, joined to the rest of WHERE by `AND`. An `OR` counts only if each branch filters on the column, so `event_date IS NOT NULL OR 1=1` blocks. `NOT`, `<>` and `IS NOT NULL` do not count. The predicate's selectivity is not checked: `event_date > '1900-01-01'` still passes.
- Cost estimates for Snowflake and Databricks are heuristics; tune the throughput settings from query history.
- Postgres, ClickHouse, Trino, MySQL and MariaDB estimates are planner guesses turned into a USD proxy (`usd_per_tib`); they have not been compared with measured scans yet. The ClickHouse estimate counts every column of the table, and MariaDB has no per-access byte figure.
- Trino's startup check probes write access with `EXPLAIN (TYPE VALIDATE)` on a `CREATE TABLE ... AS` per catalog and an `INSERT` into up to `preflight_max_tables` tables per catalog; a write grant on a table outside that sample is not seen. The read-only transaction still refuses the write.
- MySQL's `max_execution_time` applies to SELECT only; allowlisted writes on MySQL have no server-side time limit (MariaDB's `max_statement_time` covers every statement).
- Streamable HTTP uses one shared bearer token (`STOPLOG_HTTP_TOKEN`), required off loopback. There are no per-user tokens or OAuth, and TLS is up to a reverse proxy.
