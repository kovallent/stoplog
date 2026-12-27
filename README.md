<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/kovallent/stoplog/main/docs/assets/lockup-dark.svg">
    <img src="https://raw.githubusercontent.com/kovallent/stoplog/main/docs/assets/lockup-light.svg" alt="Stoplog" height="44">
  </picture>
</h1>

**Know what a query costs before it runs.**

A fail-closed MCP gateway that puts cost and safety guardrails between AI agents and your data warehouse.

Stoplog sits between an agent (Claude Code, Claude Desktop, any MCP client) and Snowflake, BigQuery, Databricks, Postgres, ClickHouse, Trino, MySQL, MariaDB, SQL Server, Oracle, StarRocks, Dremio or DuckDB. Before a query runs, it parses the SQL, checks it against one policy file, asks the warehouse what the query will cost, and then allows it, rewrites it, routes it to a capped warehouse, holds it for a human, or blocks it. Every decision goes to a JSON audit log.

<p align="center">
  <img src="https://raw.githubusercontent.com/kovallent/stoplog/main/docs/assets/demo.gif" alt="Terminal demo: an agent query is allowed and priced, SELECT * on a table with a blocked column is blocked, a query estimated at $13.64 is blocked by the $10 cap, and the audit log shows a record for each decision" width="100%">
</p>

<sub>Recorded with asciinema on the local DuckDB demo (costs simulated). From a clone, play the [cast](https://github.com/kovallent/stoplog/blob/main/docs/assets/demo.cast) with `asciinema play docs/assets/demo.cast` or re-record it with [`scripts/record-demo.sh`](https://github.com/kovallent/stoplog/blob/main/scripts/record-demo.sh).</sub>

```
agent ──MCP──▶ Stoplog ──▶ warehouse
               1. parse the SQL (sqlglot), walk the whole tree
               2. policy: statements, tables, columns, functions, joins, filters
               3. rewrite: inject or lower the outer LIMIT
               4. pre-flight cost: EXPLAIN / dry run, with an accuracy tier
               5. decide: allow · rewrite · route · hold for approval · block
               6. budgets: per-session and per-agent running spend
               7. audit, then execute with a statement timeout
```

Website: [stoplog.dev](https://stoplog.dev). Status: **v0.1, alpha.** Licensed under [Apache 2.0](https://github.com/kovallent/stoplog/blob/main/LICENSE).

## Quickstart (30 seconds, no credentials)

```bash
pip install stoplog
stoplog demo
```

Needs Python 3.11 or later. Stoplog is in alpha, so PyPI has pre-releases only (the latest is `0.1.0a5`); a plain `pip install stoplog` installs it. The [quickstart](https://github.com/kovallent/stoplog/blob/main/docs/QUICKSTART.md) covers install extras, the policy, `stoplog doctor` and connecting an agent.

The demo builds a local DuckDB database and runs a scripted agent session against it. You will see a normal query get a `LIMIT`, a `DELETE`, a stacked `DROP`, PII read through a CTE, a cartesian join and a file read get blocked, an expensive scan get blocked by the per-query cap, a cheaper one get held for approval, approved, and run, and the next one stopped by the session budget. Cost in the demo is simulated (DuckDB is free); see [`docs/COST_ESTIMATES.md`](https://github.com/kovallent/stoplog/blob/main/docs/COST_ESTIMATES.md).

## Use it from Claude Code or Claude Desktop

```bash
stoplog init                       # writes policies.yaml with strict defaults
stoplog doctor --policy policies.yaml
```

The starter policy points at the demo DuckDB database. To govern your own warehouse, follow its [setup guide](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/README.md): each gives the exact `CREATE ROLE` and `GRANT` statements for a read-only identity, the `connection:` block, what Stoplog enforces there and how accurate its estimates are. The install extra each one needs is under [Warehouse support](https://github.com/kovallent/stoplog#warehouse-support). `stoplog doctor` checks the policy and refuses an over-privileged identity before any agent connects. To try a query from the shell, `stoplog check "SQL" --policy policies.yaml` shows the decision without running it, and `stoplog run` runs it through the same path.

Claude Code:

```bash
claude mcp add stoplog -- stoplog serve --policy /abs/path/policies.yaml --agent claude-code
```

Claude Desktop (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "stoplog": {
      "command": "stoplog",
      "args": ["serve", "--policy", "/abs/path/policies.yaml", "--agent", "claude-desktop"]
    }
  }
}
```

The server exposes five tools: `query_warehouse`, `explain_query`, `list_tables`, `describe_table` and `check_approval`. `stoplog serve --transport streamable-http` serves the same tools over HTTP on `127.0.0.1:8765`. To bind anywhere other than a loopback address, set `STOPLOG_HTTP_TOKEN` to a secret of at least 32 characters; the server refuses to start without one, and clients must send `Authorization: Bearer <token>`. When the token is set it is required on localhost too.

> **Give the agent no other way in.** Stoplog v0.1 governs only the queries that go through it. An agent that also holds warehouse credentials, a JDBC tool or a shell with `snowsql` can bypass it. Give Stoplog its own least-privilege identity and give the agent nothing else.

## What it enforces

Everything is on by default. Leaving a section out of the policy keeps the strict default; an unknown key is an error, so a typo cannot switch a rule off.

| Rule | Default | Notes |
|---|---|---|
| Read-only | `SELECT` only | `INSERT`/`UPDATE`/`DELETE`/`MERGE`/DDL/`GRANT`/`COPY`/`SELECT INTO` blocked at any depth, including writes inside CTEs. Allowlisted writes still need approval. |
| Opaque statements | blocked | `CALL`, `EXECUTE IMMEDIATE`, `USE`, `SET`, `ALTER SESSION`, `ATTACH`, `PRAGMA`, `SHOW`, `SELECT … FOR UPDATE`, and anything sqlglot cannot classify. |
| Stacked statements | blocked | `SELECT 1; DROP TABLE t` |
| Parse failure | blocked | No text-prefix fallback. |
| Tables | allow and block globs | `analytics.*`, `prod.*.events`. CTE names are resolved and never confused with tables. Unqualified names use the connection's default schema; if still unknown, block lists match and allow lists don't. |
| Catalog statistics | on by default | Views that hold sampled column values (Postgres `pg_stats`, Oracle `*_TAB_COL_STATISTICS` and histograms, MariaDB `mysql.column_stats`, MySQL `COLUMN_STATISTICS`, StarRocks `_statistics_`) are blocked, since they show values of blocked tables too. `tables.allow_catalog_statistics: true` lifts it. |
| Columns | `table.column` block globs | `SELECT *` or `t.*` on a table with blocked columns is refused. Hidden from `describe_table`. |
| Functions | file, network, side-effect and generative AI functions blocked | `read_*`, `getenv`, `pg_sleep`, `pg_read_file`, `SYSTEM$*`, `GET_DDL`, `dblink`, BigQuery `AI.*`, Snowflake Cortex, Databricks `ai_query`… Table functions, `TABLE(...)`, `IDENTIFIER(...)` and stage reads blocked unless allowlisted. |
| Cartesian joins | blocked | `CROSS JOIN` and comma joins without a qualified join predicate. `UNNEST`/`LATERAL FLATTEN` and single-row aggregate subqueries are fine. |
| Recursive CTEs | blocked | They can run until the timeout. |
| Required filters | per table | e.g. `events` must filter on `event_date`, checked in the same scope. |
| Row cap | `LIMIT 1000` | Outer `LIMIT` injected or lowered; inner CTE/subquery limits untouched. `PERCENT`, `WITH TIES` and `LIMIT n BY` get an outer `LIMIT`. Unchanged SQL runs verbatim; a rewrite is re-checked by every rule before it runs. |
| Per-query cost | hold above $1, block above $10 | Approval can never override the hard cap. Bytes caps too. |
| Missing estimate | blocked | If any cost rule is on and the warehouse cannot estimate, the query does not run. |
| Budgets | $25 per session, $100 per agent per 24 h | Reserved before a query runs, settled to the actual cost when the warehouse reports one. Persisted across restarts. |
| Routing | off | Above a threshold, run on a separate capped warehouse with its own timeout (Snowflake, Databricks). |
| Statement timeout | 60 s | Set on the warehouse session (Snowflake, Databricks, Postgres, MySQL, MariaDB, StarRocks), the query (ClickHouse, Trino), the job (BigQuery), by a server-side cancel when the driver's timer fires (SQL Server, Oracle, Dremio) or by interrupt (DuckDB). |
| Concurrency | 4 queries | Per server. |
| Result size | 1 MB | Rows beyond it are cut so results fit the agent's context. |
| Audit | `stoplog-audit.jsonl` | Cannot be disabled. A decision record is written and fsynced before execution; if it can't be written, nothing runs. |

The dollar defaults are conservative starting points, not recommendations; set them to your own limits.

See [`policies.example.yaml`](https://github.com/kovallent/stoplog/blob/main/policies.example.yaml) for every setting.

## Cost estimates and accuracy

Every estimate carries an accuracy tier, shown to the agent, the approver and the audit log.

| Warehouse | Source | Tier | Hard backstop at run time |
|---|---|---|---|
| BigQuery | dry-run job `total_bytes_processed`, billed with the 10 MB minimum per referenced table | `exact` for plain tables, `upper_bound` with clustered tables or views, `heuristic` with external tables (on-demand pricing) | `maximum_bytes_billed` set just above the billed upper bound; dry-run statement type must be `SELECT` before any job runs | [bigquery.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/bigquery.md) |
| Snowflake | `EXPLAIN USING JSON` `bytesAssigned` + 1% (live scans read at most 0.22% more), credits from the warehouse's real size and generation; adaptive warehouses blocked while cost rules are on | `heuristic` (bytes are a planner estimate; prefer USD caps) | `STATEMENT_TIMEOUT_IN_SECONDS`, optional capped routing warehouse | [snowflake.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/snowflake.md) |
| Databricks | Delta file sizes for the tables in `EXPLAIN COST`, DBUs from throughput | `heuristic` | `STATEMENT_TIMEOUT`, optional capped routing warehouse | [databricks.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/databricks.md) |
| Postgres | `EXPLAIN (FORMAT JSON)` total cost × block size (page-equivalents) | `heuristic` | `statement_timeout`, `lock_timeout`, read-only transaction | [postgres.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/postgres.md) |
| ClickHouse | `EXPLAIN ESTIMATE` rows after index pruning × stored bytes per row | `heuristic` | `max_execution_time`, `max_rows_to_read` set just above the estimate, `readonly=1` | [clickhouse.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/clickhouse.md) |
| Trino | `EXPLAIN (TYPE IO, FORMAT JSON)` rows, sized by the file list (Iceberg) or every column's width (Hive, Delta Lake, Hudi); output bytes on other connectors | `heuristic` | `query_max_execution_time`, `query_max_scan_physical_bytes` set just above the estimate, read-only transaction | [trino.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/trino.md) |
| MySQL, MariaDB | `EXPLAIN FORMAT=JSON` tables at full size + 10%; unique-key lookups and measured index ranges at the pages they read | `heuristic` | `max_execution_time` / `max_statement_time`, read-only transaction | [mysql.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/mysql.md) |
| SQL Server | `SHOWPLAN_XML` operator I/O cost turned back into 8 KiB pages | `heuristic` | query timeout (server cancels on attention), `LOCK_TIMEOUT`, `QUERY_GOVERNOR_COST_LIMIT` at twice the checked plan cost, plan must be one `SELECT`, rolled back | [sqlserver.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/sqlserver.md) |
| Oracle | `EXPLAIN PLAN`: full scans from block statistics, other access from `IO_COST` | `heuristic` | `call_timeout` (server stops the call), plan must be a `SELECT`, read-only transaction | [oracle.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/oracle.md) |
| StarRocks | rows of the tablets listed by `EXPLAIN COSTS` × column width | `heuristic` | `query_timeout`, `sql_select_limit`, plan may only have a `RESULT SINK` | [starrocks.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/starrocks.md) |
| Dremio | `EXPLAIN PLAN` rows × column widths per scan, text measured; filtered scans at full size except pruned Iceberg partitions | `heuristic` | job cancelled on the server at the timeout, plan must not write | [dremio.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/dremio.md) |
| DuckDB | `EXPLAIN (FORMAT JSON)` + table stats | `heuristic` (simulated pricing) | interrupt on timeout | [duckdb.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/duckdb.md) |

Postgres, ClickHouse, Trino, MySQL, MariaDB, SQL Server, Oracle, StarRocks and Dremio do not bill per query, so their USD figure is a scan-price proxy (`usd_per_tib`) that lets the same cost rules work on every warehouse; byte caps (`cost.approval_bytes`, `cost.max_bytes`) work too. Rates (`credit_usd`, `usd_per_tib`, `dbu_usd`) come from your connection config: set them to your contract. Details in [`docs/COST_ESTIMATES.md`](https://github.com/kovallent/stoplog/blob/main/docs/COST_ESTIMATES.md).

## Approvals

A held query returns `status: "held"` with an `approval_id`, the estimate and the rules that fired. A person reviews and approves it:

```bash
stoplog approvals list --policy policies.yaml
stoplog approvals approve 3f9a1c2b7d10 --policy policies.yaml   # needs an interactive terminal
```

The agent then re-sends the same SQL with `approval_id`. An approval is single-use (even when several requests carry it at once, or several servers share the approval store), bound to the exact SQL and the agent, and expires (60 minutes by default). `approvals.webhook_url` posts each hold to a URL as a notification. The approve command refuses to run without an interactive terminal, so an agent driving a non-interactive shell cannot approve its own query; an agent with a real terminal on the same machine could, so run the approver somewhere the agent cannot reach.

## Safe identities

Stoplog refuses to start with an over-privileged identity:

- **Snowflake:** `role` is required (no default role). `ACCOUNTADMIN`, `SYSADMIN`, `SECURITYADMIN`, `USERADMIN` and `ORGADMIN` are refused, and so is any role that holds write, ownership or `CREATE` grants directly, through granted account, database or application roles, or through `PUBLIC`, unless `allow_write_grants: true`. Every connection runs `USE SECONDARY ROLES NONE` and checks it, because new Snowflake users default to `DEFAULT_SECONDARY_ROLES = ('ALL')`, which would let every other role granted to the user act alongside the read-only one.
- **Databricks:** workspace admins are refused unless `allow_admin: true`, and so is any identity that holds a Unity Catalog privilege other than `USE CATALOG`, `USE SCHEMA`, `SELECT`, `EXECUTE`, `READ VOLUME`, `BROWSE`, `READ FILES` or `USE CONNECTION`, or owns a catalog, schema, table or volume, directly or through a group (read from `system.information_schema`), unless `allow_write_grants: true`. Every workspace user gets `CREATE TABLE` and other create privileges on the workspace catalog's `default` schema by default, so a new service principal is refused until those are revoked. Databricks has no read-only session, so before each query the warehouse's own plan (`EXPLAIN`) must be a plain query: a command or write node, SQL scripting, a Python UDF, or a model or HTTP call (including inside a SQL function) is refused. Sign in as a service principal with OAuth (`client_id`, `client_secret: env:...`) or with a token (`access_token`).
- **BigQuery:** at startup Stoplog tests the identity's IAM permissions on the project (Resource Manager `testIamPermissions`), on the tables of the served datasets and in the datasets' access lists. Any permission to create, change or delete datasets, tables, routines or models is refused unless `allow_write_grants: true`, and permission to change IAM or act as a service account is always refused; a check that cannot run refuses too. Use a service account with `roles/bigquery.dataViewer` on the datasets and `roles/bigquery.jobUser` on the project; `impersonate_service_account` and workload identity federation configs (`credentials_file`) avoid key files. BigQuery runs stacked statements as a script, so every job's dry-run statement type must be `SELECT`. Queries that call remote functions or Python UDFs are blocked, since they run code outside BigQuery that no dry run prices.
- **Postgres:** superusers and roles with `CREATEROLE`, `CREATEDB`, `REPLICATION` or `BYPASSRLS` are refused, and so are members of `pg_write_all_data`, the server-file and program roles, and any role with INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER, REFERENCES or MAINTAIN on a table, UPDATE on a sequence, or CREATE on a schema or the database, unless `allow_write_grants: true`. Every query also runs in a `READ ONLY` transaction.
- **ClickHouse:** users with write, DDL, `SYSTEM`, `KILL`, access-management or external-source grants (`URL`, `S3`, `FILE`, `REMOTE`, ...), including through roles, are refused. Every query is sent with `readonly=1`, which also stops `SETTINGS` overrides inside the query.
- **Trino:** there is no grant listing that covers every access-control plugin, so Stoplog asks the engine at startup: for each catalog it validates a `CREATE TABLE ... AS` and an `INSERT` with `EXPLAIN (TYPE VALIDATE)`, which checks access without running anything. If either would be allowed, it refuses to start. Trino's default allow-all access control fails this check, so configure access control first. Every query runs in a read-only transaction.
- **MySQL, MariaDB:** any privilege other than `SELECT`, `SHOW VIEW`, `SHOW DATABASES` and `USAGE`, directly or through roles, or `WITH GRANT OPTION`, is refused. Every query runs in a `READ ONLY` transaction, and the session pins `sql_mode` so the server reads quotes and backslashes the way Stoplog's parser does.
- **SQL Server:** `sysadmin`, `db_owner`, any server permission beyond `CONNECT SQL` / `VIEW ANY DATABASE`, any database permission beyond `CONNECT`, `SELECT`, `SHOWPLAN` and the `VIEW ...` family, write or `CONTROL` access to any table or view, and `EXECUTE` on any user procedure are refused, unless `allow_write_grants: true`. `SHOWPLAN` is required, and `schema` must match the user's default schema. SQL Server has no read-only session, so before each query the server's own plan must show exactly one `SELECT` (no write, stacked batch, `SELECT INTO`, `EXEC`, `WAITFOR` or `NEXT VALUE FOR`), and the query runs in a transaction that is always rolled back.
- **Oracle:** administrators (`DBA`, `SYS`, `SYSTEM`), any system privilege beyond `CREATE SESSION` and the read-only `ANY` privileges, owning objects, and any object privilege other than `SELECT`/`READ` on a table or view (including `SELECT` on a sequence, which allows `NEXTVAL`, and `EXECUTE` on PL/SQL) are refused, unless `allow_write_grants: true`. Oracle's read-only transaction does not stop DDL (it commits first), so before each query the plan must be a `SELECT` with no sequence step; the query then runs in `SET TRANSACTION READ ONLY` and is rolled back.
- **StarRocks:** `root`, the built-in admin roles and any privilege other than `SELECT` or `USAGE`, directly or through roles, are refused. StarRocks accepts `SET transaction_read_only` but ignores it, so before each query the plan may only have a `RESULT SINK` (an `INSERT`, `INSERT INTO FILES` or DDL is refused).
- **Dremio:** administrators are refused unless `allow_admin: true`. **Dremio OSS makes every user an administrator** (any user can create users and sources and run `ALTER SYSTEM`), so on OSS the flag is required, and the AST guard and the plan check (the server must be able to `EXPLAIN` the statement, and the plan must not write a table) are the only defences. Prefer an edition with access control for production.
- **DuckDB:** opened read-only with external access disabled and configuration locked.

Secrets are never read from YAML: write `password: env:SNOWFLAKE_PASSWORD`.

## Warehouse support

| Adapter | Install | Tested against | Setup guide |
|---|---|---|---|
| DuckDB | included | real DuckDB in CI | [duckdb.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/duckdb.md) |
| Postgres | `pip install "stoplog[postgres]"` | real Postgres 17 in CI (Docker) | [postgres.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/postgres.md) |
| ClickHouse | `pip install "stoplog[clickhouse]"` | real ClickHouse 25.8 in CI (Docker) | [clickhouse.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/clickhouse.md) |
| Trino | `pip install "stoplog[trino]"` | real Trino 479 with file-based access control in CI (Docker) | [trino.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/trino.md) |
| MySQL, MariaDB | `pip install "stoplog[mysql]"` | real MySQL 8.4 and MariaDB 11.8 in CI (Docker) | [mysql.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/mysql.md) |
| SQL Server | `pip install "stoplog[sqlserver]"` | real SQL Server 2022 (Developer edition) in CI (Docker) | [sqlserver.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/sqlserver.md) |
| Oracle | `pip install "stoplog[oracle]"` | real Oracle Database Free (23ai/26ai) in CI (Docker) | [oracle.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/oracle.md) |
| StarRocks | `pip install "stoplog[starrocks]"` | real StarRocks 3.5 in CI (Docker) | [starrocks.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/starrocks.md) |
| Dremio | included (REST API) | real Dremio OSS 26 in CI (Docker) | [dremio.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/dremio.md) |
| Snowflake | `pip install "stoplog[snowflake]"` | real trial account in the `Live Snowflake` workflow, plus mocks | [snowflake.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/snowflake.md) |
| BigQuery | `pip install "stoplog[bigquery]"` | real BigQuery sandbox project in the `Live BigQuery` workflow (keyless, workload identity federation), plus mocks | [bigquery.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/bigquery.md) |
| Databricks | `pip install "stoplog[databricks]"` | real Free Edition workspace in the `Live Databricks` workflow (OAuth service principals), plus mocks | [databricks.md](https://github.com/kovallent/stoplog/blob/main/docs/warehouses/databricks.md) |

The self-hosted adapters run in CI against real servers started from [`tests/live/compose.yaml`](https://github.com/kovallent/stoplog/blob/main/tests/live/compose.yaml); managed versions (RDS, Aurora, Supabase, Neon, ClickHouse Cloud, Starburst Galaxy, PlanetScale, Azure SQL, Fabric Warehouse, Synapse dedicated SQL pools, Autonomous Database, CelerData, Dremio Cloud) use the same adapters or dialects but have not been tested. Snowflake, BigQuery and Databricks run against live accounts in their own workflows (`Live Snowflake`, `Live BigQuery`, `Live Databricks`). See [`docs/TESTING.md`](https://github.com/kovallent/stoplog/blob/main/docs/TESTING.md) for what the mocks cover and the live checks still to do.

## Dangerous-SQL benchmark

`stoplog bench` runs 319 cases: agent failures (destructive writes, writes hidden in CTEs, stacked statements, opaque commands, file and stage reads, secret and side-effect functions, generative AI calls inside SQL, dynamic identifiers, PII through CTEs, unions and subqueries, cartesian joins, recursive CTEs, missing partition filters, unparseable SQL, and per-dialect attacks such as MySQL `/*! */` comments, nested comments that Dremio ends early, ClickHouse `SETTINGS` overrides, Trino pass-through queries, Postgres `query_to_xml`, Oracle `DBMS_XMLGEN` and database links, and T-SQL lock hints) and valid complex queries in every dialect that must pass. The corpus is [`src/stoplog/data/dangerous_sql.yaml`](https://github.com/kovallent/stoplog/blob/main/src/stoplog/data/dangerous_sql.yaml), plain YAML that other tools can run too. AST and policy checks take well under a millisecond per query at p50.

The test suite adds about 19,000 generated cases on top of the corpus (`tests/adversarial/`): every attack hidden in every position, spelling and dialect, token-level mutations of each corpus case, seeded random queries with a known answer, and a differential run against a read-only DuckDB database. Live tests also send lexer probes to each real engine to check it reads comments and quotes where the guard does. Each rewrite is checked again on its own (`tests/test_rewrite_safety.py`, about 720 cases in all 12 dialects), and live tests run the original and the rewrite on each real server and compare the rows. CI counts every passing case toward the 10,000-case launch gate and fails on any skip.

## Recent work

New in the `0.1.0a5` pre-release (2026-12-26): **the lookup queries Stoplog runs to price a query count against budgets** on MySQL, MariaDB, Databricks and Dremio, and one query can no longer start an unlimited number of them on Databricks or Dremio.

New in `0.1.0a4` (2026-12-23): **security fixes. Upgrade if you rely on blocked tables or columns.** Earlier versions let some queries read them under another name. The full list, with what to check when upgrading, is in [`CHANGELOG.md`](https://github.com/kovallent/stoplog/blob/main/CHANGELOG.md).

New in `0.1.0a3` (2026-12-23):

- **Estimates that were too low are fixed.** New live probes found StarRocks, Trino, Dremio and Databricks queries priced below what the warehouse read (Trino up to 2.8x, Databricks 3.3x, Dremio 15x, StarRocks 58x). On the same probes, no estimate is now below the engine's own counter.
- **Filtered queries are priced closer to what they read.** One day of a partitioned Databricks table: 0.76 MB instead of 585 MB (it read 0.75 MB). One day of a Dremio Iceberg table: 71 KB instead of 6.6 MB. StarRocks counts exactly the tablets a query reads, and MySQL and MariaDB can measure an index range.
- **Small lookup queries, on by default.** To get those prices, Stoplog may first run a time-limited query of its own on MySQL, MariaDB, Databricks and Dremio. They count against budgets. `lookup_timeout_seconds: 0` turns them off.
- **No price, no run.** Where a safe price is not possible (Hive tables without `ANALYZE`, Dremio list, map and struct columns), cost rules block the query and the message says why.

From `0.1.0a2` (2026-12-15):

- **Tighter Snowflake estimates.** Estimates now come from the micro-partitions `EXPLAIN` assigns to the query, plus 1%, so a filtered query is priced about 4x closer to what it reads (one month of a date-partitioned table: 109 MB instead of 432 MB). On 21 of 21 live accuracy queries the estimate stayed above the bytes the scan actually read. The live accuracy tests on self-hosted engines now fail on any under-estimate wherever the engine reports what it read.
- **Snowflake warehouse costs.** Adaptive warehouses bill per query at a rate Snowflake does not publish, so Stoplog blocks them while cost rules, budgets or routing are on. Generation 2, resized and routed warehouses are now priced from the warehouse that actually runs the query.
- **Parser-mismatch defense.** The agent's SQL runs verbatim unless the row cap must change. A rewritten query is treated as new input: it must parse back to itself and pass every rule again, or it is blocked. This closed row-cap gaps with `TOP n PERCENT`, `WITH TIES` and ClickHouse `LIMIT n BY`, a Trino hex-literal mismatch, comment handling and `U&` Unicode-escape names that hid blocked columns.
- **Fail-closed hardening.** 358 fault-injection tests make each step raise, time out or return malformed data, and check that nothing runs unaudited and no spend is lost. See [`docs/THREAT_MODEL.md`](https://github.com/kovallent/stoplog/blob/main/docs/THREAT_MODEL.md) and [`SECURITY.md`](https://github.com/kovallent/stoplog/blob/main/SECURITY.md).
- **Release hardening.** Every CI action pinned by SHA, `ruff` and `mypy` in CI, tests on Linux, macOS and Windows, Dependabot, `sqlglot` bounded to one major version with a weekly run on the newest release.
- **More than 21,000 tests** pass locally with every extra installed; CI runs the suite on every pull request and fails on any skip.

## Development

```bash
pip install -e ".[dev]"
pytest
```

See [`CLAUDE.md`](https://github.com/kovallent/stoplog/blob/main/CLAUDE.md) for the security invariants every change must keep, and [`docs/ARCHITECTURE.md`](https://github.com/kovallent/stoplog/blob/main/docs/ARCHITECTURE.md) for how the pieces fit. [`docs/THREAT_MODEL.md`](https://github.com/kovallent/stoplog/blob/main/docs/THREAT_MODEL.md) says what Stoplog defends against and what it assumes; report vulnerabilities privately as described in [`SECURITY.md`](https://github.com/kovallent/stoplog/blob/main/SECURITY.md).

## License

Apache License 2.0. See [LICENSE](https://github.com/kovallent/stoplog/blob/main/LICENSE).
