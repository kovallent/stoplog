# Changelog

All notable changes to Stoplog are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). Before 1.0, a minor version may change the policy schema; each release lists any migration it needs.

## [Unreleased]

## [0.1.0a5] - 2026-12-26

Fifth pre-release, about the lookup queries Stoplog runs to price a query on MySQL, MariaDB, Databricks and Dremio: they now count against budgets, and one query can no longer start an unlimited number of them on Databricks or Dremio. Other warehouses are not affected.

**Migrations from 0.1.0a4.** Policy, budget and approval files need no change. On these four warehouses:
- With budgets on, agents reach them a little sooner. Review `budgets` if yours are tight.
- With cost rules, budgets or routing on, some queries that ran before are now blocked: on Databricks, one that reads more than 4 older table versions; on Dremio, one that needs more than 4 text lookups (run it again to measure up to 4 more tables, or set `text_bytes`).
- Responses and audit records have a new `lookups` field (`count` and `usd`) when a lookup was charged.

### Changed
- Budgets now count the lookups Stoplog runs to price a query, on every warehouse that runs them. Before, they were free, also to an agent with no budget left. Databricks: the time each one runs, at `dbu_per_hour` and `dbu_usd`. MySQL, MariaDB and Dremio: the data each one reads, at `usd_per_tib`. They stay counted when the query is only explained, held or blocked, so agents reach their budgets a little sooner. A lookup the budget cannot cover does not start: the query keeps its full-size price, or has none where the lookup is needed (Dremio text, older Databricks versions). The response and the audit record show them under `lookups`.

### Fixed
- Databricks: the limit of 4 lookups per estimate now covers tables read at an older version (`VERSION AS OF`, `TIMESTAMP AS OF`), which ran one lookup each without a limit. A query that reads more than 4 older table versions has no estimate, so it is blocked while cost rules, budgets or routing are on.
- Dremio: one estimate now runs at most 4 lookups to measure text. Before, a query ran one for every table it read text from, without a limit. A query that needs more has no estimate, so it is blocked while cost rules, budgets or routing are on. Tables already measured are remembered until they change and do not count, so running the query again measures up to 4 more. Several scans of one table share a lookup where they read the same columns.

## [0.1.0a4] - 2026-12-23

Fourth pre-release: fixes from an internal security review of the guard, policies, budgets and approvals. **Upgrade if you rely on blocked tables or columns, or use ClickHouse:** in 0.1.0a3 and earlier, some queries could read a blocked column or table.

**Migrations from 0.1.0a3.** Policy files need no new settings, but some that loaded before are now refused, and some queries that ran are now blocked:
- A policy or connection file with the same key twice is an error. Before, the last one silently won, so an earlier `tables.block` could be dropped.
- A table pattern may have at most 3 parts (`catalog.schema.table`) and a column pattern at most 4, with no empty part. Longer ones never matched anything.
- `functions.block` in a policy replaces the default list, so a policy that sets it must add the new entries below itself.
- Approvals given before the upgrade are refused; ask for them again.
- ClickHouse: queries with a subquery outside `FROM` are priced at the full size of every table they read, and tables with string columns cost more than before. Review `max_bytes` and `approval_bytes`.
- Dremio: with a `context` of several folders, the last two are the schema and catalog that table patterns match.

### Security
- Blocked columns could be read under another name: a column alias list (`customers AS x(a, b, c)`), an alias on a parenthesised join, `SELECT c.*` inside a lateral or correlated subquery, two aliases that differ only in case, fields of a blocked struct column, Snowflake `$1`, `IDENTIFIER(...)`, and DuckDB `SUMMARIZE`, `PIVOT` and `UNPIVOT` in `FROM`. All are blocked (new rules `renamed_columns`, `aliased_join`, `ambiguous_alias` and `dynamic_identifier`); two aliases that differ only in case are refused on any table, so rename one.
- Look-alike names: block lists now also match the letters a server may treat as equal (full-width, dotless i, long s) and ignore invisible characters. Allow lists still match the name as written.
- Blocked tables could be read through BigQuery wildcard tables (`` `ds.users_*` ``), Iceberg metadata tables (`"users_pii$files"`), ClickHouse `x IN users_pii`, `joinGet` and `dictGet`, and Postgres `ts_stat` and `ts_rewrite`, which run SQL given as a string.
- Allowlisted `UPDATE ... FROM`, `MERGE` and `RETURNING` could copy a blocked column.
- Databricks `TRANSFORM ... USING` (runs a script) is blocked, and so are T-SQL statements that follow a query without a semicolon (`... FROM orders SHUTDOWN`).
- `functions.block` adds, among others, `ts_stat`, `ts_rewrite`, `crosstab*`, `http_*`, `net.http_*`, `cron.*`, `aws_s3.*`, `aws_lambda.*`, `get_query_dump*`, `inspect_*`, `get_presigned_url` and the MySQL replication wait functions.
- Policy and connection files are read as UTF-8 on every system. On Windows they were read in the system's encoding, so a block pattern with a letter such as `ö` matched nothing. A file in another encoding is refused.
- The per-agent budget is shared by every Stoplog process that uses the same `budgets.state_file`. Before, each process could spend the whole budget.
- An approval is good only for the warehouse connection it was given for, also when several servers share one approval store. `stoplog approvals approve` shows that warehouse, and `approvals list` prints each query on one line with control characters escaped.
- The HTTP server closes WebSocket connections, which skipped the token check. Stoplog serves nothing over them.

### Fixed
- ClickHouse runs subqueries outside `FROM` while it explains a query, so an estimate could read whole tables before any decision, and did not count them. Such queries are no longer sent to `EXPLAIN`; every table they read is priced in full.
- ClickHouse estimates were up to 2x low on tables of short strings.
- Estimates are limited to `limits.max_concurrent_queries` at a time.
- `stoplog serve` prints the startup check's warnings to stderr.

## [0.1.0a3] - 2026-12-23

Third pre-release, about cost estimates. **Upgrade if you use StarRocks, Trino, Dremio or Databricks:** 0.1.0a2 could price some of their queries below what the warehouse reads, so a query could pass a cost cap it should have hit. Databricks, Dremio, StarRocks and MySQL estimates are also much closer for many filtered queries. No policy change is needed: existing policy files load as they are, and the new settings have defaults.

**Migrations from 0.1.0a2.** With cost rules on, some queries that ran before are now blocked until the table can be priced:
- **Trino:** run `ANALYZE` on Hive, Delta Lake and Hudi tables. On Iceberg, let the read-only user `SELECT` from `"table$files"`; without it, Iceberg tables need column statistics too.
- **StarRocks:** run `ANALYZE TABLE` after each load. Until then, strings are priced at their declared length, and `JSON`, arrays and other unbounded types have no estimate.
- **Dremio:** queries that read list, map or struct columns have no estimate. Text that cannot be measured in 5 seconds has none either: filter on a partition column, raise `lookup_timeout_seconds` or set `text_bytes`. Run `OPTIMIZE TABLE` on tables with deleted rows before reading text from them.
- **Databricks:** a table read `VERSION AS OF` or `TIMESTAMP AS OF` needs the lookup below, and `table@v1` must be written as `VERSION AS OF`.
- **New lookup queries, on by default:** on MySQL, MariaDB, Databricks and Dremio, Stoplog may first run queries of its own to price yours, each limited to 1 second (MySQL, MariaDB) or 5 seconds (Databricks, Dremio). On Dremio they read the text columns, once per table version. They appear in the warehouse's query history. `lookup_timeout_seconds: 0` in `connection:` turns them off, at the price of whole-table estimates, or of no estimate for Dremio text and older Databricks versions.
- Estimates moved in both directions, so review `max_bytes`, `approval_bytes` and USD caps for these engines.

**Known gap:** on Databricks, a view that reads an older version of a table with many deletion vectors can still be priced too low.

### Added
- Dremio: `lookup_timeout_seconds` (default 5) limits the lookup that measures text columns, and `text_bytes` counts text at a fixed size instead.
- MySQL and MariaDB: constant index ranges on large tables are measured before pricing, with an index-only count limited to `lookup_timeout_seconds` (default 1; 0 turns it off) on tables of at least `lookup_min_bytes` (default 64 MiB). Anything that cannot be shown to be the query's own range keeps the full-table price.
- Databricks: a partition filter on a table of at least `lookup_min_bytes` (default 64 MiB) is priced at the files it leaves, measured by a lookup limited to `lookup_timeout_seconds` (default 5; 0 turns it off). Without proof from the warehouse's plans, the whole-table price stays.
- Live Trino tests on storage-backed Iceberg and Hive catalogs, so Trino estimates are checked against `physicalInputBytes`.

### Changed
- Dremio: a filter that prunes identity partitions of an Iceberg table is priced at the partitions left, read from table metadata (one day of a test table: 71 KB instead of 6.6 MB).
- StarRocks string columns are sized at their average length only when their statistics were collected after the table's last load (an `ANALYZE` job in `information_schema.analyze_status` that started after the newest `partitions_meta.VISIBLE_VERSION_TIME`); otherwise at their declared length. Unbounded types (`JSON`, arrays) with stale statistics fail the estimate. Run `ANALYZE TABLE` after loads to keep string estimates tight.
- StarRocks estimates size each scan at the rows of exactly the tablets the plan lists, counted live on the backends (`information_schema.be_tablets`, replicas at their partition's visible version), instead of the whole table or the largest partitions. Pruned partitions and point lookups are now estimated at the tablets they read: on the live probe table, a point lookup on a partitioned table dropped from 4.8 MB (whole table) to 1.2 MB, and a one-day filter to 0.5 MB on a server whose `SHOW TABLET` counts had not been refreshed (before, it fell back to 4.8 MB).

### Fixed
- Dremio estimates counted text at 32 bytes a value, so long text read far more than its estimate (15x on 500-byte text). Text and binary columns are now measured before the query. **A Dremio query has no estimate, and is blocked while cost rules are on, when its text cannot be measured in time, when it reads list, map or struct columns, or when it reads text from a table with deleted rows still in its files.**
- Dremio estimates did not count the file paths read with every row of a table that has delete files, or resize a filtered read of an older snapshot at that snapshot.
- Databricks estimates did not count file footers, which a scan reads again (a table of small files read whole can count more than its size). Delta tables are now priced from `DESCRIBE DETAIL`: file sizes plus footers, instead of the plan's `sizeInBytes`.
- Databricks estimates could be below what was read on tables with deleted rows (3.3x on a live table of small files), because each deletion vector is read with about 2 MiB of read-ahead. That is now counted. A table read `VERSION AS OF` is sized by that version's files, and has no estimate when they cannot be looked up.
- Trino estimates on file-based connectors could be far below what Trino read (2.8x for one column of many small files; 0 for `count(*)` on Hive), because small files are read whole. Iceberg scans are now sized from the table's file list, other file-based scans at every column's width. **Hive, Delta Lake and Hudi tables now need column statistics (`ANALYZE`) when cost rules are on.**
- Dremio estimates for scans of a few rows could be a few bytes low; every scan now adds 1% + 4 KiB.
- StarRocks estimates could be below what StarRocks read, by up to 58x, on three kinds of scan, found by new live probes: aggregate-key and unique-key tables whose loads were not yet compacted (the plan counts merged rows, the scan reads every version), columns with `UNKNOWN` statistics (planned at 1 byte), and string columns (the 4-byte offset per row was not counted). Columns without statistics are now sized at their declared type, unbounded types without statistics fail the estimate, and aggregate-key and unique-key tables fail the estimate when `be_tablets` cannot be read.
- The pruned-scan bound no longer uses `SHOW TABLET` and `SHOW PARTITIONS`. Their row counts are refreshed every `tablet_stat_update_interval_second` (300 s by default), so they could trail a load; this is also why CI saw only zeros.

## [0.1.0a2] - 2026-12-15

Second pre-release. It brings the PyPI package up to date with `main`: twelve warehouse adapters and every extra (`pip install "stoplog[postgres]"` now works), the live-account fixes for Snowflake, BigQuery and Databricks, and about 21,000 tests. It is still an alpha: Stoplog has not launched, and `0.1.0` is kept for the launch.

**Migrations from 0.1.0a1** (details below): MySQL and MariaDB estimates are now about the size of the tables read, so review `max_bytes` and `approval_bytes` for MySQL; on Snowflake, point `warehouse` (and `routing.warehouse`) at a `STANDARD` warehouse, because adaptive warehouses are blocked while cost rules are on, and set `gen2_credit_multiplier` on generation 2.

### Added
- Setup guides for every warehouse in `docs/warehouses/`: the `CREATE ROLE` / `GRANT` statements (or IAM roles) for a read-only identity, the `connection:` block, what Stoplog enforces on that warehouse, and how accurate its estimates are. `docs/QUICKSTART.md` covers installing, the policy, `stoplog doctor` and connecting an agent. The README links both.
- A terminal demo for the README and website: `docs/assets/demo.cast` (asciinema) and `docs/assets/demo.gif`, recorded from real `stoplog run` calls on the local DuckDB demo by `scripts/record-demo.sh`.
- CI: a `lint` job (`ruff check`, `ruff format --check`, `mypy`, and a check that every action is pinned by commit SHA), `pytest` on macOS and Windows, a weekly `Latest dependencies` workflow that runs the suite on the newest sqlglot and mcp, and Dependabot for actions and Python dependencies.
- `tests/test_rewrite_safety.py`: the LIMIT rewrite of every allowed corpus query in every dialect, re-spelled quote, comment and literal forms, faults injected into sqlglot's generator, and a check that each adapter parses with its own engine's dialect. `tests/live/test_rewrite_agreement.py` runs original and rewrite on each real server and compares the rows.
- `tests/test_fault_injection.py`: every step of the governed path (parse, static decision, LIMIT rewrite, approval check and claim, estimate, cost decision, budget check, reserve, settle and snapshot, approval creation and webhook, execution, and the audit record for each event) made to raise, time out, return nothing or return garbage, in four scenarios, checking that `run()` never raises, nothing runs after a fault, refusals carry no rows, every request is audited, unrun queries cost nothing and every slot is released. Also malformed warehouse results, corrupt budget and approval stores, and failing schema tools.
- `docs/THREAT_MODEL.md` and `SECURITY.md` (private reporting through GitHub security advisories).
- Live BigQuery tests (`tests/live/test_bigquery.py`, the lexer probes, and an estimate-accuracy report) against a BigQuery sandbox project prepared by `tests/live/bigquery/setup.sh`, run by a new `Live BigQuery` workflow. Keyless: the job's GitHub OIDC token is exchanged through workload identity federation, which trusts only this repository in the `bigquery-live` environment.
- BigQuery: `impersonate_service_account`, and `credentials_file` now accepts external-account (workload identity federation) configs as well as service-account keys. `allow_write_grants` as on Snowflake.
- 15 corpus cases for generative AI and external calls in SQL (261 in all).
- Live Snowflake tests (`tests/live/test_snowflake.py`, the lexer probes, and an estimate-accuracy report) against a real account prepared by `tests/live/snowflake/setup.sql`, run by a new `Live Snowflake` workflow with credentials in the `snowflake-live` environment. Cloud engines run only when `STOPLOG_LIVE_ENGINES` names them.
- Generated adversarial suites in `tests/adversarial/` (about 19,000 cases): writes hidden 14 ways, a blocked table reached from 30 positions and every spelling, blocked columns in every clause and through whole-row references, required-filter tautologies, executable and nested comments and control characters, token-level mutations of every corpus case, every portable corpus case in all 12 dialects, 1,500 seeded random queries with a planted answer, Hypothesis properties, and a differential run of everything the guard allows against a read-only DuckDB database. Each must-block family has must-pass twins.
- `tests/live/test_lexer_agreement.py`: about 100 probes (comment forms, quote forms, odd characters) sent to every live engine; whenever a server runs a probe, the guard must block it or the server must return the columns sqlglot saw.
- `tests/test_engine_edges.py`: the cost decision at and around every threshold and accuracy tier, byte caps, budgets at exactly the cap, malformed estimates, and faults injected at each step of the governed path.
- 20 corpus cases for the bypasses below (241 in all). `hypothesis` is a dev dependency.
- Adapters for Postgres, ClickHouse, Trino and MySQL/MariaDB (`stoplog[postgres]`, `[clickhouse]`, `[trino]`, `[mysql]`, all in `[all]`). Each estimates from the engine's planner, runs queries in a database-level read-only mode, sets server-side timeouts (and a row or scan cap on ClickHouse and Trino), and refuses admin or write-capable identities at startup.
- Live tests against real Postgres 17, ClickHouse 25.8, Trino 479, MySQL 8.4 and MariaDB 11.8 in Docker (`tests/live/`, `STOPLOG_LIVE=1`), including an adapter conformance suite. CI starts the servers and runs them on every pull request.
- 75 dialect cases in the dangerous-SQL corpus (Postgres, ClickHouse, Trino, MySQL): attacks that must block and valid queries that must pass for each dialect.
- Adapters for SQL Server, Oracle, StarRocks and Dremio (`stoplog[sqlserver]`, `[oracle]`, `[starrocks]`, all in `[all]`; Dremio needs no extra). None of these engines has a read-only session that stops everything, so each adapter also checks the server's own plan before running a query: SQL Server's `SHOWPLAN_XML` must show one `SELECT`, Oracle's `EXPLAIN PLAN` must be a `SELECT` with no sequence step, StarRocks' plan may only have a `RESULT SINK`, and Dremio must be able to `EXPLAIN` the statement with no table write. Timeouts cancel the query on the server.
- Live tests against SQL Server 2022, Oracle Database Free, StarRocks 3.5 and Dremio OSS 26 in Docker (compose profile `heavy`), run by a new `live-heavy` CI job. `STOPLOG_LIVE_ENGINES` selects engines.
- 58 corpus cases for T-SQL, Oracle, StarRocks, Dremio and nested comments.
- StarRocks: a scan of a table with no statistics fails the estimate instead of being priced as one row.

### Changed
- MySQL and MariaDB: every table a query reads is priced at its full size (`DATA_LENGTH + INDEX_LENGTH` + 10% for trailing statistics); only one-row unique-key lookups (`const`) are priced by their B-tree pages. The page model this replaces relied on the optimizer's row guesses and was 36x low on a skewed key with `FORCE INDEX`. A table whose statistics are not recalculated automatically (`STATS_AUTO_RECALC = 0`) now fails the estimate. **Migration:** filtered MySQL queries are now estimated at about the size of their tables, so review `max_bytes` and `approval_bytes` caps for MySQL.
- `sqlglot` is bounded to `>=30.40,<31`, the range CI verifies; the guard's decisions depend on how sqlglot parses.
- The code is formatted with `ruff format` (line length 120); `.git-blame-ignore-revs` lists the formatting commit.
- Snowflake: an estimate on a warehouse that is not `STANDARD` now fails, so with cost rules, budgets or routing on, queries on adaptive warehouses (the default in new accounts) are blocked instead of priced with a model that does not fit them. Adaptive warehouses bill per query at an unpublished rate, so no estimate could be shown to stay above the bill. Every estimate reads the warehouse with `SHOW WAREHOUSES` and prices the larger of the configured and the real size, generation 2 (and unknown generation) at the new `gen2_credit_multiplier` (default 1.35), and the Query Acceleration Service at 1 + its maximum scale factor (unlimited fails). Routed queries are re-priced for the routing warehouse and checked again. **Migration:** point `warehouse` (and `routing.warehouse`) at a `STANDARD` warehouse; on generation 2, set `gen2_credit_multiplier` to your rate.
- BigQuery estimates price the 10 MB minimum per referenced table (`details.billed_bytes_upper`); the byte backstop starts from it, so a join of small tables is no longer failed by its own cap. Estimates on clustered tables or views are `upper_bound` and on external tables `heuristic`, no longer `exact`. The backstop applies to `upper_bound` estimates too.
- BigQuery: a client-side timeout cancels the job; errors name the job id.
- Snowflake estimates: `bytes_accuracy` is now `planner_estimate`, not `upper_bound`. Live, full scans and equality filters scanned within 0.1% of `bytesAssigned`, but date-range filters scanned 3.4x to 4.0x more. When pruning skipped partitions, the estimate is now `bytesAssigned` × `pruned_scan_factor` (new setting, default 4.0), capped at the whole table. The default `scan_bytes_per_second_per_credit` is now 512 MiB/s (measured X-Small throughput was 0.55 to 2.2 GiB/s), so USD estimates drop by about 60% for large scans.
- Snowflake preflight warns when the warehouse is not `STANDARD` (newer accounts create adaptive warehouses by default, which the credit model does not cover), and reports Snowflake's default account feature privileges on `PUBLIC` as warnings.
- A comma join that sqlglot's BigQuery, ClickHouse and Databricks dialects record as `CROSS`, and an explicit `CROSS JOIN` with a qualified WHERE equality, now count as joined (they were over-blocked as cartesian).
- ClickHouse `FROM t FINAL` and `ARRAY JOIN` are now understood (they were blocked as unknown sources).

### Security
- Windows: consuming an approval no longer fails when another thread has the approval file open. `os.replace` and reads of the store retry briefly on `PermissionError` (a Windows sharing violation), and once a caller holds the `.used` marker, a JSON status rewrite that still fails no longer turns its approved query into an error. Single use still rests on the marker, so this cannot let an approval run twice. Found by `test_approval_consumed_once_under_threads[64]` on the Windows CI job, where no thread won.
- The LIMIT rewrite is checked before it runs. Stoplog still runs the agent's SQL verbatim when the cap needs no change; when it does, the SQL that sqlglot generates has its comments dropped, must parse back to the same text, must pass every guard rule again and must already carry the cap, or the query is blocked. A generator bug can no longer turn a checked query into an unchecked one.
- New rule `unicode_escape`: `U&'...'` strings and `U&"..."` names are blocked wherever sqlglot does not decode them (everywhere but Postgres, and Trino strings). Servers that decode them read `U&"\0065mail"` as the column `email`, while sqlglot read a column `U` AND-ed with another, so the column rules never saw `email`. Found when Dremio rejected the rewrite of a `U&'...'` string that it ran unchanged.
- `TOP n PERCENT`, `FETCH FIRST n PERCENT ROWS`, DuckDB `LIMIT n%`, `WITH TIES` and ClickHouse `LIMIT n BY` no longer count as a row cap; the query gets an outer `LIMIT`. They used to run unchanged when `n` was below `max_rows` (the engine still truncated the result it returned).
- Budgets: an actual cost reported as NaN, infinite, negative or not a number no longer settles a reservation. Settling to NaN reset the session's spend to zero, and a negative figure lowered the agent's rolling spend, so a misbehaving adapter could let an agent past its budget. The estimate now stays counted.
- Streamable HTTP without a token: Host and Origin are now checked on every loopback bind. The MCP SDK checked them only for `127.0.0.1`, `localhost` and `::1`, so a bind to `127.0.0.2`, `[::1]` or `LOCALHOST` could be reached by a web page through DNS rebinding.
- `Guard.run()` never raises: a failure inside failure handling (a refund, an audit write) now returns a refusal instead of an exception. Any audit writer failure (a closed stderr, an unserializable field), not only an `OSError`, is an audit failure.
- The engine caps rows at `max_rows` itself and refuses a malformed result, in case an adapter ignores the cap.
- A failed budget save no longer leaves phantom spend; `list_tables` and `describe_table` audit adapter failures; `check_approval` refuses and audits unreadable approvals. Approval files are owner-only (`0700` directory, `0600` files).
- BigQuery: preflight now tests the identity's IAM permissions on the project, the served datasets' tables and access lists, and refuses write and admin permissions (it only warned before). A check that cannot run refuses.
- BigQuery runs `SELECT 1; DROP TABLE t` as a multi-statement script. The adapter now refuses to run any SQL whose dry-run statement type is not `SELECT`, even when the engine skipped the estimate, unless `allow_write_grants`.
- BigQuery: a query that calls a remote function (Cloud Run or Cloud Functions behind a SQL name) or a Python UDF fails the estimate and is blocked; neither is priced by the dry run and both can reach any endpoint.
- Generative AI calls in SQL are blocked by default: BigQuery `AI.*` and `ML.GENERATE_*`, BigQuery `OBJ.*` (signed read/write URLs), Snowflake Cortex (`SNOWFLAKE.CORTEX.*`, `AI_*`) and Databricks `ai_*` and `http_request`. They are `SELECT`s whose per-token or per-call charges no dry run or `EXPLAIN` includes, so a cost-capped query could call a model once per row. Quoted function names (`` `ai.generate`(...) ``) now match block patterns like bare ones.
- Snowflake: on trial accounts, `PUBLIC` holds `SNOWFLAKE_LEARNING_ROLE` and with it `CREATE SCHEMA`, so every role can write; preflight refuses and says how to revoke it.
- Snowflake: a read-only role could still write through secondary roles. Since Snowflake's 2024_08 behavior change a new user's `DEFAULT_SECONDARY_ROLES` is `('ALL')`, so every role granted to the user is active next to the configured role, and preflight only checked the configured role. Every Snowflake connection now runs `USE SECONDARY ROLES NONE` and checks `CURRENT_SECONDARY_ROLES()` and `CURRENT_ROLE()` before use; if either check fails, nothing runs.
- Snowflake preflight also checks grants to `PUBLIC` (which every role inherits) and to granted database and application roles, treats `WRITE`, `APPLY ...`, `MANAGE ...`, `EXECUTE ...`, `IMPORT SHARE` and similar privileges as write grants, and refuses an admin role by name before signing in.
- Snowflake: one connection per thread and warehouse, so a slow query no longer holds up estimates and schema calls, and one query's timeout and query tag cannot be applied to another.
- Catalog statistics views are blocked by default (`catalog_statistics`; `tables.allow_catalog_statistics: true` lifts it): Postgres `pg_stats`, `pg_statistic` and the extended-statistics views, Oracle `ALL_/DBA_/USER_/CDB_` column statistics, histograms and `*_TAB_COLUMNS`, MySQL `information_schema.COLUMN_STATISTICS`, MariaDB `mysql.column_stats` and StarRocks `_statistics_` tables. They hold sampled values of every column the identity can read, blocked tables included; live tests show SSNs from `users_pii` in Postgres `pg_stats`, MariaDB `column_stats` and Oracle `ALL_TAB_COL_STATISTICS`.
- A block pattern with a schema (`analytics.users_pii`) matched every unqualified table when the default schema was unknown, because matching stopped at the unknown part. It now checks the remaining parts too (this over-blocked; it never let anything through).
- Found by the new suites on 2026-12-14, all fixed:
  - Blocked columns leaked through whole-row references (`SELECT c FROM customers c`, `row_to_json(c)`, BigQuery `TO_JSON_STRING(c)`, Postgres `(c).email`), stars inside functions (`OBJECT_CONSTRUCT(*)`, `struct_pack(*)`, `(c.*)::text`), DuckDB and ClickHouse `COLUMNS('regex')`, DuckDB `#3` positional columns, `NATURAL` and `USING (email)` joins, and names in `HAVING`, `QUALIFY` and correlated subqueries (sqlglot's scope analysis leaves unqualified names in HAVING and QUALIFY out). All are now blocked when the table has blocked columns; `count(*)` and an `ORDER BY` of a bare output name still pass.
  - Required filters: Postgres `IS NOT NULL` (which sqlglot writes as a negated `IS`) counted as a filter; so did ORs of ranges that cover every value (`d < x OR d >= x`) and `LIKE` patterns of wildcards only. None counts now.
  - A NaN, infinite or negative cost estimate compared as under every cap and the query ran. Such estimates are now unusable, so cost rules block (fail closed).
  - Lexer mismatches found against the real servers: Postgres and SQL Server stop reading at a NUL byte (so a WHERE or LIMIT the guard checked never reached the planner), and Oracle continues a `--` comment past a lone carriage return (so a string the guard saw could become code). NUL and other control characters, lone carriage returns, Unicode line separators and byte-order marks are now blocked (`control_character`); tabs, line feeds and CRLF still pass.
- Nested block comments are blocked in every dialect. sqlglot's dremio dialect nests them and Dremio does not, so `SELECT 1 /* /* */ , ssn FROM users_pii -- */` looked like `SELECT 1` to the guard while Dremio read `users_pii` (shown in a live test).
- Package- and schema-qualified calls are matched by their qualified name, and Oracle's `DBMS_*`, `UTL_*`, `OWA_*`, `HTP`/`HTF`, the URI types, `XMLQUERY`/`XMLEXISTS` (whose `fn:collection("oradb:/...")` reads tables) are blocked by default. `DBMS_XMLGEN.GETXML('SELECT ...')` ran a hidden query that skipped the table rules (shown in a live test).
- `seq.NEXTVAL` (Oracle, Snowflake) and T-SQL `NEXT VALUE FOR` are blocked: they advance a sequence, which no read-only transaction or rollback stops.
- Oracle database links (`users_pii@link`) are blocked: the table rules cannot see the remote table.
- T-SQL `OPTION (...)` query hints and table hints other than `NOLOCK`, `READUNCOMMITTED`, `READCOMMITTED` and `NOEXPAND` are blocked; `xp_*`, `sp_*` and `OPENROWSET`/`OPENQUERY`/`OPENDATASOURCE` are blocked as functions too.
- MySQL and MariaDB run the text inside `/*! ... */` (and `/*M! ... */`) comments, which sqlglot treats as comments, so a `UNION` hidden there passed the guard. Such comments and `/*+ ... */` optimizer hints (which can lift `max_execution_time`) are now blocked for the MySQL family; `/*+` hints are blocked for Postgres too (pg_hint_plan's `Set`).
- ClickHouse query-level `SETTINGS` (which could override Stoplog's limits) and `FORMAT` clauses are blocked.
- MySQL `@var := ...` assignments are blocked as session-state changes.
- New default blocked functions: Postgres `query_to_xml` and the other `*_to_xml` functions (they run a query given as a string, bypassing table rules), `pg_notify`, advisory locks, `nextval`/`setval` and admin functions; ClickHouse `sleepEachRow` and scalar `file()`; MySQL `GET_LOCK`/`RELEASE_LOCK` and `sys_exec`/`sys_eval`.

## [0.1.0a1] - 2026-12-14

First pre-release, published to reserve the `stoplog` name on PyPI. It is an alpha: the cloud adapters (Snowflake, BigQuery, Databricks) are tested with mocks only, and Stoplog has not launched.

### Added
- Deterministic SQL guard built on sqlglot: full-tree inspection, read-only by default, fail closed on any parse or estimate error.
- One YAML policy for statements, tables, columns, functions, joins, required filters and LIMIT rewrites.
- Pre-flight cost estimates with an accuracy tier (BigQuery dry run, Snowflake `EXPLAIN USING JSON`, Databricks `EXPLAIN COST`), cost caps, approval holds, routing to a capped warehouse, and per-session and per-agent budgets.
- Governed MCP server over stdio and streamable HTTP (bearer token required off loopback).
- JSON audit record for every request, written before execution.
- Adapters: DuckDB, Snowflake, BigQuery, Databricks. CLI: `stoplog serve`, `demo`, `bench`, `doctor`, `approvals`.

[Unreleased]: https://github.com/kovallent/stoplog/compare/v0.1.0a5...HEAD
[0.1.0a5]: https://github.com/kovallent/stoplog/compare/v0.1.0a4...v0.1.0a5
[0.1.0a4]: https://github.com/kovallent/stoplog/compare/v0.1.0a3...v0.1.0a4
[0.1.0a3]: https://github.com/kovallent/stoplog/compare/v0.1.0a2...v0.1.0a3
[0.1.0a2]: https://github.com/kovallent/stoplog/compare/v0.1.0a1...v0.1.0a2
[0.1.0a1]: https://github.com/kovallent/stoplog/releases/tag/v0.1.0a1
