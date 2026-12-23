# Testing

```bash
pip install -e ".[all,dev]"                          # all adapter extras, so no test is skipped
docker compose -f tests/live/compose.yaml up -d --wait   # Postgres, ClickHouse, Trino, MySQL, MariaDB
STOPLOG_LIVE=1 STOPLOG_LIVE_ENGINES=postgres,clickhouse,trino,mysql,mariadb pytest -rs   # about a minute; -rs lists any skips
# The heavy engines (about 19 GB of images, 8 GB of memory):
docker compose -f tests/live/compose.yaml --profile heavy up -d --wait sqlserver oracle starrocks dremio
STOPLOG_LIVE=1 STOPLOG_LIVE_ENGINES=sqlserver,oracle,starrocks,dremio pytest tests/live -rs
stoplog bench -v                                     # the dangerous-SQL corpus on its own
docker compose -f tests/live/compose.yaml --profile heavy down
```

`STOPLOG_LIVE_ENGINES` picks the engines (default: all nine); tests for the others are deselected, not skipped. The StarRocks backend refuses to start with fewer than 60,000 open files; the compose file raises the limit, which needs a Docker daemon that allows it.

Without an extra (for example `google-cloud-bigquery`), the tests for that adapter are skipped, not failed. Without `STOPLOG_LIVE=1`, the live tests in `tests/live/` are skipped. Check the skip count as well as the pass count.

## Live tests against local warehouses

`tests/live/` runs the Postgres, ClickHouse, Trino and MySQL adapters (MySQL and MariaDB) against real servers in Docker. No account or secret is needed; the compose file uses throwaway passwords and ports offset from the defaults (15432, 18123, 18080, 13306, 13307). Each fixture seeds a `stoplog_test` schema and three identities: the container admin, `stoplog_ro` (SELECT only) and `stoplog_rw` (can write; the MySQL writer gets its privileges through a role). Trino runs with file-based access control from `tests/live/trino/etc/`.

The heavy profile adds SQL Server 2022 (Developer edition, port 11433), Oracle Database Free (`gvenzl/oracle-free`, port 11521), StarRocks 3.5 (all-in-one image, port 19030) and Dremio OSS 26 (port 19047), seeded with the same model. Dremio OSS has no access control and makes every user an administrator, so its fixture has no read-only identity: `ro` is a second user with `allow_admin: true`, and the tests exercise the AST guard and the adapter's plan check, which are the only defences there.

`tests/live/test_conformance.py` is the adapter conformance suite from the roadmap. Every adapter must:

- refuse the admin and the write-capable identity at preflight, for what they may do (not because the check failed), and accept the read-only one;
- estimate from the planner without running the query, return errors as failed estimates, grow with scan size, and count a table scanned twice as twice the bytes;
- cap rows, enforce the statement timeout on the server, keep serving estimates while a slow query runs (one connection per thread), refuse routing, and refuse a write in a database-level read-only mode even for the write-capable identity (the AST guard is not involved);
- list and describe tables, and allow, block and hold through the full `Guard` path with audit records.

`tests/live/test_engines.py` checks each engine's own defences: Postgres stops writes hidden in CTEs, `nextval` and temp tables, refuses stacked statements at the protocol, and agrees with sqlglot on backslashes; ClickHouse enforces `max_rows_to_read`, prunes partitions, fails closed on non-MergeTree tables, refuses in-query `SETTINGS` and tags `system.query_log`; Trino fails closed without statistics, enforces `query_max_scan_physical_bytes` and refuses DDL in the read-only transaction; MySQL and MariaDB really run `/*! ... */` comments (so the guard blocks them), and keep sqlglot's reading of quotes and backslashes even when the server's global `sql_mode` has `ANSI_QUOTES` and `NO_BACKSLASH_ESCAPES`.

`tests/live/test_engines_heavy.py` does the same for the heavy engines: SQL Server's plan check refuses writes, stacked batches, `SELECT INTO`, `EXEC`, `WAITFOR` and `NEXT VALUE FOR`, the timeout leaves nothing running on the server, a default schema the guard does not know is refused, and the server nests comments as sqlglot does; Oracle's read-only transaction really lets DDL through, which the plan check stops, `DBMS_XMLGEN` and `XMLQUERY` really read a table named in a string (so the guard blocks them), q-quotes parse alike, and the call timeout stops the server-side query; StarRocks really ignores `transaction_read_only`, which the sink check covers, enforces `sql_select_limit` and `query_timeout`, and agrees with sqlglot on quotes and comments; Dremio really ends nested comments early (the bypass found in this work), every OSS user is an administrator, the plan check refuses writes and DDL, filtered scans are counted at full size, and the timeout cancels the job on the server.

## Live tests against Snowflake

`tests/live/test_snowflake.py` runs the Snowflake adapter against a real account set up by [`tests/live/snowflake/setup.sql`](../tests/live/snowflake/setup.sql) (steps in [`tests/live/snowflake/README.md`](../tests/live/snowflake/README.md)). It needs credentials, so it runs only when `STOPLOG_LIVE_ENGINES` names `snowflake`, in the `Live Snowflake` workflow with secrets from the `snowflake-live` environment. It checks that preflight refuses admin roles and the write-capable `STOPLOG_RW` and `STOPLOG_NESTED` roles from real `SHOW GRANTS` output; that a plain read-only session can write through a secondary role while Stoplog's session cannot; that `EXPLAIN USING JSON` prunes, counts columns and repeated scans, and runs nothing; the row cap, the server-side timeout, a slow query not holding up estimates, stacked statements refused by the connector; that the query tag, role and warehouse appear in `QUERY_HISTORY` and routed queries run on the capped warehouse; and the full `Guard` path. The lexer probes run there too. `test_cost_estimate_accuracy` compares estimates with `QUERY_HISTORY` on the test data and TPC-H SF1 and SF10 and writes `snowflake-accuracy.json`.

## Live tests against BigQuery

`tests/live/test_bigquery.py` runs the BigQuery adapter against a real project (the free sandbox) set up by [`tests/live/bigquery/setup.sh`](../tests/live/bigquery/setup.sh) (steps in [`tests/live/bigquery/README.md`](../tests/live/bigquery/README.md)). It runs only when `STOPLOG_LIVE_ENGINES` names `bigquery`, in the `Live BigQuery` workflow, which signs in with no secret through workload identity federation from the `bigquery-live` environment. It checks that preflight accepts the read-only service account and refuses a dataset-level writer and a project-level `dataEditor` from real IAM answers, and that both decoys really can create tables; that BigQuery runs stacked statements as a script while the adapter refuses them; that dry runs prune partitions and columns, mark clustered tables `upper_bound`, count the 10 MB minimum per table, list routines, return errors and run nothing; labels, `job_timeout_ms` and the identity on the job; `maximum_bytes_billed` stopping an over-cap job; the timeout stopping the job on the server; a slow query not holding up estimates; and the full `Guard` path, including a join of three tiny tables and an `INFORMATION_SCHEMA` query under the byte backstop. The lexer probes run there too. `test_cost_estimate_accuracy` writes `bigquery-accuracy.json`.

## Generated adversarial suites

`tests/adversarial/` builds cases from named parts, so a failing id says which combination got through (for example `mysql-in-cte@schema-quoted`). Every family asserts a decision, and every must-block family has must-pass twins so the guard is not simply blocking everything:

| File | What it generates |
|---|---|
| `test_hidden_writes.py` | 28 writes, DDL and session changes × 14 ways to hide them (stacked, behind comments, in a CTE or derived table, EXPLAIN, odd whitespace, case) × 12 dialects |
| `test_restricted_tables.py` | `users_pii` from 30 query positions × every spelling (case, the dialect's quotes, schema and catalog paths) × 12 dialects, twins on similar allowed names, and 42 dialect table syntaxes (time travel, sampling, partitions, pivots, FROM-first) |
| `test_blocked_columns.py` | blocked columns in 27 clauses and through stars, whole-row references, `COLUMNS()`, positions, NATURAL and USING joins, HAVING, QUALIFY and correlation |
| `test_required_filters.py` | 30 tautologies and filters that keep every row × 5 table forms × 12 dialects, against 16 real filters |
| `test_comment_tricks.py` | MySQL-family executable comments and hints, nested comments and control characters, with plain comments, CRLF and Unicode strings that must pass |
| `test_corpus_mutations.py` | each corpus case with its whitespace, comments and keyword case rewritten on sqlglot's tokens; the decision and rule must not change |
| `test_dialect_matrix.py` | each portable corpus case parsed as all 12 dialects |
| `test_fuzz.py` | 1,500 seeded random queries (CTEs, joins, subqueries, unions) with one planted danger or none, checked against the answer the generator knows; Hypothesis properties (never raises, deterministic, noise is blocked or a plain read, the LIMIT rewrite keeps the decision, any appended payload blocks) |
| `test_readonly_differential.py` | everything the guard allows, from the fuzzer and the attack families, run on a read-only DuckDB file: no write error, and the file's checksum must not change |

A failing seed in `test_fuzz.py` replays exactly; fix the guard and keep the seed.

`tests/live/test_lexer_agreement.py` sends about 100 probes to each live engine through its adapter: two-column SELECTs with a comment form, quote form or odd character between the columns. Whenever the server runs a probe, the guard must block it or the server must return the same number of columns sqlglot saw. It found that Postgres and SQL Server stop at a NUL byte and that Oracle continues a `--` comment past a lone carriage return; the guard's `control_character` rule blocks both.

`tests/live/test_rewrite_agreement.py` checks the one place Stoplog changes SQL. For about 20 quote, comment and literal forms that sqlglot re-spells, it runs the original and the LIMIT rewrite on each live engine and asserts the same columns and rows whenever the server takes the original. It also runs `WITH TIES`, `PERCENT` and `LIMIT n BY` queries that return more rows than the cap, and asserts the rewrite returns at most the cap. The same checks without a server, plus fault injection into sqlglot's generator, are in `tests/test_rewrite_safety.py`.

## CI

`.github/workflows/ci.yml` runs on every pull request and every push to `main`:

- `pytest` on Python 3.11, 3.12 and 3.13 (Linux) with every adapter extra installed (`.[all,dev]`), and with the light local warehouses from `tests/live/compose.yaml` running and `STOPLOG_LIVE=1`, so the live tests run on every pull request.
- `live-heavy`: the heavy engines (SQL Server, Oracle, StarRocks, Dremio) on Python 3.13 in a job of their own, after freeing disk space on the runner.
- `scripts/ci_test_report.py` reads the JUnit report, writes the totals to the run summary with progress toward the 10,000-case launch gate, and **fails the job if any test is skipped**, failed or errored, or if no tests ran.
- `stoplog bench` over the dangerous-SQL corpus.
- A wheel and sdist build, then `stoplog demo` from the wheel in a clean virtualenv.
- `lint`: `ruff check`, `ruff format --check` and `mypy` on `src/` (versions pinned in the `dev` extra), and a check that every action in every workflow is pinned by a full commit SHA.
- `other-os`: `pytest` (without `tests/live/`, which needs Docker on Linux) and `stoplog bench` on macOS and Windows, Python 3.13.

`.github/workflows/latest-deps.yml` runs every Monday: the full suite, live engines included, with the newest sqlglot and mcp installed past the bounds in `pyproject.toml`. sqlglot changes its parser in minor releases, and the guard's decisions depend on it, so a change shows up there before it reaches a user. `.github/dependabot.yml` opens weekly update PRs for the actions and the Python dependencies; sqlglot and mcp each get their own PR.

Actions are pinned by commit SHA and every workflow declares minimal permissions (read-only `contents`; `id-token: write` only in the jobs that publish or sign in to a cloud warehouse). The Postgres, ClickHouse, Trino, MySQL, MariaDB, SQL Server, Oracle, StarRocks and Dremio tests run against real servers; Snowflake and BigQuery also run live in their own workflows; Databricks is still mocked.

| Area | File | Against |
|---|---|---|
| AST guard, rewrites, latency | `tests/test_ast_guard.py` | the corpus in `src/stoplog/data/dangerous_sql.yaml` plus focused cases |
| Generated attacks, mutations, dialect matrix, fuzzing | `tests/adversarial/` | the guard in every dialect; a read-only DuckDB database |
| Cost thresholds, malformed estimates, budget edges, fault injection | `tests/test_engine_edges.py` | a scripted fake adapter |
| Faults at every step of the governed path, malformed results, corrupt stores | `tests/test_fault_injection.py` | a scripted fake adapter |
| Lexer agreement | `tests/live/test_lexer_agreement.py` | **real** servers in Docker |
| LIMIT rewrite re-check, adapter dialects | `tests/test_rewrite_safety.py` | the guard in every dialect; a faulty generator |
| Rewrite agreement | `tests/live/test_rewrite_agreement.py` | **real** servers in Docker |
| Policy schema and cost decisions | `tests/test_policy.py` | pure functions |
| Governed path: holds, approvals, budgets, routing, fail-closed, audit | `tests/test_engine.py` | a scripted fake adapter |
| DuckDB adapter, demo, CLI | `tests/test_duckdb_cli.py` | a real local DuckDB database |
| MCP server | `tests/test_mcp_e2e.py` | the official MCP client, in-process and over stdio |
| Postgres, ClickHouse, Trino, MySQL, MariaDB, SQL Server, Oracle, StarRocks, Dremio | `tests/live/` | **real** servers in Docker (`STOPLOG_LIVE=1`) |
| SQL Server, Oracle, StarRocks, Dremio: config, plan parsing, fail-closed paths | `tests/test_heavy_adapters.py` | pure functions and a fake Dremio API |
| Same adapters: config, grant parsing, estimate arithmetic | `tests/test_self_hosted_adapters.py` | pure functions and a fake Trino client |
| Snowflake, BigQuery, Databricks | `tests/test_warehouse_adapters.py` | **mocked** connections and clients |
| Snowflake, BigQuery, Databricks live | `tests/live/test_snowflake.py`, `test_bigquery.py`, `test_databricks.py` | **real** accounts in the `Live Snowflake`, `Live BigQuery` and `Live Databricks` workflows (setup in `tests/live/<warehouse>/README.md`) |

## What the warehouse mocks do and don't prove

They check the SQL each adapter sends (`EXPLAIN USING JSON`, `EXPLAIN COST`, `ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS`, `SET STATEMENT_TIMEOUT`), the BigQuery job configuration (`dry_run`, `use_query_cache`, `maximum_bytes_billed`, `job_timeout_ms`, labels) using the real `google-cloud-bigquery` `QueryJobConfig`, how dry-run output is parsed, and that admin roles, inherited write grants and workspace admins are refused.

They do not prove the adapters work against live accounts. Before calling an adapter supported, run these by hand:

- Snowflake: `stoplog doctor` with a read-only role and with `SYSADMIN` (must refuse); `EXPLAIN USING JSON` output shape on a clustered table; that `QUERY_TAG` and the timeout appear in `QUERY_HISTORY`; that a routed query runs on the capped warehouse; calibrate `scan_bytes_per_second_per_credit`.
- BigQuery: dry-run bytes match `total_bytes_billed` on a few real queries; a query over `maximum_bytes_billed` fails before billing; labels appear in `INFORMATION_SCHEMA.JOBS`.
- Databricks: done live in the `Live Databricks` workflow (162 of 162 on Free Edition). Not covered live: an admin service principal (refused by `is_member('admins')`, covered by mocks), a table without statistics, and a separate routing warehouse (Free Edition has one warehouse).
