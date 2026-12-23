# MySQL and MariaDB

One adapter for both (it reads the flavor from `VERSION()`). Tested against real MySQL 8.4 and MariaDB 11.8 servers in CI (Docker, [`tests/live/compose.yaml`](../../tests/live/compose.yaml)). Aurora MySQL, RDS and PlanetScale are untested.

```bash
pip install "stoplog[mysql]"
```

## 1. Create a read-only identity

As an admin (`shop` is the database the agent reads):

```sql
CREATE USER 'stoplog_ro'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT, SHOW VIEW ON shop.* TO 'stoplog_ro'@'%';
```

These are the statements the CI setup uses on both servers. Restrict the host part (`'stoplog_ro'@'10.0.%'`) to where Stoplog runs. Give the user nothing beyond `SELECT`, `SHOW VIEW`, `SHOW DATABASES` and `USAGE`, directly or through roles, and never `WITH GRANT OPTION`.

**Leave automatic statistics on.** Estimates use each table's size from `information_schema`, which InnoDB refreshes after 10% of the rows change. A table with `STATS_AUTO_RECALC = 0` (or with `innodb_stats_auto_recalc` off and no table override) fails the estimate, so cost rules block queries on it.

## 2. Connect Stoplog

```yaml
connection:
  type: mysql                         # also for MariaDB
  host: mysql.internal
  port: 3306
  user: stoplog_ro
  password: env:MYSQL_PASSWORD
  database: shop
  ssl_ca: /etc/ssl/certs/mysql-ca.pem
  usd_per_tib: 6.25                   # scan-price proxy; or use byte caps
```

Then run `stoplog doctor --policy policies.yaml`.

## 3. What Stoplog enforces on MySQL and MariaDB

| Layer | What it does |
|---|---|
| AST guard | Everything in the README's "What it enforces" table, plus `LOAD DATA`, `INTO OUTFILE`, `SLEEP`, `BENCHMARK`, `/*! ... */` comments (which MySQL runs) and `/*+ ... */` hints (which can lift the time limit), and the statistics tables `mysql.column_stats` and `COLUMN_STATISTICS`. |
| Startup check | Refuses any privilege other than `SELECT`, `SHOW VIEW`, `SHOW DATABASES` and `USAGE`, directly or through roles, and `WITH GRANT OPTION`. |
| Database read-only | Every query runs in `START TRANSACTION READ ONLY` and is rolled back. The session pins `sql_mode` (no `ANSI_QUOTES`, no `NO_BACKSLASH_ESCAPES`) so the server reads quotes and backslashes the way Stoplog's parser does. |
| Run time | `max_execution_time` (MySQL, `SELECT` only) or `max_statement_time` (MariaDB), set before each query. |
| Not available | No per-query byte cap. |

## 4. Cost estimates and accuracy

Decided by the project owner on 2026-12-15: **every table a query reads is priced at its full size, plus 10%,** unless its index range can be measured.

- **Source:** `EXPLAIN FORMAT=JSON` (plans only) names the table accesses. Each is priced at the table's `DATA_LENGTH + INDEX_LENGTH`, plus 10% because InnoDB recalculates those sizes only after 10% of the rows change. A table the plan reads twice (a self-join, a `UNION`) counts twice. MySQL sessions set `information_schema_stats_expiry = 0`, so sizes are not served from the day-long cache.
- **Unique-key lookups are exact.** A `const` or `system` access (one row by a primary or unique key, read once) is priced by its B-tree descent.
- **Measured index ranges:** for constant bounds on one index of a table of at least `lookup_min_bytes` (64 MiB), Stoplog first counts the range with an index-only query limited to `lookup_timeout_seconds` (1 s; 0 turns it off). Needs MySQL 8.3+ or MariaDB.
- **Why whole tables:** the optimizer's row counts are guesses, not bounds. The earlier page model built on them was 0.2% low once on a fresh container and, on a key holding a tenth of the rows, priced `FORCE INDEX` at 3% of what MySQL read (36x low). So a filtered query now costs about as much as a full scan of its tables; byte caps set for the old model may need raising.
- **Measured live** (12 probes on each server, including a skewed key, a forced index, a 250-value `IN` list, a join on the skewed key and a wide full scan, against distinct pages read): none is low on MySQL 8.4 or MariaDB 11.8; the lowest ratio is 1.10 across three fresh containers in a row.
- **Tier:** `heuristic`. Neither server bills per query, so USD is a scan-price proxy.

Details: [`docs/COST_ESTIMATES.md`](../COST_ESTIMATES.md#mysql-and-mariadb).

## Known limits

- MariaDB stops `BENCHMARK()` at the time limit but reports success; the AST guard blocks `BENCHMARK` anyway.
- The 10% statistics margin passed a grown-table check, but InnoDB had already refreshed the statistics in that run, so the margin itself is not yet tested on provably stale statistics.
