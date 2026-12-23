# ClickHouse

Tested against a real ClickHouse 25.8 server in CI (Docker, [`tests/live/compose.yaml`](../../tests/live/compose.yaml)). ClickHouse Cloud uses the same adapter over HTTPS but is untested.

```bash
pip install "stoplog[clickhouse]"
```

## 1. Create a read-only identity

As a user with access management (`default` with `access_management = 1`, or an admin role):

```sql
CREATE USER stoplog_ro IDENTIFIED BY 'change-me';
GRANT SELECT ON analytics.* TO stoplog_ro;
```

These are the statements the CI setup uses. Give the user nothing else: no `INSERT`, `ALTER`, `CREATE`, `DROP`, `TRUNCATE`, `SYSTEM`, `KILL`, access management, or source grants (`URL`, `S3`, `FILE`, `REMOTE` and the like), directly or through roles.

## 2. Connect Stoplog

```yaml
connection:
  type: clickhouse
  host: clickhouse.internal
  port: 8443                          # HTTP(S) interface
  secure: true
  username: stoplog_ro
  password: env:CLICKHOUSE_PASSWORD
  database: analytics
  usd_per_tib: 6.25                   # scan-price proxy; or use byte caps
```

Then run `stoplog doctor --policy policies.yaml`.

## 3. What Stoplog enforces on ClickHouse

| Layer | What it does |
|---|---|
| AST guard | Everything in the README's "What it enforces" table, plus ClickHouse's `url()`, `file()`, `s3()` and `remote()` table functions and `SETTINGS` overrides inside a query, blocked by default. |
| Startup check | Refuses a user with write, DDL, `SYSTEM`, `KILL`, access-management or external-source grants, including through roles. |
| Database read-only | Every query is sent with `readonly=1`, so the server refuses writes and any setting change. |
| Run time | `max_execution_time`, `max_result_rows`, and **`max_rows_to_read` set just above the estimate** (estimated rows × 1.2 + 100,000, `read_overflow_mode = 'throw'`): a real server-side cap on what a query may read (`hard_row_cap: true`, the default). `log_comment` carries the Stoplog query id into `system.query_log`. |

## 4. Cost estimates and accuracy

- **Source:** `EXPLAIN ESTIMATE` returns, per MergeTree table, the rows in the granules left after primary-key and partition pruning, an upper bound on rows read. Bytes = rows × the table's average uncompressed bytes per row over all columns (`system.tables.total_bytes_uncompressed`), the unit ClickHouse's own `read_bytes` uses.
- **Measured live** (seven query shapes against `read_bytes`): no estimate is below what ClickHouse read; the closest ratio is 1.0005. Compressed sizes, used before, under-counted by about 4x.
- **Subqueries outside `FROM`** (including `IN (SELECT ...)`) are priced at the full size of every table the query reads, without `EXPLAIN`: ClickHouse would run them while explaining. Rewrite them as a `JOIN` to get a pruned estimate.
- **Strings** count 8 more bytes per row, and nested strings (arrays, maps) more, because `read_bytes` counts them in memory.
- **Fails closed:** a referenced table that is not MergeTree (Memory, Log, engines over other systems, or a view over one) has no estimate, and cost rules block the query. A server too old to report `total_bytes_uncompressed` fails every estimate.
- **Tier:** `heuristic`. Self-hosted ClickHouse does not bill per query (ClickHouse Cloud bills compute time), so USD is a scan-price proxy.

Details: [`docs/COST_ESTIMATES.md`](../COST_ESTIMATES.md#clickhouse).
