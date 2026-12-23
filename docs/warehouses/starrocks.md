# StarRocks

Tested against a real StarRocks 3.5 server (the all-in-one image) in CI (Docker, [`tests/live/compose.yaml`](../../tests/live/compose.yaml), `heavy` profile). CelerData and shared-data clusters are untested.

```bash
pip install "stoplog[starrocks]"
```

## 1. Create a read-only identity

As `root` or a user with `user_admin` (database `shop`):

```sql
CREATE USER stoplog_ro IDENTIFIED BY 'change-me';
GRANT SELECT ON ALL TABLES IN DATABASE shop TO USER stoplog_ro;
```

These are the statements the CI setup uses. Give the user no privilege other than `SELECT` or `USAGE`, directly or through roles, and none of the built-in admin roles (`root`, `cluster_admin`, `db_admin`, `user_admin`, `security_admin`).

**Collect statistics** after loading data: `ANALYZE TABLE shop.orders;`. A table with no statistics yet is planned as one row whatever it holds, so Stoplog fails its estimate and cost rules block queries on it until `ANALYZE` has run.

## 2. Connect Stoplog

```yaml
connection:
  type: starrocks
  host: starrocks-fe.internal
  port: 9030                          # the frontend's MySQL-protocol port
  user: stoplog_ro
  password: env:STARROCKS_PASSWORD
  database: shop
  usd_per_tib: 6.25                   # scan-price proxy; or use byte caps
```

Then run `stoplog doctor --policy policies.yaml`.

## 3. What Stoplog enforces on StarRocks

| Layer | What it does |
|---|---|
| AST guard | Everything in the README's "What it enforces" table, plus `/*! */` comments, nested comments, `/*+ SET_VAR(...) */` hints (which could lift the time limit) and the `_statistics_` column-statistics tables. |
| Startup check | Refuses `root`, the built-in admin roles and any privilege other than `SELECT` or `USAGE`, directly or through roles (expanded recursively). |
| Before every query | StarRocks accepts `SET transaction_read_only` but ignores it, so the server's plan may only have a `RESULT SINK`: an `INSERT` (`OLAP TABLE SINK`), `INSERT INTO FILES` (a table-function sink) and DDL (which cannot be explained) are refused. |
| Run time | `query_timeout` and `sql_select_limit` (the row cap + 1), both enforced by the server. |
| Not available | No per-query byte cap. |

## 4. Cost estimates and accuracy

- **Source:** `EXPLAIN COSTS` gives each scan's exact tablet list (`tabletList`) and the statistics of the columns it reads. Each scan is sized at the rows held by exactly those tablets, counted live on the backends (`information_schema.be_tablets`, replicas at their partition's visible version only), × (column width + a 4-byte offset per string column + a null-flag byte per column) + 1%. Pruned partitions and tablets are left out exactly; a point lookup is sized at one tablet. The read-only user above can read `be_tablets` and `partitions_meta` with no extra grant.
- **Merge-on-read tables:** aggregate-key and unique-key tables are read before their versions are merged (measured: 4x the rows the plan counts until compaction). `be_tablets` counts those rows; when it cannot be read, their estimate fails (fail-closed). Duplicate-key and primary-key tables fall back to the whole table instead.
- **Columns without statistics** are sized at their declared type (`VARCHAR(n)` at n + 4 bytes); an unbounded type with no statistics (`STRING`, `JSON`, arrays) fails the estimate. Run `ANALYZE TABLE` to size strings at their average length.
- **Measured live** (16 query shapes against StarRocks's `BytesRead`, 4 runs): no estimate is below what StarRocks read. Closest 1.01 (full scans, strings, aggregate keys); point lookup 14.8x and partitioned one-day filter 4.3x, because StarRocks also skips pages and columns inside the tablets it reads, which the plan does not show.
- **String widths:** a string column is sized at its average length only when `ANALYZE` ran after the table's last load; otherwise at its declared length (`VARCHAR(n)` at n + 4 bytes; `STRING` is `VARCHAR(65533)`, so scans of it are priced high until the next `ANALYZE`). `JSON`, arrays and other unbounded types fail the estimate when their statistics are older than the last load. Run `ANALYZE TABLE` after loads to keep string estimates tight.
- **Tier:** `heuristic`. StarRocks does not bill per query, so USD is a scan-price proxy.

Details: [`docs/COST_ESTIMATES.md`](../COST_ESTIMATES.md#starrocks).

## Known limits

- Tablet row counts are verified on the single-node image only; clusters with several replicas and shared-data clusters are untested.
- External catalogs (Hive, Iceberg through StarRocks) are untested; the `catalog` setting exists but CI uses the default catalog.
