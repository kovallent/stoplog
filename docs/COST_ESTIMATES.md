# Cost estimates

Stoplog estimates cost before execution with the warehouse's own planner, then applies deterministic formulas. No query runs to produce an estimate.

| Tier | Meaning |
|---|---|
| `exact` | The warehouse reports the bytes it will bill (BigQuery on-demand, plain tables). |
| `upper_bound` | A scan size after compile-time pruning; the real scan is usually smaller. |
| `heuristic` | A model with stated assumptions. |

`cost.min_accuracy` makes Stoplog treat lower tiers as "no estimate" (and so block when cost rules are on).

## BigQuery
- Dry-run job with `use_query_cache=False`: `total_bytes_processed`, `statement_type`, the referenced tables and the referenced routines.
- On-demand pricing bills at least 10 MB per referenced table and per query, rounded up to the MB. The estimate keeps the dry run's bytes in `bytes` and prices `details.billed_bytes_upper` = round-up(bytes) + 11 MiB per referenced table, at least 10 MiB. USD = that / TiB × `usd_per_tib` (default 6.25, the on-demand list price; set yours). Under capacity (editions) pricing the bytes are still right but the USD figure is not your marginal cost; use byte caps instead.
- Tier: `exact` when every referenced table is a plain table; `upper_bound` when one is clustered (block pruning happens at run time, so the dry run counts the partitions it cannot rule out at plan time) or is a view or materialized view; `heuristic` when one is external.
- At run time `maximum_bytes_billed` is set to the billed upper bound + 20% + 10 MiB, so BigQuery itself fails the job if it would bill more.
- Queries that call remote functions or Python UDFs are not priced by the dry run and are blocked; generative AI functions (`AI.*`, `ML.GENERATE_*`) are blocked by the guard for the same reason.
- Measured live: see `tests/live/test_bigquery.py::test_cost_estimate_accuracy` (report `bigquery-accuracy.json`).

## Snowflake
- `EXPLAIN USING JSON <sql>` compiles without running. `GlobalStats.bytesAssigned` is the size of the micro-partitions left after compile-time pruning, all columns included (reading fewer columns does not lower it).
- Measured live on 2026-12-14 (X-Small, 31 queries on generated data and TPC-H SF1/SF10, result cache off). `GET_QUERY_OPERATOR_STATS` shows every TableScan read exactly the partitions EXPLAIN assigned, and at most 0.22% more bytes than `bytesAssigned`. `QUERY_HISTORY.BYTES_SCANNED` reports 3.4x to 4.2x more on date-range filters, sometimes more than the whole table; it counts more than the table scan, so Stoplog does not use it as the yardstick. Stoplog estimates `bytesAssigned` x `scan_overhead_factor` (default 1.01). The older 4x margin is still available with `pruned_scan_factor: 4.0`, applied only when compile-time pruning skipped partitions and capped at the whole table. The live suite asserts on every run that operator bytes stay at or below the estimate and partitions at or below the assigned count. Reports: `tests/live/test_snowflake.py::test_cost_estimate_accuracy` and `::test_range_scan_probe`.
- Measured scan throughput on X-Small was 0.55 to 2.2 GiB/s (median about 1 GiB/s) for queries that ran longer than half a second; the default `scan_bytes_per_second_per_credit` is 512 MiB/s, below all of them.
- Every estimate reads the warehouse it prices with `SHOW WAREHOUSES` (metadata, no credits), on every query, so a warehouse changed after startup is caught on the next query. The lookup keeps only the exact name (`LIKE` treats `_` as a wildcard). If the warehouse cannot be read, the estimate fails and the query is blocked.
- **Only `STANDARD` warehouses are priced.** Adaptive warehouses (the default for `CREATE WAREHOUSE` in newer accounts) have no size and bill per query, at a rate Snowflake's Service Consumption Table does not publish, and per-query credits only appear in `QUERY_METERING_HISTORY` up to an hour later (`QUERY_ATTRIBUTION_HISTORY` excludes them). No pre-flight figure can be shown to stay above that bill, so on an adaptive warehouse, and on any other non-`STANDARD` type such as Snowpark-optimized, the estimate fails. With cost rules, budgets or routing on, the query is blocked; without them it runs as before. `stoplog doctor` warns at startup. Create the Stoplog warehouse with `WAREHOUSE_TYPE = STANDARD`.
- Size: the larger of the configured `warehouse_size` and the size Snowflake reports. A warehouse resized upward after setup is priced at its real size.
- Generation: `resource_constraint = STANDARD_GEN_1` is priced at 1×. `STANDARD_GEN_2`, and a warehouse that reports no generation, are priced at `gen2_credit_multiplier` (default 1.35; third parties report 1.35 on AWS and GCP and 1.25 on Azure; set yours from the Service Consumption Table or your contract). Other constraints (for example `MEMORY_16X`) fail the estimate.
- Query Acceleration Service: when it is on, credits are multiplied by 1 + `QUERY_ACCELERATION_MAX_SCALE_FACTOR`, the most extra compute it may lease. A scale factor of 0 means no limit, so the estimate fails.
- Routed queries are re-priced for the routing warehouse (its own type, size, generation and acceleration, with `routing_warehouse_size` as the configured size) and the cost rules and budgets are applied again to the higher of the two figures. A routing warehouse that cannot be priced blocks the query.
- Credits ≈ credits/hour(size) × max(60 s, bytes / (`scan_bytes_per_second_per_credit` × credits/hour)) / 3600 × multipliers. Because larger warehouses scan proportionally faster, scan-bound credits are roughly size-independent; the 60 s term models the resume minimum.
- USD = credits × `credit_usd` (default 3.0; set yours). Calibrate the throughput from your own `QUERY_HISTORY` (`BYTES_SCANNED / EXECUTION_TIME`).
- There is no per-query credit cap in Snowflake, so the run-time backstops are the statement timeout and, for heavy queries, routing to a small warehouse with its own resource monitor.

## Databricks
- `EXPLAIN COST <sql>` returns `Statistics(sizeInBytes=…)`. Stoplog sums leaf relation sizes in the optimized logical plan.
- Spark reports about 8 EiB when it has no statistics. Stoplog treats that as no estimate (blocked when cost rules are on). Run `ANALYZE TABLE … COMPUTE STATISTICS`.
- USD = `dbu_per_hour` × max(1 s, bytes / `scan_bytes_per_second`) / 3600 × `dbu_usd`. Set `dbu_per_hour` to your warehouse size (2X-Small serverless: 4).
- The leaf sizes are whole-table sizes from the Delta log (all files, all columns), even when a filter prunes partitions or files: the optimized plan's `Filter` node carries a smaller estimate, but the `Relation` does not. Bytes read can never exceed them, so on Delta tables the byte figure is an upper bound; the USD stays `heuristic`.
- Live, on Databricks Free Edition (2X-Small serverless, result cache off, 21 queries on a 5M-row partitioned table, a liquid-clustered copy, small tables and the `samples` catalog): bytes read stayed within the estimate on 21 of 21. The median query read 0.6% of the estimate and the highest read 47% (every column of every file). Partition filters read 0.04% to 1.4% (one day: 0.26 MB of 585 MB), so on large partitioned tables the estimate is very conservative and may hold or block queries that are cheap. Execution took 0.02 to 0.6 s, under the 1 s minimum the estimate charges, so estimated USD was at least the execution time's DBU cost on 21 of 21. Serverless warehouses bill for uptime, not per query, so the per-query USD is a scan-price proxy, as on the self-hosted engines.
- Before planning, the adapter refuses anything that is not one parsed query (`EXPLAIN` is not inert on Databricks: see `tests/live/test_databricks.py::test_explain_is_not_inert_on_databricks`), and a plan with a UDF node (Photon shows a Unity Catalog Python UDF as `PhotonScalarUDF`), a model or HTTP call fails the estimate.

## Self-hosted engines: Postgres, ClickHouse, Trino, MySQL, MariaDB, SQL Server, Oracle, StarRocks, Dremio

None of these bills per query. Each estimate is a byte figure from the engine's planner; USD = bytes / TiB × `usd_per_tib`, a scan-price proxy so the same `cost.*` and budget rules apply on every warehouse. Set `usd_per_tib` to what a scan is worth to you, or use `cost.approval_bytes` and `cost.max_bytes`. All are `heuristic`.

The live suite (`tests/live/test_estimate_accuracy.py`) runs seven query shapes on each engine (full scan, one column, primary-key lookup, one day, one month, group-by, self-join), runs them, and fails if an estimate is below what the engine's own counter says it read: Postgres buffers, ClickHouse `read_bytes`, MySQL/MariaDB distinct pages (at most the buffer-pool page requests and the tables' size), SQL Server and Oracle logical reads, StarRocks `BytesRead`, Dremio's job bytes. Trino's `tpch` connector reports no input bytes, so Trino is recorded only.

### Postgres
- `EXPLAIN (FORMAT JSON) <sql>` plans without running. Postgres cost units are defined relative to one sequential page read (`seq_page_cost = 1`), so bytes = total cost × `block_size` ("page-equivalents"). This includes CPU cost and reflects `LIMIT`, index scans and joins as the planner sees them. The planner assumes repeated index probes mostly hit cache, so an index scan on the inner side of a nested loop also adds (4 pages for the descent + its rows) per outer row; without that, a 2,000-probe self-join read 1.3x its estimate in buffers.
- `statement_type` is the operation of any `ModifyTable` node, so a data-modifying CTE reports `DELETE`, `UPDATE` or `INSERT`. `EXPLAIN` also checks privileges, so a read-only role gets a failed estimate for a write.
- Run-time: `statement_timeout`, `lock_timeout` and `idle_in_transaction_session_timeout` for the transaction. No byte cap exists in Postgres.

### ClickHouse
- `EXPLAIN ESTIMATE <sql>` returns, per MergeTree table, the rows in the granules left after primary-key and partition pruning (an upper bound on rows read). Bytes = rows × the table's average uncompressed bytes per row over all columns (`system.tables.total_bytes_uncompressed`; a server too old to have that column fails the estimate), the unit ClickHouse's own `read_bytes` and `max_bytes_to_read` use. (Stored, compressed bytes under-counted `read_bytes` by about 4x.)
- A referenced table whose engine is not MergeTree (or a view over one) has no estimate, and the estimate fails (blocked when cost rules are on).
- Run-time: `max_execution_time`, and `max_rows_to_read` = estimated rows × 1.2 + 100,000 with `read_overflow_mode = 'throw'`, a real server-side cap (`hard_row_cap`).

### Trino
- `EXPLAIN (TYPE IO, FORMAT JSON) <sql>` reports, per input table, the estimated rows and bytes the scan outputs after predicate pushdown and column pruning. A connector without statistics reports `NaN`; the estimate then fails.
- EXPLAIN IO lists a table once however often the query scans it, so Stoplog counts the table's references in the SQL and uses the larger of the listed sum and the largest entry × references.
- Run-time: `query_max_execution_time`, `query_max_run_time`, and `query_max_scan_physical_bytes` = estimate × 1.2 + 16 MiB (`hard_scan_cap`). Trino checks the scan limit periodically, so a query shorter than about a second can overshoot it, and connectors that report no physical input bytes (such as the `tpch` generator) are never capped by it.

### MySQL and MariaDB
- Decided by the owner on 2026-12-15: **every table a query reads is priced at its full size.** `EXPLAIN FORMAT=JSON <sql>` names the table accesses; each is priced at the table's `DATA_LENGTH + INDEX_LENGTH`, plus 10% because InnoDB recalculates those statistics only after 10% of the rows change. Only a `const` or `system` access (one row by a unique key, read once) is priced by its B-tree descent. A table the plan reads twice (a self-join, a `UNION`) counts twice. The yardstick is distinct pages read, which no plan can push past the tables' size.
- Why: the optimizer's row counts are guesses, not bounds. The earlier page model, built on them, was 0.2% low once on a fresh container, and on a key holding a tenth of the rows, `FORCE INDEX` was priced at 3% of what MySQL read (36x low); a full scan of 100-byte rows was 6% low in logical page reads. Filtered queries now cost about as much as a full scan of their tables; unique-key lookups stay exact.
- A table with `STATS_AUTO_RECALC = 0` (or with `innodb_stats_auto_recalc` off and no table override) fails the estimate, because its sizes can trail it without limit. MySQL sessions set `information_schema_stats_expiry = 0`, so sizes are not served from the day-long cache.
- Live (`tests/live/test_estimate_accuracy.py`): 12 probes, including a skewed key, a forced index, a 250-value `IN` list, a join on the skewed key and a wide full scan, against min(logical page reads, the tables' pages after `ANALYZE`); none is low on MySQL 8.4 or MariaDB 11.8. Also a table grown 9% since its last `ANALYZE`, and the fail-closed case.
- Run-time: `max_execution_time` (MySQL, SELECT only) or `max_statement_time` (MariaDB). Note that MariaDB stops `BENCHMARK()` at the limit but reports success; the AST guard blocks `BENCHMARK` anyway.

### SQL Server
- `SET SHOWPLAN_XML ON` returns the estimated plan instead of running the batch. Each operator's `EstimateIO` uses the optimizer's I/O units, where a scan of N pages costs 0.003125 + 0.000740741 × (N − 1); bytes = (pages × 1.01 + 4) × 8 KiB × (1 + rebinds + rewinds), summed over operators. The 4 pages cover the index levels above the leaves and the IAM page, which `EstimateIO` leaves out (a 717-page scan read 721).
- A batch that plans as more than one statement fails the estimate.
- Run-time: the driver's query timeout (the server cancels the query on the TDS attention), `LOCK_TIMEOUT`, and `QUERY_GOVERNOR_COST_LIMIT` at twice the plan cost checked just before (`hard_cost_cap`), so the server refuses a plan that got much costlier.

### Oracle
- `EXPLAIN PLAN` writes the plan to the session's PLAN_TABLE, which is read and rolled back. Full table and index scans count the object's blocks from optimizer statistics (`ALL_TABLES.BLOCKS`, `ALL_INDEXES.LEAF_BLOCKS`); other access paths count `IO_COST` blocks. The total is at least the root's `IO_COST`, which includes repeated inner scans of nested loops. Bytes = blocks × `block_size` (default 8 KiB). A full scan of a table without statistics falls back to its `IO_COST` and is listed under `no_statistics`.
- Run-time: `call_timeout`; the server stops the query when the driver breaks the call.

### StarRocks
- `EXPLAIN COSTS` lists every scan node with `cardinality` (rows after predicates), the exact tablets it will read (`tabletList`) and the column statistics of the columns it reads. The cardinality is not a bound (a one-day filter read 75x it), so each OLAP scan is sized at the rows held by exactly the planned tablets, read live from the backends (`information_schema.be_tablets` `NUM_ROW`). Only replicas that have reached their partition's visible version (`information_schema.partitions_meta`) count, and a tablet's largest replica is used. `NUM_ROW` counts every row in the tablet's rowsets, before aggregate and unique keys are merged and before deletes are applied, which is what a scan reads at most. Pruned partitions and tablets are therefore left out exactly, and a point lookup is sized at one tablet.
- Bytes per row: each column's width (fixed-width types at their declared size, strings at their average length plus a 4-byte offset when the statistics are fresh, see below) plus one null-flag byte per column, + 1%. A column whose statistics are `UNKNOWN` (the plan assumes 1 byte) is sized at its declared type, `CHAR(n)` and `VARCHAR(n)` at n + 4; a column of an unbounded type (`STRING`, `JSON`, arrays) with no statistics fails the estimate.
- Fallback when the tablets cannot be counted (no `tabletList`, a list that does not match `tabletsRatio`, `be_tablets` unreadable, or a replica behind): duplicate-key and primary-key tables use the whole table's rows (`EXPLAIN COSTS SELECT * FROM t`); aggregate-key and unique-key tables fail the estimate, because until compaction a scan reads every loaded version (measured: 4x the rows the plan counts) and nothing else bounds that. `SHOW TABLET` and `SHOW PARTITIONS` are not used: their counts are refreshed every `tablet_stat_update_interval_second` (300 s by default), which is why CI saw only zeros before.
- Measured live (StarRocks 3.5, 16 probes, 4 runs on fresh data): no estimate below `BytesRead`. Closest 1.01 (full scans, strings, aggregate keys); a point lookup 14.8x (StarRocks skips pages inside the tablet with its indexes, which a plan does not show); a partitioned one-day filter 4.3x (late materialization reads only the predicate column for most rows); unique keys with unmerged versions 1.55x. Before this change the same probes came in as low as 0.017x (unique keys, unmerged, with an `UNKNOWN` column), 0.43x (strings) and 0.66x (aggregate keys).
- A native table with no statistics yet (just loaded, or its `ANALYZE` failed) is planned as one row with `UNKNOWN` column statistics, whatever it holds. Such a scan fails the estimate, so cost rules block until `ANALYZE TABLE` has run.
- String columns use their average length only when their statistics are fresh: a finished `ANALYZE` job (`information_schema.analyze_status`) covering the column started after the table's newest partition version (`partitions_meta.VISIBLE_VERSION_TIME`), strictly later since both are kept to the second. Otherwise (or when either view is unreadable) they are sized at their declared length + 4 (`STRING` is `VARCHAR(65533)`); `JSON`, arrays and other unbounded types with stale statistics fail the estimate (owner decision, 2026-12-16). Measured live: after longer strings were loaded into an analyzed table, the estimate switched to the declared length and covered the read. Row counts do not depend on statistics when `be_tablets` is readable. External-catalog scans (Hive, Iceberg) keep the planner's rows and widths and are untested.
- Run-time: `query_timeout` and `sql_select_limit` (row cap + 1), both enforced by the server.

### Dremio
- `EXPLAIN PLAN FOR` gives each scan's rows and row type; bytes = rows × a width per column type, as Dremio holds it in Arrow (4 for INTEGER, 8 for BIGINT/DOUBLE/TIMESTAMP/DATE, 16 for DECIMAL, 32 for strings and binaries) plus the validity bits. Dremio's `io` cost is 0 for Iceberg tables, so it is not used.
- A scan's rows are reported after pushed-down filters, which would under-count what it reads, so a filtered scan is planned again without the filter and counted at full size. An unknown leaf node fails the estimate.
- Run-time: the job is cancelled on the server when the timeout passes. Dremio OSS has no per-query time limit of its own.

## DuckDB (demo)
- `EXPLAIN (FORMAT JSON)`; for each scan, table rows × projected columns × 8 bytes, × `scale_factor`.
- USD uses `usd_per_tib` to simulate on-demand pricing. DuckDB itself is free.
