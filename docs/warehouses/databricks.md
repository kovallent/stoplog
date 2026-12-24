# Databricks

Tested against a live Databricks Free Edition workspace (2X-Small serverless SQL warehouse) in the `Live Databricks` workflow (162 of 162 pass), plus mocks. The statements below follow [`tests/live/databricks/setup.sql`](../../tests/live/databricks/setup.sql), which those runs use, without its test decoys. Unity Catalog is assumed.

```bash
pip install "stoplog[databricks]"
```

## 1. Create a read-only identity

1. **Service principal.** Settings > Identity and access > Service principals > Add, named `stoplog-ro`. Do not add it to the `admins` group.
2. **OAuth secret.** Open the service principal > Secrets > Generate secret. Give it only the `sql` scope. Note the Client ID (the Application ID) and the secret.
3. **Warehouse.** SQL Warehouses > your warehouse > Permissions > add `stoplog-ro` with **Can use**. Never make it the owner: an owner can manage the warehouse.
4. **Grants.** In the SQL editor, as an admin, replace the Application ID and the catalog and schema:

```sql
GRANT USE CATALOG ON CATALOG main TO `00000000-0000-0000-0000-000000000000`;
GRANT USE SCHEMA, SELECT, EXECUTE ON SCHEMA main.sales TO `00000000-0000-0000-0000-000000000000`;
```

`EXECUTE` lets the agent call SQL functions in the schema; leave it out if it needs none.

5. **Remove the default `CREATE` privileges.** Every Unity Catalog workspace grants all workspace users `CREATE TABLE`, `CREATE VOLUME`, `CREATE MODEL`, `CREATE FUNCTION` and `CREATE MATERIALIZED VIEW` on the workspace catalog's `default` schema. A new service principal inherits them, so Stoplog refuses it. Find the grantee that holds them, then revoke them from it:

```sql
SELECT grantee, privilege_type FROM workspace.information_schema.schema_privileges WHERE schema_name = 'default';
REVOKE CREATE TABLE, CREATE VOLUME, CREATE MODEL, CREATE FUNCTION, CREATE MATERIALIZED VIEW
  ON SCHEMA workspace.default FROM `account users`;
```

Replace `account users` with the grantee the first query shows, and `workspace` with your workspace catalog. The live setup script revokes these from every grantee but the admin running it.

6. **Statistics.** Delta tables are sized by their files and need none. For other tables, run `ANALYZE TABLE ... COMPUTE STATISTICS`: without statistics, `EXPLAIN COST` reports about 8 EiB, and Stoplog treats that as no estimate (blocked while cost rules are on).

## 2. Connect Stoplog

```yaml
connection:
  type: databricks
  server_hostname: dbc-12345678-abcd.cloud.databricks.com   # warehouse > Connection details
  http_path: /sql/1.0/warehouses/abc123
  client_id: 00000000-0000-0000-0000-000000000000
  client_secret: env:DATABRICKS_CLIENT_SECRET
  catalog: main
  schema: sales
  dbu_per_hour: 12                    # your warehouse size (2X-Small serverless: 4)
  dbu_usd: 0.70                       # your $ per DBU
  # lookup_timeout_seconds: 5         # partition size lookup before a query; 0 = off
  # routing_http_path: /sql/1.0/warehouses/capped   # optional capped warehouse
```

A personal access token (`access_token: env:DATABRICKS_TOKEN`) also works, but a service principal with OAuth is what Databricks recommends for unattended use. Then run `stoplog doctor --policy policies.yaml`.

## 3. What Stoplog enforces on Databricks

| Layer | What it does |
|---|---|
| AST guard | Everything in the README's "What it enforces" table, plus `secret()`, `reflect()`, `java_method()` and `ai_query` and the other AI functions blocked by default. |
| Startup check | Refuses workspace admins (`is_member('admins')`) unless `allow_admin: true`, and any identity that holds a Unity Catalog privilege other than `USE CATALOG`, `USE SCHEMA`, `SELECT`, `EXECUTE`, `READ VOLUME`, `BROWSE`, `READ FILES` or `USE CONNECTION`, or owns a catalog, schema, table or volume, directly or through a group (read from `system.information_schema`). A check that cannot run refuses. |
| Before every query | Databricks has no read-only session, so the warehouse's own plan (`EXPLAIN`) must be a plain query: a command or write node, SQL scripting, any UDF node (Photon shows a Python UDF as `PhotonScalarUDF`), or a model or HTTP call, including inside a SQL function, is refused. Only one parsed query is sent to `EXPLAIN`, because `EXPLAIN EXECUTE IMMEDIATE '...'` has been seen to run its statement on Databricks. |
| Run time | `SET STATEMENT_TIMEOUT` per query, query tags (agent, session, Stoplog query id) in query history, optional routing to `routing_http_path`. |
| Not enforced by Databricks | No per-query DBU cap. The backstops are the timeout and routing. |

## 4. Cost estimates and accuracy

- **Source:** the tables come from `EXPLAIN COST`; each Delta table is sized by its files (`DESCRIBE DETAIL`) plus the footers a scan reads again. Other tables use the plan's `sizeInBytes`.
- **Partition filters.** On tables of at least `lookup_min_bytes` (64 MiB), Stoplog first adds up the sizes of the files in the partitions the query asks for. The lookup reads no columns, runs for at most `lookup_timeout_seconds` (default 5; 0 turns it off), and is used only when the warehouse's own plans show that it leaves at least the files the query reads. Filter directly on the partition column of the table, not through a view, to get the smaller figure. Clustering and other file skipping are not credited.
- **Measured live** (2026-12-23, Free Edition, 2X-Small serverless, result cache off, 41 queries: partitioned tables of small files, single large files, liquid clustering, deleted rows, older versions, the `samples` catalog): bytes read stayed within the estimate on 41 of 41. On a 5M-row table with 365 daily partitions, reading every column: one day is priced at 0.76 MB (it read 0.75 MB; the estimate used to be 585 MB), one month at 23.5 MB (read 23.3 MB) and the whole table at 278 MB (read 274 MB). Estimates count every column, so a query on a few columns reads much less. Estimates that look up partitions took 1.2 to 2 seconds in all.
- **Deleted rows and older versions.** A file with a deletion vector costs about 2 MiB more to read, and the estimate counts it; `OPTIMIZE` or `REORG TABLE … APPLY (PURGE)` lowers both. A table read `VERSION AS OF` needs the lookup to be priced: with it off, if it fails, or if a query reads more than 4 older table versions, there is no estimate.
- **DBUs:** `dbu_per_hour` × max(1 s, bytes ÷ `scan_bytes_per_second`) ÷ 3600 × `dbu_usd`. Live queries took 0.02 to 0.6 s, under the 1 s minimum charged, so the USD estimate stayed above the execution time's DBU cost on 21 of 21. Tier: `heuristic`. Serverless warehouses bill for uptime, not per query, so the per-query USD is a scan-price proxy.
- **Actual cost:** not read back per query; budgets keep the estimate.

Details: [`docs/COST_ESTIMATES.md`](../COST_ESTIMATES.md#databricks).

## Known limits

- Routing uses one `dbu_per_hour` for both warehouses; a routing warehouse of a different size is not re-priced yet.
- Tested on Free Edition only (one serverless 2X-Small warehouse). Classic and pro warehouses and Hive metastore tables are untested.
