# Dremio

Tested against a real Dremio OSS 26 server in CI (Docker, [`tests/live/compose.yaml`](../../tests/live/compose.yaml), `heavy` profile). Dremio Enterprise and Dremio Cloud are untested. The adapter uses Dremio's REST API through the standard library, so the base install is enough:

```bash
pip install stoplog
```

## 1. Create an identity

**Read this first: Dremio OSS has no access control.** Every user is an administrator: any user can create users and sources, run `ALTER SYSTEM`, and write tables where a source allows it, and `GRANT` fails. There is no read-only identity to create on OSS. Stoplog refuses administrators unless you set `allow_admin: true`, so on OSS that flag is required, and the AST guard and the plan check below are the only defences. Prefer an edition with access control for production, and keep writable sources (for example a writable `$scratch` or Iceberg catalog) away from the Stoplog user where you can.

On OSS, create a dedicated user in the Dremio UI (Settings > Users > Add user) so that Stoplog's jobs are attributable in the job history.

**On Dremio Enterprise or Cloud,** create a non-admin user and grant only `SELECT` on what the agent reads, for example `GRANT SELECT ON SPACE sales TO USER stoplog_agent;` (see Dremio's [GRANT reference](https://docs.dremio.com/current/reference/sql/commands/rbac)). This is untested. Stoplog cannot read Dremio privileges yet, so a non-admin user also needs `allow_write_grants: true`, which tells Stoplog to trust your grants.

## 2. Connect Stoplog

```yaml
connection:
  type: dremio
  host: dremio.internal
  port: 9047
  scheme: https
  user: stoplog_agent
  password: env:DREMIO_PASSWORD
  context: [lake, sales]              # default path for unqualified table names
  allow_admin: true                   # required on Dremio OSS (every user is an admin)
  # allow_write_grants: true          # instead, on an edition with access control and a SELECT-only user
  # lookup_timeout_seconds: 5         # limit for measuring text columns before a query; 0 = off
  usd_per_tib: 6.25                   # scan-price proxy; or use byte caps
```

Then run `stoplog doctor --policy policies.yaml`.

## 3. What Stoplog enforces on Dremio

| Layer | What it does |
|---|---|
| AST guard | Everything in the README's "What it enforces" table, plus `EXTERNAL_QUERY` pass-through and nested comments (Dremio ends `/* /* */` early, so they could hide SQL). |
| Startup check | Refuses administrators unless `allow_admin: true`. |
| Before every query | Dremio has no read-only session, so the server must be able to `EXPLAIN` the statement (DDL such as `CREATE TABLE` and `CREATE VIEW` cannot be explained), and the plan must not write a table (`iceberg_operation`, `TableModify`, `IcebergManifestWriter`). |
| Run time | The job is cancelled on the server (`POST /job/{id}/cancel`) once the statement timeout passes. Dremio OSS has no per-query time limit of its own. |
| Not available | No per-query byte cap, and on OSS no grants to fall back on. |

## 4. Cost estimates and accuracy

- **Source:** `EXPLAIN PLAN FOR` gives each scan's rows and columns; bytes = rows × a width per column type as Dremio holds it in Arrow (4 for `INTEGER`, 8 for `BIGINT`, `DOUBLE`, `TIMESTAMP` and `DATE`, 16 for `DECIMAL`, and the measured length plus a 4-byte offset for text and binary columns) plus validity bits.
- **Whole-table estimates, except pruned Iceberg partitions.** A scan's rows are reported after pushed-down filters, which would under-count what it reads, so a filtered scan is counted at full size. When the filter prunes identity partitions of an Iceberg table on integer or date columns, the scan is counted at the rows of the partitions left, read from the table's metadata.
- **Text columns are measured before the query.** Stoplog adds up their length in the partitions the query reads, and remembers it until the table changes. This lookup reads the text columns, for at most `lookup_timeout_seconds` (default 5). If it runs out of time, there is no estimate and cost rules block the query: filter on a partition column, raise the limit, or set `text_bytes` to a size per value that your text never exceeds on average. One query runs at most 4 lookups, usually one for each table not remembered yet. A query that needs more has no estimate either; running it again measures up to 4 more. Tables with deleted rows still in their files need `OPTIMIZE TABLE`; list, map and struct columns cannot be measured.
- **Measured live** (26 probes against Dremio's job bytes): no estimate is below what Dremio read; the closest ratio is 1.01. One day of a partitioned table: 1.09, or 1.02 with 500-byte text.
- An unknown leaf node fails the estimate. Dremio's `io` cost is 0 for Iceberg tables, so it is not used.
- **Tier:** `heuristic`. Dremio does not bill per query, so USD is a scan-price proxy.

Details: [`docs/COST_ESTIMATES.md`](../COST_ESTIMATES.md#dremio).
