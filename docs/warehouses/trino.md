# Trino and Starburst

Tested against a real Trino 479 server with file-based access control in CI (Docker, [`tests/live/compose.yaml`](../../tests/live/compose.yaml)). Starburst Enterprise and Galaxy use the same adapter but are untested.

```bash
pip install "stoplog[trino]"
```

## 1. Create a read-only identity

Trino has no users or grants of its own: who may do what is set by an access-control plugin. **Trino's default allow-all access control lets every user write, so Stoplog refuses to start on it.** Configure access control first.

With [file-based access control](https://trino.io/docs/current/security/file-system-access-control.html), the CI setup uses this `etc/access-control.properties`:

```properties
access-control.name=file
security.config-file=/etc/trino/rules.json
```

and a `rules.json` like the CI one, where `stoplog_ro` reads two catalogs and owns nothing (replace the catalog names, and the admin users, with yours):

```json
{
  "catalogs": [
    {"user": "admin", "allow": "all"},
    {"user": "stoplog_ro", "catalog": "(hive|system)", "allow": "read-only"}
  ],
  "schemas": [
    {"user": "admin", "owner": true},
    {"user": "stoplog_ro", "owner": false}
  ],
  "tables": [
    {"user": "admin", "privileges": ["SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP"]},
    {"user": "stoplog_ro", "privileges": ["SELECT"]}
  ]
}
```

Authentication (password, certificates, OAuth) is configured separately on the coordinator; Stoplog sends a user name and, over HTTPS, a password. With Starburst's built-in access control or Ranger, give the user `SELECT` only; Stoplog checks the result the same way (below).

## 2. Connect Stoplog

```yaml
connection:
  type: trino
  host: trino.internal
  port: 443
  http_scheme: https
  user: stoplog_ro
  password: env:TRINO_PASSWORD
  catalog: hive
  schema: sales
  usd_per_tib: 5.0                    # scan-price proxy; or use byte caps
```

Then run `stoplog doctor --policy policies.yaml`.

## 3. What Stoplog enforces on Trino

| Layer | What it does |
|---|---|
| AST guard | Everything in the README's "What it enforces" table, plus `CALL` of procedures such as `system.runtime.kill_query`, pass-through queries (`TABLE(catalog.system.query(...))`) and hex literals that Trino reads differently from the parser. |
| Startup check | There is no grant listing that covers every access-control plugin, so Stoplog asks the engine: for every visible catalog it validates a `CREATE TABLE ... AS` and an `INSERT` into up to `preflight_max_tables` (default 20) tables with `EXPLAIN (TYPE VALIDATE)`, which checks access without running anything. If any would be allowed, it refuses to start. |
| Database read-only | Every query runs in `START TRANSACTION READ ONLY` and is rolled back. |
| Run time | `query_max_execution_time`, `query_max_run_time`, and **`query_max_scan_physical_bytes` = estimate × 1.2 + 16 MiB** (`hard_scan_cap: true`, the default). Trino checks the scan limit periodically, so a query shorter than about a second can overshoot it, and connectors that report no physical input bytes are never capped by it. `client_tags` and `source` carry the Stoplog query id. |

## 4. Cost estimates and accuracy

- **Source:** `EXPLAIN (TYPE IO, FORMAT JSON)` reports, per input table, the estimated rows and bytes the scan outputs after predicate pushdown and column pruning. EXPLAIN IO lists a table once however often the query scans it, so Stoplog uses the larger of the listed sum and the largest entry × the table's references in the SQL.
- **Fails closed:** a connector without statistics reports `NaN`, and cost rules block the query. Run `ANALYZE` (Hive, Iceberg, Delta) on the tables the agent reads.
- **File-based connectors:** those output bytes are not what Trino reads, because small files are read whole. Iceberg scans are sized from the table's file list (`"t$files"`), so the read-only user needs `SELECT` on it; Hive, Delta Lake and Hudi scans at the width of every column, which needs column statistics (`ANALYZE`).
- **Measured live** on Iceberg and Hive tables against `physicalInputBytes` (40 probes): no estimate is below what Trino read; the closest ratio is 1.01. Delta Lake and Hudi are untested.
- **Tier:** `heuristic`. Trino does not bill per query (Starburst Galaxy bills compute), so USD is a scan-price proxy.

Details: [`docs/COST_ESTIMATES.md`](../COST_ESTIMATES.md#trino).
