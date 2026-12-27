# Quickstart

From nothing to an agent querying your warehouse through Stoplog. Needs Python 3.11 or later.

## Install

Stoplog is in alpha, so PyPI has pre-releases only. Because no final release exists yet, a plain `pip install stoplog` installs the latest one (`0.1.0a5`, 2026-12-26).

```bash
python -m venv .venv && . .venv/bin/activate      # or use pipx
pip install stoplog
stoplog --version     # 0.1.0a5
```

For a warehouse driver, add its extra:

```bash
pip install "stoplog[snowflake]"
```

| Warehouse | Extra |
|---|---|
| DuckDB, Dremio | none |
| Snowflake, BigQuery, Databricks | `snowflake`, `bigquery`, `databricks` |
| Postgres, ClickHouse, Trino | `postgres`, `clickhouse`, `trino` |
| MySQL and MariaDB | `mysql` |
| SQL Server, Oracle, StarRocks | `sqlserver`, `oracle`, `starrocks` |
| All of them | `all` |

To try unreleased work from `main`, install from GitHub instead: `pip install "stoplog[snowflake] @ git+https://github.com/kovallent/stoplog"` (add `@<commit sha>` after the URL to pin a commit). Avoid pinning the older pre-releases: `0.1.0a3` and earlier let some queries read blocked tables and columns, `0.1.0a2` prices some StarRocks, Trino, Dremio and Databricks queries too low, and `0.1.0a1` has only four warehouses and predates the live-account fixes.

## 1. Try it with no credentials

```bash
stoplog demo
```

This builds a local DuckDB database and runs a scripted agent session: a query gets a `LIMIT`, writes, a stacked `DROP`, PII through a CTE, a cartesian join and a file read are blocked, an expensive scan is blocked by the cost cap, a cheaper one is held for approval, approved and run, and the next is stopped by the session budget. Costs in the demo are simulated.

## 2. Write a policy

```bash
stoplog init                 # writes policies.yaml with strict defaults, pointing at the demo database
```

Everything is on by default, and an unknown key is an error. Set the dollar limits to your own (`cost.approval_usd`, `cost.max_usd`, `budgets.*`); see [`policies.example.yaml`](../policies.example.yaml) for every setting.

## 3. Point it at your warehouse

Follow your warehouse's guide in [`docs/warehouses/`](warehouses/README.md): create the read-only identity it gives, then replace the `connection:` block in `policies.yaml` with the one on that page. Secrets go in environment variables (`password: env:PGPASSWORD`), never in the file.

## 4. Check it

```bash
stoplog doctor --policy policies.yaml
stoplog check "SELECT count(*) FROM orders" --policy policies.yaml   # the decision, without running
stoplog run   "SELECT count(*) FROM orders" --policy policies.yaml   # the same path, and runs it
```

`doctor` refuses an over-privileged identity and says which grant to remove. `check` shows the estimate, its accuracy tier and the decision.

## 5. Connect an agent

Claude Code:

```bash
claude mcp add stoplog -- stoplog serve --policy /abs/path/policies.yaml --agent claude-code
```

Claude Desktop (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "stoplog": {
      "command": "/abs/path/.venv/bin/stoplog",
      "args": ["serve", "--policy", "/abs/path/policies.yaml", "--agent", "claude-desktop"]
    }
  }
}
```

Use the full path to `stoplog` when it is installed in a virtualenv. Every decision is written to `stoplog-audit.jsonl`. Held queries are approved from a terminal with `stoplog approvals list` and `stoplog approvals approve <id>`.

**Give the agent no other way in.** Stoplog governs only the queries that go through it: an agent that also holds warehouse credentials or a shell with a database client can bypass it.
