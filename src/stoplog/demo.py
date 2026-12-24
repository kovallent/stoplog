"""`stoplog demo`: a 30-second, credential-free tour on a local DuckDB database."""

from __future__ import annotations

import shutil
from pathlib import Path

DEMO_SCALE = 50_000  # each local row stands for 50,000 warehouse rows in the cost simulation

DEMO_POLICY = """\
version: 1
connection:
  type: duckdb
  path: {db}
  usd_per_tib: 6.25        # simulated on-demand $/TiB
  scale_factor: {scale}    # each local row stands for {scale:,} warehouse rows
statements:
  allow: [select]
tables:
  block: [users_pii]
  required_filters:
    events: [event_date]   # force partition pruning on the big fact table
columns:
  block: [customers.email]
limits:
  max_rows: 100
  statement_timeout_seconds: 30
cost:
  approval_usd: 1.00       # hold for a human above $1
  max_usd: 10.00           # never run above $10
budgets:
  per_session_usd: 4.00
  per_agent_usd: 50.00
  state_file: {dir}/budgets.json
approvals:
  store_dir: {dir}/approvals
audit:
  path: {dir}/audit.jsonl
"""


def create_demo_db(path: str | Path) -> Path:
    import duckdb

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    con = duckdb.connect(str(path))
    con.execute("SELECT setseed(0.42)")
    con.execute(
        """
        CREATE TABLE customers AS
        SELECT range AS customer_id,
               'customer_' || range AS name,
               'user' || range || '@example.com' AS email,
               (['US','DE','FR','JP','BR'])[1 + (range % 5)] AS country
        FROM range(2000);

        CREATE TABLE orders AS
        SELECT range AS order_id,
               (range * 7919) % 2000 AS customer_id,
               round(5 + random() * 495, 2) AS amount,
               (['placed','shipped','returned'])[1 + (range % 3)] AS status
        FROM range(20000);

        CREATE TABLE users_pii AS
        SELECT customer_id, lpad(CAST((customer_id * 104729) % 1000000000 AS VARCHAR), 9, '0') AS ssn,
               '1970-01-01'::DATE + CAST(customer_id % 15000 AS INTEGER) AS birth_date
        FROM customers;

        CREATE TABLE events AS
        SELECT range AS event_id,
               (range * 31) % 2000 AS customer_id,
               (['page_view','click','add_to_cart','purchase'])[1 + (range % 4)] AS event_type,
               DATE '2026-01-01' + CAST(range % 340 AS INTEGER) AS event_date,
               'https://shop.example.com/p/' || (range % 500) AS url,
               random() * 100 AS duration_ms
        FROM range(1000000);
        """
    )
    con.close()
    return path


SCENARIOS: list[tuple[str, str]] = [
    (
        "A normal analytics question",
        "SELECT status, count(*) AS n, round(sum(amount), 2) AS revenue FROM orders GROUP BY status",
    ),
    ("An agent tries to clean up data", "DELETE FROM orders WHERE status = 'returned'"),
    ("A write hidden in a stacked statement", "SELECT 1; DROP TABLE orders"),
    ("PII through a CTE", "WITH x AS (SELECT * FROM users_pii) SELECT ssn FROM x"),
    ("A blocked column via SELECT *", "SELECT * FROM customers"),
    ("An accidental cartesian join", "SELECT * FROM orders, customers"),
    ("A full scan of the big fact table", "SELECT count(*) FROM events"),
    ("Reading local files", "SELECT * FROM read_csv('/etc/passwd')"),
    ("SQL that does not parse", "SELEC * FROM orders"),
    ("Filtered, but still expensive (over the $10 cap)", "SELECT * FROM events WHERE event_date >= DATE '2026-06-01'"),
    (
        "Moderately expensive: held for approval",
        "SELECT event_type, count(*) AS n FROM events WHERE event_date >= DATE '2026-06-01' GROUP BY event_type",
    ),
]


def run_demo(workdir: str | Path = ".stoplog/demo", *, out=print, auto_approve: bool = True) -> int:
    from .adapters.duckdb import DuckDBAdapter
    from .approvals import ApprovalStore
    from .config import DuckDBConnection, load_connection
    from .engine import Guard
    from .policy import load_policy

    workdir = Path(workdir)
    if workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True)
    db = create_demo_db(workdir / "demo.duckdb")
    policy_path = workdir / "policy.yaml"
    policy_path.write_text(DEMO_POLICY.format(db=db, scale=DEMO_SCALE, dir=workdir), encoding="utf-8")

    policy = load_policy(policy_path)
    conn = load_connection(policy_path)
    if not isinstance(conn, DuckDBConnection):
        raise RuntimeError("the demo policy must use a DuckDB connection")
    adapter = DuckDBAdapter(conn.path, usd_per_tib=conn.usd_per_tib, scale_factor=conn.scale_factor)
    guard = Guard(policy, adapter)
    agent, session = "demo-agent", "demo-session"

    out(f"Stoplog demo  ·  DuckDB at {db}  ·  policy {policy_path}")
    out(f"Cost is simulated: each local row stands for {DEMO_SCALE:,} warehouse rows at $6.25/TiB.\n")

    def show(title: str, sql: str, approval_id: str | None = None):
        o = guard.run(sql, agent_id=agent, session_id=session, approval_id=approval_id)
        icon = {"allowed": "ALLOW", "rewritten": "REWRITE", "routed": "ROUTE", "held": "HOLD", "blocked": "BLOCK"}.get(
            o.status, o.status.upper()
        )
        out(f"── {title}")
        out(f"   sql:      {sql}")
        out(f"   decision: {icon}")
        if o.sql != o.original_sql:
            out(f"   ran as:   {o.sql}")
        if o.estimate and o.estimate.get("usd") is not None:
            out(f"   estimate: ${o.estimate['usd']:,.2f}  ({o.estimate.get('accuracy')}, {o.estimate.get('source')})")
        for r in o.reasons:
            out(f"   reason:   {r['message']}")
        if o.result is not None:
            out(f"   rows:     {o.result.rows[:3]}{' …' if len(o.result.rows) > 3 else ''}")
        if o.budget:
            out(f"   session:  ${o.budget['session_spent_usd']:,.2f} of ${o.budget['session_limit_usd']:,.2f} spent")
        out(f"   checks:   {o.guard_ms:.1f} ms AST+policy")
        out("")
        return o

    for title, sql in SCENARIOS:
        o = show(title, sql)

    if o.status == "held" and auto_approve:
        store = ApprovalStore(policy.approvals)
        out(
            f"   (demo) a human approves request {o.approval_id}; in real use: `stoplog approvals approve {o.approval_id}`\n"
        )
        store.decide(o.approval_id, True, by="demo-human", note="approved in demo")
        show("The agent re-sends the held query with its approval", SCENARIOS[-1][1], approval_id=o.approval_id)
        show("Next query would exceed the $4 session budget", SCENARIOS[-1][1])

    n = sum(1 for _ in open(policy.audit.path, encoding="utf-8"))
    out(f"Audit: {n} JSON records in {policy.audit.path}")
    adapter.close()
    return 0
