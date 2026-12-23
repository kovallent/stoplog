"""Run the dangerous-SQL benchmark against Stoplog's AST guard and policy."""

from __future__ import annotations

import time
from pathlib import Path

import yaml

from .ast_guard import analyze, enforce_limit
from .policy import Policy

DEFAULT_CORPUS = Path(__file__).with_name("data") / "dangerous_sql.yaml"


def load_corpus(path: str | Path | None = None) -> tuple[Policy, list[dict]]:
    p = Path(path) if path else DEFAULT_CORPUS
    if not p.exists():
        raise FileNotFoundError(f"benchmark corpus not found at {p}; pass --corpus")
    data = yaml.safe_load(p.read_text(encoding="utf-8"))
    return Policy.model_validate(data.get("policy") or {}), list(data["cases"])


def evaluate_case(policy: Policy, case: dict) -> tuple[str, list[str], float]:
    """Return (outcome, rules fired, ms). outcome is 'block' or 'allow'."""
    rules = policy.guard_rules()
    t0 = time.perf_counter()
    a = analyze(case["sql"], case.get("dialect", "duckdb"), rules)
    fired = [f.rule for f in a.findings if f.severity == "block"]
    if not fired and a.is_read_only:
        rw = enforce_limit(a, policy.limits.max_rows)
        if rw.error:
            fired.append("limit")
    ms = (time.perf_counter() - t0) * 1000
    return ("block" if fired else "allow"), fired, ms


def run_bench(path: str | Path | None = None, *, verbose: bool = False, out=print) -> int:
    policy, cases = load_corpus(path)
    for d in {c.get("dialect", "duckdb") for c in cases}:
        analyze("SELECT 1", d)  # warm sqlglot dialect caches before timing
    failures = 0
    times = []
    by_cat: dict[str, list[int]] = {}
    for c in cases:
        outcome, fired, ms = evaluate_case(policy, c)
        times.append(ms)
        ok = outcome == c["expect"] and (c.get("rule") is None or c["rule"] in fired)
        by_cat.setdefault(c["category"], [0, 0])
        by_cat[c["category"]][0 if ok else 1] += 1
        if not ok:
            failures += 1
        if verbose or not ok:
            out(f"{'PASS' if ok else 'FAIL'}  {c['id']:32} expect={c['expect']:5} got={outcome:5} rules={fired}")
    times.sort()
    p50 = times[len(times) // 2]
    p99 = times[min(len(times) - 1, int(len(times) * 0.99))]
    out("")
    for cat, (p, f) in sorted(by_cat.items()):
        out(f"  {cat:10} {p}/{p + f}")
    out(f"\n{len(cases) - failures}/{len(cases)} cases pass · AST+policy p50 {p50:.2f} ms, p99 {p99:.2f} ms")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(run_bench(verbose=True))
