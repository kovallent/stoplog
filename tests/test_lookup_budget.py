"""Lookups that price a query are charged to budgets, whatever happens to the query."""

from __future__ import annotations

import json
import math

import pytest

from stoplog.adapters.dremio import GUESSED_TEXT_BYTES, OFFSET_BYTES
from stoplog.adapters.lookups import charged, metered
from stoplog.adapters.mysql import MySQLAdapter
from stoplog.budget import BudgetTracker, LookupMeter
from stoplog.cost import TIB, CostEstimate
from stoplog.engine import Guard
from stoplog.policy import BudgetRules

from .conftest import FakeAdapter
from .test_heavy_adapters import FakeDremio, _dremio
from .test_warehouse_adapters import DAY, ONE_DAY, WHOLE, _bound_adapter, _lookups, _scan_plan, _versions

A, S = "agent-1", "session-1"
SQL = "SELECT id FROM orders"


class LookingAdapter(FakeAdapter):
    """Runs one lookup per estimate, and falls back to a full-size price without it."""

    def __init__(self, *, expected=0.5, cost: float | None = 0.25, needed=False, fail=False, **kw):
        super().__init__(**kw)
        self.expected, self.cost, self.needed, self.fail, self.looked = expected, cost, needed, fail, 0

    def estimate(self, sql):
        try:
            with charged(self.expected) as charge:
                self.looked += 1
                if self.fail:
                    raise TimeoutError("lookup timed out")
                charge.usd = self.cost
        except Exception as e:
            if self.needed:
                return CostEstimate.failed("fake", f"no size: {e}")
        return super().estimate(sql)


def _records(policy):
    with open(policy.audit.path) as f:
        return [json.loads(line) for line in f]


def _spent(guard):
    b = guard.budgets.snapshot(A, S)
    assert b["session_spent_usd"] == b["agent_spent_usd"]
    return b["session_spent_usd"]


def test_a_query_is_charged_its_lookup_and_itself(policy_factory):
    p = policy_factory()
    g = Guard(p, LookingAdapter(usd=0.05))
    o = g.run(SQL, agent_id=A, session_id=S)
    assert o.executed and _spent(g) == pytest.approx(0.30)
    assert o.lookups == {"count": 1, "usd": 0.25} == o.to_dict()["lookups"]
    assert [r["lookups"] for r in _records(p)] == [o.lookups] * 2


@pytest.mark.parametrize(
    "usd, execute, status", [(0.05, False, "rewritten"), (4.0, True, "held"), (1e6, True, "blocked")]
)
def test_a_lookup_stays_charged_when_the_query_does_not_run(policy_factory, usd, execute, status):
    p = policy_factory()
    ad = LookingAdapter(usd=usd)
    g = Guard(p, ad)
    o = g.run(SQL, agent_id=A, session_id=S, execute=execute)
    assert o.status == status and not ad.executed and _spent(g) == 0.25
    assert _records(p)[-1]["lookups"] == {"count": 1, "usd": 0.25}


@pytest.mark.parametrize("kw", [{"fail": True}, {"cost": None}, {"cost": math.nan}, {"cost": -1.0}])
def test_a_lookup_without_a_usable_cost_keeps_the_expected_one(policy_factory, kw):
    g = Guard(policy_factory(), LookingAdapter(usd=0.05, **kw))
    g.run(SQL, agent_id=A, session_id=S, execute=False)
    assert _spent(g) == 0.5


def test_no_lookup_starts_without_budget_for_it(policy_factory):
    p = policy_factory(budgets={"per_session_usd": 1.0})
    ad = LookingAdapter(usd=0.0)
    g = Guard(p, ad)
    g.budgets.reserve(A, S, 1.0)
    # The estimate falls back to the less precise price, and says so.
    o = g.run(SQL, agent_id=A, session_id=S, execute=False)
    assert ad.looked == 0 and o.lookups is None and any("less precise" in n for n in o.notes)
    # Where the lookup is needed there is no price, and the budget is named as the reason.
    ad.needed = True
    o = g.run(SQL, agent_id=A, session_id=S)
    assert ad.looked == 0 and o.status == "blocked" and not ad.executed
    assert [r["rule"] for r in o.reasons] == ["session_budget", "dry_run_error"]
    assert _spent(g) == 1.0


@pytest.mark.parametrize("bad", [math.nan, math.inf, -1.0])
def test_a_malformed_expected_cost_starts_nothing(policy_factory, bad):
    ad = LookingAdapter(expected=bad, needed=True)
    g = Guard(policy_factory(), ad)
    assert g.run(SQL, agent_id=A, session_id=S).status == "blocked"
    assert ad.looked == 0 and _spent(g) == 0


def test_lookups_run_uncharged_with_budgets_off(policy_factory):
    p = policy_factory(budgets={"per_session_usd": None, "per_agent_usd": None})
    ad = LookingAdapter(usd=0.05)
    o = Guard(p, ad).run(SQL, agent_id=A, session_id=S)
    assert o.executed and ad.looked == 1 and o.lookups is None


# -- what each warehouse charges --------------------------------------------------------


def _meter(limit=25.0):
    return LookupMeter(BudgetTracker(BudgetRules(per_session_usd=limit, state_file=None)), A, S)


def _seconds(n):
    return 12.0 * n / 3600 * 0.70


def test_databricks_charges_the_time_a_lookup_runs(monkeypatch):
    ad, _ = _bound_adapter(_scan_plan(DAY))
    for elapsed, billed in ((0.2, 1), (3, 3), (60, 5)):  # at least 1 s; past the limit it only waited
        now = iter([0.0, elapsed])
        with monkeypatch.context() as m:
            m.setattr("stoplog.adapters.databricks.time.monotonic", lambda now=now: next(now))
            with metered(meter := _meter()):
                assert ad.estimate(ONE_DAY).bytes < WHOLE
        assert meter.count == 1 and meter.usd == pytest.approx(_seconds(billed))
    ad, _ = _bound_adapter(_scan_plan(DAY), lookup=RuntimeError("STATEMENT_TIMEOUT"))
    with metered(meter := _meter()):
        assert ad.estimate(ONE_DAY).bytes == WHOLE
    assert meter.count == 1 and meter.usd >= _seconds(1)


def test_databricks_without_budget_keeps_the_full_size():
    ad, conns = _bound_adapter(_scan_plan(DAY))
    with metered(meter := _meter(limit=0.0)):
        assert ad.estimate(ONE_DAY).bytes == WHOLE
    assert meter.refused and not _lookups(conns)
    # An older version has no other price.
    ad, conns = _bound_adapter(_scan_plan(DAY), lookup_plan=_scan_plan("[]"))
    with metered(_meter(limit=0.0)):
        assert not ad.estimate(_versions(1)).ok
    assert not _lookups(conns)


TEXT_PLAN = """00-00    Screen : rowType = RecordType(VARCHAR(65536) note): rowcount = 1000.0, cumulative cost = {1 rows}, id = 1
00-01      ParquetScan(table=[lake.notes], columns=[`note`]) : rowType = RecordType(VARCHAR(65536) note): rowcount = 1000.0, cumulative cost = {1 rows}, id = 2
"""


@pytest.mark.parametrize("fails", [False, True])
def test_dremio_charges_the_text_it_reads(fails):
    ad = _dremio(FakeDremio(admin=True, plan=TEXT_PLAN), allow_admin=True)

    def measure(sql):
        assert "OCTET_LENGTH" in sql
        if fails:
            raise ValueError("timed out")
        return [500_000]

    ad._measure = measure
    with metered(meter := _meter()):
        assert ad.estimate("SELECT note FROM lake.notes").ok is not fails
    text = 1000 * GUESSED_TEXT_BYTES if fails else 500_000
    assert meter.count == 1
    assert meter.usd == pytest.approx((text + 1000 * OFFSET_BYTES) * ad.conf.usd_per_tib / TIB)


def test_dremio_lookups_over_the_limit_are_not_charged():
    head, scan = TEXT_PLAN.splitlines()
    plan = "\n".join([head, *(scan.replace("lake.notes", f"lake.notes{i}") for i in range(6))])
    ad = _dremio(FakeDremio(admin=True, plan=plan), allow_admin=True)
    ad._measure = lambda sql: [0]
    explain = ad._explain
    ad._explain = lambda sql: TEXT_PLAN if "OCTET_LENGTH" in sql else explain(sql)
    with metered(meter := _meter()):
        e = ad.estimate("SELECT note FROM lake.notes0")
    assert not e.ok and "more than 4 lookups" in e.error
    assert meter.count == 4


@pytest.mark.parametrize("fails", [False, True])
def test_mysql_charges_the_index_pages_it_reads(fails):
    from types import SimpleNamespace

    ad = MySQLAdapter.__new__(MySQLAdapter)
    ad.conf = SimpleNamespace(usd_per_tib=6.25)
    ad._index_ranges = lambda sql: {("orders", "d"): {(("r",),)}}
    ad._index_info = lambda *a: {"columns": ["d"], "pk_bytes": 6}

    def count(*a):
        if fails:
            raise TimeoutError
        return 40, 7

    ad._count_range = count
    access = {"table_name": "orders", "key": "d", "access_type": "range", "used_key_parts": ["d"], "rows": 100}
    meta = {"id": ("shop", "orders"), "data": 10**8, "index": 10**7, "rows": 10**6}
    args = ("SELECT * FROM orders WHERE d = '2026-01-01'", access, meta, 7000, 16384, ad._index_ranges(""), 1.0)
    with metered(meter := _meter()):
        if fails:
            with pytest.raises(TimeoutError):
                ad.range_lookup(*args)
        else:
            assert ad.range_lookup(*args)["index_pages"] == 7
    read = 3 * 16384 + 1000 if fails else 7 * 16384  # the planner's share of the index, or the pages read
    assert meter.count == 1 and meter.usd == pytest.approx(read * 6.25 / TIB)
