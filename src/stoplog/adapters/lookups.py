"""What the capped lookups share: the conditions one may repeat from the agent's query, and
the budget each one is charged to (MySQL, MariaDB, Databricks, Dremio).

A lookup measures the part of a table a query can read (an index range, the files of some
partitions) before the query is priced. The conditions found here are candidates only:
each adapter uses them solely when the warehouse's own plans show that the lookup covers
what the query reads.

Lookups cost something themselves, so the engine sets a meter around each estimate and an
adapter runs every lookup inside ``charged(...)``."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Protocol


@dataclass
class Charge:
    """What a lookup cost. Left at None (it failed or timed out), the expected cost stays."""

    usd: float | None = None


class Meter(Protocol):
    def lookup(self, expected_usd: float) -> contextlib.AbstractContextManager[Charge]: ...


_METER: ContextVar[Meter | None] = ContextVar("stoplog_lookup_meter", default=None)


@contextlib.contextmanager
def metered(meter: Meter | None) -> Iterator[None]:
    """Charge every lookup in this block to `meter` (None: lookups are not counted)."""
    token = _METER.set(meter)
    try:
        yield
    finally:
        _METER.reset(token)


@contextlib.contextmanager
def charged(expected_usd: float) -> Iterator[Charge]:
    """Run one lookup. Raises before it starts when the budget cannot cover
    `expected_usd`; set ``usd`` on the result once the real cost is known."""
    meter = _METER.get()
    if meter is None:
        yield Charge()
        return
    with meter.lookup(expected_usd) as charge:
        yield charge


def constant_conditions(sql: str, columns: set[str], dialect: str, *, functions: bool = False) -> list[Any]:
    """The query's comparisons (=, <, <=, >, >=, BETWEEN, IN, LIKE) between one of
    `columns` and literals, with table qualifiers removed, wherever they appear. With
    `functions`, date functions of the column or of the current date are kept too."""
    import sqlglot
    from sqlglot import exp

    kinds = (exp.EQ, exp.LT, exp.LTE, exp.GT, exp.GTE, exp.Between, exp.In, exp.Like)
    allowed: tuple[Any, ...] = (
        exp.Literal,
        exp.Neg,
        exp.Cast,
        exp.DataType,
        exp.Identifier,
        exp.Date,
        exp.Boolean,
        exp.Paren,
    )
    if functions:
        allowed += (
            exp.Year,
            exp.Month,
            exp.Day,
            exp.TsOrDsToDate,
            exp.CurrentDate,
            exp.DateAdd,
            exp.DateSub,
            exp.TsOrDsAdd,
            exp.TimestampTrunc,
            exp.DateTrunc,
            exp.Interval,
            exp.Var,
            exp.Add,
            exp.Sub,
        )
    out: list[Any] = []
    for node in sqlglot.parse_one(sql, read=dialect).find_all(*kinds):
        names = {c.name.lower() for c in node.find_all(exp.Column)}
        if len(names) != 1 or not names <= columns or node.args.get("query"):
            continue
        if not functions and len(list(node.find_all(exp.Column))) != 1:
            continue
        if any(not isinstance(n, (*kinds, exp.Column, *allowed)) for n in node.walk()):
            continue
        if any(isinstance(n, kinds) and n is not node for n in node.walk()):
            continue
        node = node.copy()
        for c in node.find_all(exp.Column):
            c.set("table", None)
            c.set("db", None)
            c.set("catalog", None)
        if dialect == "mysql":
            # DATE '...' parses as a cast; the server compares the plain string the same way.
            for cast in list(node.find_all(exp.Cast)):
                if isinstance(cast.this, exp.Literal) and cast.this.is_string:
                    cast.replace(cast.this)
        if node not in out:
            out.append(node)
    return out
