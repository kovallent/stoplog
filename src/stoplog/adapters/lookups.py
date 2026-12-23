"""Conditions a capped lookup may repeat from the agent's query (MySQL, MariaDB, Databricks).

A lookup measures the part of a table a query can read (an index range, the files of some
partitions) before the query is priced. The conditions found here are candidates only:
each adapter uses them solely when the warehouse's own plans show that the lookup covers
what the query reads."""

from __future__ import annotations

from typing import Any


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
