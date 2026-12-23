"""Adapter interface. An adapter knows how to estimate, execute and describe for one
warehouse. It never decides policy; the engine does."""

from __future__ import annotations

import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

from ..cost import CostEstimate


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[list[Any]]
    truncated: bool = False
    #: Actual cost, when the warehouse reports it (e.g. BigQuery bytes billed).
    actual_bytes: int | None = None
    actual_usd: float | None = None
    warehouse: str | None = None
    query_id: str | None = None
    details: dict = field(default_factory=dict)


def jsonable(v: Any) -> Any:
    """A JSON-safe cell value: scalars as they are, everything else as text."""
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, (bytes, bytearray, memoryview)):
        return bytes(v).hex()
    return str(v)


class PerThread:
    """One connection per thread, so a long query does not hold up estimates and
    schema calls from other requests. Every connection is closed by close_all()."""

    def __init__(self) -> None:
        self._local = threading.local()
        self._all: list[Any] = []
        self._guard = threading.Lock()

    def get(self) -> Any:
        return getattr(self._local, "conn", None)

    def set(self, conn: Any) -> None:
        self._local.conn = conn
        if conn is not None:
            with self._guard:
                self._all.append(conn)

    def close_all(self) -> None:
        with self._guard:
            conns, self._all = self._all, []
        for c in conns:
            try:
                c.close()
            except Exception:
                pass


class PreflightError(RuntimeError):
    """The connection is unsafe to serve (for example an admin role). Refuse to start."""


class AdapterError(RuntimeError):
    pass


class Adapter(ABC):
    #: sqlglot dialect name
    dialect: str = ""
    name: str = ""
    #: Whether execute(warehouse=...) can run on a different, capped warehouse.
    supports_routing: bool = False

    default_catalog: str = ""
    default_db: str = ""

    @property
    def target(self) -> str:
        """Which warehouse this is, for a person approving a query and for binding the
        approval to it. No secrets."""
        conf = getattr(self, "conf", None)
        where = [
            str(v)
            for k in ("account", "project", "server_hostname", "host", "port", "service_name", "warehouse", "http_path")
            if (v := getattr(conf, k, None)) is not None
        ]
        path = getattr(self, "path", None)
        if isinstance(path, str):
            where.append(path)
        names = ".".join(p for p in (self.default_catalog, self.default_db) if p)
        return " ".join(p for p in (self.name, *where, names) if p)

    def preflight(self) -> list[str]:
        """Check the connection is safe to serve. Return warnings; raise PreflightError
        to refuse. Default: nothing to check."""
        return []

    @abstractmethod
    def estimate(self, sql: str) -> CostEstimate:
        """Pre-flight cost estimate. Must not execute the query. Errors go into
        CostEstimate.error, never raise."""

    def estimate_on_warehouse(self, estimate: CostEstimate, warehouse: str) -> CostEstimate:
        """Re-price `estimate` for the routing `warehouse` before a routed query runs.
        Never lower than `estimate`; errors go into CostEstimate.error. Default: the
        same estimate (the adapter prices every warehouse alike)."""
        return estimate

    @abstractmethod
    def execute(
        self,
        sql: str,
        *,
        timeout_seconds: int,
        max_rows: int,
        warehouse: str | None = None,
        tags: dict | None = None,
        max_bytes_billed: int | None = None,
    ) -> QueryResult:
        """Run an already-approved query. `max_bytes_billed` is a hard backstop for
        warehouses that support one (BigQuery)."""

    @abstractmethod
    def list_tables(self) -> list[dict]: ...

    @abstractmethod
    def describe_table(self, table: str) -> list[dict]: ...

    def close(self) -> None:  # noqa: B027  # pragma: no cover - optional, not abstract
        pass
