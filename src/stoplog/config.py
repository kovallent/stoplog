"""Connection config (the `connection:` block of the policy file) and adapter factory.

Secrets are never read from the YAML file itself: values written as ``env:NAME`` are
read from the environment, so the policy file can be committed.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from .adapters.base import Adapter
from .policy import load_yaml


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class DuckDBConnection(_Strict):
    type: Literal["duckdb"]
    path: str = ".stoplog/demo.duckdb"
    usd_per_tib: float = 6.25
    scale_factor: float = 1.0


class SnowflakeConnection(_Strict):
    type: Literal["snowflake"]
    account: str
    user: str
    #: Required, no default: Stoplog never falls back to a default (often admin) role.
    role: str
    warehouse: str
    database: str | None = None
    schema_: str | None = Field(default=None, alias="schema")
    password: str | None = None  # use env:SNOWFLAKE_PASSWORD
    private_key_file: str | None = None
    authenticator: str | None = None
    #: Size of `warehouse`, used for the credit heuristic (X-SMALL ... 6X-LARGE).
    warehouse_size: str = "X-SMALL"
    #: Size of the routing warehouse, if different.
    routing_warehouse_size: str = "X-SMALL"
    credit_usd: float = 3.0  # set to your contract's $/credit
    #: Heuristic scan throughput, bytes per second per credit/hour. Tune from QUERY_HISTORY.
    #: 512 MiB/s is below every X-Small scan measured live (0.55 to 2.2 GiB/s, 2026-12-14),
    #: so the estimate stays on the high side.
    scan_bytes_per_second_per_credit: float = 512 * 1024**2
    #: Every estimate is bytesAssigned times this. Live (2026-12-14, 31 queries), each
    #: TableScan read exactly the partitions compile-time pruning assigned and at most
    #: 0.22% more bytes than bytesAssigned (partition headers).
    scan_overhead_factor: float = Field(default=1.01, ge=1.0)
    #: An optional extra margin when compile-time pruning skipped partitions (capped at
    #: the whole table). Default 1.0: live, the scans never read more partitions than
    #: assigned. QUERY_HISTORY.BYTES_SCANNED reports up to 4.2x bytesAssigned on range
    #: filters, more than the TableScan reads; set 4.0 or more to cover that figure.
    pruned_scan_factor: float = Field(default=1.0, ge=1.0)
    #: Credit rate of a generation 2 standard warehouse relative to generation 1, also
    #: used when SHOW WAREHOUSES does not say which generation a warehouse is. Third
    #: parties report 1.35 on AWS and GCP and 1.25 on Azure (Dec 2026); set yours from
    #: Snowflake's Service Consumption Table or your contract.
    gen2_credit_multiplier: float = Field(default=1.35, ge=1.0)
    allow_write_grants: bool = False


class BigQueryConnection(_Strict):
    type: Literal["bigquery"]
    project: str
    location: str | None = None
    default_dataset: str | None = None
    #: A service-account key or an external-account (workload identity federation)
    #: config file. Without it, Application Default Credentials are used.
    credentials_file: str | None = None
    #: Run as this service account (impersonated from the credentials above), so no key
    #: file is needed. The caller needs roles/iam.serviceAccountTokenCreator on it.
    impersonate_service_account: str | None = None
    usd_per_tib: float = 6.25  # on-demand list price; set to your rate
    #: Serve an identity that IAM lets write (refused at startup otherwise).
    allow_write_grants: bool = False


class DatabricksConnection(_Strict):
    type: Literal["databricks"]
    server_hostname: str
    http_path: str
    #: Sign in with a personal access token (env:DATABRICKS_TOKEN), or as a service
    #: principal with OAuth machine-to-machine: client_id and client_secret
    #: (env:DATABRICKS_CLIENT_SECRET). Exactly one of the two.
    access_token: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    #: OAuth scopes to request. "sql" covers SQL warehouses and the SQL APIs; a secret
    #: generated with only that scope refuses the SDK's default "all-apis".
    oauth_scopes: list[str] = Field(default_factory=lambda: ["sql"])
    catalog: str | None = None
    schema_: str | None = Field(default=None, alias="schema")
    #: http_path of the capped warehouse used for routed queries.
    routing_http_path: str | None = None
    dbu_per_hour: float = 12.0  # e.g. Small serverless SQL warehouse; set to yours
    dbu_usd: float = 0.70
    scan_bytes_per_second: float = 500 * 1024**2
    allow_admin: bool = False
    #: Serve an identity that holds write privileges (MODIFY, CREATE ..., ownership).
    #: Only for a policy that allowlists writes.
    allow_write_grants: bool = False
    #: Price a partition filter by looking up the sizes of the files it leaves, before the
    #: query. At most this many seconds; 0 turns it off, and a filtered table is then
    #: priced at its full size.
    lookup_timeout_seconds: int = Field(default=5, ge=0, le=60)
    #: Only for tables at least this big; smaller ones are priced at their full size.
    lookup_min_bytes: int = Field(default=64 * 1024**2, ge=0)

    @model_validator(mode="after")
    def _one_sign_in(self):
        oauth = self.client_id is not None or self.client_secret is not None
        if oauth and not (self.client_id and self.client_secret):
            raise ValueError("Databricks OAuth needs both client_id and client_secret")
        if oauth == (self.access_token is not None):
            raise ValueError("Databricks needs exactly one sign-in: access_token, or client_id and client_secret")
        return self


class PostgresConnection(_Strict):
    type: Literal["postgres"]
    host: str = "localhost"
    port: int = 5432
    dbname: str
    user: str
    password: str | None = None  # use env:PGPASSWORD
    #: Schema used for unqualified names (and search_path), default "public".
    schema_: str | None = Field(default=None, alias="schema")
    sslmode: str | None = None  # disable | prefer | require | verify-ca | verify-full
    connect_timeout: int = Field(default=10, ge=1)
    lock_timeout_ms: int = Field(default=5000, ge=1)
    metadata_timeout_seconds: int = Field(default=30, ge=1)
    #: Run every query in a READ ONLY transaction. Turn off only if the policy allowlists writes.
    read_only: bool = True
    #: Postgres does not bill per query. This $/TiB turns planner page-equivalents into a
    #: USD proxy so the same cost rules apply on every warehouse.
    usd_per_tib: float = 6.25
    allow_write_grants: bool = False


class ClickHouseConnection(_Strict):
    type: Literal["clickhouse"]
    host: str = "localhost"
    port: int = 8123
    username: str
    password: str | None = None  # use env:CLICKHOUSE_PASSWORD
    database: str = "default"
    secure: bool = False
    #: Send readonly=1 with every query. Turn off only if the policy allowlists writes.
    read_only: bool = True
    #: Set max_rows_to_read from the estimate, so the server stops a query that reads
    #: far more than EXPLAIN ESTIMATE predicted.
    hard_row_cap: bool = True
    usd_per_tib: float = 6.25  # scan-price proxy; set to your rate
    allow_write_grants: bool = False


class TrinoConnection(_Strict):
    type: Literal["trino"]
    host: str = "localhost"
    port: int = 8080
    user: str
    catalog: str
    schema_: str | None = Field(default=None, alias="schema")
    http_scheme: Literal["http", "https"] = "http"
    password: str | None = None  # basic auth (needs https); use env:TRINO_PASSWORD
    verify: bool = True
    #: Run every query in a READ ONLY transaction. Turn off only if the policy allowlists writes.
    read_only: bool = True
    #: Set query_max_scan_physical_bytes from the estimate as a server-side backstop.
    hard_scan_cap: bool = True
    usd_per_tib: float = 5.0  # scan-price proxy; set to your rate
    allow_write_grants: bool = False
    #: How many tables per catalog the startup write-access probe checks.
    preflight_max_tables: int = Field(default=20, ge=1)


class MySQLConnection(_Strict):
    """MySQL 8.0+ and MariaDB 10.6+ (detected from the server version)."""

    type: Literal["mysql"]
    host: str = "localhost"
    port: int = 3306
    user: str
    password: str | None = None  # use env:MYSQL_PASSWORD
    database: str
    ssl_ca: str | None = None
    connect_timeout: int = Field(default=10, ge=1)
    #: Run every query in a READ ONLY transaction. Turn off only if the policy allowlists writes.
    read_only: bool = True
    usd_per_tib: float = 6.25  # scan-price proxy; set to your rate
    allow_write_grants: bool = False
    #: Price an index range by measuring it: a capped, index-only COUNT(*) over the same
    #: range before the query. At most this many seconds each; 0 turns it off, and every
    #: filtered table is then priced at its full size.
    lookup_timeout_seconds: float = Field(default=1.0, ge=0, le=30)
    #: Only for tables at least this big; smaller ones are priced at their full size.
    lookup_min_bytes: int = Field(default=64 * 1024**2, ge=0)


class SQLServerConnection(_Strict):
    """SQL Server 2017+ (tested on 2022). Azure SQL and Fabric Warehouse speak the same
    T-SQL but are untested."""

    type: Literal["sqlserver"]
    host: str = "localhost"
    port: int = 1433
    database: str
    user: str | None = None
    password: str | None = None  # use env:MSSQL_PASSWORD
    #: Schema used for unqualified names, default "dbo".
    schema_: str | None = Field(default=None, alias="schema")
    #: ODBC Authentication keyword for Entra ID, e.g. ActiveDirectoryServicePrincipal (untested).
    authentication: str | None = None
    encrypt: bool = True
    trust_server_certificate: bool = False
    connect_timeout: int = Field(default=10, ge=1)
    lock_timeout_ms: int = Field(default=5000, ge=1)
    metadata_timeout_seconds: int = Field(default=30, ge=1)
    #: Check the server's plan (one SELECT only) and roll every query back.
    read_only: bool = True
    #: Set QUERY_GOVERNOR_COST_LIMIT to twice the checked plan cost, so the server refuses
    #: a plan that got much costlier between the check and the run.
    hard_cost_cap: bool = True
    usd_per_tib: float = 6.25  # scan-price proxy; set to your rate
    allow_write_grants: bool = False


class OracleConnection(_Strict):
    """Oracle Database 19c+ (tested on Oracle Database Free 23ai/26ai)."""

    type: Literal["oracle"]
    host: str = "localhost"
    port: int = 1521
    service_name: str
    user: str
    password: str | None = None  # use env:ORACLE_PASSWORD
    #: Schema used for unqualified names (ALTER SESSION SET CURRENT_SCHEMA), default the user's.
    schema_: str | None = Field(default=None, alias="schema")
    tcps: bool = False
    connect_timeout: int = Field(default=10, ge=1)
    metadata_timeout_seconds: int = Field(default=30, ge=1)
    #: Database block size, used to turn blocks into bytes.
    block_size: int = Field(default=8192, ge=2048)
    #: Check the plan is a SELECT and run every query in a READ ONLY transaction.
    read_only: bool = True
    usd_per_tib: float = 6.25  # scan-price proxy; set to your rate
    allow_write_grants: bool = False


class StarRocksConnection(_Strict):
    """StarRocks 3.x (tested on 3.5). Also reads external catalogs through `catalog`."""

    type: Literal["starrocks"]
    host: str = "localhost"
    port: int = 9030
    user: str
    password: str | None = None  # use env:STARROCKS_PASSWORD
    database: str
    #: External catalog to query (default: default_catalog, the internal one).
    catalog: str | None = None
    ssl_ca: str | None = None
    connect_timeout: int = Field(default=10, ge=1)
    metadata_timeout_seconds: int = Field(default=30, ge=1)
    #: Refuse any query whose plan has a sink other than RESULT SINK.
    read_only: bool = True
    usd_per_tib: float = 6.25  # scan-price proxy; set to your rate
    allow_write_grants: bool = False


class DremioConnection(_Strict):
    """Dremio Software (tested on OSS 26) over its REST API. Enterprise and Cloud untested."""

    type: Literal["dremio"]
    host: str = "localhost"
    port: int = 9047
    scheme: Literal["http", "https"] = "http"
    user: str
    password: str | None = None  # use env:DREMIO_PASSWORD
    #: Path used for unqualified names, e.g. ["lake", "sales"].
    context: list[str] | None = None
    connect_timeout: int = Field(default=10, ge=1)
    metadata_timeout_seconds: int = Field(default=30, ge=1)
    #: Refuse any query Dremio cannot EXPLAIN or whose plan writes a table.
    read_only: bool = True
    usd_per_tib: float = 6.25  # scan-price proxy; set to your rate
    #: Text and binary columns are measured before a query, with a query that adds up
    #: their lengths for at most this many seconds, once per version of the table. When it
    #: runs out, or at 0 (off), a query that reads text has no estimate, unless text_bytes
    #: is set.
    lookup_timeout_seconds: int = Field(default=5, ge=0, le=60)
    #: Count every text and binary value at this many bytes instead of measuring. Too low
    #: a figure makes estimates too low.
    text_bytes: int | None = Field(default=None, ge=1)
    #: Dremio OSS makes every user an administrator; serving one needs this set.
    allow_admin: bool = False
    #: Stoplog cannot read a non-admin user's privileges, so such a user needs this set.
    allow_write_grants: bool = False


Connection = (
    DuckDBConnection
    | SnowflakeConnection
    | BigQueryConnection
    | DatabricksConnection
    | PostgresConnection
    | ClickHouseConnection
    | TrinoConnection
    | MySQLConnection
    | SQLServerConnection
    | OracleConnection
    | StarRocksConnection
    | DremioConnection
)

#: connection `type` -> config model
CONNECTION_TYPES: dict[str, type[_Strict]] = {
    "duckdb": DuckDBConnection,
    "snowflake": SnowflakeConnection,
    "bigquery": BigQueryConnection,
    "databricks": DatabricksConnection,
    "postgres": PostgresConnection,
    "clickhouse": ClickHouseConnection,
    "trino": TrinoConnection,
    "mysql": MySQLConnection,
    "sqlserver": SQLServerConnection,
    "oracle": OracleConnection,
    "starrocks": StarRocksConnection,
    "dremio": DremioConnection,
}


class ConfigError(ValueError):
    pass


def _resolve_env(value):
    if isinstance(value, str) and value.startswith("env:"):
        name = value[4:]
        if name not in os.environ:
            raise ConfigError(f"environment variable {name} is not set")
        return os.environ[name]
    if isinstance(value, dict):
        return {k: _resolve_env(v) for k, v in value.items()}
    return value


def load_connection(path: str | Path | None, override: dict | None = None) -> Connection:
    raw: dict = {}
    if path is not None:
        try:
            data = load_yaml(path) or {}
        except (yaml.YAMLError, UnicodeDecodeError) as e:
            raise ConfigError(f"cannot read {path}: {e}") from e
        raw = data.get("connection") or {}
    if override:
        raw = {**raw, **override}
    if not raw:
        raw = {"type": "duckdb"}
    raw = _resolve_env(raw)
    kind = raw.get("type")
    model = CONNECTION_TYPES.get(kind) if isinstance(kind, str) else None
    if model is None:
        raise ConfigError(f"unknown connection type {kind!r}")
    try:
        return model.model_validate(raw)  # type: ignore[return-value]  # every CONNECTION_TYPES value is a Connection
    except ValidationError as e:
        raise ConfigError(f"invalid connection config:\n{e}") from e


def build_adapter(conn: Connection) -> Adapter:
    if isinstance(conn, DuckDBConnection):
        from .adapters.duckdb import DuckDBAdapter

        return DuckDBAdapter(conn.path, usd_per_tib=conn.usd_per_tib, scale_factor=conn.scale_factor)
    if isinstance(conn, SnowflakeConnection):
        from .adapters.snowflake import SnowflakeAdapter

        return SnowflakeAdapter.connect(conn)
    if isinstance(conn, BigQueryConnection):
        from .adapters.bigquery import BigQueryAdapter

        return BigQueryAdapter.connect(conn)
    if isinstance(conn, DatabricksConnection):
        from .adapters.databricks import DatabricksAdapter

        return DatabricksAdapter.connect(conn)
    if isinstance(conn, PostgresConnection):
        from .adapters.postgres import PostgresAdapter

        return PostgresAdapter.connect(conn)
    if isinstance(conn, ClickHouseConnection):
        from .adapters.clickhouse import ClickHouseAdapter

        return ClickHouseAdapter.connect(conn)
    if isinstance(conn, TrinoConnection):
        from .adapters.trino import TrinoAdapter

        return TrinoAdapter.connect(conn)
    if isinstance(conn, MySQLConnection):
        from .adapters.mysql import MySQLAdapter

        return MySQLAdapter.connect(conn)
    if isinstance(conn, SQLServerConnection):
        from .adapters.sqlserver import SQLServerAdapter

        return SQLServerAdapter.connect(conn)
    if isinstance(conn, OracleConnection):
        from .adapters.oracle import OracleAdapter

        return OracleAdapter.connect(conn)
    if isinstance(conn, StarRocksConnection):
        from .adapters.starrocks import StarRocksAdapter

        return StarRocksAdapter.connect(conn)
    if isinstance(conn, DremioConnection):
        from .adapters.dremio import DremioAdapter

        return DremioAdapter.connect(conn)
    raise ConfigError(f"unsupported connection {conn!r}")
