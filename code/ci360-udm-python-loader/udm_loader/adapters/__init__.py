"""Per-database SQL dialect adapters + connection factory.

The `DBAdapter` ABC (base.py) defines the dialect surface — DDL
rendering, INSERT batching, datekey deletion, upsert primitives.
Concrete dialects subclass it.

Today: `PostgresAdapter` covers both `postgres` and `redshift` (same
wire protocol, mostly-compatible SQL). Oracle and SQL Server adapters
are scaffolded but raise NotImplementedError pending implementation.

Two factory functions:

- `get_adapter(target)` — returns just the DBAdapter, for callers that
  want to generate SQL without opening a real connection (tests,
  DDL-preview tooling).

- `make_adapter_and_connect(target)` — returns (adapter, conn) using
  the per-target env-var prefix convention (REDSHIFT_HOST,
  POSTGRES_HOST, etc., matching V20 SAS).

Adding a new target later:
  1. Write a `<Dialect>Adapter` subclass of DBAdapter
  2. Add branches in both factories below
  3. Orchestrator + CLI don't change
"""

from __future__ import annotations

import os
from typing import Any

from .base import DBAdapter
from .postgres import PostgresAdapter
from .redshift import RedshiftAdapter

__all__ = [
    "DBAdapter",
    "PostgresAdapter",
    "RedshiftAdapter",
    "get_adapter",
    "make_adapter_and_connect",
    "get_schema_and_prefix",
]


# Targets that map onto our existing PostgresAdapter (same wire protocol).
_PG_PROTOCOL_TARGETS = frozenset({"redshift", "postgres", "postgresql", "pg"})


# Default ports per target dialect.
_DEFAULT_PORTS = {
    "redshift": 5439,
    "postgres": 5432,
    "oracle": 1521,
    "sqlserver": 1433,
}


def get_adapter(target: str) -> DBAdapter:
    """Return an adapter instance for the named target.

    Args:
        target: One of "postgres", "redshift". Case-insensitive.
            Aliases "postgresql"/"pg" accepted for postgres.

    Raises:
        NotImplementedError: target known but adapter not yet written.
        ValueError: target name unknown.
    """
    t = target.lower()
    if t == "redshift":
        return RedshiftAdapter()
    if t in _PG_PROTOCOL_TARGETS:
        return PostgresAdapter()
    if t == "oracle":
        raise NotImplementedError(
            "Oracle adapter not yet implemented. Plan: write OracleAdapter "
            "subclass of DBAdapter using oracledb/cx_Oracle, then wire here."
        )
    if t == "sqlserver":
        raise NotImplementedError(
            "SQL Server adapter not yet implemented. Plan: write "
            "SqlServerAdapter subclass using pyodbc, then wire here."
        )
    raise ValueError(
        f"unknown target {target!r}; "
        f"supported: redshift, postgres (oracle/sqlserver pending)"
    )


def make_adapter_and_connect(target: str) -> tuple[DBAdapter, Any]:
    """Build a DBAdapter and live DB connection for the given target.

    Reads per-target env vars (REDSHIFT_*, POSTGRES_*, etc.) for the
    connection params. Returns (adapter, conn); caller is responsible
    for closing `conn` when done.

    Raises:
        ValueError: target name unknown.
        NotImplementedError: target known but adapter not yet written.
        RuntimeError: required env var missing for a target that needs it.
    """
    t = target.lower()
    if t in _PG_PROTOCOL_TARGETS:
        # Normalize alias forms to canonical "postgres" before lookup.
        canonical = "redshift" if t == "redshift" else "postgres"
        return _connect_pg_protocol(canonical)
    if t == "oracle":
        raise NotImplementedError("Oracle target pending — see get_adapter()")
    if t == "sqlserver":
        raise NotImplementedError("SQL Server target pending — see get_adapter()")
    raise ValueError(
        f"unknown target {target!r}; "
        f"supported: redshift, postgres (oracle/sqlserver pending)"
    )


def get_schema_and_prefix(target: str) -> tuple[str, str]:
    """Read `<TARGET>_SCHEMA` and `<TARGET>_TABLE_PREFIX` env vars.

    Defaults: schema='public', prefix=''. Keeps the per-target prefix
    convention without forcing every customer to set both vars.
    """
    # Normalize aliases for env-var lookup.
    canonical = "redshift" if target.lower() == "redshift" else "postgres"
    prefix = canonical.upper()
    schema_name = os.environ.get(f"{prefix}_SCHEMA", "public")
    table_prefix = os.environ.get(f"{prefix}_TABLE_PREFIX", "")
    return schema_name, table_prefix


# ---- Internals -----------------------------------------------------------


def _require_env(key: str) -> str:
    val = os.environ.get(key, "").strip()
    if not val:
        raise RuntimeError(
            f"Required env var {key} is not set. Define it in your .env "
            f"or environment before running the loader."
        )
    return val


def _connect_pg_protocol(target: str) -> tuple[DBAdapter, Any]:
    """Connect to Redshift or Postgres via psycopg2.

    Both speak the Postgres wire protocol; same adapter class. Diffs:
      - Env-var prefix (REDSHIFT_* vs POSTGRES_*)
      - Default port (5439 vs 5432)
      - Default values (Redshift: require everything; Postgres: forgiving
        local-dev defaults)
    """
    import psycopg2  # lazy

    prefix = target.upper()

    if target == "redshift":
        # Remote cluster — no sane defaults; require explicit config.
        kwargs = {
            "host": _require_env(f"{prefix}_HOST"),
            "port": int(os.environ.get(f"{prefix}_PORT", _DEFAULT_PORTS[target])),
            "dbname": _require_env(f"{prefix}_DATABASE"),
            "user": _require_env(f"{prefix}_USER"),
            "password": _require_env(f"{prefix}_PASSWORD"),
        }
    else:  # postgres
        # Local-dev friendly defaults.
        kwargs = {
            "host": os.environ.get(f"{prefix}_HOST", "localhost"),
            "port": int(os.environ.get(f"{prefix}_PORT", _DEFAULT_PORTS[target])),
            "dbname": os.environ.get(f"{prefix}_DATABASE", "postgres"),
        }
        user = os.environ.get(f"{prefix}_USER", "").strip()
        password = os.environ.get(f"{prefix}_PASSWORD", "").strip()
        if user:
            kwargs["user"] = user
        if password:
            kwargs["password"] = password

    # Common reliability options for long-running loads.
    kwargs["connect_timeout"] = 15
    kwargs["keepalives"] = 1
    kwargs["keepalives_idle"] = 30
    kwargs["keepalives_interval"] = 10
    kwargs["keepalives_count"] = 5

    conn = psycopg2.connect(**kwargs)
    adapter = RedshiftAdapter() if target == "redshift" else PostgresAdapter()
    return adapter, conn
