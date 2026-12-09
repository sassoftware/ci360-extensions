"""Adapter contract for per-DB SQL dialect divergence.

Every supported database implements `DBAdapter`. The orchestrator in
`load.py` works against this interface, not against a concrete dialect.

Contract design notes
---------------------
- Methods are intentionally narrow. The full-reload path (TRUNCATE +
  bulk INSERT) and the merge-upsert path (stage to temp, MERGE, drop
  temp) are the only two load shapes V20 emits, so those are the only
  two we expose. Anything more granular leaks into the adapter what
  belongs in the orchestrator.
- DDL rendering is per-adapter because of dialect divergence
  (Redshift's DISTSTYLE/SORTKEY, type-name differences). Logical schema
  goes in, dialect-specific SQL comes out.
- Connection management is the adapter's responsibility (with-statement
  context manager). Callers don't see psycopg2/redshift_connector.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from contextlib import AbstractContextManager
from typing import Any, Protocol


class Connection(Protocol):
    """The subset of DB-API 2 we use. psycopg2 connections satisfy this."""

    def cursor(self) -> Any: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def close(self) -> None: ...


class DBAdapter(ABC):
    """Per-DB SQL dialect adapter. Subclass for each supported database."""

    #: Name reported in logs and error messages.
    dialect: str = "abstract"

    @abstractmethod
    def connect(self, **kwargs: Any) -> AbstractContextManager[Connection]:
        """Open a connection. Implementations return a context manager that
        commits on clean exit and rolls back on exception."""

    # ---- DDL ---------------------------------------------------------------

    @abstractmethod
    def render_create_schema(self, schema: str) -> str:
        """SQL to create a schema if it doesn't exist."""

    @abstractmethod
    def render_create_table(
        self,
        schema: str,
        table_name: str,
        columns: list[tuple[str, str, bool]],  # (name, sql_type, nullable)
        pk_columns: list[str] = None,
    ) -> str:
        """SQL to create a table. Idempotent (IF NOT EXISTS)."""

    # ---- Table inspection and DDL reconciliation --------------------------

    #: What CHAR(n)/VARCHAR(n) limits count on this target: "characters" or
    #: "bytes" (see udm_loader.reader.WIDTH_UNITS). Drives the over-length
    #: check that runs before a load.
    text_width_unit: str = "characters"

    def describe_table(
        self, conn: Connection, schema: str, table_name: str
    ) -> "list[tuple[str, str, bool]] | None":
        """Return the live table's columns in ordinal order as
        ``(name, sql_type, nullable)``, with ``sql_type`` in the same spelling
        as `render_create_table` input (comparable after
        `udm_loader.schema.canonical_type`). Returns None if the table does
        not exist. Errors propagate: a regular load must not guess."""
        raise NotImplementedError(
            "describe_table is not implemented for this adapter"
        )

    def drop_not_null(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        column: str,
    ) -> None:
        """Make ``column`` nullable in place. Dialects that cannot do this
        raise NotImplementedError; the caller then suggests --rebuild."""
        raise NotImplementedError(
            "drop_not_null is not implemented for this adapter"
        )

    def set_not_null(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        column: str,
    ) -> None:
        """Make ``column`` NOT NULL in place (fails if it holds NULLs).
        Dialects that cannot do this raise NotImplementedError; the caller
        then reports the difference."""
        raise NotImplementedError(
            "set_not_null is not implemented for this adapter"
        )

    def table_is_empty(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
    ) -> bool:
        """Return True when an existing table has no rows.

        Used by the orchestrator to skip an unnecessary MERGE when a keyed
        incremental table is empty: inserting the deduped source rows is
        semantically identical and avoids Redshift's fixed MERGE overhead.
        Dialects with different quoting/catalog behavior can override.
        """
        qualified = f'"{schema}"."{table_name}"'
        with conn.cursor() as cur:
            cur.execute(f"SELECT 1 FROM {qualified} LIMIT 1;")
            return cur.fetchone() is None

    # ---- Loading -----------------------------------------------------------

    @abstractmethod
    def truncate(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
    ) -> None:
        """Empty the target table. No-op if table doesn't exist is impl-defined."""

    @abstractmethod
    def bulk_insert(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list[dict],
        column_order: list[str],
    ) -> int:
        """INSERT rows into the target. No TRUNCATE. Returns row count loaded.

        Caller is responsible for truncating first (full_reload pattern) or
        ensuring the inserts don't conflict (merge_upsert pattern).
        """

    @abstractmethod
    def full_reload(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list[dict],
        column_order: list[str],
    ) -> int:
        """TRUNCATE table; INSERT all rows. Returns row count loaded.

        Convenience wrapper over `truncate` + `bulk_insert` for the
        single-file case. Multi-file loads should call the primitives
        directly so TRUNCATE happens exactly once.
        """

    @abstractmethod
    def delete_by_datekey(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        datekey: int,
    ) -> int:
        """Delete every row from `table_name` whose `datekey` column equals
        the supplied value. Returns the number of rows deleted.

        Used as the cleanup step before re-inserting a republished hour
        during reset processing, and as the all-purpose "make sure this
        hour is clean before we load it" primitive that `upsert_partition`
        is built on. No-op if no rows match (typical on a brand-new hour).
        """

    @abstractmethod
    def upsert_partition(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        datekey: int,
        rows: list[dict],
        column_order: list[str],
    ) -> tuple[int, int]:
        """V20-style upsert for one hour bucket: DELETE WHERE datekey=X,
        then INSERT the supplied rows.

        Returns (rows_deleted, rows_inserted).

        For a fresh hour the DELETE is a no-op and the result is just
        INSERT. For a reset re-load (or any idempotent re-run of an
        already-loaded hour) the DELETE removes the stale rows first.
        This is V20's actual semantics — despite the historic "merge"
        name on the SAS macros, the implementation is delete-then-insert
        keyed on datekey, not a SQL MERGE on PK columns.

        NOTE: superseded by `merge_upsert` (PK-keyed) for the incremental
        load path. Retained for the reset/datekey primitives and tests.
        """

    @abstractmethod
    def merge_upsert(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list[dict],
        pk_columns: list[str],
        column_order: list[str],
    ) -> tuple[int, int]:
        """V20-style incremental upsert keyed on the PRIMARY KEY.

        Mirrors `create_redshift_etl.sas`'s MERGE-via-staging, implemented
        portably as **DELETE-matching-PK then INSERT** via a session TEMP
        staging table (works on every Postgres/Redshift version, needs no
        enforced constraint):

          1. CREATE TEMP TABLE like the target.
          2. Bulk-insert `rows` into staging.
          3. DELETE target rows whose PK tuple appears in staging.
          4. INSERT all staging rows into the target.
          5. Drop staging.

        Caller must pre-dedupe `rows` by PK (a single source row per key) and
        ensure no PK column is NULL. Returns (rows_deleted, rows_inserted).
        """

    # ---- Bulk-load threshold ----------------------------------------------

    bulkload_threshold: int = 100_000
    """Above this row count, prefer the dialect's bulk-load mechanism over
    row-at-a-time INSERTs. V20 default is 100,000. Subclasses can override."""

    insert_batch_size: int = 10_000
    """Streaming chunk size for the loader's INSERT path (B6). The
    full-reload/append paths read rows from files and flush to `bulk_insert`
    every `insert_batch_size` rows, so a large file never materializes fully in
    memory. Analogous to V20's `INSERTBUFF`. Subclasses override for dialects
    with higher per-round-trip cost (Redshift wants larger batches)."""
