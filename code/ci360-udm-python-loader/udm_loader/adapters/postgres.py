"""Postgres adapter — reference implementation.

This is also the dev/test target since Redshift is a Postgres fork.
The Redshift adapter (forthcoming) will subclass this and override
the bulk-load path (`COPY FROM s3://...`) and DDL extras (DISTSTYLE,
SORTKEY).

Implementation notes
--------------------
- Uses psycopg2 (works for both Postgres and Redshift; future-proof).
- `merge_upsert` uses a portable DELETE-matching-PK + INSERT staging flow.
  Redshift overrides this with native MERGE to match the SAS V20 Redshift ETL.
- This file is a working *skeleton*: connection + DDL rendering is
  filled in; the load methods are stubbed with TODOs. Filling them in is
  the next session's work.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Any, Iterator

from .base import Connection, DBAdapter

#: Every SQL statement an adapter sends to the database is logged here
#: (V20 SASTRACE parity). Reaches the per-run log file when the CLI has
#: called runlog.setup_run_log(); silent otherwise.
_SQL_LOG = logging.getLogger("udm.loader.sql")


def _catalog_type(data_type, char_len, precision, scale) -> str:
    """Rebuild a DDL-style type from information_schema.columns fields."""
    base = str(data_type).lower()
    if base in ("character varying", "character"):
        kind = "VARCHAR" if base == "character varying" else "CHAR"
        return f"{kind}({char_len})" if char_len is not None else kind
    if base == "numeric":
        if precision is None:
            return "NUMERIC"
        return f"NUMERIC({precision},{scale or 0})"
    return base.upper()


class PostgresAdapter(DBAdapter):
    dialect = "postgres"
    text_width_unit = "characters"  # VARCHAR(n) counts characters

    @contextmanager
    def connect(self, **kwargs: Any) -> Iterator[Connection]:
        """Open a Postgres connection.

        Accepts any kwargs psycopg2.connect understands: host, port, dbname,
        user, password, etc. Reads `dsn=...` if you prefer a single DSN string.
        """
        # Imported lazily so tests that don't need a real connection can run
        # without psycopg2 installed.
        import psycopg2

        conn = psycopg2.connect(**kwargs)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ---- DDL ---------------------------------------------------------------

    def render_create_schema(self, schema: str) -> str:
        return f'CREATE SCHEMA IF NOT EXISTS "{schema}";'

    def render_create_table(
        self,
        schema: str,
        table_name: str,
        columns: list[tuple[str, str, bool]],
        pk_columns: list[str] | None = None,
    ) -> str:
        """Render an idempotent CREATE TABLE.

        Args:
            columns: list of (name, sql_type, nullable) tuples. `sql_type`
                is the dialect-specific type string, e.g. "VARCHAR(36)" or
                "TIMESTAMP" — caller is responsible for type mapping (or
                we'll add a `TYPE_MAP` here once we wire in the schema API).
            pk_columns: PK columns. None or empty means no PK constraint.
        """
        col_sql = []
        for name, sql_type, nullable in columns:
            null_clause = "" if nullable else " NOT NULL"
            col_sql.append(f'    "{name}" {sql_type}{null_clause}')
        body = ",\n".join(col_sql)
        if pk_columns:
            pk_list = ", ".join(f'"{c}"' for c in pk_columns)
            body += f",\n    PRIMARY KEY ({pk_list})"
        return (
            f'CREATE TABLE IF NOT EXISTS "{schema}"."{table_name}" (\n'
            f"{body}\n"
            f");"
        )

    def describe_table(
        self, conn: Connection, schema: str, table_name: str
    ) -> "list[tuple[str, str, bool]] | None":
        """Live columns from information_schema.columns (Postgres and
        Redshift), in ordinal order. None if the table doesn't exist."""
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name, data_type, character_maximum_length, "
                "numeric_precision, numeric_scale, is_nullable "
                "FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s "
                "ORDER BY ordinal_position",
                (schema, table_name),
            )
            rows = cur.fetchall()
        if not rows:
            return None
        return [
            (name, _catalog_type(data_type, char_len, precision, scale),
             is_nullable == "YES")
            for name, data_type, char_len, precision, scale, is_nullable in rows
        ]

    def drop_not_null(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        column: str,
    ) -> None:
        """ALTER TABLE ... ALTER COLUMN ... DROP NOT NULL (Postgres only)."""
        sql = (
            f'ALTER TABLE "{schema}"."{table_name}" '
            f'ALTER COLUMN "{column}" DROP NOT NULL;'
        )
        _SQL_LOG.info("%s", sql)
        with conn.cursor() as cur:
            cur.execute(sql)

    def set_not_null(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        column: str,
    ) -> None:
        """ALTER TABLE ... ALTER COLUMN ... SET NOT NULL (Postgres only).
        Postgres rejects it if the column already holds NULLs."""
        sql = (
            f'ALTER TABLE "{schema}"."{table_name}" '
            f'ALTER COLUMN "{column}" SET NOT NULL;'
        )
        _SQL_LOG.info("%s", sql)
        with conn.cursor() as cur:
            cur.execute(sql)

    # ---- Loading ----------------------------------------------------------

    def truncate(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
    ) -> None:
        """Empty the target table."""
        qualified = f'"{schema}"."{table_name}"'
        _SQL_LOG.info("TRUNCATE TABLE %s;", qualified)
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {qualified};")

    def bulk_insert(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list[dict],
        column_order: list[str],
    ) -> int:
        """Batched INSERT via psycopg2.extras.execute_values (1000 rows/batch).

        On Redshift this is roughly 10–100× faster than per-row executemany
        for non-trivial loads — each round-trip across the network has
        fixed overhead, so batching amortizes it.

        Returns the number of rows inserted (== len(rows) on success).

        TODO (post-MVP): when `len(rows) >= self.bulkload_threshold`, switch
        to the dialect's native bulk path (`COPY FROM s3://...` for Redshift,
        `COPY FROM STDIN` for plain Postgres). execute_values gets us
        functional and reasonably fast; COPY is the next perf step.
        """
        if not rows:
            return 0

        from psycopg2 import extras as _pg_extras

        qualified = f'"{schema}"."{table_name}"'
        cols_quoted = ", ".join(f'"{c}"' for c in column_order)

        # %s here is the literal placeholder execute_values substitutes the
        # batched VALUES list into (NOT a normal psycopg2 parameter).
        sql_template = f"INSERT INTO {qualified} ({cols_quoted}) VALUES %s"
        values = [tuple(row.get(c) for c in column_order) for row in rows]

        _SQL_LOG.info("%s  -- %d row(s)", sql_template, len(rows))
        with conn.cursor() as cur:
            _pg_extras.execute_values(cur, sql_template, values, page_size=1000)
        return len(rows)

    def full_reload(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list[dict],
        column_order: list[str],
    ) -> int:
        """V20-equivalent: TRUNCATE + APPEND. Returns row count loaded."""
        self.truncate(conn, schema, table_name)
        return self.bulk_insert(conn, schema, table_name, rows, column_order)

    def delete_by_datekey(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        datekey: int,
    ) -> int:
        """DELETE FROM target WHERE datekey = %s. Returns rows affected.

        Postgres' DELETE returns rowcount via `cur.rowcount` after execute.
        Redshift behaves the same. We don't TRUNCATE here even though it's
        sometimes faster — TRUNCATE clears the whole table, defeating the
        per-hour granularity that lets us safely refresh just one bucket.
        """
        qualified = f'"{schema}"."{table_name}"'
        _SQL_LOG.info('DELETE FROM %s WHERE "datekey" = %d;', qualified, int(datekey))
        with conn.cursor() as cur:
            cur.execute(
                f'DELETE FROM {qualified} WHERE "datekey" = %s;', (int(datekey),)
            )
            return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

    def upsert_partition(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        datekey: int,
        rows: list[dict],
        column_order: list[str],
    ) -> tuple[int, int]:
        """DELETE WHERE datekey=X, then INSERT the supplied rows.

        Returns (rows_deleted, rows_inserted). The two run inside the
        caller's transaction so concurrent readers see either the old
        rows or the new rows — never an empty interregnum.
        """
        n_deleted = self.delete_by_datekey(conn, schema, table_name, datekey)
        n_inserted = self.bulk_insert(
            conn, schema, table_name, rows, column_order
        )
        return n_deleted, n_inserted

    def merge_upsert(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list[dict],
        pk_columns: list[str],
        column_order: list[str],
    ) -> tuple[int, int]:
        """DELETE-matching-PK then INSERT, via a session TEMP staging table.

        Portable across all Postgres/Redshift versions (no native MERGE
        dependency, no enforced constraint needed). Returns
        (rows_deleted, rows_inserted). Caller pre-dedupes `rows` by PK and
        filters out NULL-PK rows. The staging table auto-drops at session
        end; we also drop it explicitly so the name is reusable.
        """
        if not pk_columns:
            raise ValueError("merge_upsert requires pk_columns")
        if not rows:
            return (0, 0)

        from psycopg2 import extras as _pg_extras

        target = f'"{schema}"."{table_name}"'
        staging = f'"_udm_stg_{table_name}"'  # unqualified → session temp namespace
        cols_quoted = ", ".join(f'"{c}"' for c in column_order)
        join_cond = " AND ".join(
            f'{target}."{k}" = {staging}."{k}"' for k in pk_columns
        )
        values = [tuple(row.get(c) for c in column_order) for row in rows]

        with conn.cursor() as cur:
            _SQL_LOG.info("DROP TABLE IF EXISTS %s;", staging)
            cur.execute(f"DROP TABLE IF EXISTS {staging};")
            # LIKE copies column names/types/NOT NULL but not the PK index —
            # fine, we've already deduped the source by key.
            _SQL_LOG.info("CREATE TEMP TABLE %s (LIKE %s);", staging, target)
            cur.execute(f"CREATE TEMP TABLE {staging} (LIKE {target});")
            _SQL_LOG.info(
                "INSERT INTO %s (%s) VALUES %%s  -- %d row(s)",
                staging, cols_quoted, len(values),
            )
            _pg_extras.execute_values(
                cur,
                f"INSERT INTO {staging} ({cols_quoted}) VALUES %s",
                values,
                page_size=1000,
            )
            _SQL_LOG.info(
                "DELETE FROM %s USING %s WHERE %s;", target, staging, join_cond
            )
            cur.execute(f"DELETE FROM {target} USING {staging} WHERE {join_cond};")
            n_deleted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            _SQL_LOG.info(
                "INSERT INTO %s (%s) SELECT %s FROM %s;  -- %d deleted by merge",
                target, cols_quoted, cols_quoted, staging, n_deleted,
            )
            cur.execute(
                f"INSERT INTO {target} ({cols_quoted}) "
                f"SELECT {cols_quoted} FROM {staging};"
            )
            _SQL_LOG.info("DROP TABLE IF EXISTS %s;", staging)
            cur.execute(f"DROP TABLE IF EXISTS {staging};")
        return (n_deleted, len(rows))
