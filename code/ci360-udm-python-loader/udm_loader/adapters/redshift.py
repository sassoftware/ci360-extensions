"""Redshift adapter — PostgresAdapter + opt-in COPY-from-S3 bulk load.

Redshift speaks the Postgres wire protocol, so PostgresAdapter handles DDL,
INSERT, and the PK-merge staging flow unchanged. The Redshift-specific win is
bulk ingest: at/above a row threshold, stage the batch to S3 as gzipped CSV and
load it with `COPY FROM 's3://...'`, which is far faster than row-at-a-time
INSERT to a remote cluster.

This mirrors V20's SAS/ACCESS path (config.sas):
    BULKLOAD=Yes bl_bucket=... bl_key=... bl_secret=... bl_region=...
gated by the same `DB_BL_THRESHOLD` (default 100,000). V20 does NOT set
DISTKEY/SORTKEY (it relies on Redshift AUTO), so neither do we — DDL is
inherited from PostgresAdapter as-is.

COPY is OPT-IN and degrades gracefully. With no S3 staging configured, every
load falls back to PostgresAdapter's batched INSERT (the B6 streaming path) —
so a Redshift load works out of the box with no S3 bucket, no boto3, and no
extra credentials. The batch the loader hands us is `insert_batch_size` rows
(set equal to the threshold), so a full batch goes via COPY while a smaller
final batch — or any table below the threshold — goes via INSERT. Net effect
matches V20: tables under the threshold never touch S3.

Configuration (env; constructor args override):
    REDSHIFT_STAGING_BUCKET    S3 bucket for COPY staging. Unset => COPY off.
    REDSHIFT_STAGING_PREFIX    Key prefix (default 'udm_staging/').
    REDSHIFT_COPY_REGION       Bucket region (V20 bl_region).
    REDSHIFT_COPY_THRESHOLD    Rows at/above which a batch uses COPY
                               (default = bulkload_threshold = 100,000).
    Auth — supply EITHER (IAM role preferred when both present):
      REDSHIFT_COPY_IAM_ROLE              IAM role ARN Redshift assumes to read S3.
      REDSHIFT_COPY_AWS_ACCESS_KEY_ID  \\ AWS key/secret (V20 bl_key/bl_secret);
      REDSHIFT_COPY_AWS_SECRET_ACCESS_KEY/ used in the COPY CREDENTIALS clause
                                           and for the boto3 upload.
"""

from __future__ import annotations

import csv
import gzip
import io
import logging
import os
import sys
import uuid
from typing import Optional

from .base import Connection
from .postgres import PostgresAdapter

_SQL_LOG = logging.getLogger("udm.loader.sql")


class RedshiftAdapter(PostgresAdapter):
    """PostgresAdapter + opt-in COPY-from-S3 for large batches."""

    dialect = "redshift"
    text_width_unit = "bytes"  # VARCHAR(n) counts UTF-8 bytes

    def __init__(
        self,
        *,
        s3_bucket: Optional[str] = None,
        s3_prefix: Optional[str] = None,
        region: Optional[str] = None,
        iam_role: Optional[str] = None,
        aws_access_key_id: Optional[str] = None,
        aws_secret_access_key: Optional[str] = None,
        copy_threshold: Optional[int] = None,
    ):
        env = os.environ.get
        self.s3_bucket = s3_bucket or env("REDSHIFT_STAGING_BUCKET")
        self.s3_prefix = s3_prefix or env("REDSHIFT_STAGING_PREFIX") or "udm_staging/"
        self.region = region or env("REDSHIFT_COPY_REGION")
        self.iam_role = iam_role or env("REDSHIFT_COPY_IAM_ROLE")
        self.aws_access_key_id = (
            aws_access_key_id or env("REDSHIFT_COPY_AWS_ACCESS_KEY_ID")
        )
        self.aws_secret_access_key = (
            aws_secret_access_key or env("REDSHIFT_COPY_AWS_SECRET_ACCESS_KEY")
        )
        if copy_threshold is not None:
            self.copy_threshold = int(copy_threshold)
        else:
            env_thr = env("REDSHIFT_COPY_THRESHOLD")
            self.copy_threshold = int(env_thr) if env_thr else self.bulkload_threshold
        # Stream in threshold-sized batches so a full batch goes via COPY and a
        # smaller final batch falls back to INSERT (instance attr overrides the
        # class default consumed by the loader's _stream_load).
        self.insert_batch_size = self.copy_threshold

    # ---- auth helpers ------------------------------------------------------

    def _copy_auth_clause(self) -> Optional[str]:
        """The COPY auth clause: IAM role (preferred) or key/secret, else None."""
        if self.iam_role:
            return f"IAM_ROLE '{self.iam_role}'"
        if self.aws_access_key_id and self.aws_secret_access_key:
            return (
                "CREDENTIALS 'aws_access_key_id={};aws_secret_access_key={}'".format(
                    self.aws_access_key_id, self.aws_secret_access_key
                )
            )
        return None

    # ---- DDL reconciliation -----------------------------------------------

    def drop_not_null(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        column: str,
    ) -> None:
        """Redshift's ALTER COLUMN only resizes VARCHAR or changes ENCODE; it
        cannot drop NOT NULL. The caller falls back to suggesting --rebuild."""
        raise NotImplementedError(
            "Redshift cannot drop NOT NULL from an existing column"
        )

    def set_not_null(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        column: str,
    ) -> None:
        """Redshift cannot add NOT NULL to an existing column either."""
        raise NotImplementedError(
            "Redshift cannot add NOT NULL to an existing column"
        )

    # ---- bulk load ---------------------------------------------------------

    def merge_upsert(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list[dict],
        pk_columns: list[str],
        column_order: list[str],
    ) -> tuple[int, int]:
        """Redshift-native MERGE via a session TEMP staging table.

        The generic Postgres path uses DELETE-matching-PK + INSERT for maximum
        portability. Redshift supports native MERGE and the SAS V20 Redshift ETL
        emits MERGE, so use it here to reduce incremental-load work and better
        match the reference loader.
        """
        if not pk_columns:
            raise ValueError("merge_upsert requires pk_columns")
        if not rows:
            return (0, 0)

        from psycopg2 import extras as _pg_extras

        target = f'"{schema}"."{table_name}"'
        staging = f'"_udm_stg_{table_name}"'
        staging_alias = "d"
        cols_quoted = ", ".join(f'"{c}"' for c in column_order)
        join_cond = " AND ".join(
            f'{target}."{k}" = {staging_alias}."{k}"' for k in pk_columns
        )
        update_cols = [c for c in column_order if c not in set(pk_columns)]
        values = [tuple(row.get(c) for c in column_order) for row in rows]

        with conn.cursor() as cur:
            _SQL_LOG.info("DROP TABLE IF EXISTS %s;", staging)
            cur.execute(f"DROP TABLE IF EXISTS {staging};")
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

            sql_parts = [
                f"MERGE INTO {target}",
                f"USING {staging} AS {staging_alias}",
                f"ON ({join_cond})",
            ]
            if update_cols:
                assignments = ", ".join(
                    f'"{c}" = {staging_alias}."{c}"' for c in update_cols
                )
                sql_parts.append(f"WHEN MATCHED THEN UPDATE SET {assignments}")
            insert_values = ", ".join(f'{staging_alias}."{c}"' for c in column_order)
            sql_parts.append(
                f"WHEN NOT MATCHED THEN INSERT ({cols_quoted}) VALUES ({insert_values});"
            )
            merge_sql = "\n".join(sql_parts)
            _SQL_LOG.info("%s  -- %d staged row(s)", merge_sql, len(rows))
            cur.execute(merge_sql)
            _SQL_LOG.info("DROP TABLE IF EXISTS %s;", staging)
            cur.execute(f"DROP TABLE IF EXISTS {staging};")
        return (0, len(rows))

    def bulk_insert(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list,
        column_order: list,
    ) -> int:
        """COPY-from-S3 for a full (>= threshold) batch when configured; else
        fall back to PostgresAdapter's batched INSERT.

        Fallback cases (all return via super().bulk_insert, no S3 touched):
          - batch smaller than the threshold,
          - no staging bucket configured,
          - bucket configured but no usable auth (warns once).
        """
        if not rows:
            return 0
        if len(rows) < self.copy_threshold or not self.s3_bucket:
            return super().bulk_insert(conn, schema, table_name, rows, column_order)
        if not self._copy_auth_clause():
            msg = (
                "REDSHIFT_STAGING_BUCKET is set but no COPY auth is "
                "configured (set REDSHIFT_COPY_IAM_ROLE, or "
                "REDSHIFT_COPY_AWS_ACCESS_KEY_ID + REDSHIFT_COPY_AWS_SECRET_ACCESS_KEY). "
                f"Falling back to INSERT for {len(rows):,} rows."
            )
            print(f"  WARN: {msg}", file=sys.stderr)
            _SQL_LOG.warning("%s", msg)
            return super().bulk_insert(conn, schema, table_name, rows, column_order)
        return self._copy_from_s3(conn, schema, table_name, rows, column_order)

    def _copy_from_s3(
        self,
        conn: Connection,
        schema: str,
        table_name: str,
        rows: list,
        column_order: list,
    ) -> int:
        """Stage `rows` to S3 as gzipped CSV and `COPY` them into the table.

        S3 cleanup is best-effort; set a lifecycle/expiration policy on the
        staging bucket as a safety net for objects a failed run leaves behind.
        """
        try:
            import boto3
        except ImportError:
            msg = (
                "boto3 is not installed; cannot COPY-from-S3. Falling "
                "back to INSERT. Run `pip install boto3` to enable COPY."
            )
            print(f"  WARN: {msg}", file=sys.stderr)
            _SQL_LOG.warning("%s", msg)
            return super().bulk_insert(conn, schema, table_name, rows, column_order)

        # Serialize to an in-memory gzipped CSV.
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
            text = io.TextIOWrapper(gz, encoding="utf-8", newline="")
            try:
                writer = csv.writer(text)
                for row in rows:
                    writer.writerow([row.get(c) for c in column_order])
            finally:
                text.flush()
                text.detach()  # keep gz open for the with-block to close
        buf.seek(0)

        client_kwargs: dict = {}
        if self.region:
            client_kwargs["region_name"] = self.region
        if self.aws_access_key_id and self.aws_secret_access_key:
            client_kwargs["aws_access_key_id"] = self.aws_access_key_id
            client_kwargs["aws_secret_access_key"] = self.aws_secret_access_key
        s3 = boto3.client("s3", **client_kwargs)

        key = f"{self.s3_prefix}{table_name}_{uuid.uuid4().hex[:8]}.csv.gz"
        s3.put_object(Bucket=self.s3_bucket, Key=key, Body=buf.read())
        try:
            qualified = f'"{schema}"."{table_name}"'
            cols = ", ".join(f'"{c}"' for c in column_order)
            sql = (
                f"COPY {qualified} ({cols}) "
                f"FROM 's3://{self.s3_bucket}/{key}' "
                f"{self._copy_auth_clause()} "
                f"CSV GZIP"
            )
            # Log with the auth clause redacted — never write key/secret
            # (or even the role ARN) to the run log.
            _SQL_LOG.info(
                "COPY %s (%s) FROM 's3://%s/%s' <auth redacted> CSV GZIP"
                "  -- %d row(s)",
                qualified, cols, self.s3_bucket, key, len(rows),
            )
            with conn.cursor() as cur:
                cur.execute(sql)
            return len(rows)
        finally:
            try:
                s3.delete_object(Bucket=self.s3_bucket, Key=key)
            except Exception:
                pass
