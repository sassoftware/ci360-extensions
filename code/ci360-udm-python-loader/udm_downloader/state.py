"""SQLite-backed download history.

V20 reference:
- `dsc_download_data.sas` lines 132–144: creates `<mart>_download_history`
  and `<mart>_reset_history` SAS datasets with this attrib block:
      dataRangeStartTimeStamp datetime25.
      dataRangeEndTimeStamp datetime25.
      download_dttm datetime25.6
      datekey 12.
      dataRangeProcessingStatus $30.
      reset $1.                   ('0' for normal, '1' for reset)
      resetCompletedTimeStamp datetime25.6
- `dsc_processrange.sas` line 50–55: queries history by datekey + reset='0'
  to see if a bucket was previously downloaded. Lines 66–82: queries by
  datekey + reset='1' with max(resetCompletedTimeStamp) for reset dedup.
- `dsc_download_data.sas` lines 230–234: queries max(dataRangeEndTimeStamp)
  to compute the resume point on subsequent runs.

We collapse V20's two tables (`*_download_history` and `*_reset_history`)
into one `download_history` table with a `mart` column and a `reset` flag.
V20's two tables share an identical schema and `*_reset_history` appears
to be defensively created but never actually written (search for
`mart_reset_history` in the V20 macros — it's only initialized in the
`data ... ; stop;` block). One-table-per-purpose is also more SQL-idiomatic.
Decision recorded in specs/udm-downloader-decisions-to-confirm.md.

All timestamps are stored as ISO 8601 TEXT in UTC. SQLite has no native
datetime; ISO TEXT is human-readable in the sqlite shell, sortable
lexicographically, and round-trips through Python's `datetime.fromisoformat`.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional


# ---- Schema ----------------------------------------------------------------

# Single table for both regular + reset history. Uniqueness is enforced
# by a UNIQUE INDEX with COALESCE() so that:
#   - At most one (mart, datekey, reset=0) row exists per bucket.
#   - At most one (mart, datekey, reset=1, reset_completed_dttm) row.
# Without COALESCE, SQLite treats NULLs as distinct, so reset=0 rows
# (which always have NULL reset_completed_dttm) would not be deduplicated.
_SCHEMA = """
CREATE TABLE IF NOT EXISTS download_history (
    mart                          TEXT    NOT NULL,
    datekey                       INTEGER NOT NULL,
    data_range_start              TEXT    NOT NULL,
    data_range_end                TEXT    NOT NULL,
    download_dttm                 TEXT    NOT NULL,
    data_range_processing_status  TEXT,
    reset                         INTEGER NOT NULL DEFAULT 0,
    reset_completed_dttm          TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_download_history
    ON download_history (mart, datekey, reset, COALESCE(reset_completed_dttm, ''));
CREATE INDEX IF NOT EXISTS ix_download_history_mart_end
    ON download_history (mart, data_range_end);

-- B5: pin the tenant a workdir was first opened against, so a second tenant
-- accidentally pointing at the same UDM_WORKDIR fails loudly rather than
-- silently mixing two tenants' download histories.
CREATE TABLE IF NOT EXISTS _meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


# ---- Public types ---------------------------------------------------------


@dataclass(frozen=True)
class HistoryRow:
    """One row from download_history. Convenient for callers."""

    mart: str
    datekey: int
    data_range_start: str
    data_range_end: str
    download_dttm: str
    data_range_processing_status: Optional[str]
    reset: int  # 0 or 1
    reset_completed_dttm: Optional[str]


# ---- Helpers --------------------------------------------------------------


def _now_iso() -> str:
    """UTC now as ISO 8601 string with microseconds. Matches V20 format
    `datetime25.6` (six fractional-second digits)."""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _normalize_iso(ts: Optional[str]) -> Optional[str]:
    """Normalize an inbound timestamp to canonical ISO 8601 UTC.

    Accepts:
        - None → returns None
        - "...Z" → converted to "...+00:00"
        - already-canonical ISO 8601 → returned as-is

    Does not parse-and-reformat; just normalizes the trailing-Z form so
    fromisoformat() can round-trip if a caller wants to.
    """
    if ts is None:
        return None
    s = ts.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return s


# ---- StateDB --------------------------------------------------------------


class StateDB:
    """Thin wrapper around the SQLite state DB.

    Usage:
        with StateDB.open(path) as db:
            db.record_partition(mart="detail", datekey=2026040713, ...)
            ts = db.last_data_range_end("detail")
    """

    def __init__(self, conn: sqlite3.Connection):
        self._conn = conn
        self._path: Optional[Path] = None  # set by open(); used in B5 errors
        # WAL improves concurrent reads vs. writes, useful when the loader
        # reads state while the downloader is still appending.
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    @classmethod
    @contextmanager
    def open(
        cls, path: Path, tenant_id: Optional[str] = None
    ) -> "Iterator[StateDB]":
        """Open (or create) the state DB at `path`. Closes on exit.

        B5: when `tenant_id` is supplied, the DB pins that tenant in its
        `_meta` table on first open; a subsequent open with a different
        tenant_id raises RuntimeError, so a workdir is never silently shared
        across two tenants. Pass `tenant_id=None` (the default) from tests or
        inspection tools that don't want the check.
        """
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path), isolation_level=None)  # autocommit-ish
        conn.row_factory = sqlite3.Row
        try:
            db = cls(conn)
            db._path = path
            if tenant_id is not None:
                db._check_or_seed_tenant(tenant_id)
            yield db
        finally:
            conn.close()

    def _check_or_seed_tenant(self, tenant_id: str) -> None:
        """B5: first open records the tenant; later opens verify it matches.

        Raises RuntimeError on mismatch so a workdir is never silently shared
        across two tenants.
        """
        row = self._conn.execute(
            "SELECT value FROM _meta WHERE key = 'tenant_id'"
        ).fetchone()
        if row is None:
            self._conn.execute(
                "INSERT INTO _meta (key, value) VALUES ('tenant_id', ?)",
                (tenant_id,),
            )
            self._conn.commit()
            return
        stored = row["value"]
        if stored != tenant_id:
            where = f" at {self._path}" if self._path else ""
            raise RuntimeError(
                f"State DB{where} belongs to tenant {stored!r}, but "
                f"CI360_TENANT_ID is {tenant_id!r}. Refusing to mix download "
                f"histories across tenants. Use a separate UDM_WORKDIR for "
                f"this tenant, or wipe the existing workdir to switch."
            )

    # ---- Writes -----------------------------------------------------------

    def record_partition(
        self,
        *,
        mart: str,
        datekey: int,
        data_range_start: str,
        data_range_end: str,
        data_range_processing_status: Optional[str] = None,
        reset: bool = False,
        reset_completed_dttm: Optional[str] = None,
        download_dttm: Optional[str] = None,
    ) -> None:
        """Insert (or replace) a history row for one hourly bucket.

        For reset=False: the (mart, datekey, reset=0) tuple is unique;
        re-recording the same bucket replaces the existing row.

        For reset=True: must supply reset_completed_dttm. The
        (mart, datekey, reset=1, reset_completed_dttm) tuple is unique;
        applying the same reset twice is idempotent.
        """
        if reset and reset_completed_dttm is None:
            raise ValueError("reset_completed_dttm is required when reset=True")

        self._conn.execute(
            """
            INSERT INTO download_history
                (mart, datekey, data_range_start, data_range_end, download_dttm,
                 data_range_processing_status, reset, reset_completed_dttm)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (mart, datekey, reset, COALESCE(reset_completed_dttm, ''))
            DO UPDATE SET
                data_range_start = excluded.data_range_start,
                data_range_end   = excluded.data_range_end,
                download_dttm    = excluded.download_dttm,
                data_range_processing_status = excluded.data_range_processing_status
            """,
            (
                mart,
                int(datekey),
                _normalize_iso(data_range_start),
                _normalize_iso(data_range_end),
                download_dttm or _now_iso(),
                data_range_processing_status,
                1 if reset else 0,
                _normalize_iso(reset_completed_dttm),
            ),
        )

    # ---- Reads ------------------------------------------------------------

    def last_data_range_end(self, mart: str) -> Optional[str]:
        """Latest dataRangeEndTimeStamp for the given mart, ISO 8601 string,
        or None if no history exists. Drives subsequent-run resumption.

        Mirrors V20's `select max(dataRangeEndTimeStamp) ... from
        &mart_download_history` (dsc_download_data.sas line 230–234).
        Includes both reset=0 and reset=1 rows — V20 has the same
        comment-out-then-not behavior; including resets is safer.
        """
        row = self._conn.execute(
            "SELECT MAX(data_range_end) AS m FROM download_history WHERE mart = ?",
            (mart,),
        ).fetchone()
        return row["m"] if row and row["m"] else None

    def was_downloaded(self, mart: str, datekey: int) -> bool:
        """True if (mart, datekey) was downloaded with REAL data.

        Mirrors V20's `select count(*) ... where datekey=&datekey and reset='0'`
        in dsc_processrange.sas (the reset-mode "skip if not previously
        downloaded" check).

        B10: skip-status rows (NO_DATA / ERROR / RESET_INPROGRESS) are excluded.
        A reset for an hour that only ever came back empty (or errored) has
        nothing in the warehouse to refresh, so the reset pass should skip it
        rather than re-apply it — the next regular incremental will pick up any
        real data on its own.
        """
        row = self._conn.execute(
            """
            SELECT 1 FROM download_history
            WHERE mart = ? AND datekey = ? AND reset = 0
                  AND COALESCE(data_range_processing_status, '') NOT IN
                      ('NO_DATA', 'ERROR', 'RESET_INPROGRESS')
            LIMIT 1
            """,
            (mart, int(datekey)),
        ).fetchone()
        return row is not None

    def reset_already_applied(
        self, mart: str, datekey: int, reset_completed_dttm: str
    ) -> bool:
        """True if this exact (mart, datekey, reset_completed_dttm) reset
        has already been recorded.

        Mirrors V20's reset dedup at dsc_processrange.sas lines 66–82.
        """
        row = self._conn.execute(
            """
            SELECT 1 FROM download_history
            WHERE mart = ? AND datekey = ? AND reset = 1
                  AND COALESCE(reset_completed_dttm, '') = COALESCE(?, '')
            LIMIT 1
            """,
            (mart, int(datekey), _normalize_iso(reset_completed_dttm)),
        ).fetchone()
        return row is not None

    def iter_history(self, mart: str) -> Iterator[HistoryRow]:
        """Yield all history rows for a mart, ordered by data_range_start."""
        cur = self._conn.execute(
            """
            SELECT mart, datekey, data_range_start, data_range_end,
                   download_dttm, data_range_processing_status,
                   reset, reset_completed_dttm
            FROM download_history
            WHERE mart = ?
            ORDER BY data_range_start, reset, reset_completed_dttm
            """,
            (mart,),
        )
        for row in cur:
            yield HistoryRow(
                mart=row["mart"],
                datekey=row["datekey"],
                data_range_start=row["data_range_start"],
                data_range_end=row["data_range_end"],
                download_dttm=row["download_dttm"],
                data_range_processing_status=row["data_range_processing_status"],
                reset=row["reset"],
                reset_completed_dttm=row["reset_completed_dttm"],
            )

    def history_count(self, mart: str) -> int:
        """Total history rows for a mart. Used to detect first-run."""
        row = self._conn.execute(
            "SELECT COUNT(*) AS c FROM download_history WHERE mart = ?",
            (mart,),
        ).fetchone()
        return int(row["c"]) if row else 0
