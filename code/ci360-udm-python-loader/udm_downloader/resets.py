"""V20 reset protocol — re-pull hourly buckets CI360 has republished.

CI360 periodically reprocesses prior hours when source events arrive
late or get corrected. The Discover Service exposes this via the
`partitionedData/resets` endpoint, which lists each (datekey,
resetCompletedTimeStamp) bucket that has been republished within the
configured day-offset window.

V20 reference: `dsc_reset_mart.sas` + the reset branch of
`dsc_processrange.sas` (lines 47-87).

For each reset record returned by the resets endpoint:

  1. Decision A — `state.was_downloaded(mart, datekey)`. If we never
     downloaded this hour in the first place, skip the reset: the next
     regular incremental run will fetch the fresh data anyway. (V20
     does the same check at dsc_processrange.sas line 51-60.)

  2. Decision B — `state.reset_already_applied(mart, datekey,
     resetCompletedTimeStamp)`. If we already applied this exact reset,
     skip. (V20: dsc_processrange.sas line 66-82.)

  3. Apply — fetch the URL list from the reset record's `downloadUrl`
     (a server-relative path that points at a per-bucket variant of
     the partitioned-data endpoint). For each entity-partition in the
     response: download files (overwriting the prior versions for the
     same `(entity, datekey, part)` triple), record a new history row
     with `reset=1` and the resetCompletedTimeStamp.

This module is downloader-side only. The warehouse-side cleanup
happens via the loader's `upsert_partition` on its next run — that
already does `DELETE WHERE datekey = X` then `INSERT`, which is the
right behavior for reset and normal-incremental alike.

The orchestrator (forthcoming) will call `run_reset_pass` before the
regular incremental download, matching V20's call order in
`dsc_download_data.sas` line 152.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, Optional

from udm_downloader.api import DiscoverAPI
from udm_downloader.filenames import compute_datekey
from udm_downloader.partitions import (
    DownloadFn,
    PartitionResult,
    process_partition,
)
from udm_downloader.state import StateDB
from udm_downloader.transport import download_partition_file


@dataclass(frozen=True)
class ResetRecord:
    """One row from the resets endpoint's `items[]`.

    Each represents a single hourly bucket that CI360 has reprocessed
    since `resetCompletedTimeStamp`. The `download_url` points to a
    URL-list endpoint scoped to this specific bucket — hitting it
    returns the same shape as `iter_partitioned_pages` (a page with
    items[].entities[].dataUrlDetails[]).
    """

    datekey: int
    data_range_start: str
    data_range_end: str
    reset_completed_dttm: str
    download_url: str

    @classmethod
    def from_item(cls, item: dict) -> "ResetRecord":
        """Build from a JSON item; tolerant of missing/empty fields.

        Raises ValueError if the item lacks the minimum data to be
        actionable (datekey + downloadUrl).
        """
        start_ts = (item.get("dataRangeStartTimeStamp") or "").strip()
        download_url = (item.get("downloadUrl") or "").strip()
        if not start_ts:
            raise ValueError(f"reset item missing dataRangeStartTimeStamp: {item!r}")
        if not download_url:
            raise ValueError(f"reset item missing downloadUrl: {item!r}")
        return cls(
            datekey=compute_datekey(start_ts),
            data_range_start=start_ts,
            data_range_end=(item.get("dataRangeEndTimeStamp") or "").strip(),
            reset_completed_dttm=(item.get("resetCompletedTimeStamp") or "").strip(),
            download_url=download_url,
        )


@dataclass
class ResetSummary:
    """Aggregate outcome of `run_reset_pass`."""

    records_fetched: int = 0
    records_applied: int = 0
    records_skipped_no_prior: int = 0
    records_skipped_already_applied: int = 0
    files_written: int = 0
    bytes_total: int = 0
    failures: list = field(default_factory=list)  # list[tuple[int, str]]

    def __str__(self) -> str:
        return (
            f"ResetSummary("
            f"fetched={self.records_fetched}, "
            f"applied={self.records_applied}, "
            f"skipped_no_prior={self.records_skipped_no_prior}, "
            f"skipped_already_applied={self.records_skipped_already_applied}, "
            f"files={self.files_written}, "
            f"bytes={self.bytes_total}, "
            f"failures={len(self.failures)})"
        )


def iter_reset_records(
    api: DiscoverAPI,
    mart: str,
    *,
    day_offset: int = 60,
) -> Iterator[ResetRecord]:
    """Walk the resets endpoint, yielding parsed ResetRecord instances.

    Malformed items (missing datekey or downloadUrl) are skipped with a
    warning rather than aborting; one bad record shouldn't kill the
    whole pass. The caller's summary doesn't include them.
    """
    for page in api.iter_reset_pages(mart, day_offset=day_offset):
        for item in page.get("items") or []:
            try:
                yield ResetRecord.from_item(item)
            except ValueError as e:
                # Defensive: log + skip. Real API has never produced this
                # in our testing, but we don't want one bad record to
                # crash a reset pass over the rest.
                print(f"  WARN: skipping malformed reset item: {e}")
                continue


def _iter_reset_partition_pages(api: DiscoverAPI, download_url: str) -> Iterator[dict]:
    """Walk pages of the URL-list endpoint referenced by a reset's downloadUrl.

    The downloadUrl is a server-relative path with all params (mart,
    schemaVersion, etc.) already baked in. We delegate to DiscoverAPI's
    paginated GET — same `_iter_pages` it uses for partitionedData. The
    underscore-prefix on _iter_pages is module-internal convention; we
    sit in the same package and use it intentionally.
    """
    yield from api._iter_pages(download_url, params=None)


def run_reset_pass(
    *,
    api: DiscoverAPI,
    state: StateDB,
    mart: str,
    out_dir: Path,
    day_offset: int = 60,
    download_fn: Optional[DownloadFn] = None,
    only_entities: Optional[frozenset] = None,
    exclude_entities: Optional[frozenset] = None,
    on_record: Optional[callable] = None,  # progress callback
) -> ResetSummary:
    """Run V20's reset protocol for one mart.

    Args:
        api: DiscoverAPI wrapper (already configured with agent + schema).
        state: SQLite state DB.
        mart: 'detail' | 'cdm' | 'dbtReport'.
        out_dir: Directory to drop fresh files into. Typically
            `cfg.mart_dir(mart)` — same path the regular download uses,
            so reset files overwrite their prior counterparts on disk.
        day_offset: How far back (in days) to query for resets. V20
            default is 60. Older resets aren't queryable.
        only_entities: Optional include filter applied to reset downloads.
        exclude_entities: Optional exclude filter applied after inclusions.
        on_record: Optional callable invoked once per ResetRecord with
            (record, outcome:str). Outcomes:
              "skipped_no_prior", "skipped_already_applied",
              "applied", "failed".
            Lets callers print per-record progress without us baking a
            specific output format into this module.

    Returns:
        ResetSummary with counts + any per-record failures.

    Side effects:
        - Downloads files into `out_dir` (overwriting prior versions
          for the same (entity, datekey, part)).
        - Writes one history row per applied reset to `state` with
          reset=1 and the resetCompletedTimeStamp.

    Does NOT touch the warehouse. The loader picks up the updated
    files on its next run via `upsert_partition`.
    """
    summary = ResetSummary()
    if download_fn is None:
        download_fn = download_partition_file

    for record in iter_reset_records(api, mart, day_offset=day_offset):
        summary.records_fetched += 1

        # Decision A: never downloaded → skip; next regular run gets fresh.
        if not state.was_downloaded(mart, record.datekey):
            summary.records_skipped_no_prior += 1
            if on_record:
                on_record(record, "skipped_no_prior")
            continue

        # Decision B: already applied this exact reset → skip (idempotent).
        if state.reset_already_applied(
            mart, record.datekey, record.reset_completed_dttm
        ):
            summary.records_skipped_already_applied += 1
            if on_record:
                on_record(record, "skipped_already_applied")
            continue

        # Apply: fetch fresh URLs, download every entity-partition that
        # comes back, record state with reset=1.
        try:
            for page in _iter_reset_partition_pages(api, record.download_url):
                for item in page.get("items") or []:
                    result = process_partition(
                        item,
                        mart=mart,
                        out_dir=out_dir,
                        state=state,
                        download_fn=download_fn,
                        reset=True,
                        reset_completed_dttm=record.reset_completed_dttm,
                        only_entities=only_entities,
                        exclude_entities=exclude_entities,
                    )
                    summary.files_written += result.parts_downloaded
                    summary.bytes_total += result.bytes_total
            summary.records_applied += 1
            if on_record:
                on_record(record, "applied")
        except Exception as e:
            summary.failures.append((record.datekey, repr(e)))
            if on_record:
                on_record(record, "failed")

    return summary
