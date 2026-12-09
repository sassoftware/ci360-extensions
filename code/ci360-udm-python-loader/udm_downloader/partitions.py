"""Per-partition orchestration — V20's `dsc_processrange.sas` equivalent.

For each item in a partitionedData/dbtReport response:
  1. Pull `dataRangeStartTimeStamp` → datekey (YYYYMMDDHH).
  2. Branch on `dataRangeProcessingStatus`:
     - NO_DATA / ERROR / RESET_INPROGRESS → record bucket in state, skip.
     - normal → download every entity's parts, then record success.
  3. Schema sidecars: V20's `dsc_create_attrib` builds a per-(mart, version)
     macro on first sight. We collapse that to "fetch the schemaUrl bytes
     and save under <workdir>/schema/<mart>_v<version>.json once."

Snapshot has its own function (`process_snapshot_response`) because the
shape and semantics differ:
  - One item with no datekey, no dataRangeProcessingStatus to honor.
  - Always fully re-downloads (V20 has no incremental for snapshot).
  - State DB is not updated (V20 doesn't track snapshot history either).

Statuses we honor (from V20's dsc_processrange.sas line 91):
  NO_DATA
  ERROR
  RESET_INPROGRESS
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional

from udm_downloader.filenames import compute_datekey
from udm_downloader.state import StateDB


SKIP_STATUSES = frozenset({"NO_DATA", "ERROR", "RESET_INPROGRESS"})


@dataclass
class PartitionResult:
    """Outcome of processing one partition (one hourly bucket)."""

    datekey: int
    status: str
    skipped: bool                                 # True if we honored a skip-status
    entities_downloaded: int = 0
    parts_downloaded: int = 0
    bytes_total: int = 0
    files_written: list = field(default_factory=list)  # paths


@dataclass
class SnapshotResult:
    """Outcome of processing the snapshot response."""

    entities_downloaded: int = 0
    parts_downloaded: int = 0
    bytes_total: int = 0
    files_written: list = field(default_factory=list)


# Type alias for the file-download callable. Production wires this to
# transport.download_partition_file; tests substitute a fake.
DownloadFn = Callable[..., "tuple[Path, int]"]


# ---- Partitioned-mart processing ------------------------------------------


def process_partition(
    item: dict,
    *,
    mart: str,
    out_dir: Path,
    state: StateDB,
    download_fn: DownloadFn,
    reset: bool = False,
    reset_completed_dttm: Optional[str] = None,
    only_entities: Optional[frozenset] = None,
    exclude_entities: Optional[frozenset] = None,
) -> PartitionResult:
    """Process one item from a partitionedData/dbtReport response.

    Args:
        item: One entry from the API response's `items[]`. Expected keys:
            `dataRangeStartTimeStamp`, `dataRangeEndTimeStamp`,
            `dataRangeProcessingStatus` (optional), `entities[]`.
        mart: "detail" / "cdm" / "dbtReport" — used for state-DB scoping.
        out_dir: Directory to write files into. Caller is responsible for
            creating it (typically `cfg.mart_dir(mart)`).
        state: The downloader's state DB for history bookkeeping.
        download_fn: Callable matching transport.download_partition_file's
            signature. Injected so tests can stub it.
        reset: If True, this partition is being re-downloaded as part of
            a reset run. State row gets reset=1 + reset_completed_dttm.
        reset_completed_dttm: Required when reset=True. The
            `resetCompletedTimeStamp` from the resets endpoint's record.
        only_entities: Optional set of entity (table) names to download;
            others in this bucket are skipped. Case-insensitive against
            wire names (e.g. `PAGE_DETAILS`). None = every entity. The
            bucket is still recorded in state regardless of the filter, so
            the watermark advances either way.
        exclude_entities: Optional set of entity names to skip after applying
            `only_entities`. Case-insensitive. None = exclude nothing.

    Returns:
        PartitionResult — datekey, status, counts, file paths.

    Side effects:
        - Writes one row to state.download_history per call.
        - Writes one file per entity-part to `out_dir`.
    """
    start_ts = item.get("dataRangeStartTimeStamp", "")
    end_ts = item.get("dataRangeEndTimeStamp", "")
    if not start_ts:
        raise ValueError(
            f"item missing dataRangeStartTimeStamp; cannot derive datekey: "
            f"{_truncate_for_repr(item)}"
        )
    datekey = compute_datekey(start_ts)
    status = (item.get("dataRangeProcessingStatus") or "").strip()

    # Skip-statuses: record the bucket, do not download. Mirrors V20's
    # dsc_processrange.sas lines 91–98.
    if status in SKIP_STATUSES:
        state.record_partition(
            mart=mart,
            datekey=datekey,
            data_range_start=start_ts,
            data_range_end=end_ts,
            data_range_processing_status=status,
            reset=reset,
            reset_completed_dttm=reset_completed_dttm,
        )
        return PartitionResult(datekey=datekey, status=status, skipped=True)

    # Normal path: download every entity's parts, recording on success.
    entities = item.get("entities") or []
    wanted = None if only_entities is None else {e.upper() for e in only_entities}
    excluded = (
        set() if exclude_entities is None else {e.upper() for e in exclude_entities}
    )
    files_written: list = []
    parts_total = 0
    bytes_total = 0
    entities_count = 0

    for entity in entities:
        ename = entity.get("entityName", "")
        if not ename:
            continue
        if wanted is not None and ename.upper() not in wanted:
            continue
        if ename.upper() in excluded:
            continue
        details = entity.get("dataUrlDetails") or []
        if not details:
            continue
        entities_count += 1
        for part_idx, detail in enumerate(details, start=1):
            url = detail.get("url", "")
            if not url:
                continue
            dest, nbytes = download_fn(
                url=url,
                entity=ename,
                datekey=datekey,
                part=part_idx,
                out_dir=out_dir,
            )
            files_written.append(dest)
            parts_total += 1
            bytes_total += nbytes

    state.record_partition(
        mart=mart,
        datekey=datekey,
        data_range_start=start_ts,
        data_range_end=end_ts,
        data_range_processing_status=status or "OK",
        reset=reset,
        reset_completed_dttm=reset_completed_dttm,
    )

    return PartitionResult(
        datekey=datekey,
        status=status or "OK",
        skipped=False,
        entities_downloaded=entities_count,
        parts_downloaded=parts_total,
        bytes_total=bytes_total,
        files_written=files_written,
    )


# ---- Snapshot processing --------------------------------------------------


def process_snapshot_response(
    response: dict,
    *,
    out_dir: Path,
    download_fn: DownloadFn,
    only_entities: Optional[frozenset] = None,
    exclude_entities: Optional[frozenset] = None,
) -> SnapshotResult:
    """Process the (single-page) response from the nonPartitionedData endpoint.

    Snapshot semantics:
      - The response contains one item whose `entities[]` lists every
        non-partitioned entity (identity tables + md_*).
      - No datekey, no dataRangeProcessingStatus to honor.
      - We re-download every entity. Files use snapshot_filename() —
        no datekey suffix — so re-runs replace prior files.

    State DB is intentionally not touched: V20 keeps no history for
    snapshot, and incremental snapshot loading isn't a thing (every pull
    is a full replace by definition).

    `download_fn` here is `transport.download_snapshot_file` — different
    signature from the partitioned variant (no `datekey` arg). Both
    accept the same kwargs except `datekey`, so the function-injection
    pattern still works as long as callers wire the right one.

    `only_entities`: optional set of entity names to restrict the pull to
    (case-insensitive against wire names). None = every entity.
    `exclude_entities`: optional set of entity names to skip after applying
    `only_entities` (case-insensitive). None = exclude nothing.
    """
    items = response.get("items") or []
    wanted = None if only_entities is None else {e.upper() for e in only_entities}
    excluded = (
        set() if exclude_entities is None else {e.upper() for e in exclude_entities}
    )
    files_written: list = []
    parts_total = 0
    bytes_total = 0
    entities_count = 0

    for item in items:
        for entity in item.get("entities") or []:
            ename = entity.get("entityName", "")
            if not ename:
                continue
            if wanted is not None and ename.upper() not in wanted:
                continue
            if ename.upper() in excluded:
                continue
            details = entity.get("dataUrlDetails") or []
            if not details:
                continue
            entities_count += 1
            for part_idx, detail in enumerate(details, start=1):
                url = detail.get("url", "")
                if not url:
                    continue
                dest, nbytes = download_fn(
                    url=url,
                    entity=ename,
                    part=part_idx,
                    out_dir=out_dir,
                )
                files_written.append(dest)
                parts_total += 1
                bytes_total += nbytes

    return SnapshotResult(
        entities_downloaded=entities_count,
        parts_downloaded=parts_total,
        bytes_total=bytes_total,
        files_written=files_written,
    )


# ---- Helpers --------------------------------------------------------------


def _truncate_for_repr(item: dict, n: int = 200) -> str:
    s = repr(item)
    return s if len(s) <= n else s[:n] + "..."
