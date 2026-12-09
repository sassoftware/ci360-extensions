"""Parse files produced by `udm_downloader` so the loader can ingest them.

The downloader writes:
    <entity>_<datekey>_part<N>.csv.gz     # partitioned mart (datekey = YYYYMMDDHH)
    <entity>_part<N>.csv.gz               # snapshot mart (no datekey)

This module is the inverse of `udm_downloader.filenames.download_filename` /
`udm_downloader.filenames.snapshot_filename`. We deliberately keep the two
packages decoupled — the loader could in principle consume files produced
by something other than our downloader, so we don't import the downloader
here. A round-trip test asserts the two stay in sync.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional


# Order matters: try the partitioned pattern first (it's the strict superset
# in terms of suffix structure — has _datekey_partN), then snapshot.
#
# Anchors:
#   - `^(?P<entity>.+?)` — non-greedy so the trailing suffix wins
#   - `_(?P<datekey>\d{10})` — exactly 10 digits (YYYYMMDDHH)
#   - `_part(?P<part>\d+)` — at least one digit
#   - extension: .csv or .csv.gz (case-insensitive on extension only)
_PARTITIONED_RE = re.compile(
    r"^(?P<entity>.+?)_(?P<datekey>\d{10})_part(?P<part>\d+)\.csv(?:\.gz)?$",
    re.IGNORECASE,
)
_SNAPSHOT_RE = re.compile(
    r"^(?P<entity>.+?)_part(?P<part>\d+)\.csv(?:\.gz)?$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class ParsedFilename:
    """One downloader-produced file's filename, decomposed.

    Fields:
        entity:  the entityName as it came from the API, lowercased
                 (so test_<entity> table names are deterministic).
        datekey: 10-digit YYYYMMDDHH for partitioned files; None for snapshot.
        part:    1-indexed multi-part position from the downloader.
        path:    the original Path passed in (for downstream open()).
    """

    entity: str
    datekey: Optional[int]
    part: int
    path: Path

    @property
    def is_partitioned(self) -> bool:
        """True if this is a partitioned-mart file (has a datekey)."""
        return self.datekey is not None


def parse_download_filename(path: Path) -> ParsedFilename:
    """Decompose one downloader-produced filename.

    Args:
        path: Path to a .csv or .csv.gz file produced by udm_downloader.

    Returns:
        ParsedFilename — entity name, datekey (or None for snapshot),
        part number, and the original path.

    Raises:
        ValueError: if the filename doesn't match either expected pattern.
            We're strict on purpose — a malformed filename means we'd
            misroute data to the wrong target table, which silently
            corrupts the warehouse.
    """
    name = Path(path).name

    m = _PARTITIONED_RE.match(name)
    if m:
        return ParsedFilename(
            entity=m["entity"].lower(),
            datekey=int(m["datekey"]),
            part=int(m["part"]),
            path=Path(path),
        )

    m = _SNAPSHOT_RE.match(name)
    if m:
        return ParsedFilename(
            entity=m["entity"].lower(),
            datekey=None,
            part=int(m["part"]),
            path=Path(path),
        )

    raise ValueError(
        f"filename {name!r} does not match the expected downloader patterns "
        f"(<entity>_<datekey>_part<N>.csv[.gz] or <entity>_part<N>.csv[.gz])"
    )


def group_by_datekey(
    files: Iterable[ParsedFilename],
) -> dict[int, list[ParsedFilename]]:
    """Bucket partitioned files by datekey, with parts sorted within each.

    Critical for `upsert_partition`-based loading: a single hour can have
    multiple `_partN` files, and `upsert_partition(datekey=X)` DELETEs
    everything at datekey X before inserting. If we naively called it
    once per file, the second part's DELETE would wipe the first part's
    INSERT. Always group first, then upsert per datekey.

    Snapshot files (datekey=None) should not be passed here — they have
    no datekey to group by. We raise on encountering one.
    """
    by_dk: dict[int, list[ParsedFilename]] = defaultdict(list)
    for f in files:
        if f.datekey is None:
            raise ValueError(
                f"group_by_datekey requires partitioned files; got snapshot "
                f"file with datekey=None: {f.path.name}"
            )
        by_dk[f.datekey].append(f)
    return {
        dk: sorted(parts, key=lambda p: p.part)
        for dk, parts in by_dk.items()
    }
