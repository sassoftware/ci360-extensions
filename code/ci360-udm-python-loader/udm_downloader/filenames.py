"""Datekey + filename construction.

V20 reference:
- `dsc_processrange.sas` line 30:
      datekey = put(datepart(dataRangeStartTimeStamp), yymmddn8.)
                || put(hour(dataRangeStartTimeStamp), z2.);
  → 10-digit YYYYMMDDHH derived from the partition's UTC start timestamp.
- `dsc_download_file.sas` line 25: outfile is `<entityName>.gz`, no datekey
  or part suffix. V20 immediately extracts and discards the .gz, so
  collisions don't matter.

We diverge from V20 on filename: we keep downloaded files (debug-friendly)
so we need datekey + part to avoid clobbering. Format:
    <entity>_<datekey>_part<N>.csv.gz       for partitioned marts
    <entity>_part<N>.csv.gz                  for snapshot mart
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Union


def compute_datekey(start_ts: Union[str, datetime]) -> int:
    """Derive a V20-style 10-digit datekey (YYYYMMDDHH) from a UTC timestamp.

    Args:
        start_ts: Either an ISO 8601 string ("2026-04-07T13:00:00.000Z" or
            "2026-04-07T13:00:00+00:00") or a tz-aware datetime in UTC.

    Returns:
        Integer YYYYMMDDHH. E.g. 2026-04-07T13:00:00Z → 2026040713.

    Raises:
        ValueError: if the string isn't parseable, or the datetime is
            naive (V20 partitions are always UTC and we want this
            explicit to avoid silent drift).
    """
    if isinstance(start_ts, str):
        # Normalize trailing "Z" → "+00:00" for fromisoformat (Python 3.9
        # rejects "Z"; 3.11+ accepts it). Cheap and unambiguous.
        s = start_ts.strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except ValueError as e:
            raise ValueError(f"unparseable timestamp {start_ts!r}: {e}") from e
    else:
        dt = start_ts

    if dt.tzinfo is None:
        raise ValueError(
            f"datekey requires a tz-aware datetime; got naive {dt!r}. "
            f"V20 partitions are always UTC."
        )

    # Convert to UTC defensively — partitions are UTC per V20 README, but
    # accept any tz-aware input and normalize.
    dt_utc = dt.astimezone(timezone.utc)
    return dt_utc.year * 10**6 + dt_utc.month * 10**4 + dt_utc.day * 100 + dt_utc.hour


# Filenames — defensive against weird entity names from the API.
# Allow only [A-Za-z0-9_]; everything else gets squashed to underscore.
# This matches what every real CI360 entity name looks like; the regex is
# belt-and-suspenders against API surprises.
_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9_]+")


def _safe(entity: str) -> str:
    return _SAFE_NAME_RE.sub("_", entity).strip("_")


def download_filename(entity: str, datekey: int, part: int = 1) -> str:
    """Filename for a partitioned-mart download.

    Format: `<entity>_<datekey>_part<N>.csv.gz`
    Example: `PAGE_DETAILS_2026040713_part1.csv.gz`
    """
    if part < 1:
        raise ValueError(f"part must be >= 1, got {part}")
    if not (1_000_000_000 <= datekey <= 9_999_999_999):
        # 10-digit range: 1000000000 .. 9999999999
        raise ValueError(f"datekey must be a 10-digit YYYYMMDDHH, got {datekey}")
    return f"{_safe(entity)}_{datekey:010d}_part{part}.csv.gz"


def snapshot_filename(entity: str, part: int = 1) -> str:
    """Filename for a snapshot (non-partitioned) mart download.

    Format: `<entity>_part<N>.csv.gz`
    Example: `IDENTITY_ATTRIBUTES_part1.csv.gz`

    Snapshot files have no datekey because they're full-state-at-pull-time
    dumps — every download replaces the prior one.
    """
    if part < 1:
        raise ValueError(f"part must be >= 1, got {part}")
    return f"{_safe(entity)}_part{part}.csv.gz"
