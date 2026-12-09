"""Timezone conversion for ``*_dttm_tz`` columns (V20 parity).

V20's ETL (``create_redshift_etl.sas`` lines 69-70, and the postgres/oracle/
sqlsvr equivalents) converts every column whose name contains ``_dttm_tz``
from UTC to a configured timezone via the SAS function
``tzoneu2s(col, timezone_value)``, null-safe, storing the result as a naive
``timestamp``. The plain ``_dttm`` columns stay UTC. The zone is
``config.sas``'s ``timezone_value`` macro, whose default is
``'AMERICA/NEW_YORK'``.

This module ports that behavior: parse the wire timestamp (a naive value that
represents UTC), shift it to the target zone, and re-emit a naive timestamp
string. The target zone comes from ``$UDM_TIMEZONE`` and defaults to
``America/New_York`` (V20's default). DST is handled by ``zoneinfo``; on
Windows the ``tzdata`` package supplies the IANA database ``zoneinfo`` needs.

The loader's ``reader.iter_rows`` returns raw strings and defers this
conversion to the load pipeline — this is that step.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Iterable, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

#: Env var holding the IANA target timezone. Analogue of V20's `timezone_value`.
ENV_TIMEZONE = "UDM_TIMEZONE"

#: V20 `config.sas` default (`%let timezone_value='AMERICA/NEW_YORK'`).
DEFAULT_TIMEZONE = "America/New_York"

#: Columns to convert: any whose lowercased name contains this. Mirrors V20's
#: `index(lowcase(column_name),'_dttm_tz')` (substring, not just suffix).
TZ_COLUMN_MARKER = "_dttm_tz"


def resolve_target_timezone() -> "tuple[str, ZoneInfo]":
    """Return ``(name, ZoneInfo)`` for the configured target zone.

    Reads ``$UDM_TIMEZONE`` and defaults to ``America/New_York`` (V20 parity).
    Raises ``RuntimeError`` with actionable guidance when the zone can't be
    loaded — most often because ``tzdata`` is missing on Windows (which has no
    system IANA database) or because the name is misspelled.
    """
    name = (os.environ.get(ENV_TIMEZONE) or "").strip() or DEFAULT_TIMEZONE
    try:
        return name, ZoneInfo(name)
    except ZoneInfoNotFoundError as e:
        raise RuntimeError(
            f"Could not load timezone {name!r} for *_dttm_tz conversion: {e}. "
            f"Set UDM_TIMEZONE to a valid IANA name (e.g. 'America/New_York' or "
            f"'Europe/Amsterdam'). On Windows the IANA database is not built in "
            f"— ensure the 'tzdata' package is installed "
            f"(pip install -r requirements.txt)."
        ) from e
    except (ValueError, OSError) as e:
        raise RuntimeError(
            f"Invalid UDM_TIMEZONE={name!r} for *_dttm_tz conversion: {e}. "
            f"Use an IANA timezone name (e.g. 'America/New_York')."
        ) from e


def tz_columns(column_names: Iterable[str]) -> list:
    """Columns to convert: those whose lowercased name contains ``_dttm_tz``."""
    return [c for c in column_names if TZ_COLUMN_MARKER in c.lower()]


def _parse_utc(value: str) -> Optional[datetime]:
    """Parse a UDM wire timestamp (naive, representing UTC) → naive datetime.

    Accepts ``YYYY-MM-DD HH:MM:SS`` with optional ``.fff``/``.ffffff`` and an
    optional ``T`` separator or trailing ``Z``. Returns None for empty or
    unrecognized input (caller leaves such values untouched).
    """
    s = value.strip()
    if not s:
        return None
    if s[-1] in ("Z", "z"):
        s = s[:-1].strip()
    s = s.replace("T", " ")
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None


def convert_value(value: Optional[str], tz: ZoneInfo) -> Optional[str]:
    """Convert one UTC wire timestamp string to a naive local string in ``tz``.

    Null-safe (None / empty pass through) and parse-safe (anything that doesn't
    look like a timestamp is returned unchanged — we never corrupt or drop a
    value we can't interpret). Output keeps millisecond precision, matching the
    wire format (``2022-04-15 17:28:17.000``).
    """
    if not value:
        return value
    dt = _parse_utc(value)
    if dt is None:
        return value
    local = dt.replace(tzinfo=timezone.utc).astimezone(tz)
    return local.strftime("%Y-%m-%d %H:%M:%S") + f".{local.microsecond // 1000:03d}"


def convert_row(row: dict, tz_cols: Iterable[str], tz: ZoneInfo) -> None:
    """In-place: convert each ``tz_cols`` value of ``row`` from UTC to ``tz``.

    Skips empty/None values (V20's `if col ne .` guard). Mutates ``row``.
    """
    for c in tz_cols:
        v = row.get(c)
        if v:
            row[c] = convert_value(v, tz)
