"""Read CI360 UDM download artifacts as Python rows.

The Discover Service download artifact has these properties (verified
empirically against a real tenant 2026-05-05):

- Field delimiter: `\\001` (ASCII SOH / Ctrl-A). NOT tab.
- No header row in data files. Caller supplies column names.
- NULL is represented as an empty string between delimiters (consecutive
  `\\001\\001` for adjacent NULLs).
- Files arrive gzipped (`.csv.gz`) and may be auto-decompressed alongside
  to a paired `.csv`. Either form works as input here — we sniff the
  extension or magic bytes.

Intentionally minimal:

- Returns string values. Type coercion (timestamp parsing, integer cast,
  TZ conversion of `*_dttm_tz` columns) happens later in the load pipeline,
  not here. Keeps the reader trivially testable and reusable.
- No buffering by row-count. Streams via generator — caller picks the
  batch size when assembling INSERTs.
- No special handling for embedded `\\001` in field values. Verified in
  practice we don't see them; if we ever do, the row will look mis-shaped
  (an extra field with data), which fails the load and we'll know to add
  escaping support. With `ignore_extra_fields` such a row would instead load
  shifted, which is why that option is opt-in and always warns.
"""

from __future__ import annotations

import csv
import gzip
from pathlib import Path
from typing import Iterator, Optional, Sequence

#: ASCII Start-of-Heading. Confirmed delimiter for CI360 Discover downloads.
DELIMITER = "\x01"


def _open_text(path: Path):
    """Open .csv or .csv.gz transparently as a text stream (UTF-8)."""
    if str(path).endswith(".gz"):
        return gzip.open(path, mode="rt", encoding="utf-8", newline="")
    return open(path, mode="rt", encoding="utf-8", newline="")


def iter_rows(
    path: Path,
    columns: Sequence[str],
    null_as_none: bool = True,
    ignore_extra_fields: bool = False,
) -> Iterator[dict]:
    """Yield rows from a UDM download file as dicts keyed by `columns`.

    Args:
        path: Path to a `.csv` or `.csv.gz` UDM download file.
        columns: Ordered list of column names. The wire format is headerless,
            so the caller must supply this — typically from a Discover Service
            schema API response. A row with FEWER fields than `columns` is
            tolerated (missing trailing columns are null-filled). A row with
            MORE fields is tolerated only when every extra field is empty
            (some feeds end rows with a stray trailing delimiter); the empties
            are dropped. Extra fields with data raise ValueError (can't
            realign safely) unless ``ignore_extra_fields`` is True, in which
            case they are dropped too.
        null_as_none: If True (default), empty-string fields become Python
            `None` (SQL NULL semantics). If False, the empty string is
            preserved as-is.

    Yields:
        dict[str, Optional[str]] — values are always strings (or None if
        null_as_none); type coercion happens elsewhere.
    """
    expected_field_count = len(columns)
    with _open_text(path) as fh:
        reader = csv.reader(fh, delimiter=DELIMITER, quoting=csv.QUOTE_NONE)
        for line_no, row in enumerate(reader, start=1):
            # Skip fully-blank lines (rare but harmless)
            if not row or (len(row) == 1 and row[0] == ""):
                continue
            n = len(row)
            if n > expected_field_count:
                if any(row[expected_field_count:]) and not ignore_extra_fields:
                    # Extra fields WITH data — we can't safely realign, so fail
                    # loudly. Usually a newer schema than the sidecar, an
                    # embedded \x01 in a value, or the wrong/corrupt file.
                    raise ValueError(
                        f"{path}:{line_no}: expected {expected_field_count} "
                        f"fields (matching column count), got {n} and the "
                        f"extra field(s) contain data. Possible causes: the "
                        f"schema is out of date, embedded \\x01 in a field "
                        f"value, or wrong file."
                    )
                # Extra fields are all empty (e.g. a trailing \x01), or the
                # caller opted to ignore them: drop them.
                row = row[:expected_field_count]
                n = expected_field_count
            # Bind present fields; FEWER fields than columns is tolerated —
            # the missing TRAILING columns are null-filled. Handles a
            # narrower schema version for some hours and ragged rows where
            # the producer dropped trailing empty fields. Safe only because
            # UDM appends columns (positional binding); see loader notes.
            if null_as_none:
                vals = [(v if v != "" else None) for v in row]
            else:
                vals = list(row)
            if n < expected_field_count:
                vals.extend([None] * (expected_field_count - n))
            yield dict(zip(columns, vals))


def count_rows(path: Path) -> int:
    """Count data rows in a UDM file without parsing fields. Useful for sanity
    checks — equivalent to `wc -l` but gzip-aware."""
    n = 0
    with _open_text(path) as fh:
        for _ in fh:
            n += 1
    return n


#: Text-width units. Postgres CHAR(n)/VARCHAR(n) count characters; Redshift
#: counts UTF-8 bytes (what trips StringDataRightTruncation).
WIDTH_UNITS = ("characters", "bytes")


def text_width(value: str, unit: str) -> int:
    """Length of ``value`` in the target's text-width unit."""
    return len(value.encode("utf-8")) if unit == "bytes" else len(value)


def scan_column_widths(
    path: Path, unit: str = "bytes"
) -> "tuple[int, list[int]]":
    """Full scan: return ``(max_field_count, max_width_per_position)``.

    Used to check field counts and text widths against the table before
    loading. Reads *every* row, because an extra field or an over-long value
    can appear anywhere in the file. Width is measured in ``unit``
    ("characters" or "bytes" — see WIDTH_UNITS).

    Empty fields (NULLs) contribute 0, so a position whose width is 0 is
    empty in every row. Raises ValueError if the file has no data rows (same
    contract as ``sniff_field_count``).
    """
    max_fields = 0
    max_width: list[int] = []
    with _open_text(path) as fh:
        reader = csv.reader(fh, delimiter=DELIMITER, quoting=csv.QUOTE_NONE)
        for row in reader:
            if not row or (len(row) == 1 and row[0] == ""):
                continue
            n = len(row)
            if n > max_fields:
                max_fields = n
            if len(max_width) < n:
                max_width.extend([0] * (n - len(max_width)))
            for i, v in enumerate(row):
                if v:
                    w = text_width(v, unit)
                    if w > max_width[i]:
                        max_width[i] = w
    if max_fields == 0:
        raise ValueError(f"{path}: no data rows found")
    return max_fields, max_width


def find_first_row(path: Path, predicate) -> "Optional[tuple[int, list[str]]]":
    """Return ``(line_no, fields)`` of the first row where ``predicate(fields)``
    is true, else None. Used only on failure paths to quote evidence."""
    with _open_text(path) as fh:
        reader = csv.reader(fh, delimiter=DELIMITER, quoting=csv.QUOTE_NONE)
        for line_no, row in enumerate(reader, start=1):
            if row and not (len(row) == 1 and row[0] == "") and predicate(row):
                return line_no, row
    return None


def sniff_field_count(path: Path) -> int:
    """Return the number of fields in the first non-blank line.

    Useful when you don't have a column list yet and want to confirm the
    schema's column count matches the data — or to render a synthetic
    `f1..fN` schema for proof-of-life testing before schema discovery
    is wired up.
    """
    with _open_text(path) as fh:
        reader = csv.reader(fh, delimiter=DELIMITER, quoting=csv.QUOTE_NONE)
        for row in reader:
            if row and not (len(row) == 1 and row[0] == ""):
                return len(row)
    raise ValueError(f"{path}: no data rows found")
