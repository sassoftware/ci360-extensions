"""Parse Discover Service schema sidecars into column specs.

The downloader saves the schema sidecar (`udm_v<n>.json`; older versions
named it `<mart>_v<n>.json`) under `<workdir>/schema/` on its first
successful page. One sidecar describes every mart's tables. Each sidecar is a flat
list of column descriptors:

    [
      {"table_name": "page_details", "column_name": "detail_id",
       "Column_label": "detail_id", "column_sequence": 1,
       "data_type": "varchar", "data_length": 32,
       "column_type": "varchar(32)", "primary_key": false},
      ...
    ]

`column_sequence` is 1-indexed and matches the wire-format position in the
data file. Types in `column_type` are MySQL-flavored (varchar(N), int(N),
decimal(p,s)); we normalize them to the Postgres/Redshift-canonical forms
before emitting DDL.

Primary keys come from each column's `primary_key` flag, which UDM schema
version 20 and later include. The schema JSON is the only source of keys
(there is no separate key catalog). A table whose descriptor has no
`primary_key` field at all — an older schema — has no key information
(`SchemaCatalog.primary_keys[table] is None`); a table whose flags are all
false is keyless by design (an empty tuple).

Nullability is NOT in the sidecar. Every column is nullable except the key
columns of keyed partitioned tables, which the loader marks NOT NULL.

Trailing extras: the sidecar is the table definition. Data rows with more
fields than it describes are loaded only when the extra fields are empty in
every row (a stray trailing delimiter); extra fields with data fail the
entity unless the operator passes --ignore-extra-fields, which drops them
with a warning. No `_load_meta_N` padding columns are ever created.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Optional


@dataclass(frozen=True)
class ColumnSpec:
    """One column's name + SQL type for DDL/INSERT.

    `sql_type` is already in Postgres/Redshift-canonical form (e.g.
    "VARCHAR(36)", "INTEGER", "TIMESTAMP") — caller can hand it directly
    to render_create_table without further translation.
    """

    name: str
    sql_type: str
    nullable: bool = True


@dataclass(frozen=True)
class SchemaCatalog:
    """Merged sidecar columns, each table's Discover categories, and each
    table's primary key (column order; None = schema has no key information
    for the table, () = keyless)."""

    columns: dict[str, list[ColumnSpec]]
    categories: dict[str, tuple[str, ...]]
    primary_keys: dict[str, Optional[tuple[str, ...]]] = field(
        default_factory=dict
    )


# Column-width policy. SAS parity (V20 add_column_metadata.sas) emits the
# schema's EXACT declared width — a char(1) flag stays char(1), varchar(36)
# stays varchar(36). That is the default here (UDM_VARCHAR_HEADROOM unset
# or 1). Earlier builds widened ×4 with a floor of 100, which produced the
# oversized columns testers flagged (char(1)→char(100), varchar(36)→144).
#
# Escape hatch: Redshift's VARCHAR(n) counts n in BYTES, while a UDM
# `data_length` is in CHARACTERS, so heavily multi-byte (UTF-8) data can
# overflow an exact-width column with `StringDataRightTruncation` (seen on
# the finance demo tenant 2026-05-11 on a varchar(40) column). Set
# UDM_VARCHAR_HEADROOM=N (integer ≥ 1) to multiply every VARCHAR/CHAR width
# by N and buy byte headroom. Widths are always capped at Redshift's max
# VARCHAR(65535).
_VARCHAR_WIDTH_CEILING = 65535
_HEADROOM_ENV = "UDM_VARCHAR_HEADROOM"


def _headroom_factor() -> int:
    """Integer width multiplier from $UDM_VARCHAR_HEADROOM (default 1 = exact).

    Read at call time so tests / runtime `.env` loading take effect. Any
    unset / non-integer / <1 value falls back to 1 (exact, SAS-faithful).
    """
    raw = os.environ.get(_HEADROOM_ENV, "").strip()
    if not raw:
        return 1
    try:
        n = int(raw)
    except ValueError:
        return 1
    return n if n >= 1 else 1


def _widen(width_str: str) -> int:
    """Size a parenthesized width: exact by default, ×$UDM_VARCHAR_HEADROOM
    when set, capped at the Redshift VARCHAR ceiling.

    (Name kept for historical continuity; with the default factor of 1 it
    no longer widens — it passes the declared width through unchanged.)
    """
    try:
        n = int(width_str)
    except ValueError:
        return _VARCHAR_WIDTH_CEILING
    return min(_VARCHAR_WIDTH_CEILING, max(1, n) * _headroom_factor())


_TEXT_WIDTH_RE = re.compile(r"^(VARCHAR|CHAR)\((\d+)\)$")


def parse_text_width(sql_type: str) -> "Optional[tuple[str, int]]":
    """Return ``(kind, width)`` for a CHAR(n)/VARCHAR(n) type, else None.

    `kind` is "CHAR" or "VARCHAR" (upper); `width` is the declared size. Types
    with no parenthesized width (TIMESTAMP, INTEGER, DECIMAL(p,s), …) → None.
    """
    m = _TEXT_WIDTH_RE.match(sql_type.strip().upper())
    return (m.group(1), int(m.group(2))) if m else None


_DECIMAL_RE = re.compile(r"^(?:DECIMAL|NUMERIC)(?:\((\d+)(?:,(\d+))?\))?$")
_TYPE_ALIASES = {
    "INT": "INTEGER",
    "INT4": "INTEGER",
    "INT2": "SMALLINT",
    "INT8": "BIGINT",
    "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
    "CHARACTER VARYING": "VARCHAR",
    "CHARACTER": "CHAR",
    "BOOL": "BOOLEAN",
    "FLOAT8": "DOUBLE PRECISION",
    "FLOAT4": "REAL",
}


def canonical_type(sql_type: str) -> str:
    """One spelling per type, for comparing schema DDL with a live table.

    ``DECIMAL(10, 2)`` and ``numeric(10,2)`` both become ``NUMERIC(10,2)``;
    ``character varying(36)`` becomes ``VARCHAR(36)``; catalog names such as
    ``timestamp without time zone`` map to the DDL spelling (``TIMESTAMP``).
    """
    s = " ".join(sql_type.strip().upper().split())
    s = re.sub(r"\s*([(),])\s*", r"\1", s)
    m = _DECIMAL_RE.match(s)
    if m:
        precision, scale = m.groups()
        if precision is None:
            return "NUMERIC"
        return f"NUMERIC({precision},{scale or 0})"
    base, paren, rest = s.partition("(")
    return _TYPE_ALIASES.get(base, base) + paren + rest


def _normalize_type(column_type: str) -> str:
    """Map a sidecar's `column_type` (MySQL-flavored) to canonical SQL.

    Strips MySQL display widths from int variants (`int(11) -> INTEGER`),
    uppercases types that take parameters (`varchar(36) -> VARCHAR(36)` by
    default — exact width; see _widen / $UDM_VARCHAR_HEADROOM), and
    uppercases plain type names (`timestamp -> TIMESTAMP`).
    """
    s = column_type.strip().lower()

    # Integer family — strip display width, normalize.
    if s == "int" or s.startswith("int("):
        return "INTEGER"
    if s == "smallint" or s.startswith("smallint("):
        return "SMALLINT"
    if s == "bigint" or s.startswith("bigint("):
        return "BIGINT"
    if s == "tinyint" or s.startswith("tinyint("):
        return "SMALLINT"  # Postgres has no TINYINT; SMALLINT is the smallest.

    # BigQuery/Hive `STRING` (unbounded text). Wide VARCHAR is the
    # dialect-portable equivalent.
    if s == "string":
        return "VARCHAR(65535)"

    # Nested/complex types (BigQuery/Hive/Spark flavor — `map<...>`,
    # `array<...>`, `struct<...>`, including arbitrarily nested forms
    # like `array<map<string,map<string,string>>>`). The wire format
    # serializes them as text, so storing as a wide VARCHAR is correct
    # and dialect-portable. Redshift's SUPER type is an option but has
    # narrower compat across the customer DBs we're aiming at. 65535
    # is Redshift's max VARCHAR length.
    for prefix in ("map<", "array<", "struct<"):
        if s.startswith(prefix):
            return "VARCHAR(65535)"

    # VARCHAR / CHAR — emit the declared width (exact by default; widened
    # only if $UDM_VARCHAR_HEADROOM is set — see _widen).
    for prefix, replacement in (("varchar(", "VARCHAR"), ("char(", "CHAR")):
        if s.startswith(prefix):
            inside = s[len(prefix):-1] if s.endswith(")") else s[len(prefix):]
            return f"{replacement}({_widen(inside)})"

    # DECIMAL / NUMERIC — keep precision and scale as-is (widening makes
    # no sense and could change semantics).
    for prefix, replacement in (("decimal(", "DECIMAL("), ("numeric(", "NUMERIC(")):
        if s.startswith(prefix):
            return replacement + s[len(prefix):]

    # Plain (un-parameterized) type — just uppercase.
    return s.upper()


def _category_values(value) -> set[str]:
    """Flatten a schema row's category value into normalized strings."""
    if isinstance(value, str):
        return {value.strip().upper()} if value.strip() else set()
    if isinstance(value, list):
        result: set[str] = set()
        for item in value:
            result.update(_category_values(item))
        return result
    if isinstance(value, dict):
        result: set[str] = set()
        for item in value.values():
            result.update(_category_values(item))
        return result
    return set()


def _primary_key_flag(value) -> bool:
    """Parse a descriptor's `primary_key` value (JSON boolean in v20+)."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return bool(value)
    if isinstance(value, str):
        v = value.strip().lower()
        if v in ("true", "yes", "y", "1"):
            return True
        if v in ("false", "no", "n", "0", ""):
            return False
    raise ValueError(f"primary_key must be true or false, got {value!r}")


def _load_sidecar_data(path: Path) -> "tuple[dict, dict, dict]":
    """Parse one sidecar into ``(columns, categories, primary_keys)``.

    ``primary_keys[table]`` lists the key columns in column order, or is None
    when none of the table's descriptors has a `primary_key` field (a schema
    older than v20).
    """
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, list):
        raise ValueError(
            f"{path}: expected JSON array of column descriptors, "
            f"got {type(data).__name__}"
        )

    by_table: dict[str, list[tuple[int, ColumnSpec, bool]]] = {}
    categories: dict[str, set[str]] = {}
    has_key_info: set[str] = set()
    for row in data:
        try:
            table = str(row["table_name"]).lower()
            col_seq = int(row["column_sequence"])
            col = ColumnSpec(
                name=str(row["column_name"]).lower(),
                sql_type=_normalize_type(str(row["column_type"])),
                nullable=True,  # not in sidecar; keys are applied later.
            )
            if "primary_key" in row:
                is_key = _primary_key_flag(row["primary_key"])
                has_key_info.add(table)
            else:
                is_key = False
        except (KeyError, TypeError, ValueError) as e:
            raise ValueError(f"{path}: malformed row {row!r}: {e}") from e
        by_table.setdefault(table, []).append((col_seq, col, is_key))
        categories.setdefault(table, set()).update(
            _category_values(row.get("categories", row.get("category")))
        )

    columns: dict[str, list[ColumnSpec]] = {}
    primary_keys: dict[str, Optional[tuple[str, ...]]] = {}
    for table, entries in by_table.items():
        ordered = sorted(entries, key=lambda x: x[0])
        columns[table] = [c for _, c, _k in ordered]
        primary_keys[table] = (
            tuple(c.name for _, c, k in ordered if k)
            if table in has_key_info else None
        )
    return columns, {
        table: tuple(sorted(values))
        for table, values in categories.items()
        if values
    }, primary_keys


def load_sidecar(path: Path) -> dict[str, list[ColumnSpec]]:
    """Parse one sidecar into columns ordered by wire-format sequence."""
    columns, _categories, _keys = _load_sidecar_data(path)
    return columns


def load_schema_catalog_from_dir(
    dir_path: Path, *, strict: bool = False
) -> SchemaCatalog:
    """Merge every sidecar JSON in a directory into one schema catalog.

    Conflict resolution: when two sidecars describe the same table with
    different column counts, the one with MORE columns wins. Rationale:
    later/explicit schema versions tend to add columns to existing tables,
    and the wire-format file count for any given download was produced
    against the latest schema, so the longer schema list aligns better.
    On equal counts, the later-sorted file wins.

    Matches two naming conventions:
      - `*_schema.json` — the data skill's pattern (identity_schema.json,
        detail_schema.json).
      - `<name>_v<N>.json` — the udm_downloader's pattern (udm_v22.json;
        older downloads used the mart name, e.g. detail_v15.json).

    Files that fail to parse as sidecars are skipped with a warning rather
    than aborting the run — the directory may contain unrelated JSON.
    Set ``strict=True`` for an operator-selected custom schema directory;
    malformed matching sidecars then fail instead of being silently skipped.
    Returns an empty catalog if no parseable sidecars are present.
    """
    import re
    DOWNLOADER_RE = re.compile(r".+_v\d+\.json$")

    candidates: list[Path] = []
    for p in sorted(dir_path.glob("*.json")):
        name = p.name
        if name.endswith("_schema.json") or DOWNLOADER_RE.match(name):
            candidates.append(p)

    merged: dict[str, list[ColumnSpec]] = {}
    merged_keys: dict[str, Optional[tuple[str, ...]]] = {}
    merged_categories: dict[str, set[str]] = {}
    for sidecar_path in candidates:
        try:
            parsed, categories, keys = _load_sidecar_data(sidecar_path)
        except Exception as e:
            if strict:
                raise ValueError(
                    f"Could not load schema sidecar {sidecar_path}: {e}"
                ) from e
            print(f"  WARN: skipping unparseable sidecar {sidecar_path.name}: {e}")
            continue
        for table, cols in parsed.items():
            existing = merged.get(table)
            # Take the new one if it's strictly longer, OR if equal length
            # (so later-sorted files win on ties — preserves the older
            # alphabetical-order behavior for the no-conflict-of-counts case).
            if existing is None or len(cols) >= len(existing):
                merged[table] = cols
                merged_keys[table] = keys[table]  # keys follow their columns
        for table, values in categories.items():
            merged_categories.setdefault(table, set()).update(values)
    return SchemaCatalog(
        columns=merged,
        categories={
            table: tuple(sorted(values))
            for table, values in merged_categories.items()
        },
        primary_keys=merged_keys,
    )


def load_sidecars_from_dir(dir_path: Path) -> dict[str, list[ColumnSpec]]:
    """Backward-compatible columns-only view of the merged sidecar catalog."""
    return load_schema_catalog_from_dir(dir_path).columns
