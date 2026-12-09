"""Table classification: which UDM tables get incremental MERGE vs full reload.

Direct port of V20's `set_partitioned_flag.sas` and the PK-zeroing branch
of `get_primary_keys.sas`. The V20 SAS code is the authoritative reference
for these rules — keep this file in sync if SAS updates the upstream logic.

V20 source files:
- macros/set_partitioned_flag.sas
- macros/get_primary_keys.sas (lines 40-49)
- macros/create_redshift_etl.sas (lines 19-20: `%if &key_list = " " %then %do; * full load`)

Decision tree
-------------
1. `is_partitioned(table_name, categories) -> bool`
   - Default: True
   - False if any of:
     * table starts with "md_"
     * table starts with "cdm_" AND not in CDM_PARTITIONED_EXCEPTIONS
     * any of the table's `categories` is in NON_PARTITIONED_CATEGORIES

2. Effective primary keys: if `is_partitioned` is False, the PK list is
   forced to empty regardless of the schema JSON's `primary_key` flags.

3. Load mode: empty effective-PK list → "full_reload" (TRUNCATE + APPEND);
   non-empty → "merge_upsert" (stage to temp, MERGE INTO target).
"""

from __future__ import annotations

from typing import Iterable

# Categories returned by the Discover Service whose tables are full-replace
# rather than partitioned/incremental.
NON_PARTITIONED_CATEGORIES: frozenset[str] = frozenset({"ENGAGEMETADATA", "PLAN"})

# `cdm_*` tables are non-partitioned by default, EXCEPT these three event
# tables which are genuinely incremental.
CDM_PARTITIONED_EXCEPTIONS: frozenset[str] = frozenset(
    {
        "cdm_contact_history",
        "cdm_response_history",
        "cdm_response_extended_attr",
    }
)

LoadMode = str  # "full_reload" | "merge_upsert"


def is_partitioned(table_name: str, categories: Iterable[str] = ()) -> bool:
    """True if the table is loaded incrementally (MERGE), False if full-replace.

    Args:
        table_name: Table name as it appears in the UDM (lowercase, e.g.
            "cdm_contact_history" or "md_activity").
        categories: Categories the table belongs to per the Discover Service
            (e.g. ["ENGAGEDIGITAL", "DESTINATIONS"]). Optional — when omitted,
            we apply only the prefix-based rules. Tables whose category-based
            classification matters (those in ENGAGEMETADATA or PLAN) will be
            misclassified as partitioned without category info; pass real
            categories when you have them.
    """
    name = table_name.lower()

    if name.startswith("md_"):
        return False
    if name.startswith("cdm_") and name not in CDM_PARTITIONED_EXCEPTIONS:
        return False
    if any(c.upper() in NON_PARTITIONED_CATEGORIES for c in categories):
        return False
    return True


def effective_pk_columns(
    table_name: str,
    declared_pks: Iterable[str],
    categories: Iterable[str] = (),
) -> tuple[str, ...]:
    """Return the PK list V20's loader would actually use for this table.

    For non-partitioned tables, V20 zeroes out the PK list (forcing
    full-reload). For partitioned tables, declared PKs pass through.
    """
    if not is_partitioned(table_name, categories):
        return ()
    return tuple(declared_pks)


def load_mode(
    table_name: str,
    declared_pks: Iterable[str],
    categories: Iterable[str] = (),
) -> LoadMode:
    """Choose load strategy for a table.

    Returns "merge_upsert" if the effective PK list is non-empty, else
    "full_reload".
    """
    return (
        "merge_upsert"
        if effective_pk_columns(table_name, declared_pks, categories)
        else "full_reload"
    )
