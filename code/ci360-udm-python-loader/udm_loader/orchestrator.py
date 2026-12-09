"""Load orchestrator — `load_warehouse()`.

V20 equivalent: `udmloader.sas` driven by `dsc_appendtocustomerdb.sas`.

Wraps the warehouse-load flow into a single Python callable:

  1. Resolve workdir (downloader's output location).
  2. Walk `<workdir>/downloads/{snapshot,detail}/` for entity files.
  3. Connect to the chosen target (Redshift / Postgres / future Oracle
     / SQL Server) via the adapter factory.
  4. Load standard or custom schema sidecars so target tables get real
     column names + types, and primary keys from the `primary_key` flags.
  5. For each entity, check the existing table against the schema (a load
     never creates or alters tables; `--ddl` does), then load (V20 model):
       detail w/ PK → merge_upsert (DELETE-by-PK + INSERT via staging)
       snapshot     → TRUNCATE + bulk_insert (full reload)
  6. Verify row counts (full reload) and emit per-entity status.
  7. Return a LoadSummary with aggregate counts + per-entity failures.

Does NOT do argument parsing or terminal I/O. Progress comes through
the optional `on_event` callback for the CLI to format.
"""

from __future__ import annotations

import csv
import logging
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

from udm_loader.adapters import (
    DBAdapter,
    get_schema_and_prefix,
    make_adapter_and_connect,
)
from udm_loader.classify import is_partitioned
from udm_loader.filenames import (
    ParsedFilename,
    parse_download_filename,
)
from udm_loader.reader import (
    find_first_row,
    iter_rows,
    scan_column_widths,
    text_width,
)
from udm_loader.schema import canonical_type, parse_text_width
from udm_loader.schema_source import (
    SchemaSource,
    resolve_schema_source,
    validate_schema_source,
)
from udm_loader.tzconvert import convert_row, resolve_target_timezone, tz_columns

#: Per-run file logging (runlog.setup_run_log). DDL is always logged here —
#: the V20 log shows every generated statement (MPRINT), no --show-ddl needed.
_LOG = logging.getLogger("udm.loader")


class DuplicatePrimaryKeyError(RuntimeError):
    """Raised when source rows share a primary key but carry different data.

    V20's `check_duplicate_from_source` treats this as fatal by default
    (`ignore_duplicate_err=0`) because the primary key is probably wrong. We
    do the same: this propagates out of `load_warehouse` and aborts the run,
    unless `ignore_duplicate_err` is set (then the keys are dropped instead).
    Subclasses RuntimeError so the CLI prints it as a clean ERROR.
    """


@dataclass
class EntityResult:
    """Outcome of loading one entity."""

    entity: str
    table_name: str
    is_partitioned: bool
    rows_inserted: int
    rows_deleted: int  # rows removed by the merge DELETE step (0 for full/append)
    files_processed: int
    elapsed_seconds: float
    error: Optional[str] = None
    files_deleted: int = 0  # source files removed post-load (0 if kept)
    create_sql: str = ""    # rendered CREATE TABLE (for --show-ddl)
    load_mode: str = ""     # "merge" | "insert" (merge into empty table) | "full" | "append" | "ddl" | "check"
    pk_columns: tuple = ()  # key used for merge/dedupe; () for full/append
    rows_deduped: int = 0   # benign duplicate rows collapsed (identical data, merge only)
    rows_conflicted: int = 0  # rows set aside for same-PK/different-data conflicts
    rows_overlength_rejected: int = 0  # rows set aside by --reject-overlength
    warning: Optional[str] = None  # non-fatal note (e.g. NULL-PK drops, no usable PK)


@dataclass
class LoadSummary:
    """Aggregate outcome of `load_warehouse`."""

    target: str
    schema_name: str
    table_prefix: str
    rebuild: bool
    ddl_only: bool = False
    entities_loaded: int = 0
    rows_total: int = 0
    elapsed_seconds: float = 0.0
    per_entity: list = field(default_factory=list)  # list[EntityResult]
    failures: list = field(default_factory=list)    # list[tuple[entity, error]]

    def is_clean(self) -> bool:
        # B3b: a per-entity error (e.g. a full-reload row-count mismatch) is a
        # real failure too. Without this, such a divergence would only WARN in
        # the log while the summary still reported success and the process
        # exited 0 — a silent data-quality regression. Warnings (NULL-PK drops,
        # append fallback) are intentional and do NOT flip this.
        if self.failures:
            return False
        return not any(getattr(r, "error", None) for r in self.per_entity)


OnEvent = Callable[[str, dict], None]


def load_warehouse(
    target: str = "redshift",
    *,
    workdir: Optional[Path] = None,
    schema_dir: Optional[Path] = None,
    rebuild: bool = False,
    only_marts: Optional[Iterable[str]] = None,
    only_entities: Optional[Iterable[str]] = None,
    exclude_entities: Optional[Iterable[str]] = None,
    keep_files: bool = False,
    show_ddl: bool = False,
    ddl_only: bool = False,
    ddl_check: bool = False,
    category: str = "",
    save_null_pk_rejects: bool = False,
    ignore_duplicate_err: bool = False,
    reject_overlength: bool = False,
    ignore_extra_fields: bool = False,
    on_event: Optional[OnEvent] = None,
) -> LoadSummary:
    """Load downloader output into the chosen target database.

    Args:
        target: "redshift" or "postgres" today. Oracle / SQL Server
            stubbed (raise NotImplementedError from the factory).
        workdir: Override for `$UDM_WORKDIR` (default `./udm_data`).
        schema_dir: Optional custom schema bundle. Explicit value overrides
            `$UDM_SCHEMA_DIR`; otherwise sidecars come from `<workdir>/schema`.
            The schema JSON also supplies primary keys (`primary_key`
            flags, UDM schema 20+).
        rebuild: DDL step only (requires ``ddl_only``): DROP IF EXISTS +
            CREATE every selected table. A regular load never creates, drops
            or alters tables; it checks each table against the schema first
            and fails that entity (keeping its files) on any difference.
        only_marts: Optional restriction — e.g. `{"snapshot"}` or
            `{"detail"}`. Default: load both if both have files.
        only_entities: Optional set of entity (table) names to load;
            others on disk are skipped. Case-insensitive. None = load
            every entity found. Mirrors V20's `table_list.execution_flag`.
        exclude_entities: Optional set of entity names to skip after applying
            `only_entities`. Case-insensitive. None = exclude nothing.
        show_ddl: When True, emit a "ddl" event carrying the rendered
            CREATE TABLE statement for each entity (the CLI prints it).
        ddl_only: Create empty tables for the complete selected mart and skip
            all row loading, reconciliation, rejects, and source-file cleanup.
            Existing tables are compared with the schema; a difference is an
            entity error.
        ddl_check: With ``ddl_only``: compare only — create and change
            nothing, and report each missing or differing table.
        category: Optional mart category used to scope full-mart DDL discovery.
        keep_files: False (default) deletes each entity's source files
            after it loads cleanly (V20 parity — an undeleted file then
            signals a failed load). True keeps every file on disk. Files
            are always kept when a load errors or row counts mismatch.
        save_null_pk_rejects: When True, detail rows excluded for a NULL
            primary-key component (the V20-faithful drop) are first written
            to <workdir>/rejects/<entity>_nullpk.csv for inspection. Default
            False = silent drop (V20 parity).
        ignore_duplicate_err: How to handle same-PK rows carrying DIFFERENT
            data (a genuine conflict, vs a benign duplicate). False (default,
            V20-faithful) aborts the whole run; True drops the conflicting
            keys and continues. Conflicting rows are always written to
            <workdir>/rejects/<entity>_pkconflict.csv either way.
        reject_overlength: A value longer than its column allows fails the
            entity by default. True instead writes those rows to
            <workdir>/rejects/<entity>_overlength.csv and loads the rest.
        ignore_extra_fields: Data rows with extra fields that contain data
            (beyond the columns the schema defines) fail the entity by
            default. True drops those fields, loads the schema's columns, and
            warns. Their values are lost.
        on_event: Optional progress callback. Receives
            (event_name, payload). Event names: "config", "entity_start",
            "entity_done", "entity_failed", "done".

    Returns:
        LoadSummary. `is_clean()` is the one-call success check.
    """
    t0 = time.time()
    if rebuild and not ddl_only:
        raise RuntimeError(
            "--rebuild only applies to the DDL step (--ddl); a load never "
            "creates or drops tables"
        )
    if ddl_check and not ddl_only:
        raise RuntimeError("--check only applies to the DDL step (--ddl)")

    workdir = (workdir or Path(os.environ.get("UDM_WORKDIR", "./udm_data"))).expanduser().resolve()
    # Rejects directory. PK-conflict rows are ALWAYS written here (they're error
    # evidence). NULL-PK rows are written only with save_null_pk_rejects;
    # otherwise the V20-faithful silent drop applies.
    rejects_dir = workdir / "rejects"
    schema_source = resolve_schema_source(workdir, schema_dir)

    # B2: each partitioned mart downloads into its own subdir (detail / cdm /
    # dbtReport); discover all of them, not just detail.
    snapshot_files, partitioned_by_mart = _discover_files(
        workdir, only_marts, only_entities, exclude_entities
    )
    if not ddl_only and not snapshot_files and not partitioned_by_mart:
        raise FileNotFoundError(
            f"No loadable files under {workdir}/downloads/"
            f"{{snapshot,detail,cdm,dbtReport}} — run the downloader first."
        )

    schema_catalog = schema_source.catalog
    schemas = schema_catalog.columns
    if ddl_only and not schemas:
        raise FileNotFoundError(
            f"No usable schema sidecar under {schema_source.directory} — run "
            f"the downloader first or select a custom bundle with --schema-dir."
        )
    if ddl_only:
        snapshot_files, partitioned_by_mart = _add_schema_only_entities(
            schemas,
            schema_catalog.categories,
            snapshot_files,
            partitioned_by_mart,
            only_marts,
            only_entities,
            exclude_entities,
            category,
        )
        if not snapshot_files and not partitioned_by_mart:
            marts = ", ".join(sorted(only_marts or ())) or "requested"
            raise RuntimeError(
                f"No schema tables matched the {marts} mart and current filters."
            )
    selected_entities = set(snapshot_files)
    partitioned_entities: set = set()
    for mart_files in partitioned_by_mart.values():
        partitioned_entities.update(mart_files)
    selected_entities.update(partitioned_entities)
    validate_schema_source(
        schema_source, selected_entities, partitioned=partitioned_entities
    )
    primary_keys = schema_catalog.primary_keys
    schema_name, table_prefix = get_schema_and_prefix(target)
    # Repeated in "run --ddl" hints so the suggested command selects the
    # same tables (PLAN/CDM snapshot slices need their --category).
    category_arg = f" --category {category}" if category else ""

    # Resolve the *_dttm_tz target timezone once (V20 tzoneu2s parity); fail
    # fast on an unknown zone / missing tzdata before we touch the database.
    if ddl_only:
        tz_name, tz = "not used (DDL-only)", None
    else:
        tz_name, tz = resolve_target_timezone()

    summary = LoadSummary(
        target=target,
        schema_name=schema_name,
        table_prefix=table_prefix,
        rebuild=rebuild,
        ddl_only=ddl_only,
    )
    config_payload = {
        "target": target, "workdir": str(workdir),
        "schema_name": schema_name, "table_prefix": table_prefix,
        "rebuild": rebuild,
        "ddl_only": ddl_only,
        "ddl_check": ddl_check,
        "snapshot_entities": len(snapshot_files),
        "partitioned_entities": sum(len(f) for f in partitioned_by_mart.values()),
        "partitioned_by_mart": {m: len(f) for m, f in partitioned_by_mart.items()},
        "sidecar_tables": len(schemas),
        "schema_dir": str(schema_source.directory),
        "schema_source": "custom" if schema_source.is_custom else "downloaded",
        "dttm_tz_timezone": tz_name,
    }
    _emit(on_event, "config", config_payload)
    _LOG.info("load config: %s", config_payload)

    adapter, conn = make_adapter_and_connect(target)
    try:
        # Snapshot first (smaller, fail-fast on misconfig).
        for entity in sorted(snapshot_files):
            _emit(on_event, "entity_start", {"entity": entity, "kind": "snapshot"})
            try:
                result = _load_entity(
                    conn=conn, adapter=adapter,
                    schema_name=schema_name, table_prefix=table_prefix,
                    entity=entity, files=snapshot_files[entity],
                    schemas=schemas, primary_keys=primary_keys,
                    schema_source=schema_source,
                    is_partitioned=False, rebuild=rebuild,
                    keep_files=keep_files, rejects_dir=rejects_dir, tz=tz,
                    save_null_pk_rejects=save_null_pk_rejects,
                    ignore_duplicate_err=ignore_duplicate_err,
                    ddl_only=ddl_only, ddl_check=ddl_check,
                    reject_overlength=reject_overlength,
                    ignore_extra_fields=ignore_extra_fields,
                    mart=f"snapshot{category_arg}",
                )
                summary.per_entity.append(result)
                summary.entities_loaded += 1
                summary.rows_total += result.rows_inserted
                if show_ddl or (ddl_only and not ddl_check):
                    _emit(on_event, "ddl",
                          {"table": result.table_name, "sql": result.create_sql})
                _emit(on_event, "entity_done", {"result": result})
            except DuplicatePrimaryKeyError as e:
                conn.rollback()
                _LOG.error("aborting run on PK conflict: %s", e)
                raise  # strict mode: a PK conflict aborts the whole run
            except Exception as e:
                conn.rollback()
                summary.failures.append((entity, repr(e)))
                _LOG.error("entity failed: %s: %r", entity, e)
                _emit(on_event, "entity_failed", {"entity": entity, "error": repr(e)})

        # Partitioned marts — detail / cdm / dbtReport, each in its own subdir
        # (B2: previously only detail was scanned, stranding cdm + dbtReport).
        for mart_name, files_dict in partitioned_by_mart.items():
            for entity in sorted(files_dict):
                _emit(on_event, "entity_start",
                      {"entity": entity, "kind": "partitioned", "mart": mart_name})
                try:
                    result = _load_entity(
                        conn=conn, adapter=adapter,
                        schema_name=schema_name, table_prefix=table_prefix,
                        entity=entity, files=files_dict[entity],
                        schemas=schemas, primary_keys=primary_keys,
                        schema_source=schema_source,
                        is_partitioned=True, rebuild=rebuild,
                        keep_files=keep_files, rejects_dir=rejects_dir, tz=tz,
                        save_null_pk_rejects=save_null_pk_rejects,
                        ignore_duplicate_err=ignore_duplicate_err,
                        ddl_only=ddl_only, ddl_check=ddl_check,
                        reject_overlength=reject_overlength,
                        ignore_extra_fields=ignore_extra_fields,
                        mart=f"{mart_name}{category_arg}",
                    )
                    summary.per_entity.append(result)
                    summary.entities_loaded += 1
                    summary.rows_total += result.rows_inserted
                    if show_ddl or (ddl_only and not ddl_check):
                        _emit(on_event, "ddl",
                              {"table": result.table_name, "sql": result.create_sql})
                    _emit(on_event, "entity_done", {"result": result})
                except DuplicatePrimaryKeyError as e:
                    conn.rollback()
                    _LOG.error("aborting run on PK conflict: %s", e)
                    raise  # strict mode: a PK conflict aborts the whole run
                except Exception as e:
                    conn.rollback()
                    summary.failures.append((entity, repr(e)))
                    _LOG.error("entity failed: %s: %r", entity, e)
                    _emit(on_event, "entity_failed",
                          {"entity": entity, "error": repr(e)})
    finally:
        conn.close()

    summary.elapsed_seconds = time.time() - t0
    _LOG.info(
        "load done: %d entities, %d rows, %d failure(s), %.1fs",
        summary.entities_loaded, summary.rows_total,
        len(summary.failures), summary.elapsed_seconds,
    )
    _emit(on_event, "done", {"summary": summary})
    return summary


# ---- File discovery ------------------------------------------------------

#: Partitioned marts each download into their own <workdir>/downloads/<mart>/
#: subdir; the loader scans all of them (B2).
PARTITIONED_MART_DIRS = ("detail", "cdm", "dbtReport")


def _category_filter(category: str) -> set[str]:
    return {c.strip().upper() for c in category.split(",") if c.strip()}


def _belongs_to_mart(
    entity: str,
    mart: str,
    categories: Iterable[str],
    requested_categories: set[str],
) -> bool:
    """Classify one global-sidecar table into a CLI mart."""
    name = entity.lower()
    table_categories = {c.upper() for c in categories}
    partitioned = is_partitioned(name, table_categories)

    if mart == "cdm":
        return name.startswith("cdm_")
    if mart == "dbtReport":
        return name.startswith("dbt_")
    if mart == "detail":
        if name.startswith(("cdm_", "dbt_")) or not partitioned:
            return False
        return not requested_categories or bool(
            table_categories & requested_categories
        )
    if mart == "snapshot":
        if partitioned:
            return False
        if requested_categories:
            if "PLAN" in requested_categories:
                return name.startswith("planning_") or "PLAN" in table_categories
            if "CDM" in requested_categories:
                return name.startswith("cdm_")
            return bool(table_categories & requested_categories)
        return not name.startswith(("planning_", "cdm_")) and (
            name.startswith(("identity_", "md_")) or not partitioned
        )
    return False


def _add_schema_only_entities(
    schemas: dict,
    categories_by_table: dict,
    snapshot_files: dict,
    partitioned_by_mart: dict,
    only_marts: Optional[Iterable[str]],
    only_entities: Optional[Iterable[str]],
    exclude_entities: Optional[Iterable[str]],
    category: str,
) -> tuple[dict, dict]:
    """Add every selected-mart sidecar table, using [] when no files exist."""
    marts = set(only_marts or ("snapshot",) + PARTITIONED_MART_DIRS)
    wanted = {e.lower() for e in only_entities} if only_entities else None
    excluded = {e.lower() for e in exclude_entities} if exclude_entities else set()
    requested_categories = _category_filter(category)

    # DDL-only is schema-driven. Ignore any current data files so DDL creation
    # cannot fail on malformed rows or change widths based on one data window.
    snapshot_result: dict = {}
    partitioned_result: dict = {}
    for entity in schemas:
        if (wanted is not None and entity not in wanted) or entity in excluded:
            continue
        for mart in marts:
            if not _belongs_to_mart(
                entity,
                mart,
                categories_by_table.get(entity, ()),
                requested_categories,
            ):
                continue
            if mart == "snapshot":
                snapshot_result.setdefault(entity, [])
            else:
                partitioned_result.setdefault(mart, {}).setdefault(entity, [])
            break
    return snapshot_result, {
        mart: files for mart, files in partitioned_result.items() if files
    }


def _discover_files(
    workdir: Path,
    only_marts: Optional[Iterable[str]],
    only_entities: Optional[Iterable[str]],
    exclude_entities: Optional[Iterable[str]] = None,
) -> "tuple[dict, dict]":
    """Discover loadable files under <workdir>/downloads/.

    Returns ``(snapshot_files, partitioned_by_mart)``: ``snapshot_files`` is
    ``{entity: [files]}`` for the snapshot mart; ``partitioned_by_mart`` maps
    each partitioned mart (detail / cdm / dbtReport) that has files to its own
    ``{entity: [files]}``. Both are restricted by ``only_marts`` and
    ``only_entities`` (case-insensitive). B2: scans cdm + dbtReport too — older
    versions only scanned ``detail`` and silently stranded the other two.
    """
    downloads = workdir / "downloads"
    marts = set(only_marts) if only_marts else None

    def wanted(mart: str) -> bool:
        return marts is None or mart in marts

    snapshot_files = _select_entities(
        _find_files(downloads / "snapshot") if wanted("snapshot") else {},
        only_entities,
        exclude_entities,
    )
    partitioned_by_mart: dict = {}
    for mart in PARTITIONED_MART_DIRS:
        if not wanted(mart):
            continue
        files = _select_entities(
            _find_files(downloads / mart), only_entities, exclude_entities
        )
        if files:
            partitioned_by_mart[mart] = files
    return snapshot_files, partitioned_by_mart


def _select_entities(
    files_by_entity: dict,
    only_entities: Optional[Iterable[str]],
    exclude_entities: Optional[Iterable[str]] = None,
) -> dict:
    """Apply include then exclude filters to an entity/file map.

    Loader entity keys are already lowercased by `parse_download_filename`,
    so filters are lower-folded to match. `None` means no filter.
    """
    selected = files_by_entity
    if only_entities is not None:
        wanted = {t.lower() for t in only_entities}
        selected = {e: f for e, f in selected.items() if e in wanted}
    if exclude_entities is not None:
        excluded = {t.lower() for t in exclude_entities}
        selected = {e: f for e, f in selected.items() if e not in excluded}
    return selected


def _row_signature_excluding_load_dttm(row: dict) -> tuple:
    """Stable comparison key for a row, ignoring load_dttm.

    V20's check_duplicate_from_source compares same-key rows on every column
    EXCEPT load_dttm (its COLUMNLIST filter) to decide benign-vs-conflict.
    """
    return tuple(sorted((k, v) for k, v in row.items() if k != "load_dttm"))


def _resolve_pk_collisions(
    rows: list, pk_columns: list
) -> "tuple[list, int, list]":
    """Resolve rows that share a primary key (V20 check_duplicate_from_source).

    Groups rows by PK tuple; for each group of 2+ rows:
      - BENIGN duplicate (identical in every column except load_dttm): collapse
        to one row (keeps the latest load_dttm).
      - CONFLICT (rows differ in real data): the whole key is set aside — we
        never pick an arbitrary winner.

    Returns ``(clean_rows, n_benign_deduped, conflict_rows)``:
      - clean_rows: one row per non-conflicting key, first-seen order;
        conflicting keys are EXCLUDED entirely.
      - n_benign_deduped: count of benign duplicate rows collapsed away.
      - conflict_rows: every row belonging to a conflicting key (for the
        rejects file + the strict/continue decision in the caller).
    """
    groups: dict = {}
    order: list = []
    for r in rows:
        key = tuple(r.get(c) for c in pk_columns)
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(r)

    clean: list = []
    conflict_rows: list = []
    n_benign = 0
    for key in order:
        grp = groups[key]
        if len(grp) == 1:
            clean.append(grp[0])
            continue
        sig0 = _row_signature_excluding_load_dttm(grp[0])
        if all(_row_signature_excluding_load_dttm(r) == sig0 for r in grp[1:]):
            # Benign: identical data, only load_dttm differs — keep latest.
            clean.append(max(grp, key=lambda r: r.get("load_dttm") or ""))
            n_benign += len(grp) - 1
        else:
            conflict_rows.extend(grp)
    return clean, n_benign, conflict_rows


def _conflict_differing_columns(
    conflict_rows: list, pk_columns: list
) -> "list[tuple[str, int]]":
    """Which columns differ within conflicting keys, most common first.

    Returns ``[(column, n_keys), ...]`` where ``n_keys`` is how many
    conflicting keys have more than one value in that column (load_dttm is
    ignored, as in the conflict test). Tells the operator whether the key is
    too narrow (a business column differs) or the feed re-sent changed rows.
    """
    groups: dict = defaultdict(list)
    for r in conflict_rows:
        groups[tuple(r.get(c) for c in pk_columns)].append(r)
    counts: dict = defaultdict(int)
    for grp in groups.values():
        for col in grp[0]:
            if col != "load_dttm" and len({r.get(col) for r in grp}) > 1:
                counts[col] += 1
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))


def _stream_load(
    conn: Any,
    adapter: DBAdapter,
    schema_name: str,
    table_name: str,
    files: list,
    *,
    file_col_names: list,
    insert_col_order: list,
    tz_cols: list = (),
    tz: Any = None,
    overlength_limits: Optional[dict] = None,
    width_unit: str = "bytes",
    ignore_extra_fields: bool = False,
) -> "tuple[int, int, list]":
    """Stream rows from `files` into `bulk_insert` in batches (B6).

    Reads rows lazily and flushes every `adapter.insert_batch_size` rows, so a
    large file never materializes fully in memory (mirrors V20's INSERTBUFF).
    The caller owns the transaction and commits ONCE when done (V20 DBCOMMIT=0
    — one commit per entity, not per batch/file).

    `overlength_limits` (only with --reject-overlength) maps column → declared
    width; a row with a longer value is set aside instead of inserted.
    Returns (rows_inserted, files_processed, overlength_rows).
    """
    batch_size = max(1, getattr(adapter, "insert_batch_size", 10_000))
    rows_inserted = 0
    files_processed = 0
    batch: list[dict] = []
    overlength_rows: list = []
    for f in files:
        for row in iter_rows(f.path, columns=file_col_names,
                             ignore_extra_fields=ignore_extra_fields):
            if overlength_limits and _is_overlength(
                row, overlength_limits, width_unit
            ):
                overlength_rows.append(row)
                continue
            if tz_cols:
                convert_row(row, tz_cols, tz)
            batch.append(row)
            if len(batch) >= batch_size:
                adapter.bulk_insert(conn, schema_name, table_name, batch,
                                    column_order=insert_col_order)
                rows_inserted += len(batch)
                batch = []
        files_processed += 1
    if batch:
        adapter.bulk_insert(conn, schema_name, table_name, batch,
                            column_order=insert_col_order)
        rows_inserted += len(batch)
    return rows_inserted, files_processed, overlength_rows


def _write_null_pk_rejects(
    rejects_dir: Path, entity: str, columns: list, rows: list
) -> Path:
    """Write NULL-PK rows to <rejects_dir>/<entity>_nullpk.csv and return the path.

    Opt-in alternative to the V20-faithful silent drop (enabled by
    --save-null-pk-rejects / UDM_SAVE_NULL_PK_REJECTS). The warehouse table is
    unaffected — this is purely an operator-visibility artifact so otherwise
    invisible dropped rows can be inspected. Overwrites any prior file for the
    same entity (one file per entity per run).
    """
    rejects_dir.mkdir(parents=True, exist_ok=True)
    path = rejects_dir / f"{entity}_nullpk.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(columns), extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow({c: r.get(c) for c in columns})
    return path


def _write_pk_conflict_rejects(
    rejects_dir: Path, entity: str, columns: list, rows: list
) -> Path:
    """Write same-PK/different-data conflict rows to
    <rejects_dir>/<entity>_pkconflict.csv and return the path.

    Always written when a conflict is found (it's evidence of a real error),
    independent of --save-null-pk-rejects. Overwrites any prior file.
    """
    rejects_dir.mkdir(parents=True, exist_ok=True)
    path = rejects_dir / f"{entity}_pkconflict.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(columns), extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow({c: r.get(c) for c in columns})
    return path


def _write_overlength_rejects(
    rejects_dir: Path, entity: str, columns: list, rows: list
) -> Path:
    """Write rows with a value longer than its column allows to
    <rejects_dir>/<entity>_overlength.csv and return the path. Only reached
    with --reject-overlength; overwrites any prior file.
    """
    rejects_dir.mkdir(parents=True, exist_ok=True)
    path = rejects_dir / f"{entity}_overlength.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(columns), extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow({c: r.get(c) for c in columns})
    return path


def _is_overlength(row: dict, limits: dict, unit: str) -> bool:
    """True if any ``limits`` column holds a value longer than its width."""
    return any(
        row.get(c) is not None and text_width(str(row.get(c)), unit) > limit
        for c, limit in limits.items()
    )


def _split_overlength_rows(
    rows: list, limits: dict, unit: str
) -> "tuple[list, list]":
    """Partition rows into (kept, overlength) by `_is_overlength`."""
    kept: list = []
    over: list = []
    for r in rows:
        (over if _is_overlength(r, limits, unit) else kept).append(r)
    return kept, over


def _find_files(mart_dir: Path) -> dict[str, list[ParsedFilename]]:
    """Walk a mart subdirectory, group files by entity, sorted by (datekey, part)."""
    if not mart_dir.exists():
        return {}
    by_entity: dict[str, list[ParsedFilename]] = defaultdict(list)
    for p in mart_dir.iterdir():
        if not p.is_file() or p.suffix not in (".gz", ".csv"):
            continue
        try:
            pf = parse_download_filename(p)
        except ValueError:
            continue
        by_entity[pf.entity].append(pf)
    return {
        entity: sorted(files, key=lambda f: (f.datekey or 0, f.part))
        for entity, files in by_entity.items()
    }


# ---- Per-entity load -----------------------------------------------------


def _schema_diff(expected: list, actual: list) -> list:
    """Differences between the schema's columns and a live table's.

    Both are ``[(name, sql_type, nullable), ...]`` in column order. Returns
    human-readable lines; empty when names, order, types and nullability all
    match. Types are compared after `canonical_type`.
    """
    exp_names = [c[0] for c in expected]
    act_names = [c[0] for c in actual]
    diffs: list = []
    missing = [n for n in exp_names if n not in act_names]
    extra = [n for n in act_names if n not in exp_names]
    if missing:
        diffs.append(f"missing from table: {', '.join(missing)}")
    if extra:
        diffs.append(f"not in schema: {', '.join(extra)}")
    common_exp = [n for n in exp_names if n in act_names]
    common_act = [n for n in act_names if n in exp_names]
    for want, have in zip(common_exp, common_act):
        if want != have:
            diffs.append(
                f"column order differs: schema has {want} where table has {have}"
            )
            break
    actual_by_name = {c[0]: c for c in actual}
    for name, sql_type, nullable in expected:
        act = actual_by_name.get(name)
        if act is None:
            continue
        want_t, have_t = canonical_type(sql_type), canonical_type(act[1])
        if want_t != have_t:
            diffs.append(f"{name}: schema {want_t}, table {have_t}")
        if nullable != act[2]:
            diffs.append(
                f"{name}: schema {'allows NULL' if nullable else 'NOT NULL'}, "
                f"table {'allows NULL' if act[2] else 'NOT NULL'}"
            )
    return diffs


def _first_row_evidence(files: list, predicate, describe) -> str:
    """`` (first at <file>:<line>: <detail>)`` for the first matching row
    across ``files``, or "" if none. Failure paths only."""
    for f in files:
        hit = find_first_row(f.path, predicate)
        if hit is not None:
            line_no, row = hit
            return f" (first at {f.path.name}:{line_no}{describe(row)})"
    return ""


def _ddl_entity(
    *,
    conn: Any,
    adapter: DBAdapter,
    schema_name: str,
    table_name: str,
    qualified: str,
    entity: str,
    expected: list,
    create_sql: str,
    rebuild: bool,
    ddl_check: bool,
    is_partitioned: bool,
    t0: float,
) -> EntityResult:
    """The DDL step for one table: create it if missing (or recreate with
    --rebuild), then compare it with the schema. With ``ddl_check`` nothing is
    created or changed; the comparison is only reported. A difference sets
    ``error`` so the run exits non-zero — loads into that table would fail.
    """
    notes: list = []
    if ddl_check:
        actual = adapter.describe_table(conn, schema_name, table_name)
        conn.rollback()  # end the read-only transaction; nothing to keep
    else:
        with conn.cursor() as cur:
            if rebuild:
                _LOG.info("DROP TABLE IF EXISTS %s;  -- --rebuild", qualified)
                cur.execute(f"DROP TABLE IF EXISTS {qualified};")
            cur.execute(create_sql)
        conn.commit()
        actual = adapter.describe_table(conn, schema_name, table_name)
        # A primary-key change leaves an existing table's NOT NULL out of
        # step: old key columns still NOT NULL, new ones nullable. Postgres
        # can fix both in place (SET NOT NULL fails if the column holds
        # NULLs); Redshift can't, so the difference is reported below. Only
        # the explicit DDL step does this — a regular load never alters a
        # table.
        changed: list = []
        actual_nullable = {c[0]: c[2] for c in actual or ()}
        for name, _sql_type, nullable in expected:
            if name not in actual_nullable or actual_nullable[name] == nullable:
                continue
            fix = adapter.drop_not_null if nullable else adapter.set_not_null
            try:
                fix(conn, schema_name, table_name, name)
            except NotImplementedError:
                break
            except Exception as e:
                conn.rollback()
                notes.append(
                    f"could not make {name} "
                    f"{'nullable' if nullable else 'NOT NULL'}: {e}"
                )
                continue
            conn.commit()
            changed.append(f"{name} {'nullable' if nullable else 'NOT NULL'}")
        if changed:
            notes.append(
                f"made {', '.join(changed)} to match the primary key"
            )
            actual = adapter.describe_table(conn, schema_name, table_name)

    error = None
    if actual is None:
        error = f"{qualified} does not exist; run --ddl without --check to create it"
    else:
        diffs = _schema_diff(expected, actual)
        if diffs:
            error = (
                f"{qualified} differs from the schema: {'; '.join(diffs)}. "
                f"Loads into this table fail until it matches. Alter it to "
                f"match, or recreate it with --ddl --rebuild --tables {entity} "
                f"if its rows can be reloaded"
            )
    warning = "; ".join(notes) if notes else None
    if warning:
        _LOG.warning("%s: %s", entity, warning)
    if error:
        _LOG.error("%s: %s", entity, error)
    return EntityResult(
        entity=entity,
        table_name=table_name,
        is_partitioned=is_partitioned,
        rows_inserted=0,
        rows_deleted=0,
        files_processed=0,
        elapsed_seconds=time.time() - t0,
        error=error,
        create_sql=create_sql,
        load_mode="check" if ddl_check else "ddl",
        warning=warning,
    )


def _load_entity(
    *,
    conn: Any,
    adapter: DBAdapter,
    schema_name: str,
    table_prefix: str,
    entity: str,
    files: list[ParsedFilename],
    schemas: dict,
    primary_keys: Optional[dict],
    is_partitioned: bool,
    rebuild: bool = False,
    schema_source: Optional[SchemaSource] = None,
    keep_files: bool = False,
    rejects_dir: Optional[Path] = None,
    tz: Any = None,
    save_null_pk_rejects: bool = False,
    ignore_duplicate_err: bool = False,
    ddl_only: bool = False,
    ddl_check: bool = False,
    reject_overlength: bool = False,
    ignore_extra_fields: bool = False,
    mart: str = "detail",  # mart (plus any --category) for hint commands
) -> EntityResult:
    """Load one entity's files into one warehouse table (V20 load model).

    The schema sidecar is the table definition. With ``ddl_only`` this runs
    the DDL step (`_ddl_entity`). A regular load never creates or alters a
    table; before any TRUNCATE or INSERT it checks, and raises (failing the
    entity and keeping its files) when:
      - the table is missing, or its columns differ from the schema in name,
        order, type or nullability;
      - data rows carry extra fields with data beyond the schema (extra
        fields that are empty in every row are ignored with a warning, and
        ``ignore_extra_fields`` drops ones with data with a warning too);
      - a value is longer than its column allows, measured the way the
        target counts (`adapter.text_width_unit`), unless
        ``reject_overlength`` sets those rows aside in a rejects file.

    Load mode is chosen by table shape (mirrors the SAS loader):
      - **merge** (partitioned table with a usable PK): DELETE-matching-PK
        then INSERT via staging (`adapter.merge_upsert`), after dropping
        NULL-PK rows and deduping the source by PK (latest `load_dttm`).
        Idempotent and duplicate-safe even on Redshift (which doesn't
        enforce PK constraints).
      - **full** (snapshot / non-partitioned): TRUNCATE + append.
      - **append** (partitioned, keyless): bulk INSERT without dedup, so
        duplicate rows are kept. A table is keyless when its schema JSON
        flags no column as `primary_key`.

    No synthetic `datekey` column is added (V20 doesn't add one to the
    target). PK columns of merge tables are rendered `NOT NULL`, but no
    formal PRIMARY KEY constraint is emitted — SAS parity (Redshift does
    not enforce PK/UNIQUE, and its V20 DDL marks key columns NOT NULL only).

    On a clean load (no error) the source files are deleted unless
    `keep_files` is True — V20 parity, and an undeleted file then flags a
    failed load. Files are always kept when the entity fails.
    """
    t0 = time.time()
    table_name = f"{table_prefix}{entity}"
    qualified = f'"{schema_name}"."{table_name}"'
    _LOG.info(
        "entity start: %s -> %s (%s, %d file(s))",
        entity, qualified,
        "partitioned" if is_partitioned else "snapshot", len(files),
    )

    sidecar_cols = schemas.get(entity.lower()) if schemas else None
    if not sidecar_cols:
        source_dir = schema_source.directory if schema_source else "the schema"
        raise RuntimeError(
            f"{entity}: no schema definition in {source_dir}, so {qualified} "
            f"can't be checked or loaded; its files were kept"
        )
    col_names = [c.name for c in sidecar_cols]

    # V20 tzoneu2s parity: columns named *_dttm_tz arrive as UTC and are
    # shifted to the configured timezone at load time (the paired *_dttm stays
    # UTC). Empty when tz is unset or the table has no such columns.
    tz_cols = tz_columns(col_names) if tz is not None else []

    # Primary key from the schema JSON's `primary_key` flags (UDM schema
    # 20+). Snapshot tables are full-reload, so they use no key (V20 sets
    # partitioned_flg=0 → no key). A partitioned table needs key information:
    # validate_schema_source normally rejects one without it before the
    # database is touched; this is the backstop.
    key_source = (
        schema_source.description if schema_source is not None else "the schema"
    )
    declared_pk = (primary_keys or {}).get(entity.lower())
    if is_partitioned and declared_pk is None:
        raise RuntimeError(
            f"{entity}: the {key_source} has no primary-key information for "
            f"this table (UDM schema 20+ required, or a custom schema bundle "
            f"with \"primary_key\" flags); its files were kept"
        )
    pk_usable = list(declared_pk or ())
    # Partitioned/detail tables must never truncate history: with a key,
    # merge; with no key column flagged (keyless by design), append.
    wants_merge = is_partitioned
    use_merge = wants_merge and bool(pk_usable)
    pk_set = set(pk_usable) if use_merge else set()
    if wants_merge:
        _LOG.info(
            "%s: primary key %s from %s", entity,
            f"({', '.join(pk_usable)})" if use_merge else "none", key_source,
        )

    # The table definition: sidecar columns and types; PK columns of merge
    # tables NOT NULL, but NO formal PRIMARY KEY constraint — SAS parity.
    # Redshift doesn't enforce PK/UNIQUE, and the V20 Redshift DDL only
    # declares key columns NOT NULL; uniqueness is guaranteed by the load
    # path (_resolve_pk_collisions + DELETE-matching-PK), not a constraint.
    expected = [(c.name, c.sql_type, c.name not in pk_set) for c in sidecar_cols]
    create_sql = adapter.render_create_table(
        schema_name, table_name, expected,
        pk_columns=None,  # SAS parity: no formal PK constraint (NOT NULL above)
    )
    # The run log always gets the DDL (V20 MPRINT parity); the console only
    # shows it with --show-ddl.
    _LOG.info("DDL for %s:\n%s", qualified, create_sql)

    if ddl_only:
        return _ddl_entity(
            conn=conn, adapter=adapter, schema_name=schema_name,
            table_name=table_name, qualified=qualified, entity=entity,
            expected=expected, create_sql=create_sql, rebuild=rebuild,
            ddl_check=ddl_check, is_partitioned=is_partitioned, t0=t0,
        )

    # ---- Pre-flight: nothing below runs unless every check passes ----------
    # The table must already exist and match the schema exactly. Catalog
    # errors propagate — never guess at a table's shape.
    actual = adapter.describe_table(conn, schema_name, table_name)
    if actual is None:
        raise RuntimeError(
            f"{qualified} does not exist. A load never creates tables; run "
            f"the DDL step first: python3 udm_pipeline.py {mart} --ddl "
            f"--tables {entity} (with the same --target and --schema-dir). "
            f"Its files were kept"
        )
    diffs = _schema_diff(expected, actual)
    if diffs:
        raise RuntimeError(
            f"{qualified} does not match the schema, so nothing was loaded "
            f"and its files were kept: {'; '.join(diffs)}. Run python3 "
            f"udm_pipeline.py {mart} --ddl --check for a report on every table"
        )

    # One full scan of every file: widest row, and each position's longest
    # value in the target's unit (an extra field or over-long value can sit
    # in any row). A position with width 0 is empty in every row.
    unit = adapter.text_width_unit
    max_fields = 0
    widths: list[int] = []
    for f in files:
        try:
            fc, fw = scan_column_widths(f.path, unit)
        except ValueError:
            continue  # empty file (no data rows)
        max_fields = max(max_fields, fc)
        if len(widths) < len(fw):
            widths.extend([0] * (len(fw) - len(widths)))
        for i, w in enumerate(fw):
            widths[i] = max(widths[i], w)

    warn_parts: list = []
    n_cols = len(col_names)
    if max_fields > n_cols:
        extra_positions = range(n_cols, max_fields)
        span = (
            f"{n_cols + 1}" if max_fields == n_cols + 1
            else f"{n_cols + 1}-{max_fields}"
        )
        if not any(widths[i] > 0 for i in extra_positions):
            warn_parts.append(
                f"data rows have up to {max_fields} fields but the schema "
                f"defines {n_cols} columns; extra field(s) {span} are empty in "
                f"every row and were ignored"
            )
        else:
            evidence = _first_row_evidence(
                files,
                lambda row: any(row[n_cols:]),
                lambda row: f", extra values {[v[:80] for v in row[n_cols:]]!r}",
            )
            if not ignore_extra_fields:
                raise RuntimeError(
                    f"{entity}: data rows have up to {max_fields} fields but "
                    f"the schema defines {n_cols} columns, and extra field(s) "
                    f"{span} contain data{evidence}. Nothing was loaded and the "
                    f"files were kept: the schema may be out of date or the "
                    f"data misaligned. Rerun with --ignore-extra-fields to drop "
                    f"them and load the schema's columns"
                )
            warn_parts.append(
                f"data rows have up to {max_fields} fields but the schema "
                f"defines {n_cols} columns; extra field(s) {span} contain "
                f"data{evidence} and were dropped (--ignore-extra-fields). "
                f"Their values are not loaded; check that the schema is current"
            )

    # Over-length values: fail with evidence by default, or (opt-in) set the
    # rows aside. Widths come from the schema, which the table now matches.
    overlength: dict = {}  # column -> (sql_type, declared, observed, position)
    for i, (name, sql_type, _nullable) in enumerate(expected):
        parsed = parse_text_width(sql_type)
        if parsed and i < len(widths) and widths[i] > parsed[1]:
            overlength[name] = (sql_type, parsed[1], widths[i], i)
    if overlength and not reject_overlength:
        details = []
        for name, (sql_type, declared, observed, i) in overlength.items():
            evidence = _first_row_evidence(
                files,
                lambda row, i=i, d=declared: (
                    i < len(row) and text_width(row[i], unit) > d
                ),
                lambda row: "",
            )
            details.append(
                f"{name} is {sql_type} ({declared} {unit}) but the longest "
                f"value is {observed} {unit}{evidence}"
            )
        raise RuntimeError(
            f"{entity}: value(s) longer than the column allows, so nothing "
            f"was loaded and the files were kept: {'; '.join(details)}. "
            f"Correct the data or the column width, or rerun with "
            f"--reject-overlength to load the other rows and write these to "
            f"rejects/{entity}_overlength.csv"
        )
    overlength_limits = {
        name: declared for name, (_t, declared, _o, _i) in overlength.items()
    }

    rows_inserted = 0
    rows_deleted = 0
    rows_deduped = 0
    rows_conflicted = 0
    rows_overlength_rejected = 0
    files_processed = 0
    overlength_rows: list = []  # set aside by --reject-overlength
    insert_col_order = list(col_names)

    if use_merge:
        load_mode = "merge"
        # Read all rows; separate NULL-PK rows; dedup by PK (latest load_dttm);
        # DELETE-matching-PK + INSERT via staging.
        all_rows: list[dict] = []
        for f in files:
            for row in iter_rows(f.path, columns=col_names,
                                 ignore_extra_fields=ignore_extra_fields):
                if overlength_limits and _is_overlength(
                    row, overlength_limits, unit
                ):
                    overlength_rows.append(row)
                    continue
                if tz_cols:
                    convert_row(row, tz_cols, tz)
                all_rows.append(row)
            files_processed += 1
        # V20-faithful default: rows with a NULL in any PK column are excluded
        # from the load (SAS does the same — create_redshift_etl.sas filters
        # `where <pk col> is NOT NULL` before its MERGE). When rejects_dir is
        # set (--save-null-pk-rejects), quarantine them to a CSV first so the
        # otherwise-invisible dropped rows can be inspected.
        kept: list[dict] = []
        dropped: list[dict] = []
        for r in all_rows:
            (kept if all(r.get(c) is not None for c in pk_usable)
             else dropped).append(r)
        n_null_pk = len(dropped)
        # Resolve same-PK collisions: benign duplicates (identical data) are
        # collapsed; genuine conflicts (same key, different data) are set aside
        # — never an arbitrary winner.
        deduped, rows_deduped, conflict_rows = _resolve_pk_collisions(
            kept, pk_usable
        )
        rows_conflicted = len(conflict_rows)

        # NULL-PK rows: V20-faithful silent drop unless --save-null-pk-rejects.
        if n_null_pk:
            if save_null_pk_rejects and rejects_dir is not None:
                rej_path = _write_null_pk_rejects(
                    rejects_dir, entity, col_names, dropped
                )
                warn_parts.append(
                    f"{n_null_pk} row(s) with NULL primary key quarantined to "
                    f"{rej_path}"
                )
            else:
                warn_parts.append(
                    f"{n_null_pk} row(s) dropped for NULL primary key"
                )
        # PK conflicts: always quarantine the rows, then abort (strict default)
        # or drop-the-keys-and-continue (ignore_duplicate_err).
        if conflict_rows:
            n_keys = len({tuple(r.get(c) for c in pk_usable) for r in conflict_rows})
            rej_path = (
                _write_pk_conflict_rejects(
                    rejects_dir, entity, col_names, conflict_rows
                )
                if rejects_dir is not None else None
            )
            where = f" written to {rej_path}" if rej_path else ""
            if not ignore_duplicate_err:
                differing = _conflict_differing_columns(conflict_rows, pk_usable)
                shown = ", ".join(f"{c} ({n})" for c, n in differing[:5])
                if len(differing) > 5:
                    shown += f", +{len(differing) - 5} more"
                raise DuplicatePrimaryKeyError(
                    f"{entity}: {n_keys} primary key(s) have rows with different "
                    f"data ({rows_conflicted} rows){where}. Key "
                    f"({', '.join(pk_usable)}) from the {key_source}. "
                    f"Differing column(s), by number of keys: {shown}. The "
                    f"primary key may be wrong, or the source data is "
                    f"inconsistent. If the key is wrong, override it in a "
                    f"custom schema bundle (\"primary_key\" flags) and report "
                    f"it to SAS Technical Support. Set UDM_IGNORE_DUPLICATE_ERR=1 "
                    f"(or --ignore-duplicate-err) to skip these keys and continue."
                )
            warn_parts.append(
                f"{rows_conflicted} row(s) across {n_keys} primary-key "
                f"conflict(s) dropped (different data for same key){where}"
            )

        if adapter.table_is_empty(conn, schema_name, table_name):
            # Empty-target fast path: after PK filtering + source dedupe,
            # INSERT is equivalent to MERGE because there are no target rows
            # to match. This preserves V20 semantics while avoiding Redshift's
            # fixed temp-table/MERGE overhead for first loads and test runs.
            load_mode = "insert"
            rows_inserted = adapter.bulk_insert(
                conn, schema_name, table_name, deduped, insert_col_order
            )
        else:
            rows_deleted, rows_inserted = adapter.merge_upsert(
                conn, schema_name, table_name, deduped,
                pk_columns=pk_usable, column_order=insert_col_order,
            )
        conn.commit()
    elif wants_merge:
        # Partitioned table with no usable PK. Append instead of truncating
        # existing history.
        # Append without dedup rather than full-reload/truncate; full reload
        # would drop prior partitions and hide the problem behind exit 0.
        # Keyless by design (no column flagged primary_key): duplicates are
        # expected, so no warning.
        load_mode = "append"
        # B6: stream in batches (bounded memory), one commit for the entity.
        rows_inserted, files_processed, overlength_rows = _stream_load(
            conn, adapter, schema_name, table_name, files,
            file_col_names=col_names, insert_col_order=insert_col_order,
            tz_cols=tz_cols, tz=tz,
            overlength_limits=overlength_limits, width_unit=unit,
            ignore_extra_fields=ignore_extra_fields,
        )
        conn.commit()
    else:
        # Snapshot / non-partitioned: full reload (TRUNCATE + append).
        load_mode = "full"
        adapter.truncate(conn, schema_name, table_name)
        # B6: stream in batches (bounded memory), one commit for the entity.
        rows_inserted, files_processed, overlength_rows = _stream_load(
            conn, adapter, schema_name, table_name, files,
            file_col_names=col_names, insert_col_order=insert_col_order,
            tz_cols=tz_cols, tz=tz,
            overlength_limits=overlength_limits, width_unit=unit,
            ignore_extra_fields=ignore_extra_fields,
        )
        conn.commit()

    # --reject-overlength: quarantine the rows set aside above.
    if overlength_rows:
        rows_overlength_rejected = len(overlength_rows)
        msg = (
            f"{rows_overlength_rejected} row(s) set aside: value longer than "
            f"the column allows ({', '.join(overlength)})"
        )
        if rejects_dir is not None:
            rej = _write_overlength_rejects(
                rejects_dir, entity, col_names, overlength_rows
            )
            msg += f"; written to {rej}"
        warn_parts.append(msg)

    warning = "; ".join(warn_parts) if warn_parts else None

    # Verify: only the full-reload path has a clean "table == this batch"
    # invariant. Merge/append accumulate across runs, so a row-count equality
    # check doesn't apply there.
    error = None
    if load_mode == "full":
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {qualified};")
            (db_count,) = cur.fetchone()
        if db_count != rows_inserted:
            error = f"row count mismatch: file_rows={rows_inserted} db_count={db_count}"

    # Delete-after-load (V20 parity): only on a clean load, only if the
    # caller didn't ask to keep files. A surviving file flags a bad load.
    files_deleted = 0
    if error is None and not keep_files:
        for f in files:
            try:
                if f.path.exists():
                    f.path.unlink()
                    files_deleted += 1
            except OSError:
                # Couldn't remove it (perms, etc.) — not fatal; the data is
                # already loaded. Leave the file; the next run is idempotent.
                pass

    elapsed = time.time() - t0

    if warning:
        _LOG.warning("%s: %s", entity, warning)
    if error:
        _LOG.error("%s: %s", entity, error)
    _LOG.info(
        "entity done: %s mode=%s rows_inserted=%d rows_deleted=%d "
        "deduped=%d conflicted=%d overlength=%d files=%d deleted_files=%d "
        "elapsed=%.1fs",
        qualified, load_mode, rows_inserted, rows_deleted,
        rows_deduped, rows_conflicted, rows_overlength_rejected,
        files_processed, files_deleted, elapsed,
    )

    return EntityResult(
        entity=entity,
        table_name=table_name,
        is_partitioned=is_partitioned,
        rows_inserted=rows_inserted,
        rows_deleted=rows_deleted,
        files_processed=files_processed,
        elapsed_seconds=elapsed,
        error=error,
        files_deleted=files_deleted,
        create_sql=create_sql,
        load_mode=load_mode,
        pk_columns=tuple(pk_usable) if use_merge else (),
        rows_deduped=rows_deduped,
        rows_conflicted=rows_conflicted,
        rows_overlength_rejected=rows_overlength_rejected,
        warning=warning,
    )


def _emit(on_event: Optional[OnEvent], name: str, payload: dict) -> None:
    if on_event is not None:
        on_event(name, payload)
