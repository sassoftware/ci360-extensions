"""Customer-facing CLI for the UDM pipeline.

Runs the download orchestrator, the load orchestrator, or both in
sequence — the typical V20 workflow that customers schedule on a cron.

V20 equivalent: the shell scripts under `scripts/` in ci360-udm-db-loader
that chain `dsc_download.sas` and `udmloader.sas`.

Run from the package root after extracting the zip and creating .env:

    # Once, before the first load (and after schema changes): create tables
    python3 -m udm_pipeline detail --ddl

    # Report tables that differ from the schema, changing nothing
    python3 -m udm_pipeline detail --ddl --check

    # Just download
    python3 -m udm_pipeline detail --download

    # Just load (downloads must already be on disk from a prior run; a load
    # never creates or alters tables — it checks them and fails on a mismatch)
    python3 -m udm_pipeline detail --load

    # Both, in sequence
    python3 -m udm_pipeline detail --download --load

    # Keep loading when CI360 sends new trailing fields the schema doesn't
    # describe yet: drop them with a warning instead of failing the table
    python3 -m udm_pipeline detail --load --ignore-extra-fields

    # Snapshot mart, with a different target DB
    python3 -m udm_pipeline snapshot --download --load --target postgres

    # First-run for detail, bounded date range
    python3 -m udm_pipeline detail --download \
        --start 2026-04-01T00:00:00Z --end 2026-05-01T00:00:00Z

Per-target env-var prefix (matches V20):
  REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DATABASE, REDSHIFT_USER,
  REDSHIFT_PASSWORD, REDSHIFT_SCHEMA, REDSHIFT_TABLE_PREFIX
  POSTGRES_HOST, POSTGRES_PORT, ... (same fields, POSTGRES_ prefix)
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path
from typing import Optional

from udm_loader import __version__

# Allow `python3 udm_pipeline.py` or `python3 -m udm_pipeline` from the
# package root. Add this script's directory to sys.path so siblings
# (udm_downloader, udm_loader) import cleanly without requiring an
# installed package.
PACKAGE_ROOT = Path(__file__).resolve().parent
if str(PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(PACKAGE_ROOT))


VALID_MARTS = ("detail", "cdm", "dbtReport", "snapshot")
VALID_TARGETS = ("redshift", "postgres")  # +oracle, sqlserver later

#: Console output is tee'd here so the per-run log file (V20 `proc printto`
#: parity — see udm_loader/runlog.py) is a superset of what the user saw.
_CLI_LOG = logging.getLogger("udm.cli")


def _say(text: str, *, err: bool = False, level: Optional[int] = None) -> None:
    """Print `text` to the console AND record it in the run log.

    `err=True` routes the console line to stderr and logs at WARNING unless
    an explicit `level` is given. Before setup_run_log() runs, the log side
    is a no-op (NullHandler), so this degrades to a plain print.
    """
    print(text, file=sys.stderr if err else sys.stdout, flush=True)
    if level is None:
        level = logging.WARNING if err else logging.INFO
    _CLI_LOG.log(level, "%s", text)


# ---- Event formatters (default stdout printers) --------------------------


def _print_download_event(name: str, payload: dict) -> None:
    """Default on_event formatter for download_mart progress."""
    if name == "reset_pass_start":
        _say(f"  [reset pass] day_offset={payload['day_offset']}")
    elif name == "reset_pass_done":
        s = payload["summary"]
        _say(f"  [reset pass done] {s}")
    elif name == "first_run":
        _say(f"  [first run] start={payload['start']}")
    elif name == "resume":
        _say(f"  [resume]    from={payload['from']}")
    elif name == "reload":
        _say(
            f"  [reload]    re-pulling window {payload['start']} → "
            f"{payload.get('end') or '(open)'}"
        )
    elif name == "category":
        _say(f"  [category]  {payload['category']}")
    elif name == "tables_incremental_warning":
        included = payload.get("tables") or []
        excluded = payload.get("excluded_tables") or []
        scope = (
            f"Included: {', '.join(included) if included else 'all tables'}; "
            f"excluded: {', '.join(excluded) if excluded else 'none'}"
        )
        _say(
            "  [warning] table filtering on an incremental run: the fetched "
            "hours are now marked complete, so filtered-out tables for those hours "
            "won't auto-backfill later.\n"
            "            Use `--reload --start <ts>` to re-pull them. "
            f"{scope}",
            err=True,
        )
    elif name == "category_incremental_warning":
        _say(
            "  [warning] --category on an incremental run: the fetched hours "
            "are now marked complete for the whole mart, so the categories you "
            "did NOT request won't auto-backfill for those hours.\n"
            "            Use `--reload --start <ts>` to re-pull them. "
            f"Category filter: {payload['category']}",
            err=True,
        )
    elif name == "page":
        _say(f"  [page {payload['page_no']}] {payload['items']} items")
    elif name == "schema_saved":
        _say(f"  [schema sidecar saved]")
    elif name == "partition":
        r = payload["result"]
        # Skip NO_DATA buckets in CLI output — they're recorded but boring.
        if not getattr(r, "skipped", False):
            _say(
                f"    [partition ok] datekey={getattr(r, 'datekey', '-')} "
                f"entities={r.entities_downloaded} "
                f"parts={r.parts_downloaded} "
                f"bytes={r.bytes_total:,}"
            )
    elif name == "page_failed":
        _say(f"  WARN: page fetch failed for mart={payload['mart']}: "
             f"{payload['error']} — recorded as a failure; other marts "
             f"continue.", err=True)
    elif name == "done":
        s = payload["summary"]
        _say(
            f"\nDownload done in {s.elapsed_seconds:.1f}s — "
            f"{s.partitions_downloaded} buckets, {s.files_written} files, "
            f"{s.bytes_total:,} bytes "
            f"(reset: {s.reset_summary.records_applied} applied, "
            f"{s.reset_summary.records_skipped_no_prior + s.reset_summary.records_skipped_already_applied} skipped)"
        )


#: Console wording for EntityResult.load_mode. "insert" is the merge path's
#: shortcut when the target table is empty, not a keyless append.
_LOAD_MODE_LABELS = {
    "insert": "merge/insert",
    "append": "append, no PK",
}


def _print_load_event(name: str, payload: dict) -> None:
    """Default on_event formatter for load_warehouse progress."""
    if name == "config":
        by_mart = payload.get("partitioned_by_mart") or {}
        mart_bits = (
            " (" + ", ".join(f"{m}: {n}" for m, n in by_mart.items()) + ")"
            if by_mart else ""
        )
        _say(
            f"  target={payload['target']}  "
            f"schema={payload['schema_name']}  prefix={payload['table_prefix']!r}\n"
            f"  workdir={payload['workdir']}\n"
            f"  schema files: {payload['schema_dir']} "
            f"({payload['schema_source']}; primary keys from its "
            f"primary_key flags)\n"
            f"  *_dttm_tz timezone: {payload.get('dttm_tz_timezone', 'UTC')}\n"
            f"  sidecar tables: {payload['sidecar_tables']}, "
            f"snapshot: {payload['snapshot_entities']}, "
            f"partitioned: {payload['partitioned_entities']}{mart_bits}"
        )
    elif name == "ddl":
        _say(f"\n  ---- DDL: {payload['table']} ----\n{payload['sql']}\n")
    elif name == "entity_done":
        r = payload["result"]
        if r.load_mode in ("ddl", "check"):
            if r.error:
                _say(f"  [DIFF]  {r.table_name}: {r.error}", err=True)
            elif r.load_mode == "check":
                _say(f"  [OK]    {r.table_name}  (matches schema)")
            else:
                _say(
                    f"  [DDL]   {r.table_name}  "
                    f"({r.elapsed_seconds:.1f}s, table ensured, matches schema)"
                )
            if r.warning:
                _say(f"          ! {r.warning}")
            return
        flag = "ok " if r.error is None else "WARN"
        extra = []
        if r.rows_deduped:
            extra.append(f"{r.rows_deduped} deduped")
        if r.rows_conflicted:
            extra.append(f"{r.rows_conflicted} conflicted")
        if r.rows_overlength_rejected:
            extra.append(f"{r.rows_overlength_rejected} over-length")
        if r.rows_deleted:
            extra.append(f"{r.rows_deleted} replaced")
        if r.files_deleted:
            extra.append(f"{r.files_deleted} file(s) deleted")
        extras = (", " + ", ".join(extra)) if extra else ""
        _say(
            f"  [{flag} {r.rows_inserted:>10,}]  {r.table_name}  "
            f"({_LOAD_MODE_LABELS.get(r.load_mode, r.load_mode)}, "
            f"{r.elapsed_seconds:.1f}s, "
            f"{r.files_processed} file(s){extras})"
        )
        if r.warning:
            _say(f"           ! {r.warning}")
    elif name == "entity_failed":
        _say(f"  [FAIL]   {payload['entity']}: {payload['error']}")
    elif name == "done":
        s = payload["summary"]
        if getattr(s, "ddl_only", False):
            n_diff = sum(1 for r in s.per_entity if r.error)
            verb = "checked" if any(
                r.load_mode == "check" for r in s.per_entity
            ) else "ensured"
            _say(
                f"\nDDL done in {s.elapsed_seconds:.1f}s — "
                f"{s.entities_loaded} table(s) {verb}, {n_diff} differ from "
                f"the schema, no rows loaded"
            )
            return
        _say(
            f"\nLoad done in {s.elapsed_seconds:.1f}s — "
            f"{s.entities_loaded} entities, {s.rows_total:,} rows, "
            f"{len(s.failures)} failures"
        )


# ---- Argparse / main -----------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="udm_pipeline",
        description="Download CI360 UDM data and/or load it into a warehouse.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    p.add_argument(
        "mart", choices=VALID_MARTS,
        help="Which UDM mart to operate on.",
    )

    # Phase flags — at least one is required.
    p.add_argument("--download", action="store_true",
                   help="Run the downloader (pulls fresh data from CI360 to workdir).")
    p.add_argument("--load", action="store_true",
                   help="Run the loader (writes workdir files into target DB).")
    p.add_argument("--ddl", action="store_true",
                   help="Create empty tables for the complete selected mart, "
                        "then exit without loading rows or deleting files. "
                        "Existing tables are compared with the schema and any "
                        "difference is reported as a failure. The only phase "
                        "that creates tables; run it before the first load.")
    p.add_argument("--check", action="store_true",
                   help="With --ddl: compare existing tables with the schema "
                        "and report missing or differing tables, without "
                        "creating or changing anything.")

    # Target DB (load-side only; downloader is DB-agnostic).
    p.add_argument("--target", choices=VALID_TARGETS, default=None,
                   help="Database to load into. Per-target env vars apply "
                        "(REDSHIFT_*, POSTGRES_*). Overrides $UDM_TARGET; "
                        "defaults to $UDM_TARGET, else redshift.")

    # Workdir + scoping.
    p.add_argument("--workdir", type=Path, default=None,
                   help="Override $UDM_WORKDIR. Default: $UDM_WORKDIR or ./udm_data.")
    p.add_argument("--schema-dir", type=Path, default=None,
                   help="Custom loader schema bundle. Overrides $UDM_SCHEMA_DIR; "
                        "otherwise the loader uses <workdir>/schema. The schema "
                        "JSON defines tables and primary keys (each column's "
                        "primary_key flag); edit those flags in a custom bundle "
                        "to override a key, or to use a schema older than v20.")
    p.add_argument("--start", default=None,
                   help="ISO 8601 lower bound (e.g. 2026-04-01T00:00:00Z). "
                        "Used on first-run, or for the window when --reload is "
                        "set; ordinary subsequent runs resume from state.")
    p.add_argument("--end", default=None,
                   help="ISO 8601 upper bound (optional).")
    p.add_argument("--reload", action="store_true",
                   help="Re-download the explicit --start/--end window, ignoring "
                        "saved download state (the reset pass is skipped). "
                        "Requires --download and --start. Re-downloads are "
                        "idempotent. No effect for the snapshot mart.")
    p.add_argument("--tables", default="",
                   help="Comma-separated entity/table names to restrict to "
                        "(e.g. PAGE_DETAILS,SESSION_DETAILS). Case-insensitive; "
                        "applies to both download and load. Default: all tables.")
    p.add_argument("--exclude-tables", default="",
                   help="Comma-separated entity/table names to exclude from both "
                        "download and load. Case-insensitive. When combined with "
                        "--tables, exclusions are applied after inclusions.")
    p.add_argument("--sub-hourly-minutes", type=int, default=60,
                   help="Partition width in minutes (1-60). Default 60 (hourly).")
    p.add_argument("--category", default="",
                   help="Comma-separated category filter (e.g. 'discover,engagedirect').")
    p.add_argument("--code", default="",
                   help="Test-mode code (e.g. PH4TESTMODE).")

    # Reset behavior.
    p.add_argument("--no-resets", action="store_true",
                   help="Skip the V20 reset pass before incremental download.")
    p.add_argument("--day-offset", type=int, default=60,
                   help="How far back to look for resets (V20 default 60).")

    # Load mode.
    p.add_argument("--rebuild", action="store_true",
                   help="With --ddl: DROP and recreate every selected table "
                        "(their rows are lost). A load never creates, drops or "
                        "alters tables.")
    p.add_argument("--reject-overlength", action="store_true",
                   help="A value longer than its column allows fails that "
                        "table's load by default (nothing loaded, files kept). "
                        "With this flag, write those rows to "
                        "<workdir>/rejects/<entity>_overlength.csv and load the "
                        "rest. Also enabled by UDM_REJECT_OVERLENGTH=1.")
    p.add_argument("--ignore-extra-fields", action="store_true",
                   help="Data rows with more fields than the schema defines, "
                        "where the extra fields contain data, fail that "
                        "table's load by default (nothing loaded, files kept). "
                        "With this flag, drop the extra fields, load the "
                        "schema's columns and log a warning; the extra values "
                        "are not loaded. Use when CI360 starts sending new "
                        "columns before the schema includes them. Also "
                        "enabled by UDM_IGNORE_EXTRA_FIELDS=1.")
    p.add_argument("--keep-files", action="store_true",
                   help="Keep downloaded files after a successful load. Default: "
                        "delete each table's files once it loads cleanly (V20 "
                        "parity — a surviving file then signals a failed load).")
    p.add_argument("--show-ddl", action="store_true",
                   help="Print each table's CREATE TABLE statement (the "
                        "definition a load checks the table against).")
    p.add_argument("--save-null-pk-rejects", action="store_true",
                   help="Detail rows whose primary key has a NULL component are "
                        "excluded from the load (V20-faithful default). With this "
                        "flag, write them to <workdir>/rejects/<entity>_nullpk.csv "
                        "for inspection instead of dropping silently. The "
                        "warehouse table is unchanged. Also enabled by "
                        "UDM_SAVE_NULL_PK_REJECTS=1.")
    p.add_argument("--ignore-duplicate-err", action="store_true",
                   help="When two source rows share a primary key but carry "
                        "DIFFERENT data (a genuine conflict), the default is to "
                        "abort the run (V20-faithful). With this flag, drop those "
                        "keys, write the conflicting rows to "
                        "<workdir>/rejects/<entity>_pkconflict.csv, and continue "
                        "(other tables still load). Benign duplicates are always "
                        "collapsed. Also enabled by UDM_IGNORE_DUPLICATE_ERR=1.")

    # Retention.
    p.add_argument("--max-age-days", type=float, default=0,
                   help="After the run, delete downloaded files older than N days "
                        "from the workdir. 0 (default) disables pruning. Useful "
                        "for download-only workflows that never delete-after-load.")

    return p


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)

    if not (args.download or args.load or args.ddl):
        print("ERROR: must specify --download, --load, and/or --ddl",
              file=sys.stderr)
        return 2
    if args.load and args.ddl:
        print("ERROR: --load and --ddl are separate load modes; choose one.",
              file=sys.stderr)
        return 2
    if args.rebuild and not args.ddl:
        print("ERROR: --rebuild only applies to --ddl; a load never creates or "
              "drops tables. Run --ddl --rebuild, then --load.", file=sys.stderr)
        return 2
    if args.check and not args.ddl:
        print("ERROR: --check only applies to --ddl.", file=sys.stderr)
        return 2
    if args.schema_dir and not (args.load or args.ddl):
        print("ERROR: --schema-dir only applies to --load or --ddl.",
              file=sys.stderr)
        return 2

    if args.reload and not args.download:
        print("ERROR: --reload only applies to the download phase (--download).",
              file=sys.stderr)
        return 2
    if args.reload and not args.start:
        print("ERROR: --reload requires --start (the window to re-pull).",
              file=sys.stderr)
        return 2
    if args.reload and args.mart == "snapshot":
        print("NOTE: --reload has no effect for the snapshot mart "
              "(it is always a full pull).")

    try:
        return _run(args)
    except (RuntimeError, FileNotFoundError, NotImplementedError) as e:
        # Expected configuration / environment errors — show the message
        # only, no traceback. The error text from these is written to be
        # actionable on its own ("Required env var X is not set...").
        _say(f"\nERROR: {e}", err=True, level=logging.ERROR)
        return 1


def _run(args) -> int:
    # Entity/table filter — applies to both phases. Empty → None (all tables).
    only_entities = frozenset(
        t.strip() for t in args.tables.split(",") if t.strip()
    ) or None
    exclude_entities = frozenset(
        t.strip() for t in args.exclude_tables.split(",") if t.strip()
    ) or None

    # Map the mart positional to the loader's mart filter. Each partitioned
    # mart (detail/cdm/dbtReport) downloads to its own subdir, so load only
    # that mart's dir (B2: this used to collapse to "detail", silently skipping
    # cdm + dbtReport loads).
    load_only_marts: Optional[set] = None
    if args.mart == "snapshot":
        load_only_marts = {"snapshot"}
    elif args.mart in ("detail", "cdm", "dbtReport"):
        load_only_marts = {args.mart}

    # Source env so per-target prefixes resolve from .env.
    from udm_downloader.config import load_env
    load_env()

    # Workdir resolves once, here, so the run log and both phases agree
    # (.env can set UDM_WORKDIR, hence after load_env).
    workdir = (
        args.workdir or Path(os.environ.get("UDM_WORKDIR", "./udm_data"))
    ).expanduser().resolve()

    # Per-run log file (V20 `proc printto` parity): console output, DDL, and
    # every SQL statement land in <workdir>/logs/. Never fatal — a read-only
    # workdir shouldn't stop the run, just the logging.
    from udm_loader.runlog import setup_run_log
    print(f"udm_pipeline {__version__}")
    try:
        log_path = setup_run_log(workdir)
        _say(f"Run log: {log_path}")
    except OSError as e:
        _say(f"WARN: could not start the run log under {workdir / 'logs'}: {e}",
             err=True)
    _CLI_LOG.info("args: %s", vars(args))

    overall_failures: list[tuple[str, str]] = []

    # ---- Download phase --------------------------------------------------
    if args.download:
        _say(f"\n=== Download: mart={args.mart} ===")
        from udm_downloader.orchestrator import download_mart

        dl_summary = download_mart(
            args.mart,
            workdir=workdir,
            start_dttm=args.start,
            end_dttm=args.end,
            autoreset=not args.no_resets,
            day_offset=args.day_offset,
            sub_hourly_minutes=args.sub_hourly_minutes,
            category=args.category,
            code=args.code,
            reload=args.reload,
            only_entities=only_entities,
            exclude_entities=exclude_entities,
            on_event=_print_download_event,
        )
        if not dl_summary.is_clean():
            for ts, err in dl_summary.failures:
                overall_failures.append((f"download:{ts}", err))
            for dk, err in dl_summary.reset_summary.failures:
                overall_failures.append((f"reset:{dk}", err))

    # ---- Load phase ------------------------------------------------------
    if args.load or args.ddl:
        # Target resolves from --target, else $UDM_TARGET, else redshift.
        target = (args.target or os.environ.get("UDM_TARGET") or "redshift").lower()
        if target not in VALID_TARGETS:
            raise RuntimeError(
                f"unknown target {target!r} (from --target or $UDM_TARGET); "
                f"supported: {', '.join(VALID_TARGETS)}"
            )
        phase = ("DDL check" if args.check else "DDL only") if args.ddl else "Load"
        _say(f"\n=== {phase}: target={target} ===")
        from udm_loader.orchestrator import load_warehouse

        # Flag wins; otherwise fall back to the env toggle.
        save_null_pk_rejects = args.save_null_pk_rejects or (
            os.environ.get("UDM_SAVE_NULL_PK_REJECTS", "").strip().lower()
            in ("1", "true", "yes", "on")
        )
        ignore_duplicate_err = args.ignore_duplicate_err or (
            os.environ.get("UDM_IGNORE_DUPLICATE_ERR", "").strip().lower()
            in ("1", "true", "yes", "on")
        )
        reject_overlength = args.reject_overlength or (
            os.environ.get("UDM_REJECT_OVERLENGTH", "").strip().lower()
            in ("1", "true", "yes", "on")
        )
        ignore_extra_fields = args.ignore_extra_fields or (
            os.environ.get("UDM_IGNORE_EXTRA_FIELDS", "").strip().lower()
            in ("1", "true", "yes", "on")
        )

        ld_summary = load_warehouse(
            target=target,
            workdir=workdir,
            schema_dir=args.schema_dir,
            rebuild=args.rebuild,
            only_marts=load_only_marts,
            only_entities=only_entities,
            exclude_entities=exclude_entities,
            keep_files=args.keep_files,
            show_ddl=args.show_ddl,
            ddl_only=args.ddl,
            ddl_check=args.check,
            category=args.category,
            save_null_pk_rejects=save_null_pk_rejects,
            ignore_duplicate_err=ignore_duplicate_err,
            reject_overlength=reject_overlength,
            ignore_extra_fields=ignore_extra_fields,
            on_event=_print_load_event,
        )
        if not ld_summary.is_clean():
            for entity, err in ld_summary.failures:
                overall_failures.append((f"load:{entity}", err))
            # B3b: per-entity errors (e.g. a row-count mismatch) never enter
            # `failures` — no exception was raised — so propagate them here, or
            # the run would still exit 0 despite a data-quality problem.
            for r in ld_summary.per_entity:
                if r.error:
                    overall_failures.append((f"load:{r.table_name}", r.error))

    # ---- Retention sweep (optional) --------------------------------------
    if args.max_age_days and args.max_age_days > 0:
        from udm_downloader.retention import prune_old_downloads

        n_pruned, bytes_freed = prune_old_downloads(
            workdir / "downloads", args.max_age_days
        )
        _say(
            f"\nPrune: removed {n_pruned} file(s) older than "
            f"{args.max_age_days:g} day(s) ({bytes_freed:,} bytes) "
            f"under {workdir / 'downloads'}"
        )

    if overall_failures:
        _say("\n=== Failures ===", err=True)
        for tag, err in overall_failures:
            _say(f"  {tag}: {err}", err=True)
        return 1

    _say("\n=== Done ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
