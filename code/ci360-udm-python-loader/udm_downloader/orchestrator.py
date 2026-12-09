"""Download orchestrator — `download_mart()`.

V20 equivalent: `macros/dsc_download_data.sas`.

Wraps the full download-flow for one mart into a single Python callable:

  1. Resolve workdir + open state DB.
  2. (Optional) Run V20 reset pass before regular download — pulls any
     republished hours and overwrites their files on disk. Skipped for
     snapshot mart (V20 doesn't reset snapshots either).
  3. Decide first-run vs. subsequent-run:
     - First run: use `start_dttm` from the caller. Mark `&start=0`.
     - Subsequent run: resume from `state.last_data_range_end(mart) + 1s`.
  4. Walk the appropriate paginated endpoint for the mart:
       detail / cdm   → iter_partitioned_pages
       dbtReport      → iter_dbt_pages
       snapshot       → iter_nonpartitioned_pages
  5. Save schema sidecar from the first item with a real schemaUrl
     (NO_DATA items return a single-space placeholder we filter out).
  6. For each item: process_partition (partitioned) or
     process_snapshot_response (snapshot). State DB is updated by
     process_partition for partitioned marts; snapshot writes no
     history (V20 parity).
  7. Return a DownloadSummary with counts + the reset summary.

Designed to be invoked by:
  - A CLI driver script (`lib/udm_pipeline.py`) — customer-facing
  - Any future Python code (notebooks, schedulers, end-to-end wrapper)

Does NOT do argument parsing or terminal I/O — those are the CLI's job.
Progress reporting is via an optional `on_event` callback.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Optional

import requests

from udm_downloader.api import (
    DEFAULT_CATEGORY_NONPARTITIONED,
    DEFAULT_CATEGORY_PARTITIONED,
    DiscoverAPI,
)
from udm_downloader.config import WorkdirConfig, resolve_workdir
from udm_downloader.partitions import (
    PartitionResult,
    SnapshotResult,
    process_partition,
    process_snapshot_response,
)
from udm_downloader.resets import ResetSummary, run_reset_pass
from udm_downloader.state import StateDB
from udm_downloader.transport import download_partition_file, download_snapshot_file


#: Marts that pull from a paginated, date-partitioned endpoint and
#: support resets. Snapshot doesn't (full-state, no reset semantics).
PARTITIONED_MARTS = frozenset({"detail", "cdm", "dbtReport"})


@dataclass
class DownloadSummary:
    """Aggregate outcome of `download_mart`."""

    mart: str
    is_first_run: bool
    resolved_start: Optional[str]
    resolved_end: Optional[str]
    reset_summary: ResetSummary
    pages_walked: int = 0
    partitions_processed: int = 0
    partitions_downloaded: int = 0  # excludes NO_DATA / ERROR / RESET_INPROGRESS
    files_written: int = 0
    bytes_total: int = 0
    schema_sidecar_saved: bool = False
    elapsed_seconds: float = 0.0
    failures: list = field(default_factory=list)  # list[tuple[str, str]]

    def is_clean(self) -> bool:
        return not self.failures and not self.reset_summary.failures


# Type for the optional progress callback. Called with (event_name, payload).
# Event names: "reset_pass_start", "reset_pass_done", "page", "partition",
# "schema_saved", "first_run", "resume", "done".
OnEvent = Callable[[str, dict], None]


def download_mart(
    mart: str,
    *,
    workdir: Optional[Path] = None,
    start_dttm: Optional[str] = None,
    end_dttm: Optional[str] = None,
    autoreset: bool = True,
    day_offset: int = 60,
    sub_hourly_minutes: int = 60,
    category: str = "",
    code: str = "",
    reload: bool = False,
    only_entities: Optional[frozenset] = None,
    exclude_entities: Optional[frozenset] = None,
    on_event: Optional[OnEvent] = None,
) -> DownloadSummary:
    """Run a complete download cycle for one mart.

    Args:
        mart: "detail" | "cdm" | "dbtReport" | "snapshot".
        workdir: Optional override; defaults to `$UDM_WORKDIR` or
            `./udm_data` per `resolve_workdir`.
        start_dttm: ISO 8601 lower bound. Honored on first-run only
            (or whenever `reload=True`); on ordinary subsequent runs the
            resume point comes from state. For snapshot mart, ignored
            entirely (no date range).
        end_dttm: ISO 8601 upper bound (optional for all marts).
        autoreset: If True (default), run the V20 reset pass before the
            regular download. Always False for snapshot, and skipped when
            `reload=True` (a targeted re-pull doesn't need the sweep).
        day_offset: How far back to look for resets (V20 default 60).
        sub_hourly_minutes: Partition width for partitioned marts.
            Default 60 (hourly).
        category: Comma-separated category filter; empty = all licensed.
        code: Test-mode code (PH4TESTMODE etc.). Empty = prod.
        reload: If True, re-pull the explicit [start_dttm, end_dttm] window
            regardless of download state — the resume watermark is bypassed
            and `&start=0` is not sent. Caller must supply start_dttm.
            Ignored for snapshot (always a full pull). Re-downloads are
            idempotent: files overwrite by name and state rows are updated
            in place, so the resume point doesn't move backward.
        only_entities: Optional set of entity (table) names to restrict the
            download to. Case-insensitive against wire names like
            `PAGE_DETAILS`. None (default) = every entity. NOTE: on an
            ordinary incremental run this still advances the per-hour
            watermark, so unselected entities for those hours won't be
            auto-backfilled later — pair with `reload` for surgical re-pulls.
        exclude_entities: Optional set of entity names to skip after applying
            `only_entities`. Case-insensitive. The same incremental-watermark
            caveat applies.
        on_event: Optional progress callback. Receives (event_name, payload).
            Useful for CLI output without baking format into this module.

    Returns:
        DownloadSummary. `is_clean()` is the one-call success check.

    Side effects:
        - Writes files into `<workdir>/downloads/<mart>/`.
        - Writes history rows into `<workdir>/state.db` (partitioned marts only).
        - Writes schema sidecar to `<workdir>/schema/udm_v<n>.json`.
    """
    cfg = resolve_workdir(workdir)
    out_dir = cfg.mart_dir(mart)

    if mart == "snapshot":
        return _download_snapshot(
            cfg, mart, out_dir, only_entities, exclude_entities, on_event,
            category=category, code=code,
        )

    if mart not in PARTITIONED_MARTS:
        raise ValueError(
            f"mart must be one of {PARTITIONED_MARTS | {'snapshot'}}, "
            f"got {mart!r}"
        )

    if reload and not start_dttm:
        raise ValueError("reload=True requires start_dttm (the window to re-pull)")

    return _download_partitioned(
        cfg=cfg,
        mart=mart,
        out_dir=out_dir,
        start_dttm=start_dttm,
        end_dttm=end_dttm,
        autoreset=autoreset,
        day_offset=day_offset,
        sub_hourly_minutes=sub_hourly_minutes,
        category=category,
        code=code,
        reload=reload,
        only_entities=only_entities,
        exclude_entities=exclude_entities,
        on_event=on_event,
    )


# ---- Partitioned path ----------------------------------------------------


def _download_partitioned(
    *,
    cfg: WorkdirConfig,
    mart: str,
    out_dir: Path,
    start_dttm: Optional[str],
    end_dttm: Optional[str],
    autoreset: bool,
    day_offset: int,
    sub_hourly_minutes: int,
    category: str,
    code: str,
    reload: bool = False,
    only_entities: Optional[frozenset] = None,
    exclude_entities: Optional[frozenset] = None,
    on_event: Optional[OnEvent] = None,
) -> DownloadSummary:
    t0 = time.time()
    from udm_downloader.api_client import CI360Client

    client = CI360Client()
    try:
        api = DiscoverAPI(
            client,
            agent_name=cfg.agent_name,
            schema_version=cfg.schema_version,
        )

        with StateDB.open(cfg.state_db, tenant_id=cfg.tenant_id) as state:
            # ---- Reset pass (V20: dsc_download_data.sas line 152) ----
            # Skipped on a reload: a targeted window re-pull doesn't need
            # the republished-hours sweep.
            reset_summary = ResetSummary()
            if autoreset and not reload:
                _emit(on_event, "reset_pass_start", {"mart": mart, "day_offset": day_offset})
                reset_summary = run_reset_pass(
                    api=api,
                    state=state,
                    mart=mart,
                    out_dir=out_dir,
                    day_offset=day_offset,
                    only_entities=only_entities,
                    exclude_entities=exclude_entities,
                )
                _emit(on_event, "reset_pass_done", {"summary": reset_summary})

            # ---- First-run vs. resume vs. reload ----
            # (V20 first-run/resume: dsc_download_data.sas 195-250.)
            is_first_run, resolved_start, resolved_end = resolve_download_window(
                state, mart,
                start_dttm=start_dttm, end_dttm=end_dttm, reload=reload,
            )
            if reload:
                _emit(on_event, "reload",
                      {"mart": mart, "start": resolved_start, "end": resolved_end})
            elif is_first_run:
                _emit(on_event, "first_run", {"mart": mart, "start": resolved_start})
            else:
                _emit(on_event, "resume", {"mart": mart, "from": resolved_start})

            # A subset download on an ordinary incremental run still advances
            # the watermark — warn so the user knows unselected entities for
            # these hours won't auto-backfill later.
            if (only_entities or exclude_entities) and not reload and not is_first_run:
                _emit(on_event, "tables_incremental_warning",
                      {
                          "mart": mart,
                          "tables": sorted(only_entities or ()),
                          "excluded_tables": sorted(exclude_entities or ()),
                      })

            # A --category filter narrows the mart below the full `all` pull,
            # so it's a subset download too: it advances the watermark for the
            # whole mart, and the categories you did NOT request won't
            # auto-backfill for these hours. Warn the same way as --tables.
            # (dbtReport sends no category, so it never narrows.)
            narrowing_category = bool(
                mart != "dbtReport"
                and category and category.strip()
                and category.strip().lower() != DEFAULT_CATEGORY_PARTITIONED
            )
            if narrowing_category and not reload and not is_first_run:
                _emit(on_event, "category_incremental_warning",
                      {"mart": mart, "category": category.strip()})

            # Surface the effective category being sent to the API. V20
            # default: detail/cdm → "all"; dbtReport sends none. The API
            # applies the same default, so this matches what's on the wire.
            if mart == "dbtReport":
                effective_category = category  # dbtReport sends no category
            else:
                effective_category = category or DEFAULT_CATEGORY_PARTITIONED
            _emit(on_event, "category",
                  {"mart": mart, "category": effective_category or "(none)"})

            # ---- Pick the right pagination generator ----
            if mart == "dbtReport":
                pages_iter = api.iter_dbt_pages(
                    start_dttm=resolved_start,
                    end_dttm=resolved_end,
                    is_first_run=is_first_run,
                    category=category,
                    code=code,
                )
            else:
                pages_iter = api.iter_partitioned_pages(
                    mart,
                    start_dttm=resolved_start,
                    end_dttm=resolved_end,
                    is_first_run=is_first_run,
                    sub_hourly_minutes=sub_hourly_minutes,
                    category=category,
                    code=code,
                )

            # ---- Walk pages, process each item ----
            summary = DownloadSummary(
                mart=mart,
                is_first_run=is_first_run,
                resolved_start=resolved_start,
                resolved_end=resolved_end,
                reset_summary=reset_summary,
            )

            # B15: a 4xx/5xx while fetching a page (e.g. a cdm 404 on a tenant
            # without that mart enabled) must not crash the run — record it as
            # a failure and return cleanly so a multi-mart cron keeps going and
            # any pages already processed are kept. is_clean() stays False.
            try:
                for page in pages_iter:
                    summary.pages_walked += 1
                    items = page.get("items") or []
                    _emit(on_event, "page", {"page_no": summary.pages_walked,
                                             "items": len(items)})

                    if not summary.schema_sidecar_saved:
                        summary.schema_sidecar_saved = _save_schema_if_missing(
                            api, items, cfg, mart
                        )
                        if summary.schema_sidecar_saved:
                            _emit(on_event, "schema_saved", {"mart": mart})

                    for item in items:
                        summary.partitions_processed += 1
                        try:
                            result = process_partition(
                                item,
                                mart=mart,
                                out_dir=out_dir,
                                state=state,
                                download_fn=download_partition_file,
                                only_entities=only_entities,
                                exclude_entities=exclude_entities,
                            )
                        except Exception as e:
                            summary.failures.append((
                                item.get("dataRangeStartTimeStamp", "?"),
                                repr(e),
                            ))
                            continue

                        if not result.skipped:
                            summary.partitions_downloaded += 1
                            summary.files_written += result.parts_downloaded
                            summary.bytes_total += result.bytes_total
                        _emit(on_event, "partition", {"result": result})
            except requests.HTTPError as e:
                summary.failures.append((f"page_fetch:{mart}", str(e)))
                _emit(on_event, "page_failed", {"mart": mart, "error": str(e)})

            summary.elapsed_seconds = time.time() - t0
            _emit(on_event, "done", {"summary": summary})
            return summary
    finally:
        client.close()


# ---- Snapshot path -------------------------------------------------------


def _download_snapshot(
    cfg: WorkdirConfig,
    mart: str,
    out_dir: Path,
    only_entities: Optional[frozenset],
    exclude_entities: Optional[frozenset],
    on_event: Optional[OnEvent],
    *,
    category: str = "",
    code: str = "",
) -> DownloadSummary:
    t0 = time.time()
    from udm_downloader.api_client import CI360Client

    client = CI360Client()
    try:
        api = DiscoverAPI(
            client,
            agent_name=cfg.agent_name,
            schema_version=cfg.schema_version,
        )

        # The snapshot mart maps to the non-partitioned endpoint. Different
        # category values pull different slices of it: the default `all`
        # returns identity + metadata (md_*); `PLAN` returns the planning_*
        # tables; `cdm` returns CDM metadata (ci360-download-client-sas README).
        # So we honor whatever the caller passed and only default when empty —
        # forcing a single value here (as we used to) made PLAN unreachable.
        effective_category = (category or "").strip() or DEFAULT_CATEGORY_NONPARTITIONED
        _emit(on_event, "category",
              {"mart": mart, "category": effective_category})

        summary = DownloadSummary(
            mart=mart,
            is_first_run=True,   # snapshot is conceptually always "fresh"
            resolved_start=None,
            resolved_end=None,
            reset_summary=ResetSummary(),  # snapshot has no resets
        )

        # B15: same rationale as the partitioned path — a page-fetch HTTP
        # error must not crash the run.
        try:
            for page in api.iter_nonpartitioned_pages(
                category=effective_category, code=code
            ):
                summary.pages_walked += 1
                items = page.get("items") or []
                _emit(on_event, "page", {"page_no": summary.pages_walked,
                                         "items": len(items)})

                if not summary.schema_sidecar_saved:
                    summary.schema_sidecar_saved = _save_schema_if_missing(
                        api, items, cfg, mart
                    )
                    if summary.schema_sidecar_saved:
                        _emit(on_event, "schema_saved", {"mart": mart})

                try:
                    result = process_snapshot_response(
                        page,
                        out_dir=out_dir,
                        download_fn=download_snapshot_file,
                        only_entities=only_entities,
                        exclude_entities=exclude_entities,
                    )
                except Exception as e:
                    summary.failures.append(("snapshot_response", repr(e)))
                    continue

                summary.partitions_processed += 1
                summary.partitions_downloaded += 1
                summary.files_written += result.parts_downloaded
                summary.bytes_total += result.bytes_total
                _emit(on_event, "partition", {"result": result})
        except requests.HTTPError as e:
            summary.failures.append((f"page_fetch:{mart}", str(e)))
            _emit(on_event, "page_failed", {"mart": mart, "error": str(e)})

        summary.elapsed_seconds = time.time() - t0
        _emit(on_event, "done", {"summary": summary})
        return summary
    finally:
        client.close()


# ---- Helpers -------------------------------------------------------------


def resolve_download_window(
    state: StateDB,
    mart: str,
    *,
    start_dttm: Optional[str],
    end_dttm: Optional[str],
    reload: bool,
) -> "tuple[bool, Optional[str], Optional[str]]":
    """Decide first-run vs. resume vs. reload, and the resolved window.

    Returns ``(is_first_run, resolved_start, resolved_end)``.

    - ``reload=True``: force the explicit window — never consult state,
      never send ``&start=0`` (is_first_run is False). The caller
      guarantees ``start_dttm`` is present.
    - ``reload=False`` with no history: first run — use the caller's
      ``start_dttm`` (may be None; the API applies its own default) and
      send ``&start=0`` (is_first_run is True).
    - ``reload=False`` with history: resume from the last recorded end
      + 1 second (V20's "previous end + 1s" semantics).

    Pure and side-effect-free (only reads from `state`) so the decision
    is unit-testable without the live Discover client.
    """
    if reload:
        return (False, start_dttm, end_dttm)
    is_first_run = state.history_count(mart) == 0
    if is_first_run:
        return (True, start_dttm, end_dttm)
    last_end = state.last_data_range_end(mart)
    resolved_start = _bump_iso_one_second(last_end) if last_end else None
    return (False, resolved_start, end_dttm)


def _bump_iso_one_second(iso_str: str) -> str:
    """Return `iso_str + 1 second`, in the same ISO 8601 UTC shape.

    Used to compute the next-run start point — V20's "previous end +
    1 second" semantics from dsc_download_data.sas line 238.
    """
    # Normalize trailing "Z" to "+00:00" so fromisoformat accepts it.
    s = iso_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    bumped = dt + timedelta(seconds=1)
    # Emit the form the API expects (Z-suffix, no microseconds).
    return bumped.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


#: The Discover Service publishes one schema covering every mart, so the
#: cached sidecar is named for the schema version only. Earlier versions of
#: the downloader wrote `<mart>_v<N>.json`, named after whichever mart
#: downloaded first.
SCHEMA_FILENAME = "udm_v{version}.json"


def schema_path_for(cfg: WorkdirConfig) -> Path:
    """`<workdir>/schema/udm_v<version>.json`."""
    return cfg.schema_dir / SCHEMA_FILENAME.format(version=cfg.schema_version)


def _save_schema_if_missing(api, items, cfg: WorkdirConfig, mart: str) -> bool:
    """If <workdir>/schema/udm_v<version>.json doesn't exist, save it.

    Returns True if the file was newly written (or migrated) this call.

    Quirk handled: NO_DATA items return `schemaUrl=" "` (single space) —
    we filter for `startswith(("http://","https://"))` to skip placeholders.

    Migration: a byte-identical sidecar left under a legacy `<mart>_v<N>.json`
    name for the same version is renamed to the new name, and any further
    identical copies are removed, so a workdir ends up with one file. A legacy
    file with different content is left in place (the loader merges sidecars).
    """
    schema_path = schema_path_for(cfg)
    if schema_path.exists():
        return False

    schema_url = ""
    for it in items:
        candidate = (it.get("schemaUrl") or "").strip()
        if candidate.startswith(("http://", "https://")):
            schema_url = candidate
            break
    if not schema_url:
        return False

    try:
        content = api.fetch_schema_bytes(schema_url)
        new_hash = hashlib.md5(content).hexdigest()
        identical: list = []
        for legacy in sorted(cfg.schema_dir.glob(f"*_v{cfg.schema_version}.json")):
            try:
                if hashlib.md5(legacy.read_bytes()).hexdigest() == new_hash:
                    identical.append(legacy)
            except OSError:
                continue
        if identical:
            identical[0].rename(schema_path)
            for duplicate in identical[1:]:
                duplicate.unlink()
            return True
        cfg.schema_dir.mkdir(parents=True, exist_ok=True)
        schema_path.write_bytes(content)
        return True
    except Exception:
        # Schema saving is best-effort; a fetch failure shouldn't kill
        # the overall download.
        return False


def _emit(on_event: Optional[OnEvent], name: str, payload: dict) -> None:
    if on_event is not None:
        on_event(name, payload)
