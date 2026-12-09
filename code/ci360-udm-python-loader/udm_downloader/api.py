"""Discover Service API wrapper — URL building, pagination, schema fetch.

V20 reference:
- `dsc_download_data.sas` lines 160–186: URL formation per mart type.
- `dsc_get_download_urls.sas`: GETs the URL list, parses items + links.
- `dsc_get_reset_urls.sas`: same shape for the resets endpoint.
- `dsc_get_schema.sas`: fetches the schemaUrl referenced by each item.

This module builds URLs and pages through them. It does NOT manage state
(that's `state.py`) or download files (that's `transport.py`). The
result of every public method is parsed JSON or, for schema, raw bytes.

Reuses `lib.api_client.CI360Client` for transport — gets us JWT auth,
retry/backoff on 429+5xx, connection pooling, and read-only-mode safety
for free.
"""

from __future__ import annotations

from typing import Iterator, Optional
from urllib.parse import urlparse, urlunparse


# ---- URL shapes -----------------------------------------------------------
#
# Path roots (relative to gateway_host). All four endpoints are GETs that
# return JSON of the form:
#   {
#     "count": <total time-ranges>,
#     "items": [ {dataRangeStartTimeStamp, dataRangeEndTimeStamp,
#                 schemaUrl, schemaVersion, dataRangeProcessingStatus,
#                 entities: [{entityName, dataUrlDetails: [{url, ...}]}]
#                 ...}, ... ],
#     "links": [ {rel, href}, ... ]
#   }
# `links` may include rel="next" (more pages exist), rel="first", etc.
#
# Detail/CDM use the `partitionedData` path with mart_nm in the segment
# before it. dbtReport has its own top-level path. Snapshot uses
# nonPartitionedData. Resets have their own martType param instead of
# being scoped by URL.

# Path prefix for the marketing-gateway service. CI360Client treats
# `gateway_host` as just the scheme+host (e.g. https://extapigw-demo.../),
# so `/marketingGateway/...` lives in the path.
_GATEWAY_PREFIX = "marketingGateway"

PATH_PARTITIONED = f"{_GATEWAY_PREFIX}/discoverService/dataDownload/eventData/{{mart}}/partitionedData"
PATH_DBT_REPORT = f"{_GATEWAY_PREFIX}/discoverService/dataDownload/eventData/dbtReport"
PATH_NONPARTITIONED = f"{_GATEWAY_PREFIX}/discoverService/dataDownload/eventData/detail/nonPartitionedData"
PATH_RESETS = f"{_GATEWAY_PREFIX}/discoverService/dataDownload/eventData/partitionedData/resets"


# Mart names V20 understands. Keep in sync with the README of the SAS
# download client.
MARTS_PARTITIONED = ("detail", "cdm")  # both use {mart}/partitionedData
MART_DBT = "dbtReport"
MART_SNAPSHOT = "snapshot"

# Values for `martType` query param on the resets endpoint. V20 maps
# mart_nm=dbtReport → martType=dbt-report (not "dbtReport"). Easy to
# get wrong; we centralize the mapping here.
_MART_TO_RESET_MARTTYPE = {
    "detail": "detail",
    "cdm": "detail",         # CDM resets use detail's reset endpoint per V20
    "dbtReport": "dbt-report",
}


# SAS-faithful category defaults per endpoint. The SAS download client ALWAYS
# sends an explicit category — it does not rely on the server's "no param =
# everything" behavior (which on the Discover Service returns only a DISCOVER
# subset). The partitioned (detail) endpoint defaults to category=all; the
# non-partitioned (snapshot) endpoint also defaults to category=all, which
# returns identity + all-categories metadata (md_*). Other snapshot slices use
# OTHER category values on the SAME endpoint — notably category=PLAN for the
# planning_* tables and category=cdm for CDM metadata (ci360-download-client-sas
# README) — so a caller-supplied category must be honored, not overridden.
# dbtReport sends no category.
DEFAULT_CATEGORY_PARTITIONED = "all"
DEFAULT_CATEGORY_NONPARTITIONED = "all"


# ---- Helpers --------------------------------------------------------------


def _origin_of(url: str) -> str:
    """Return scheme+netloc of an absolute URL (e.g. 'https://gw.example.com').

    Used when following a `links.next` href that's a server-relative path
    (V20's mart_reset_history-handling does the same kscan dance).
    """
    parsed = urlparse(url)
    if not parsed.scheme or not parsed.netloc:
        raise ValueError(f"expected absolute URL, got {url!r}")
    return urlunparse((parsed.scheme, parsed.netloc, "", "", "", ""))


def _absolutize_link(href: str, base_url: str) -> str:
    """Resolve a links[rel=next] href against the gateway origin.

    The Discover API returns next-page links as paths beginning with `/`;
    we glue them onto the gateway origin to produce a full URL.
    """
    if href.startswith(("http://", "https://")):
        return href
    return _origin_of(base_url) + href


# ---- DiscoverAPI ----------------------------------------------------------


class DiscoverAPI:
    """Discover Service download-flow client.

    Methods are generators that page through the API, yielding each page's
    parsed JSON. Callers iterate `items[]` from each page and aggregate
    however they need.

    The `client` argument is any object with a `.get(path, params=None)`
    method that returns parsed JSON — typically a `CI360Client` from
    lib/api_client.py, but tests can substitute a mock.
    """

    def __init__(
        self,
        client,
        *,
        agent_name: str,
        schema_version: str,
    ):
        self.client = client
        self.agent_name = agent_name
        self.schema_version = str(schema_version)

    # ---- Partitioned (detail / CDM) -------------------------------------

    def iter_partitioned_pages(
        self,
        mart: str,
        *,
        category: str = "",
        code: str = "",
        sub_hourly_minutes: int = 60,
        start_dttm: Optional[str] = None,
        end_dttm: Optional[str] = None,
        is_first_run: bool = False,
    ) -> Iterator[dict]:
        """Yield each page of the partitioned-data response, in order.

        Args:
            mart: "detail" or "cdm".
            category: optional comma-separated category filter. Empty uses
                the V20 default for this endpoint (category=all); pass a
                value (e.g. "discover") to override.
            code: optional test-mode code (PH4TESTMODE etc.). Empty = prod.
            sub_hourly_minutes: 1–60 partition width. Default 60 (hourly,
                matches V20).
            start_dttm: ISO 8601 lower bound. Required to be passed for
                first-run + bounded-range; can be omitted for incremental.
            end_dttm: ISO 8601 upper bound (optional).
            is_first_run: True if `&start=0` should be included. V20 sends
                this on the very first request when no download history
                exists (dsc_download_data.sas line 213-214).

        Pagination: follows `links.next` until exhausted.
        """
        if mart not in MARTS_PARTITIONED:
            raise ValueError(
                f"mart must be one of {MARTS_PARTITIONED}, got {mart!r}"
            )
        path = PATH_PARTITIONED.format(mart=mart)

        # V20-faithful default: the partitioned endpoint is always queried
        # with category=all (get_udm_schema.sas:17). A caller value overrides.
        category = category or DEFAULT_CATEGORY_PARTITIONED

        params = self._common_params(
            category=category,
            code=code,
            include_all_hour_status=True,
            sub_hourly_minutes=sub_hourly_minutes,
        )
        if is_first_run:
            params["start"] = "0"
        if start_dttm:
            params["dataRangeStartTimeStamp"] = start_dttm
        if end_dttm:
            params["dataRangeEndTimeStamp"] = end_dttm

        yield from self._iter_pages(path, params)

    # ---- Snapshot (non-partitioned) -------------------------------------

    def iter_nonpartitioned_pages(
        self,
        *,
        category: str = "",
        code: str = "",
    ) -> Iterator[dict]:
        """Yield pages from the non-partitioned endpoint (snapshot mart).

        Which tables come back depends on `category`: the default `all`
        returns identity + all md_* metadata tables; `PLAN` returns the
        planning_* tables; `cdm` returns CDM metadata. These are distinct
        slices of the same endpoint (ci360-download-client-sas README), so
        a caller value is honored as-is. No date range — these are
        full-state-at-pull-time dumps.
        """
        # Default to category=all (identity + metadata); caller overrides
        # to reach other slices like PLAN.
        category = category or DEFAULT_CATEGORY_NONPARTITIONED
        params = self._common_params(
            category=category,
            code=code,
            include_all_hour_status=False,  # not applicable to snapshots
            sub_hourly_minutes=None,
        )
        yield from self._iter_pages(PATH_NONPARTITIONED, params)

    # ---- DBT report ------------------------------------------------------

    def iter_dbt_pages(
        self,
        *,
        category: str = "",
        code: str = "",
        start_dttm: Optional[str] = None,
        end_dttm: Optional[str] = None,
        is_first_run: bool = False,
    ) -> Iterator[dict]:
        """Yield pages from the dbtReport endpoint.

        Same shape as detail-mart but no `subHourlyDataRangeInMinutes`
        param (DBT reports are pre-aggregated to a fixed cadence).
        """
        params = self._common_params(
            category=category,
            code=code,
            include_all_hour_status=True,
            sub_hourly_minutes=None,
        )
        if is_first_run:
            params["start"] = "0"
        if start_dttm:
            params["dataRangeStartTimeStamp"] = start_dttm
        if end_dttm:
            params["dataRangeEndTimeStamp"] = end_dttm

        yield from self._iter_pages(PATH_DBT_REPORT, params)

    # ---- Resets ----------------------------------------------------------

    def iter_reset_pages(
        self,
        mart: str,
        *,
        day_offset: int = 60,
    ) -> Iterator[dict]:
        """Yield pages from the resets endpoint.

        `mart` is the mart whose resets we want — accepts "detail",
        "cdm", or "dbtReport" (V20-supported values). The wire-level
        `martType` query param is mapped via _MART_TO_RESET_MARTTYPE
        (e.g. dbtReport → dbt-report, cdm → detail).
        """
        if mart not in _MART_TO_RESET_MARTTYPE:
            raise ValueError(
                f"reset mart must be one of {tuple(_MART_TO_RESET_MARTTYPE)}, "
                f"got {mart!r}"
            )
        params = {
            "agentName": self.agent_name,
            "martType": _MART_TO_RESET_MARTTYPE[mart],
            "dayOffset": int(day_offset),
        }
        yield from self._iter_pages(PATH_RESETS, params)

    # ---- Schema metadata --------------------------------------------------

    def fetch_schema_bytes(self, schema_url: str) -> bytes:
        """GET a schemaUrl (presigned, no Bearer needed) and return raw bytes.

        V20's `dsc_get_schema.sas` does the same thing — fetches the
        first item's `schemaUrl` and parses the resulting JSON for the
        column attribs. We just save the bytes; caller decides where.
        """
        # We deliberately bypass the CI360Client here because schemaUrl
        # is presigned and adding our Bearer token can cause the upstream
        # signature check to fail. Use raw `requests` for this single call.
        import requests as req

        r = req.get(schema_url, timeout=30)
        r.raise_for_status()
        return r.content

    # ---- Internals --------------------------------------------------------

    def _common_params(
        self,
        *,
        category: str,
        code: str,
        include_all_hour_status: bool,
        sub_hourly_minutes: Optional[int],
    ) -> dict:
        params = {
            "agentName": self.agent_name,
            "schemaVersion": self.schema_version,
        }
        if include_all_hour_status:
            # V20 always sends `&includeAllHourStatus=true` for
            # partitioned + dbt endpoints. Without it, NO_DATA hours
            # don't appear in items[] — and we lose the ability to
            # durably mark "checked, was empty."
            params["includeAllHourStatus"] = "true"
        if sub_hourly_minutes is not None:
            params["subHourlyDataRangeInMinutes"] = int(sub_hourly_minutes)
        if category:
            params["category"] = category
        if code:
            params["code"] = code
        return params

    def _iter_pages(self, path: str, params: dict) -> Iterator[dict]:
        """Page through `path`, following links[rel=next] until exhausted.

        On the first call we hit `path` with `params`. Subsequent pages
        use `links.next.href` from the response — passed *as a path* to
        `client.get()` (CI360Client._url handles the gateway_host prefix).

        CI360 returns server-relative hrefs like `/marketingGateway/...`,
        so this is the natural fit. If we ever see an absolute URL we
        raise — handling that requires bypassing CI360Client's _url
        (which would double-prefix the gateway host) and is not yet
        implemented because we haven't seen it in the wild.
        """
        page = self.client.get(path, params=params)
        yield page
        while True:
            next_href = _next_link(page)
            if not next_href:
                return
            if next_href.startswith(("http://", "https://")):
                raise NotImplementedError(
                    f"Absolute next-page URL not supported "
                    f"(would double-prefix the gateway host): {next_href[:120]}"
                )
            # Server-relative path; pass it through to client.get(). The
            # next-page URL embeds all needed query params, so params=None.
            page = self.client.get(next_href, params=None)
            yield page


def _next_link(page: dict) -> Optional[str]:
    """Pull links[rel=next].href from a response page, or None if absent."""
    for link in page.get("links") or []:
        if link.get("rel") == "next":
            href = link.get("href")
            return href if href else None
    return None
