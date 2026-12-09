"""File transport — streaming presigned-URL downloads to disk.

V20 reference:
- `dsc_download_file.sas`: single PROC HTTP GET, writes to `<entityName>.gz`,
  retries via DSC_HTTP_MAX_RETRY_ATTEMPTS/DSC_HTTP_RETRY_WAIT_SEC on failure.

Presigned URLs are unauthenticated (the signature is in the URL) — we
deliberately bypass CI360Client / Bearer-token plumbing here, because
adding any extra header can void the upstream signature.

Two layers of API:
- `stream_to_path(url, dest)` — primitive. Tests can substitute.
- `download_partition_file(...)` — higher-level helper that derives
  the destination filename from (entity, datekey, part).
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Optional

import requests

from udm_downloader.filenames import download_filename, snapshot_filename


# Retry tuning — match V20's defaults (DSC_HTTP_MAX_RETRY_ATTEMPTS=3,
# DSC_HTTP_RETRY_WAIT_SEC=5). We don't reuse CI360Client's retry adapter
# here because presigned URLs go to S3 (different host), and a tenant's
# S3 may have different rate-limit characteristics than the gateway.
DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_WAIT_SEC = 5
DEFAULT_TIMEOUT = (15, 300)  # (connect, read). Read timeout high because
                              # IDENTITY_ATTRIBUTES can be 10+ MB compressed.

_CHUNK = 64 * 1024  # 64 KB streaming chunks


def stream_to_path(
    url: str,
    dest: Path,
    *,
    max_retries: int = DEFAULT_MAX_RETRIES,
    retry_wait_sec: float = DEFAULT_RETRY_WAIT_SEC,
    timeout: tuple = DEFAULT_TIMEOUT,
    session: Optional[requests.Session] = None,
) -> int:
    """Stream a URL to `dest`, returning bytes written.

    Retries up to `max_retries` times on connection errors, timeouts, or
    5xx/429 responses, sleeping `retry_wait_sec` between attempts. Other
    4xx responses fail immediately (presigned URL likely expired or wrong).

    The destination's parent directory must exist; we don't create it
    here so callers can decide layout.
    """
    sess = session or requests.Session()
    last_err: Optional[Exception] = None

    for attempt in range(1, max_retries + 1):
        try:
            with sess.get(url, stream=True, timeout=timeout) as r:
                if r.status_code == 429 or 500 <= r.status_code < 600:
                    # Server-side; retry with backoff.
                    raise requests.HTTPError(
                        f"server returned {r.status_code}", response=r
                    )
                r.raise_for_status()
                bytes_written = 0
                with open(dest, "wb") as f:
                    for chunk in r.iter_content(chunk_size=_CHUNK):
                        if chunk:
                            f.write(chunk)
                            bytes_written += len(chunk)
                return bytes_written
        except (requests.ConnectionError, requests.Timeout) as e:
            # Transport-level failure — always retryable.
            last_err = e
            if attempt >= max_retries:
                break
            time.sleep(retry_wait_sec)
        except requests.HTTPError as e:
            # B12: only 429 + 5xx are retryable. A 4xx (expired/wrong
            # presigned URL, 403, 404) won't fix itself on retry — surface it
            # immediately instead of burning the full retry budget on it.
            status = (
                getattr(e.response, "status_code", None)
                if e.response is not None else None
            )
            if status == 429 or (status is not None and 500 <= status < 600):
                last_err = e
                if attempt >= max_retries:
                    break
                time.sleep(retry_wait_sec)
            else:
                raise
        except Exception:
            # Non-retryable (auth, malformed URL, etc.).
            raise

    # All retries exhausted.
    raise RuntimeError(
        f"failed to download {url[:80]}... after {max_retries} attempts: {last_err!r}"
    ) from last_err


def download_partition_file(
    *,
    url: str,
    entity: str,
    datekey: int,
    part: int,
    out_dir: Path,
    session: Optional[requests.Session] = None,
) -> tuple[Path, int]:
    """Download one entity's part-file for one partitioned bucket.

    Returns (destination_path, bytes_written).

    Filename: `<entity>_<datekey>_part<N>.csv.gz` (see filenames.py).
    out_dir must exist; this function does not create it.
    """
    fname = download_filename(entity, datekey, part)
    dest = Path(out_dir) / fname
    nbytes = stream_to_path(url, dest, session=session)
    return dest, nbytes


def download_snapshot_file(
    *,
    url: str,
    entity: str,
    part: int,
    out_dir: Path,
    session: Optional[requests.Session] = None,
) -> tuple[Path, int]:
    """Download one entity's part-file for the snapshot mart.

    Returns (destination_path, bytes_written).

    Filename: `<entity>_part<N>.csv.gz` (no datekey — snapshots are
    full-state-at-pull-time and re-downloads replace).
    """
    fname = snapshot_filename(entity, part)
    dest = Path(out_dir) / fname
    nbytes = stream_to_path(url, dest, session=session)
    return dest, nbytes
