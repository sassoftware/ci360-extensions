"""CI360 Discover Service API client — minimal GET-only client for UDM downloads.

This is a slim, self-contained CI360 API client trimmed to exactly what the
UDM downloader needs:

  - Static JWT authentication (HS256 over base64(access_point_secret),
    signed payload = {"clientID": tenant_id}).
  - GET-only HTTP, with automatic retry/backoff on 429 + 5xx.
  - Per-request connect/read timeouts.
  - Connection pooling via a persistent requests.Session.

Configuration via environment:
    CI360_TENANT_ID            tenant UUID
    CI360_ACCESS_POINT_SECRET  per-tenant secret (signing key, base64'd)
    CI360_GATEWAY_HOST         e.g. https://extapigw.cidemo.sas.com
    CI360_TIMEOUT_CONNECT      default 10  (seconds)
    CI360_TIMEOUT_READ         default 60  (seconds)
    CI360_MAX_RETRIES          default 3
    CI360_RETRY_BACKOFF        default 1.0 (seconds, exponential)

The downloader's transport layer (transport.py) talks directly to S3 presigned
URLs and does not use this client — adding a Bearer header to a presigned URL
voids the signature. Only the Discover Service gateway calls go through here.
"""

from __future__ import annotations

import base64
import os
from typing import Optional

import jwt
import requests
from requests.adapters import HTTPAdapter

try:
    from urllib3.util.retry import Retry
except ImportError:  # pragma: no cover — older urllib3
    from requests.packages.urllib3.util.retry import Retry  # type: ignore


class CI360Client:
    """Minimal GET-only CI360 Discover Service client.

    Usage:
        client = CI360Client()
        try:
            page = client.get("marketingGateway/discoverService/...", params={...})
        finally:
            client.close()

        # or as a context manager:
        with CI360Client() as client:
            page = client.get("marketingGateway/discoverService/...")

    All required configuration comes from environment variables (see module
    docstring). The constructor raises RuntimeError if any required var is
    missing or blank.
    """

    def __init__(self):
        self.tenant_id = _require_env("CI360_TENANT_ID")
        self.access_point_secret = _require_env("CI360_ACCESS_POINT_SECRET")
        self.gateway_host = _require_env("CI360_GATEWAY_HOST").rstrip("/")

        self.timeout = (
            float(os.environ.get("CI360_TIMEOUT_CONNECT", "10")),
            float(os.environ.get("CI360_TIMEOUT_READ", "60")),
        )
        self._max_retries = int(os.environ.get("CI360_MAX_RETRIES", "3"))
        self._retry_backoff = float(os.environ.get("CI360_RETRY_BACKOFF", "1.0"))

        self._static_jwt: Optional[str] = None
        self.session = self._build_session()

    # ---- session / retry --------------------------------------------------

    def _build_session(self) -> requests.Session:
        retry = Retry(
            total=self._max_retries,
            connect=self._max_retries,
            read=self._max_retries,
            status=self._max_retries,
            backoff_factor=self._retry_backoff,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"GET", "HEAD", "OPTIONS"}),
            respect_retry_after_header=True,
            raise_on_status=False,
        )
        adapter = HTTPAdapter(
            max_retries=retry,
            pool_connections=10,
            pool_maxsize=10,
        )
        s = requests.Session()
        s.mount("http://", adapter)
        s.mount("https://", adapter)
        return s

    def close(self) -> None:
        """Close the underlying session. Safe to call multiple times."""
        try:
            self.session.close()
        except Exception:
            pass

    def __enter__(self) -> "CI360Client":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # ---- auth -------------------------------------------------------------

    def _get_static_jwt(self) -> str:
        """Generate (and cache) the static JWT. Never expires; safe to reuse."""
        if self._static_jwt:
            return self._static_jwt
        encoded_secret = base64.b64encode(self.access_point_secret.encode("utf-8"))
        self._static_jwt = jwt.encode(
            {"clientID": self.tenant_id},
            encoded_secret,
            algorithm="HS256",
        )
        return self._static_jwt

    # ---- HTTP -------------------------------------------------------------

    def _url(self, path: str) -> str:
        return f"{self.gateway_host}/{path.lstrip('/')}"

    def get(self, path: str, params: Optional[dict] = None):
        """GET request, returning parsed JSON. Raises on 4xx/5xx after retries.

        Args:
            path: API path (relative to gateway_host) or absolute-path string
                from a links.next href (the API returns server-relative paths).
            params: optional query-string parameters.
        """
        url = self._url(path)
        headers = {"Authorization": f"Bearer {self._get_static_jwt()}"}
        r = self.session.get(
            url,
            headers=headers,
            params=params,
            timeout=self.timeout,
        )
        if r.status_code >= 400:
            # Raise with body context so callers can see CI360's error payload.
            body = r.text[:500] if r.text else "<no body>"
            raise requests.HTTPError(
                f"CI360 {r.status_code} on GET {url}: {body}",
                response=r,
            )
        if r.status_code == 204 or not r.content:
            return {}
        try:
            return r.json()
        except ValueError:
            return r.text


def _require_env(key: str) -> str:
    val = os.environ.get(key, "").strip()
    if not val:
        raise RuntimeError(
            f"Required env var {key} is not set. Define it in your .env "
            f"or environment before running the downloader."
        )
    return val
