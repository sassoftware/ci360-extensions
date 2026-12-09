"""Shared helpers for the udm_downloader package.

Today this is small — just the gateway-URL normalizer. Kept separate from
config and api_client so neither has to import the other for a small utility.
"""

from __future__ import annotations


def normalize_gateway(raw: str) -> str:
    """Trim a trailing slash and auto-prefix ``https://`` when no scheme is given.

    Bare-hostname values (e.g. ``extapigw.example.com``) previously crashed the
    first request with ``requests.MissingSchema``; we now prepend ``https://``
    so the common case just works. A non-http(s) scheme still raises so a typo
    surfaces loudly instead of failing deep in the request stack.
    """
    gw = raw.strip().rstrip("/")
    if "://" not in gw:
        return "https://" + gw
    if not gw.startswith(("http://", "https://")):
        raise RuntimeError(
            f"CI360_GATEWAY_HOST has an unsupported scheme: {gw!r}. "
            f"Expected https:// (or omit the scheme entirely and we'll add it)."
        )
    return gw
