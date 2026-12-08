"""Resilient HTTP client with SEC EDGAR rate-limiting and optional Bronze archival."""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Mapping

import httpx

from pit_catalog.bronze import get_active_bronze_recorder, infer_bronze_ext

_RETRYABLE_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
_SEC_LOCK = threading.Lock()
_SEC_LAST_TS = 0.0
_SEC_MIN_INTERVAL = 0.15


def _headers_for_url(url: str) -> dict[str, str]:
    ua = os.environ.get(
        "BITEMPORAL_SEC_USER_AGENT",
        "bitemporal-open-feeds support@bitemporal.dev",
    )
    return {
        "User-Agent": ua,
        "Accept": "application/json, text/csv, application/xml, */*;q=0.8",
    }


def _throttle_if_sec(url: str) -> None:
    global _SEC_LAST_TS
    if "sec.gov" not in url.lower():
        return
    with _SEC_LOCK:
        now = time.monotonic()
        wait = _SEC_MIN_INTERVAL - (now - _SEC_LAST_TS)
        if wait > 0:
            time.sleep(wait)
        _SEC_LAST_TS = time.monotonic()


def http_request(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    params: Mapping[str, str | int | float] | None = None,
    extra_headers: Mapping[str, str] | None = None,
    json_body: object = None,
    allow_404: bool = False,
    max_retries: int = 3,
) -> httpx.Response:
    """Issue HTTP request with exponential backoff, SEC throttling, and Bronze archival."""
    headers = _headers_for_url(url)
    if extra_headers is not None:
        headers.update(extra_headers)
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        _throttle_if_sec(url)
        try:
            resp = client.request(method, url, params=params, headers=headers, json=json_body)
        except httpx.TransportError as exc:
            last_exc = exc
            if attempt + 1 < max_retries:
                time.sleep(0.5 * (2**attempt))
                continue
            raise RuntimeError(f"HTTP {method} {url} failed: {exc}") from exc

        if allow_404 and resp.status_code == 404:
            return resp
        if resp.status_code in _RETRYABLE_CODES and attempt + 1 < max_retries:
            time.sleep(0.6 * (2**attempt))
            continue
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code} for {url}: {resp.text[:200].strip()}")

        recorder = get_active_bronze_recorder()
        if (
            recorder is not None
            and method.upper() != "HEAD"
            and "company_tickers.json" not in url
        ):
            recorder.record_bytes(
                resp.content,
                ext=infer_bronze_ext(resp.headers.get("content-type"), url),
                http_status=resp.status_code,
            )
        return resp
    raise RuntimeError(f"HTTP {method} {url} failed after retries: {last_exc}")
