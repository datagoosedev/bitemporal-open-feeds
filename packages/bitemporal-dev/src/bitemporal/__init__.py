"""Thin Python client for bitemporal.dev point-in-time Parquet datasets."""

from __future__ import annotations

import json
import os
import urllib.request
from datetime import date, datetime
from typing import Any, Literal

import duckdb

DEFAULT_BASE_URL = "https://bitemporal.dev"

BackendType = Literal["duckdb", "arrow", "polars", "pandas", "dicts"]


def _normalize_as_of(as_of: str | date | datetime) -> str:
    if isinstance(as_of, datetime):
        return as_of.isoformat()
    if isinstance(as_of, date):
        return f"{as_of.isoformat()}T23:59:59Z"
    text = str(as_of).strip()
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        return f"{text}T23:59:59Z"
    return text


def dataset_url(
    dataset_id: str,
    *,
    sample: bool = True,
    base_url: str = DEFAULT_BASE_URL,
) -> str:
    """Return the canonical Parquet URL for a bitemporal.dev dataset."""
    clean_base = base_url.rstrip("/")
    clean_id = dataset_id.strip()
    if not clean_id:
        raise ValueError("dataset_id must be non-empty")
    if sample:
        return f"{clean_base}/v1/sample/{clean_id}.parquet"
    return f"{clean_base}/v1/datasets/{clean_id}.parquet"


def list_datasets(
    *,
    query: str | None = None,
    vertical: str | None = None,
    base_url: str = DEFAULT_BASE_URL,
    timeout: float = 20.0,
) -> list[dict[str, Any]]:
    """Fetch live dataset metadata from the public bitemporal.dev catalog."""
    url = f"{base_url.rstrip('/')}/v1/catalog/manifest.json"
    req = urllib.request.Request(url, headers={"User-Agent": "bitemporal-dev/0.1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))

    raw_datasets = payload.get("datasets", [])
    items: list[dict[str, Any]] = (
        list(raw_datasets.values()) if isinstance(raw_datasets, dict) else list(raw_datasets)
    )

    if vertical:
        v_low = vertical.strip().lower()
        items = [d for d in items if v_low in str(d.get("vertical", "")).lower()]
    if query:
        q_low = query.strip().lower()
        items = [
            d
            for d in items
            if q_low in str(d.get("dataset_id", "")).lower()
            or q_low in str(d.get("title", "")).lower()
            or q_low in str(d.get("description", "")).lower()
        ]
    return items


def _configure_connection(con: duckdb.DuckDBPyConnection, api_key: str | None) -> None:
    key = (api_key or os.environ.get("BITEMPORAL_API_KEY", "")).strip()
    if key:
        escaped = key.replace("'", "''")
        con.execute(
            f"CREATE SECRET IF NOT EXISTS bitemporal_auth ("
            f"TYPE HTTP, EXTRA_HTTP_HEADERS MAP {{'Authorization': 'Bearer {escaped}'}})"
        )


def load(
    dataset_id: str,
    *,
    as_of: str | date | datetime | None = None,
    sample: bool = True,
    api_key: str | None = None,
    limit: int | None = None,
    where: str | None = None,
    backend: BackendType = "arrow",
    base_url: str = DEFAULT_BASE_URL,
    parquet_path: str | None = None,
) -> Any:
    """Load a bitemporal.dev dataset with optional zero-lookahead as_of filtering.

    Args:
        dataset_id: Canonical catalog dataset ID (e.g. 'us_cftc_cot_tff_pit_v1').
        as_of: Optional ISO date/timestamp; filters rows where known_time_utc <= as_of.
        sample: When True (default), reads the free public sample Parquet. Set False for
            the full archive (requires BITEMPORAL_API_KEY or api_key).
        api_key: Optional Bearer API key (defaults to BITEMPORAL_API_KEY env var).
        limit: Optional row cap.
        where: Optional extra SQL predicate (ANDed with as_of).
        backend: Output format: 'arrow' (default), 'polars', 'pandas', 'duckdb', or 'dicts'.
        base_url: Override catalog origin (default https://bitemporal.dev).
        parquet_path: Optional local file path override (useful for offline tests/caches).
    """
    source = parquet_path or dataset_url(dataset_id, sample=sample, base_url=base_url)
    con = duckdb.connect(":memory:")
    if not parquet_path:
        _configure_connection(con, api_key)

    clauses: list[str] = []
    params: list[Any] = []
    if as_of is not None:
        clauses.append("known_time_utc <= CAST(? AS TIMESTAMPTZ)")
        params.append(_normalize_as_of(as_of))
    if where:
        clauses.append(f"({where})")

    sql = "SELECT * FROM read_parquet(?)"
    params = [source, *params]
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    if limit is not None:
        if int(limit) < 1:
            raise ValueError("limit must be >= 1")
        sql += f" LIMIT {int(limit)}"

    rel = con.execute(sql, params)
    if backend == "duckdb":
        return rel
    if backend == "arrow":
        return rel.arrow()
    if backend == "polars":
        return rel.pl()
    if backend == "pandas":
        return rel.df()
    if backend == "dicts":
        cols = [desc[0] for desc in (rel.description or [])]
        return [dict(zip(cols, row, strict=True)) for row in rel.fetchall()]
    raise ValueError(f"Unsupported backend: {backend!r}")


__all__ = [
    "DEFAULT_BASE_URL",
    "dataset_url",
    "list_datasets",
    "load",
]
