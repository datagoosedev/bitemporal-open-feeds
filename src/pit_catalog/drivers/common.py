"""Shared HTTP, CSV, and JSON extraction primitives for generic ingestion drivers."""

from __future__ import annotations

import csv
import io
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import cast

import httpx

from pit_catalog.drivers.contract import parse_flexible_datetime
from pit_catalog.envelope import ensure_utc


@dataclass(frozen=True, slots=True)
class RawDriverBatch:
    """Extracted upstream records and provenance metadata before bitemporal mapping."""

    records: list[dict[str, object]]
    observed_known_time_utc: datetime | None = None
    vintage_source: str = "LIVE_OBSERVED_INGEST"
    notes: list[str] = field(default_factory=list)


def driver_http_request(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    params: Mapping[str, str | int | float] | None = None,
    extra_headers: Mapping[str, str] | None = None,
    json_body: object = None,
    allow_404: bool = False,
) -> httpx.Response:
    """Issue HTTP request via core _http_request so Bronze .zst archival runs automatically."""
    from pit_catalog.http_client import http_request

    return http_request(
        client,
        method,
        url,
        params=params,
        extra_headers=extra_headers,
        json_body=json_body,
        allow_404=allow_404,
    )


def select_zip_members(
    names: Sequence[str],
    pattern: str | None,
    *,
    default_suffixes: tuple[str, ...] = (".csv", ".txt", ".tsv"),
) -> list[str]:
    """Select non-directory ZIP archive members by regex pattern or default extensions."""
    candidates = [n for n in names if not n.endswith("/")]
    if not pattern:
        lower_suffixes = tuple(s.lower() for s in default_suffixes)
        return [n for n in candidates if n.lower().endswith(lower_suffixes)]
    compiled = re.compile(pattern)
    matched = [n for n in candidates if compiled.search(n)]
    if not matched:
        raise ValueError(f"ZIP archive missing member matching pattern {pattern!r}")
    return matched


def parse_csv_bytes(
    raw_bytes: bytes,
    *,
    encoding: str = "utf-8-sig",
    delimiter: str = ",",
    strip_header_whitespace: bool = True,
    skip_rows: int = 0,
    csv_headers: Sequence[str] | None = None,
    drop_columns_lower: frozenset[str] = frozenset(),
    extra_fields: Mapping[str, object] | None = None,
) -> list[dict[str, object]]:
    """Decode delimited text bytes with raised field limit, optional header override & drops."""
    if not raw_bytes or not raw_bytes.strip():
        raise ValueError("Upstream CSV payload is empty")
    csv.field_size_limit(max(csv.field_size_limit(), 10_000_000))
    text = raw_bytes.decode(encoding, errors="replace")
    reader = csv.reader(io.StringIO(text), delimiter=delimiter)
    for _ in range(max(0, skip_rows)):
        next(reader, None)
    if csv_headers:
        raw_headers = list(csv_headers)
    else:
        try:
            raw_headers = next(reader)
        except StopIteration as exc:
            raise ValueError("Upstream CSV payload contains no header row") from exc

    headers = [h.strip() if strip_header_whitespace else h for h in raw_headers]
    if not any(headers):
        raise ValueError("Upstream CSV header row is blank")

    active_cols = [
        (idx, col_name)
        for idx, col_name in enumerate(headers)
        if col_name and col_name.lower() not in drop_columns_lower
    ]
    records: list[dict[str, object]] = []
    for row_vals in reader:
        if not row_vals or all(not cell.strip() for cell in row_vals):
            continue
        rec: dict[str, object] = {}
        for idx, col_name in active_cols:
            raw_val = row_vals[idx] if idx < len(row_vals) else ""
            rec[col_name] = raw_val.strip() if strip_header_whitespace else raw_val
        if extra_fields:
            rec.update(extra_fields)
        records.append(rec)
    return records


def walk_json_path(obj: object, path: str | None) -> object:
    """Traverse a dotted JSON path like 'result.records' or 'meta.timestamp'."""
    if not path:
        return obj
    cur: object = obj
    for part in path.split("."):
        if isinstance(cur, Mapping):
            cur = cur.get(part)
        elif isinstance(cur, list) and part.isdigit():
            idx = int(part)
            cur = cur[idx] if 0 <= idx < len(cur) else None
        else:
            return None
    return cur


def extract_json_record_list_with_count(
    payload: object,
    *,
    records_path: str | None = None,
    records_dict_values: bool = False,
    explode_path: str | None = None,
    extra_fields: Mapping[str, object] | None = None,
) -> tuple[list[dict[str, object]], int]:
    """Extract normalized JSON records along with the pre-explode parent record count."""
    target = walk_json_path(payload, records_path)
    items: list[dict[str, object]] = []

    if records_dict_values and isinstance(target, Mapping):
        for k, val in target.items():
            if isinstance(val, Mapping):
                row_copy = dict(val)
                row_copy.setdefault("$dict_key", str(k))
                items.append(row_copy)
    elif isinstance(target, list):
        for elem in target:
            if isinstance(elem, Mapping):
                items.append(dict(elem))
    elif isinstance(target, Mapping) and records_path is None:
        items.append(dict(target))
    else:
        raise ValueError(f"Expected JSON records list/dict at {records_path!r}, got {type(target)}")

    raw_count = len(items)
    if extra_fields:
        for item in items:
            item.update(extra_fields)

    if not explode_path:
        return items, raw_count

    exploded: list[dict[str, object]] = []
    for parent in items:
        children = walk_json_path(parent, explode_path)
        if not isinstance(children, list):
            continue
        parent_scalars = {k: v for k, v in parent.items() if k != explode_path}
        for child in children:
            if not isinstance(child, Mapping):
                continue
            merged = dict(parent_scalars)
            merged.update(child)
            exploded.append(merged)
    return exploded, raw_count


def extract_json_record_list(
    payload: object,
    *,
    records_path: str | None = None,
    records_dict_values: bool = False,
    explode_path: str | None = None,
    extra_fields: Mapping[str, object] | None = None,
) -> list[dict[str, object]]:
    """Extract normalized records from JSON list/dict payloads with optional explode."""
    records, _ = extract_json_record_list_with_count(
        payload,
        records_path=records_path,
        records_dict_values=records_dict_values,
        explode_path=explode_path,
        extra_fields=extra_fields,
    )
    return records


def extract_response_known_time(
    resp: httpx.Response,
    payload: object | None,
    *,
    known_time_json_path: str | None = None,
    use_http_last_modified: bool = False,
) -> datetime | None:
    """Extract upstream archive publication timestamp when available."""
    if known_time_json_path and payload is not None:
        raw_kt = walk_json_path(payload, known_time_json_path)
        parsed = parse_flexible_datetime(raw_kt)
        if parsed is not None:
            return ensure_utc(parsed)
    if use_http_last_modified:
        lm = str(resp.headers.get("last-modified") or "").strip()
        if lm:
            parsed_lm = parse_flexible_datetime(lm)
            if parsed_lm is not None:
                return ensure_utc(parsed_lm)
    return None


def parse_json_response(resp: httpx.Response) -> object:
    """Decode JSON response safely with clear error on malformed payload."""
    try:
        return cast("object", resp.json())
    except json.JSONDecodeError as exc:
        raise ValueError(f"Malformed JSON payload from {resp.url}: {exc}") from exc
