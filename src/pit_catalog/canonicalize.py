"""Shared deterministic canonicalization & inline raw_payload_json serialization."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime

from pit_catalog.contracts.base import DatasetContract
from pit_catalog.envelope import ensure_utc

VOLATILE_TRANSPORT_KEYS: frozenset[str] = frozenset(
    {
        "request_id",
        "requestid",
        "trace_id",
        "traceid",
        "generated_at",
        "generatedat",
        "fetched_at",
        "fetchedat",
        "response_time_ms",
        "took",
        "queryid",
        "query_id",
        "nextpagetoken",
        "nextpagelink",
        "_etag",
    }
)

_ISO_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})$"
)


def _norm_timestamp_str(val: str) -> str:
    txt = val.strip()
    if txt.endswith("Z"):
        txt = txt[:-1] + "+00:00"
    dt = datetime.fromisoformat(txt)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return ensure_utc(dt).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def canonicalize_value(
    value: object,
    *,
    float_precision: int = 6,
    sort_lists: bool = True,
    strip_volatile_keys: bool = True,
) -> object:
    """Recursively canonicalize dicts, lists, timestamps, dates, and floats."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        rounded = round(value, float_precision)
        return 0.0 if rounded == 0.0 else rounded
    if isinstance(value, datetime):
        return ensure_utc(value).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        if _ISO_TS_RE.match(value.strip()):
            try:
                return _norm_timestamp_str(value)
            except ValueError:
                return value.strip()
        return value
    if isinstance(value, Mapping):
        cleaned: dict[str, object] = {}
        for k_raw, v_raw in sorted(value.items(), key=lambda kv: str(kv[0])):
            k = str(k_raw)
            if strip_volatile_keys and k.lower() in VOLATILE_TRANSPORT_KEYS:
                continue
            cleaned[k] = canonicalize_value(
                v_raw,
                float_precision=float_precision,
                sort_lists=sort_lists,
                strip_volatile_keys=strip_volatile_keys,
            )
        return cleaned
    if isinstance(value, (list, tuple)):
        items = [
            canonicalize_value(
                elem,
                float_precision=float_precision,
                sort_lists=sort_lists,
                strip_volatile_keys=strip_volatile_keys,
            )
            for elem in value
        ]
        if sort_lists:
            items.sort(
                key=lambda elem: json.dumps(elem, separators=(",", ":"), sort_keys=True)
            )
        return items
    return str(value)


def serialize_raw_payload_json(raw_record: object) -> str:
    """Serialize an unstripped upstream record deterministically without dropping keys."""
    canon = canonicalize_value(
        raw_record,
        float_precision=6,
        sort_lists=False,
        strip_volatile_keys=False,
    )
    return json.dumps(canon, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def canonicalize_candidate_for_diff(
    row: dict[str, object],
    contract: DatasetContract,
) -> None:
    """Normalize floats & UTC timestamps in-place on Silver row before diff/hash comparison."""
    for field in contract.arrow_schema:
        name = field.name
        if name not in row or row[name] is None:
            continue
        val = row[name]
        if name == "raw_payload_json" and not isinstance(val, str):
            row[name] = serialize_raw_payload_json(val)
        elif isinstance(val, float) and math.isfinite(val):
            rounded = round(val, 4 if "price" in name or "_mw" in name else 6)
            row[name] = 0.0 if rounded == 0.0 else rounded
        elif isinstance(val, datetime):
            row[name] = ensure_utc(val)
