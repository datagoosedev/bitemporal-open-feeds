"""Generic HTTP JSON array/dict-values/exploded-nested-array driver."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

import httpx

from pit_catalog.drivers.common import (
    RawDriverBatch,
    driver_http_request,
    extract_json_record_list,
    extract_response_known_time,
    parse_json_response,
)
from pit_catalog.drivers.spec import DeclarativeDatasetSpec


def _validate_json_batch_completeness(
    payload: object,
    rows: list[dict[str, object]],
    *,
    label: str,
    min_rows: int,
    explode_path: str | None,
) -> None:
    if len(rows) < min_rows:
        raise ValueError(
            f"Sub-source {label} returned {len(rows)} rows (< min_rows={min_rows})"
        )
    if explode_path is None and isinstance(payload, Mapping):
        meta = payload.get("meta")
        if isinstance(meta, Mapping):
            total_rec = meta.get("total_records")
            if (
                isinstance(total_rec, int)
                and not isinstance(total_rec, bool)
                and total_rec > 0
                and len(rows) < total_rec
            ):
                raise ValueError(
                    f"Truncated JSON payload for {label}: "
                    f"meta.total_records={total_rec} > extracted={len(rows)}"
                )


def fetch_http_json_records(
    spec: DeclarativeDatasetSpec, *, client: httpx.Client
) -> RawDriverBatch:
    """Fetch JSON records from single or multi-source endpoints with optional nested explode."""
    extra_hdr = spec.http_headers or None
    all_records: list[dict[str, object]] = []
    notes: list[str] = []
    known_candidates: list[datetime] = []

    if spec.sources:
        for src in spec.sources:
            req_method = src.http_method or spec.http_method
            req_body = src.http_json_body if src.http_json_body is not None else spec.http_json_body
            resp = driver_http_request(
                client,
                req_method,
                src.url,
                extra_headers=extra_hdr,
                json_body=req_body,
            )
            payload = parse_json_response(resp)
            kt = extract_response_known_time(
                resp,
                payload,
                known_time_json_path=src.known_time_json_path or spec.known_time_json_path,
                use_http_last_modified=spec.use_http_last_modified,
            )
            if kt is not None:
                known_candidates.append(kt)
            src_rec_path = src.records_path if src.records_path is not None else spec.records_path
            rows = extract_json_record_list(
                payload,
                records_path=src_rec_path,
                records_dict_values=(
                    src.records_dict_values
                    if src.records_dict_values is not None
                    else spec.records_dict_values
                ),
                explode_path=spec.explode_path,
                extra_fields={
                    "$source_feed": src.name,
                    **({"$source_known_time_utc": kt} if kt is not None else {}),
                },
            )
            _validate_json_batch_completeness(
                payload,
                rows,
                label=src.name,
                min_rows=src.min_rows,
                explode_path=spec.explode_path,
            )
            all_records.extend(rows)
            notes.append(f"{src.name}:{len(rows)}")
    else:
        resp = driver_http_request(
            client,
            spec.http_method,
            spec.source_url,
            extra_headers=extra_hdr,
            json_body=spec.http_json_body,
        )
        payload = parse_json_response(resp)
        kt = extract_response_known_time(
            resp,
            payload,
            known_time_json_path=spec.known_time_json_path,
            use_http_last_modified=spec.use_http_last_modified,
        )
        if kt is not None:
            known_candidates.append(kt)
        rows = extract_json_record_list(
            payload,
            records_path=spec.records_path,
            records_dict_values=spec.records_dict_values,
            explode_path=spec.explode_path,
            extra_fields={
                "$source_feed": "primary",
                **({"$source_known_time_utc": kt} if kt is not None else {}),
            },
        )
        _validate_json_batch_completeness(
            payload,
            rows,
            label=spec.dataset_id,
            min_rows=1,
            explode_path=spec.explode_path,
        )
        all_records.extend(rows)
        notes.append(f"http_json_records:{len(rows)}")

    max_kt = max(known_candidates) if known_candidates else None
    vintage = "ARCHIVE_EXACT_TIMESTAMP" if max_kt is not None else "LIVE_OBSERVED_INGEST"
    return RawDriverBatch(
        records=all_records,
        observed_known_time_utc=max_kt,
        vintage_source=vintage,
        notes=notes,
    )
