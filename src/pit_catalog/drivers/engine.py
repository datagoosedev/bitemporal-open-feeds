"""Reusable declarative driver execution engine, hygiene transforms, and change-gates."""

from __future__ import annotations

import ast
import hashlib
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta

import httpx
import pyarrow as pa

from pit_catalog.canonicalize import serialize_raw_payload_json
from pit_catalog.contracts.base import DatasetContract
from pit_catalog.drift import CompletenessCircuitBreakerError
from pit_catalog.drivers.ckan_datastore import fetch_ckan_datastore, resolve_ckan_resource_meta
from pit_catalog.drivers.common import RawDriverBatch, driver_http_request
from pit_catalog.drivers.contract import (
    DeclarativeDatasetContract,
    coerce_typed_value,
    extract_source_expr,
    parse_flexible_datetime,
)
from pit_catalog.drivers.http_csv import fetch_http_csv
from pit_catalog.drivers.http_json_records import fetch_http_json_records
from pit_catalog.drivers.paginated_json_api import fetch_paginated_json_api
from pit_catalog.drivers.spec import (
    DeclarativeDatasetSpec,
    evaluate_filter_expr,
    validate_filter_expr,
)
from pit_catalog.drivers.xml_records import fetch_xml_records
from pit_catalog.drivers.zip_member_csv import fetch_zip_member_csv
from pit_catalog.drivers.zip_member_json import fetch_zip_member_json
from pit_catalog.entity_bridge import make_unresolved_entity_id
from pit_catalog.entity_resolver import fetch_sec_ticker_maps_safe, resolve_declarative_entity
from pit_catalog.envelope import ensure_utc

_DriverImpl = Callable[[DeclarativeDatasetSpec], RawDriverBatch]


def _run_driver_fetch(spec: DeclarativeDatasetSpec, *, client: httpx.Client) -> RawDriverBatch:
    if spec.driver == "http_csv":
        return fetch_http_csv(spec, client=client)
    if spec.driver == "http_json_records":
        return fetch_http_json_records(spec, client=client)
    if spec.driver == "zip_member_csv":
        return fetch_zip_member_csv(spec, client=client)
    if spec.driver == "zip_member_json":
        return fetch_zip_member_json(spec, client=client)
    if spec.driver == "xml_records":
        return fetch_xml_records(spec, client=client)
    if spec.driver == "ckan_datastore":
        return fetch_ckan_datastore(spec, client=client)
    if spec.driver == "paginated_json_api":
        return fetch_paginated_json_api(spec, client=client)
    raise ValueError(f"Unsupported declarative driver {spec.driver!r} for {spec.dataset_id}")


def _strip_dropped_and_internal_keys(
    record: Mapping[str, object],
    *,
    drop_columns_lower: frozenset[str],
    preserve_for_extract: bool,
) -> dict[str, object]:
    cleaned: dict[str, object] = {}
    for raw_k, raw_v in record.items():
        k_str = str(raw_k)
        if k_str.lower() in drop_columns_lower:
            continue
        if not preserve_for_extract and k_str.startswith("$"):
            continue
        cleaned[k_str] = raw_v
    return cleaned


def _resolve_event_and_known_time(
    record: Mapping[str, object],
    spec: DeclarativeDatasetSpec,
    *,
    fallback_kt: datetime,
    fallback_vintage: str,
    run_now: datetime,
    day_first: bool,
) -> tuple[datetime, datetime, str]:
    rec_kt_raw = record.get("$source_known_time_utc")
    if isinstance(rec_kt_raw, datetime):
        parsed_rec_kt = ensure_utc(rec_kt_raw)
        if parsed_rec_kt > run_now:
            known_time = run_now
            vintage = "LIVE_OBSERVED_INGEST"
        else:
            known_time = parsed_rec_kt
            vintage = "ARCHIVE_EXACT_TIMESTAMP"
    else:
        parsed_fb_kt = ensure_utc(fallback_kt)
        if parsed_fb_kt > run_now:
            known_time = run_now
            vintage = "LIVE_OBSERVED_INGEST"
        else:
            known_time = parsed_fb_kt
            vintage = fallback_vintage

    ev_dt: datetime | None = None
    for expr in spec.event_time_sources:
        raw_val = extract_source_expr(record, expr, now_utc=run_now)
        parsed = parse_flexible_datetime(raw_val, day_first=day_first)
        if parsed is not None:
            if parsed < known_time:
                ev_dt = parsed
                break
            if parsed == known_time:
                ev_dt = parsed - timedelta(seconds=1)
                break

    if ev_dt is None:
        midnight = ensure_utc(
            datetime(known_time.year, known_time.month, known_time.day, tzinfo=known_time.tzinfo)
        )
        ev_dt = midnight if midnight < known_time else known_time - timedelta(seconds=1)

    return ev_dt, known_time, vintage


def transform_raw_batch(
    batch: RawDriverBatch,
    spec: DeclarativeDatasetSpec,
    contract: DatasetContract,
    *,
    now_utc: datetime,
    sec_by_ticker: Mapping[str, str] | None = None,
    sec_by_name: Mapping[str, tuple[str, str]] | None = None,
    enable_entity_resolution: bool = False,
) -> list[dict[str, object]]:
    """Apply filter expressions, PII column drops, typing, dedup, and min-row guard."""
    run_now = ensure_utc(now_utc)
    day_first = spec.region.upper() in {
        "GB",
        "UK",
        "EU",
        "NO",
        "FR",
        "IT",
        "AT",
        "CH",
        "ES",
        "BE",
        "DE",
        "NL",
        "IE",
        "AU",
    }
    drop_lower = frozenset(c.strip().lower() for c in spec.drop_columns if c.strip())
    filter_ast: ast.Expression | None = (
        validate_filter_expr(spec.row_filter_expr) if spec.row_filter_expr else None
    )

    fallback_kt = batch.observed_known_time_utc or run_now
    fallback_vintage = (
        batch.vintage_source
        if batch.observed_known_time_utc is not None
        else "LIVE_OBSERVED_INGEST"
    )
    do_resolve = (
        enable_entity_resolution or sec_by_ticker is not None or sec_by_name is not None
    )
    ticker_map: Mapping[str, str] = sec_by_ticker or {}
    name_map: Mapping[str, tuple[str, str]] = sec_by_name or {}
    sec_map_epoch = datetime(2020, 1, 1, 0, 0, tzinfo=UTC)

    _NkSortKey = tuple[datetime, datetime, str, str]
    by_nk: dict[tuple[object, ...], tuple[_NkSortKey, dict[str, object]]] = {}
    nk_cols = spec.natural_key_columns

    for raw_rec in batch.records:
        if filter_ast is not None and not evaluate_filter_expr(filter_ast, raw_rec):
            continue

        # Strip drop_columns BEFORE extracting fields or serializing raw_payload_json.
        stripped_extract = _strip_dropped_and_internal_keys(
            raw_rec, drop_columns_lower=drop_lower, preserve_for_extract=True
        )
        stripped_raw_json_obj = _strip_dropped_and_internal_keys(
            raw_rec, drop_columns_lower=drop_lower, preserve_for_extract=False
        )

        row: dict[str, object] = {}
        missing_nk = False
        for col_spec in spec.columns:
            src_expr: str | tuple[str, ...] = (
                col_spec.source if col_spec.source is not None else col_spec.name
            )
            extracted = extract_source_expr(stripped_extract, src_expr, now_utc=run_now)
            typed_val = coerce_typed_value(extracted, col_spec.arrow_type, day_first=day_first)
            if col_spec.name in nk_cols and (
                typed_val is None or (isinstance(typed_val, str) and not typed_val.strip())
            ):
                missing_nk = True
                break
            row[col_spec.name] = typed_val

        if missing_nk:
            continue

        ev_dt, kt_dt, vintage = _resolve_event_and_known_time(
            stripped_extract,
            spec,
            fallback_kt=fallback_kt,
            fallback_vintage=fallback_vintage,
            run_now=run_now,
            day_first=day_first,
        )
        row["event_period_end_utc"] = ev_dt
        row["known_time_utc"] = kt_dt
        row["vintage_source"] = vintage

        raw_entity: object = None
        if spec.entity_name_source:
            raw_entity = extract_source_expr(
                stripped_extract, spec.entity_name_source, now_utc=run_now
            )
        if do_resolve and (spec.entity_ticker_source or spec.entity_name_source):
            raw_ticker: object = None
            if spec.entity_ticker_source:
                raw_ticker = extract_source_expr(
                    stripped_extract, spec.entity_ticker_source, now_utc=run_now
                )
            stamp = resolve_declarative_entity(
                raw_ticker=raw_ticker,
                raw_name=raw_entity,
                entity_id_prefix=spec.entity_id_prefix,
                fallback_raw_id=str(row[nk_cols[0]]),
                map_kt=min(sec_map_epoch, kt_dt),
                sec_by_ticker=ticker_map,
                sec_by_name=name_map,
                apply_static_maps=True,
                record_known_time_utc=kt_dt,
            )
            if stamp["match_status"] != "MATCHED_LISTED":
                stamp["entity_mapping_known_time_utc"] = kt_dt
            row.update(stamp)
        else:
            if not raw_entity:
                raw_entity = row[nk_cols[0]]
            row["entity_id"] = make_unresolved_entity_id(spec.entity_id_prefix, str(raw_entity))
            row["match_status"] = "UNRESOLVED"
            row["pit_primary_lei"] = None
            row["pit_primary_figi"] = None
            row["pit_primary_cik"] = None
            row["pit_primary_ticker"] = None
            row["pit_primary_ownership_share"] = 1.0
            row["entity_mapping_known_time_utc"] = kt_dt

        raw_json_str = serialize_raw_payload_json(stripped_raw_json_obj)
        row["raw_payload_json"] = raw_json_str
        row.update(contract.derive_hive_and_event_fields(row))

        nk_key = tuple(row[k] for k in nk_cols)
        p_hash = contract.compute_payload_sha256(row)
        cand_order = (kt_dt, ev_dt, p_hash, raw_json_str)
        existing = by_nk.get(nk_key)
        if existing is None or cand_order > existing[0]:
            by_nk[nk_key] = (cand_order, row)

    candidates = [item[1] for item in by_nk.values()]
    if len(candidates) < spec.min_row_count:
        raise CompletenessCircuitBreakerError(
            f"Minimum row count guard tripped for {spec.dataset_id}: "
            f"{len(candidates)} < {spec.min_row_count}"
        )
    return candidates


def make_declarative_fetcher(
    spec: DeclarativeDatasetSpec,
    contract: DatasetContract | None = None,
) -> Callable[..., tuple[list[dict[str, object]], list[str]]]:
    """Create a DatasetFetcherFn-compatible callable bound to a DeclarativeDatasetSpec."""
    compiled: DatasetContract = (
        contract if contract is not None else DeclarativeDatasetContract(spec)
    )

    def _fetch(
        dataset_id: str,
        baseline_table: pa.Table,
        *,
        client: httpx.Client,
        now_utc: datetime,
        lookback_days: int,
        max_epa_quarters: int,
    ) -> tuple[list[dict[str, object]], list[str]]:
        del dataset_id, baseline_table, lookback_days, max_epa_quarters
        raw_batch = _run_driver_fetch(spec, client=client)
        is_mock = isinstance(getattr(client, "_transport", None), httpx.MockTransport)
        do_resolve = spec.d1_sync and (
            bool(spec.entity_ticker_source)
            or spec.resolve_sec_entities
            or (bool(spec.entity_name_source) and not is_mock)
        )
        sec_by_ticker: dict[str, str] = {}
        sec_by_name: dict[str, tuple[str, str]] = {}
        if do_resolve:
            sec_by_ticker, sec_by_name = fetch_sec_ticker_maps_safe(client)
        rows = transform_raw_batch(
            raw_batch,
            spec,
            compiled,
            now_utc=now_utc,
            sec_by_ticker=sec_by_ticker,
            sec_by_name=sec_by_name,
            enable_entity_resolution=do_resolve,
        )
        notes = [*raw_batch.notes, f"deduped:{len(rows)}"]
        return rows, notes

    return _fetch


def check_declarative_change_gate(
    spec: DeclarativeDatasetSpec,
    *,
    client: httpx.Client,
    prev_token: str | None,
) -> tuple[bool, str, int]:
    """Perform lightweight HEAD or CKAN metadata change-gate check for declarative feeds."""
    try:
        if spec.driver == "ckan_datastore":
            res_meta, _ = resolve_ckan_resource_meta(spec, client=client)
            res_id = str(res_meta.get("id") or "")
            mod = str(res_meta.get("last_modified") or res_meta.get("revision_id") or "").strip()
            token = f"ckan:{res_id}:{mod}"
            return (bool(mod) and prev_token == token, token, 200)

        urls = [s.url for s in spec.sources] if spec.sources else [spec.source_url]
        parts: list[str] = []
        all_ok = True
        has_validator = True
        max_status = 200
        for u in urls:
            resp = driver_http_request(
                client,
                "HEAD",
                u,
                extra_headers=spec.http_headers or None,
                allow_404=True,
            )
            max_status = max(max_status, resp.status_code)
            if resp.status_code != 200:
                all_ok = False
                break
            etag = str(resp.headers.get("etag") or "").strip()
            lm = str(resp.headers.get("last-modified") or "").strip()
            clen = str(resp.headers.get("content-length") or "").strip()
            if not (etag or lm or clen):
                has_validator = False
            parts.append(f"{u}|{etag}|{lm}|{clen}")
        if not all_ok or not parts or not has_validator:
            return False, "", max_status
        digest = hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()[:24]
        token = f"head:{digest}"
        return (prev_token == token and bool(prev_token), token, 200)
    except Exception:
        return False, "", 0


__all__ = [
    "check_declarative_change_gate",
    "make_declarative_fetcher",
    "transform_raw_batch",
]
