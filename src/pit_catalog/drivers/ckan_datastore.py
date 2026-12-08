"""Generic CKAN DataStore / CSV resource driver."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import cast

import httpx

from pit_catalog.drivers.common import (
    RawDriverBatch,
    driver_http_request,
    parse_csv_bytes,
    parse_json_response,
)
from pit_catalog.drivers.contract import parse_flexible_datetime
from pit_catalog.drivers.spec import DeclarativeDatasetSpec


def resolve_ckan_resource_meta(
    spec: DeclarativeDatasetSpec, *, client: httpx.Client
) -> tuple[dict[str, object], datetime | None]:
    """Query CKAN package_show to discover resource URL, datastore status, and modified time."""
    base = (spec.ckan_api_base or "").rstrip("/")
    pkg_id = spec.ckan_package_id or ""
    pkg_url = f"{base}/api/3/action/package_show"
    resp = driver_http_request(
        client,
        "GET",
        pkg_url,
        params={"id": pkg_id},
        extra_headers=spec.http_headers or None,
    )
    doc = parse_json_response(resp)
    if not isinstance(doc, Mapping) or not doc.get("success"):
        raise ValueError(f"CKAN package_show failed for {pkg_id!r}")
    result = cast("Mapping[str, object]", doc.get("result") or {})
    resources = cast("list[Mapping[str, object]]", result.get("resources") or [])
    if not resources:
        raise ValueError(f"CKAN package {pkg_id!r} contains 0 resources")

    chosen: Mapping[str, object] | None = None
    if spec.ckan_resource_id:
        for res in resources:
            if str(res.get("id") or "") == spec.ckan_resource_id:
                chosen = res
                break
    if chosen is None:
        chosen = next(
            (r for r in resources if str(r.get("format") or "").upper() == "CSV"),
            resources[0],
        )

    mod_raw = chosen.get("last_modified") or result.get("metadata_modified")
    known_dt = parse_flexible_datetime(mod_raw) if spec.use_http_last_modified else None
    return dict(chosen), known_dt


def fetch_ckan_datastore(spec: DeclarativeDatasetSpec, *, client: httpx.Client) -> RawDriverBatch:
    """Fetch records via CKAN CSV resource or paginated datastore_search API."""
    resource, known_dt = resolve_ckan_resource_meta(spec, client=client)
    res_id = str(resource.get("id") or spec.ckan_resource_id or "")
    csv_url = str(resource.get("url") or "").strip()
    datastore_active = bool(resource.get("datastore_active"))
    base = (spec.ckan_api_base or "").rstrip("/")
    notes: list[str] = []

    if spec.ckan_prefer_csv or not datastore_active:
        if not csv_url:
            raise ValueError(f"CKAN resource {res_id!r} missing download url")
        resp = driver_http_request(client, "GET", csv_url, extra_headers=spec.http_headers or None)
        records = parse_csv_bytes(
            resp.content,
            encoding=spec.encoding,
            delimiter=spec.delimiter,
            strip_header_whitespace=spec.strip_header_whitespace,
            extra_fields={"$source_feed": res_id},
        )
        notes.append(f"ckan_csv:{res_id}:{len(records)}")
    else:
        ds_url = f"{base}/api/3/action/datastore_search"
        page_size = spec.pagination.page_size if spec.pagination else 1000
        max_pages = spec.pagination.max_pages if spec.pagination else 100
        records = []
        offset = 0
        exhausted = False
        for _ in range(max_pages):
            resp = driver_http_request(
                client,
                "GET",
                ds_url,
                params={"resource_id": res_id, "limit": page_size, "offset": offset},
                extra_headers=spec.http_headers or None,
            )
            doc = parse_json_response(resp)
            if not isinstance(doc, Mapping) or not doc.get("success"):
                raise ValueError(f"CKAN datastore_search failed for resource {res_id!r}")
            res_obj = cast("Mapping[str, object]", doc.get("result") or {})
            raw_recs = cast("list[Mapping[str, object]]", res_obj.get("records") or [])
            if not raw_recs:
                exhausted = True
                break
            for r in raw_recs:
                cleaned: dict[str, object] = {}
                for k, v in r.items():
                    key_name = k.strip() if spec.strip_header_whitespace else k
                    if spec.strip_header_whitespace and isinstance(v, str):
                        cleaned[key_name] = v.strip()
                    else:
                        cleaned[key_name] = v
                cleaned["$source_feed"] = res_id
                records.append(cleaned)
            offset += len(raw_recs)
            total_raw = res_obj.get("total")
            is_int_total = isinstance(total_raw, int) and not isinstance(total_raw, bool)
            if len(raw_recs) < page_size or (is_int_total and offset >= cast("int", total_raw)):
                exhausted = True
                break
        if not exhausted:
            raise RuntimeError(
                f"CKAN datastore_search truncated at max_pages={max_pages} for {spec.dataset_id}"
            )
        notes.append(f"ckan_datastore:{res_id}:{len(records)}")

    vintage = "ARCHIVE_EXACT_TIMESTAMP" if known_dt is not None else "LIVE_OBSERVED_INGEST"
    return RawDriverBatch(
        records=records,
        observed_known_time_utc=known_dt,
        vintage_source=vintage,
        notes=notes,
    )
