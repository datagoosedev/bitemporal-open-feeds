"""Generic paginated JSON REST API driver (offset/limit, page number, or cursor)."""

from __future__ import annotations

import re
from datetime import datetime
from urllib.parse import parse_qsl, urlsplit, urlunsplit

import httpx

from pit_catalog.drivers.common import (
    RawDriverBatch,
    driver_http_request,
    extract_json_record_list_with_count,
    extract_response_known_time,
    parse_json_response,
    walk_json_path,
)
from pit_catalog.drivers.spec import DeclarativeDatasetSpec, PaginationSpec

_HTTP_LINK_NEXT_RE = re.compile(r'<([^>]+)>\s*;\s*rel="next"', re.IGNORECASE)


def fetch_paginated_json_api(
    spec: DeclarativeDatasetSpec,
    *,
    client: httpx.Client,
) -> RawDriverBatch:
    """Paginate across JSON API pages using offset, page number, cursor, or Link header mode."""
    pag = spec.pagination or PaginationSpec()
    extra_hdr = spec.http_headers or None
    all_records: list[dict[str, object]] = []
    notes: list[str] = []
    known_candidates: list[datetime] = []

    parts = urlsplit(spec.source_url)
    base_url = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
    base_params: dict[str, str | int | float] = dict(
        parse_qsl(parts.query, keep_blank_values=True)
    )

    use_link_header = pag.mode == "cursor" and pag.next_cursor_path == "$http_link_next"
    next_url: str | None = None
    cursor: str | None = None
    offset = 0
    page_num = 1

    exhausted = False
    for page_idx in range(pag.max_pages):
        if use_link_header and next_url is not None:
            resp = driver_http_request(
                client,
                "GET",
                next_url,
                params=None,
                extra_headers=extra_hdr,
                allow_404=True,
            )
        else:
            if spec.http_method == "POST":
                body: dict[str, object] = dict(spec.http_json_body or {})
                if pag.mode == "offset_limit":
                    body[pag.limit_param] = pag.page_size
                    body[pag.offset_param] = offset
                elif pag.mode == "page_number":
                    body[pag.limit_param] = pag.page_size
                    body[pag.page_param] = page_num
                elif pag.mode == "cursor":
                    body[pag.limit_param] = pag.page_size
                    if cursor is not None and not use_link_header:
                        body[pag.cursor_param] = cursor
                resp = driver_http_request(
                    client,
                    "POST",
                    base_url,
                    params=base_params or None,
                    extra_headers=extra_hdr,
                    json_body=body,
                    allow_404=(page_idx > 0),
                )
            else:
                params: dict[str, str | int | float] = dict(base_params)
                if pag.mode == "offset_limit":
                    params[pag.limit_param] = pag.page_size
                    params[pag.offset_param] = offset
                elif pag.mode == "page_number":
                    params[pag.limit_param] = pag.page_size
                    params[pag.page_param] = page_num
                elif pag.mode == "cursor":
                    params[pag.limit_param] = pag.page_size
                    if cursor is not None and not use_link_header:
                        params[pag.cursor_param] = cursor

                resp = driver_http_request(
                    client,
                    "GET",
                    base_url,
                    params=params,
                    extra_headers=extra_hdr,
                    allow_404=(page_idx > 0),
                )
        if page_idx > 0 and resp.status_code == 404:
            notes.append(f"paginated_stop_404_page:{page_idx + 1}")
            exhausted = True
            break
        payload = parse_json_response(resp)
        kt = extract_response_known_time(
            resp,
            payload,
            known_time_json_path=spec.known_time_json_path,
            use_http_last_modified=spec.use_http_last_modified,
        )
        if kt is not None:
            known_candidates.append(kt)

        batch, raw_count = extract_json_record_list_with_count(
            payload,
            records_path=spec.records_path,
            records_dict_values=spec.records_dict_values,
            explode_path=spec.explode_path,
            extra_fields={"$source_feed": "api"},
        )
        if raw_count == 0:
            exhausted = True
            break
        all_records.extend(batch)

        if pag.mode == "cursor":
            if use_link_header:
                m = _HTTP_LINK_NEXT_RE.search(str(resp.headers.get("link") or ""))
                nxt = m.group(1).strip() if m is not None else ""
                if not nxt or nxt == next_url:
                    exhausted = True
                    break
                next_url = nxt
            else:
                next_tok = (
                    walk_json_path(payload, pag.next_cursor_path) if pag.next_cursor_path else None
                )
                if not next_tok or str(next_tok) == cursor:
                    exhausted = True
                    break
                cursor = str(next_tok)
        elif pag.mode == "page_number":
            if raw_count < pag.page_size:
                exhausted = True
                break
            page_num += 1
        else:
            if raw_count < pag.page_size:
                exhausted = True
                break
            offset += raw_count

    if not exhausted and not pag.allow_max_pages_stop:
        raise RuntimeError(
            f"Pagination truncated at max_pages={pag.max_pages} for {spec.dataset_id}"
        )

    notes.append(f"paginated_json_api:{len(all_records)}")
    max_kt = max(known_candidates) if known_candidates else None
    vintage = "ARCHIVE_EXACT_TIMESTAMP" if max_kt is not None else "LIVE_OBSERVED_INGEST"
    return RawDriverBatch(
        records=all_records,
        observed_known_time_utc=max_kt,
        vintage_source=vintage,
        notes=notes,
    )
