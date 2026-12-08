"""Generic ZIP-archived JSON member driver."""

from __future__ import annotations

import io
import json
import zipfile
from datetime import datetime

import httpx

from pit_catalog.drivers.common import (
    RawDriverBatch,
    driver_http_request,
    extract_json_record_list,
    extract_response_known_time,
    select_zip_members,
)
from pit_catalog.drivers.spec import DeclarativeDatasetSpec


def fetch_zip_member_json(spec: DeclarativeDatasetSpec, *, client: httpx.Client) -> RawDriverBatch:
    """Download a ZIP archive and extract JSON records from matching archive members."""
    resp = driver_http_request(
        client, "GET", spec.source_url, extra_headers=spec.http_headers or None
    )
    if not resp.content:
        raise ValueError(f"Empty ZIP archive from {spec.source_url}")
    try:
        zf = zipfile.ZipFile(io.BytesIO(resp.content))
    except zipfile.BadZipFile as exc:
        raise ValueError(f"Corrupt ZIP archive from {spec.source_url}: {exc}") from exc

    all_records: list[dict[str, object]] = []
    notes: list[str] = []
    known_candidates: list[datetime] = []

    with zf:
        members = select_zip_members(
            zf.namelist(), spec.zip_member_pattern, default_suffixes=(".json",)
        )
        if not members:
            raise ValueError(f"ZIP archive from {spec.source_url} has no matching JSON members")
        for member in members:
            raw_text = zf.read(member).decode(spec.encoding or "utf-8", errors="replace")
            try:
                payload = json.loads(raw_text)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Malformed JSON payload in ZIP member {member!r} from {spec.source_url}: {exc}"
                ) from exc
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
                    "$source_feed": member,
                    **({"$source_known_time_utc": kt} if kt is not None else {}),
                },
            )
            all_records.extend(rows)
            notes.append(f"{member}:{len(rows)}")

    max_kt = max(known_candidates) if known_candidates else None
    vintage = "ARCHIVE_EXACT_TIMESTAMP" if max_kt is not None else "LIVE_OBSERVED_INGEST"
    return RawDriverBatch(
        records=all_records,
        observed_known_time_utc=max_kt,
        vintage_source=vintage,
        notes=notes,
    )
