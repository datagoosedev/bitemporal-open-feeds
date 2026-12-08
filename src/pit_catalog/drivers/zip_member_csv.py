"""Generic ZIP-archived CSV/delimited member driver."""

from __future__ import annotations

import io
import zipfile

import httpx

from pit_catalog.drivers.common import (
    RawDriverBatch,
    driver_http_request,
    parse_csv_bytes,
    select_zip_members,
)
from pit_catalog.drivers.contract import parse_flexible_datetime
from pit_catalog.drivers.spec import DeclarativeDatasetSpec


def fetch_zip_member_csv(spec: DeclarativeDatasetSpec, *, client: httpx.Client) -> RawDriverBatch:
    """Download a ZIP bundle and parse matching CSV/text members."""
    resp = driver_http_request(
        client, "GET", spec.source_url, extra_headers=spec.http_headers or None
    )
    if not resp.content:
        raise ValueError(f"Empty ZIP archive from {spec.source_url}")
    try:
        zf = zipfile.ZipFile(io.BytesIO(resp.content))
    except zipfile.BadZipFile as exc:
        raise ValueError(f"Corrupt ZIP archive from {spec.source_url}: {exc}") from exc

    csv_hdrs = spec.csv_headers or None
    drop_lower = frozenset(c.strip().lower() for c in spec.drop_columns if c.strip())
    records: list[dict[str, object]] = []
    notes: list[str] = []
    with zf:
        members = select_zip_members(
            zf.namelist(), spec.zip_member_pattern, default_suffixes=(".csv", ".txt", ".tsv")
        )
        if not members:
            raise ValueError(f"ZIP archive from {spec.source_url} has no matching CSV members")
        for member in members:
            raw_bytes = zf.read(member)
            rows = parse_csv_bytes(
                raw_bytes,
                encoding=spec.encoding,
                delimiter=spec.delimiter,
                strip_header_whitespace=spec.strip_header_whitespace,
                skip_rows=spec.skip_rows,
                csv_headers=csv_hdrs,
                drop_columns_lower=drop_lower,
                extra_fields={"$source_feed": member},
            )
            records.extend(rows)
            notes.append(f"{member}:{len(rows)}")

    known_dt = None
    if spec.use_http_last_modified:
        lm = str(resp.headers.get("last-modified") or "").strip()
        known_dt = parse_flexible_datetime(lm) if lm else None
    vintage = "ARCHIVE_EXACT_TIMESTAMP" if known_dt is not None else "LIVE_OBSERVED_INGEST"
    return RawDriverBatch(
        records=records,
        observed_known_time_utc=known_dt,
        vintage_source=vintage,
        notes=notes,
    )
