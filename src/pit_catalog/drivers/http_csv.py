"""Generic HTTP delimited CSV/TSV/pipe driver."""

from __future__ import annotations

import httpx

from pit_catalog.drivers.common import RawDriverBatch, driver_http_request, parse_csv_bytes
from pit_catalog.drivers.contract import parse_flexible_datetime
from pit_catalog.drivers.spec import DeclarativeDatasetSpec


def fetch_http_csv(spec: DeclarativeDatasetSpec, *, client: httpx.Client) -> RawDriverBatch:
    """Fetch CSV/delimited flat file over HTTP(S) with configurable encoding & header trimming."""
    extra_hdr = spec.http_headers or None
    targets = spec.sources or ()
    csv_hdrs = spec.csv_headers or None
    drop_lower = frozenset(c.strip().lower() for c in spec.drop_columns if c.strip())
    records: list[dict[str, object]] = []
    notes: list[str] = []
    known_dt = None

    if targets:
        src_kts = []
        for src in targets:
            resp = driver_http_request(client, "GET", src.url, extra_headers=extra_hdr)
            src_extra: dict[str, object] = {"$source_feed": src.name}
            if spec.use_http_last_modified:
                lm = str(resp.headers.get("last-modified") or "").strip()
                parsed_lm = parse_flexible_datetime(lm) if lm else None
                if parsed_lm is not None:
                    src_extra["$source_known_time_utc"] = parsed_lm
                    src_kts.append(parsed_lm)
            batch_rows = parse_csv_bytes(
                resp.content,
                encoding=spec.encoding,
                delimiter=spec.delimiter,
                strip_header_whitespace=spec.strip_header_whitespace,
                skip_rows=spec.skip_rows,
                csv_headers=csv_hdrs,
                drop_columns_lower=drop_lower,
                extra_fields=src_extra,
            )
            if len(batch_rows) < src.min_rows:
                raise ValueError(
                    f"CSV sub-source {src.name} returned {len(batch_rows)} rows "
                    f"(< min_rows={src.min_rows})"
                )
            records.extend(batch_rows)
            notes.append(f"{src.name}:{len(batch_rows)}")
        if src_kts:
            known_dt = max(src_kts)
    else:
        resp = driver_http_request(client, "GET", spec.source_url, extra_headers=extra_hdr)
        records = parse_csv_bytes(
            resp.content,
            encoding=spec.encoding,
            delimiter=spec.delimiter,
            strip_header_whitespace=spec.strip_header_whitespace,
            skip_rows=spec.skip_rows,
            csv_headers=csv_hdrs,
            drop_columns_lower=drop_lower,
            extra_fields={"$source_feed": "primary"},
        )
        if spec.use_http_last_modified:
            lm = str(resp.headers.get("last-modified") or "").strip()
            known_dt = parse_flexible_datetime(lm) if lm else None
        notes.append(f"http_csv:{len(records)}")

    vintage = "ARCHIVE_EXACT_TIMESTAMP" if known_dt is not None else "LIVE_OBSERVED_INGEST"
    return RawDriverBatch(
        records=records,
        observed_known_time_utc=known_dt,
        vintage_source=vintage,
        notes=notes,
    )
