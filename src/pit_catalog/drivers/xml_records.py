"""Generic HTTP or ZIP-archived XML record extraction driver using stdlib ElementTree."""

from __future__ import annotations

import io
import re
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Mapping
from datetime import datetime

import httpx

from pit_catalog.drivers.common import RawDriverBatch, driver_http_request, select_zip_members
from pit_catalog.drivers.contract import parse_flexible_datetime
from pit_catalog.drivers.spec import DeclarativeDatasetSpec


def _local_tag(tag: str) -> str:
    """Strip optional XML namespace prefix in Clark notation '{ns}tag' -> 'tag'."""
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _find_record_elements(root: ET.Element, records_path: str | None) -> list[ET.Element]:
    if not records_path:
        return list(root)
    nodes: list[ET.Element] = [root]
    for step in (p.strip() for p in records_path.split("/") if p.strip()):
        nodes = [ch for n in nodes for ch in list(n) if _local_tag(ch.tag) == step]
    return nodes


def _extract_xml_known_time(root: ET.Element, path: str | None) -> datetime | None:
    if not path:
        return None
    steps = [p.strip() for p in re.split(r"[./]", path) if p.strip()]
    if not steps:
        return None
    cur: ET.Element | None = root
    for idx, step in enumerate(steps):
        if cur is None:
            return None
        if step.startswith("@") and idx == len(steps) - 1:
            attr_name = step[1:]
            for k, v in cur.attrib.items():
                if _local_tag(k) == attr_name:
                    return parse_flexible_datetime(v.strip())
            return None
        match = next((ch for ch in list(cur) if _local_tag(ch.tag) == step), None)
        cur = match
    if cur is None:
        return None
    txt = "".join(cur.itertext()).strip()
    return parse_flexible_datetime(txt) if txt else None


def _elem_to_dict(elem: ET.Element, extra_fields: Mapping[str, object]) -> dict[str, object]:
    rec: dict[str, object] = {_local_tag(k): v.strip() for k, v in elem.attrib.items()}
    grouped: dict[str, list[str]] = {}
    for child in list(elem):
        key = _local_tag(child.tag)
        txt = "".join(child.itertext()).strip()
        grouped.setdefault(key, []).append(txt)
    for key, vals in grouped.items():
        non_empty = [v for v in vals if v]
        if non_empty:
            rec[key] = non_empty[0] if len(non_empty) == 1 else "; ".join(non_empty)
        elif key not in rec:
            rec[key] = ""
    if extra_fields:
        rec.update(extra_fields)
    return rec


def _parse_xml_bytes(
    raw_bytes: bytes,
    *,
    records_path: str | None,
    known_time_json_path: str | None,
    source_url: str,
    extra_fields: Mapping[str, object],
) -> tuple[list[dict[str, object]], datetime | None]:
    if not raw_bytes or not raw_bytes.strip():
        raise ValueError(f"Empty XML payload from {source_url}")
    try:
        root = ET.fromstring(raw_bytes)
    except ET.ParseError as exc:
        raise ValueError(f"Malformed XML payload from {source_url}: {exc}") from exc
    kt = _extract_xml_known_time(root, known_time_json_path)
    merged_extra = {
        **extra_fields,
        **({"$source_known_time_utc": kt} if kt is not None else {}),
    }
    records = [_elem_to_dict(el, merged_extra) for el in _find_record_elements(root, records_path)]
    return records, kt


def fetch_xml_records(spec: DeclarativeDatasetSpec, *, client: httpx.Client) -> RawDriverBatch:
    """Fetch XML records from HTTP XML or XML members inside a downloaded ZIP archive."""
    resp = driver_http_request(
        client, "GET", spec.source_url, extra_headers=spec.http_headers or None
    )
    if not resp.content:
        raise ValueError(f"Empty XML response from {spec.source_url}")

    all_records: list[dict[str, object]] = []
    notes: list[str] = []
    known_candidates: list[datetime] = []

    if spec.use_http_last_modified:
        lm = str(resp.headers.get("last-modified") or "").strip()
        lm_dt = parse_flexible_datetime(lm) if lm else None
        if lm_dt is not None:
            known_candidates.append(lm_dt)

    is_zip = bool(spec.zip_member_pattern) or resp.content[:4] == b"PK\x03\x04"
    if is_zip:
        try:
            zf = zipfile.ZipFile(io.BytesIO(resp.content))
        except zipfile.BadZipFile as exc:
            raise ValueError(f"Corrupt ZIP archive from {spec.source_url}: {exc}") from exc
        with zf:
            members = select_zip_members(
                zf.namelist(), spec.zip_member_pattern, default_suffixes=(".xml",)
            )
            if not members:
                raise ValueError(f"ZIP archive from {spec.source_url} has no matching XML members")
            for member in members:
                rows, kt = _parse_xml_bytes(
                    zf.read(member),
                    records_path=spec.records_path,
                    known_time_json_path=spec.known_time_json_path,
                    source_url=spec.source_url,
                    extra_fields={"$source_feed": member},
                )
                if kt is not None:
                    known_candidates.append(kt)
                all_records.extend(rows)
                notes.append(f"{member}:{len(rows)}")
    else:
        rows, kt = _parse_xml_bytes(
            resp.content,
            records_path=spec.records_path,
            known_time_json_path=spec.known_time_json_path,
            source_url=spec.source_url,
            extra_fields={"$source_feed": "primary"},
        )
        if kt is not None:
            known_candidates.append(kt)
        all_records.extend(rows)
        notes.append(f"xml_records:{len(rows)}")

    max_kt = max(known_candidates) if known_candidates else None
    vintage = "ARCHIVE_EXACT_TIMESTAMP" if max_kt is not None else "LIVE_OBSERVED_INGEST"
    return RawDriverBatch(
        records=all_records,
        observed_known_time_utc=max_kt,
        vintage_source=vintage,
        notes=notes,
    )
