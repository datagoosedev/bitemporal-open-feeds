"""Bitemporal 18-column entity_ownership_pit bridge and deterministic fallback resolver."""

from __future__ import annotations

import math
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import cast

import pyarrow as pa

from pit_catalog.envelope import (
    UTC_TIMESTAMP_MS,
    VALID_MATCH_STATUSES,
    MatchStatus,
    ensure_utc,
)

VALID_SECURITY_STATUSES: frozenset[str] = frozenset(
    {"ACTIVE", "DELISTED", "ACQUIRED", "BANKRUPT_OTC", "NON_PUBLIC", "UNRESOLVED"}
)

ENTITY_OWNERSHIP_PIT_FIELDS: tuple[pa.Field, ...] = (
    pa.field("dataset_id", pa.string(), nullable=False),
    pa.field("raw_facility_key", pa.string(), nullable=False),
    pa.field("raw_authority_id", pa.string(), nullable=True),
    pa.field("raw_owner_name", pa.string(), nullable=False),
    pa.field("effective_start_utc", UTC_TIMESTAMP_MS, nullable=False),
    pa.field("effective_end_utc", UTC_TIMESTAMP_MS, nullable=True),
    pa.field("mapping_known_time_utc", UTC_TIMESTAMP_MS, nullable=False),
    pa.field("entity_id", pa.string(), nullable=False),
    pa.field("ultimate_parent_lei", pa.string(), nullable=True),
    pa.field("sec_cik", pa.string(), nullable=True),
    pa.field("composite_figi", pa.string(), nullable=True),
    pa.field("ticker", pa.string(), nullable=True),
    pa.field("exchange_mic", pa.string(), nullable=True),
    pa.field("security_status", pa.string(), nullable=False),
    pa.field("match_status", pa.string(), nullable=False),
    pa.field("ownership_share", pa.float32(), nullable=False),
    pa.field("evidence_source", pa.string(), nullable=False),
    pa.field("evidence_uri", pa.string(), nullable=False),
)

ENTITY_OWNERSHIP_PIT_SCHEMA: pa.Schema = cast(
    "pa.Schema", pa.schema(list(ENTITY_OWNERSHIP_PIT_FIELDS))
)

_SANITIZE_RE = re.compile(r"[^A-Z0-9]+")


def make_unresolved_entity_id(namespace: str, raw_id: str) -> str:
    """Create a deterministic non-null UNRES_* fallback ID to prevent NULL group collapse."""
    ns_clean = _SANITIZE_RE.sub("_", namespace.strip().upper()).strip("_") or "UNK"
    id_clean = _SANITIZE_RE.sub("_", raw_id.strip().upper()).strip("_") or "NONE"
    return f"UNRES_{ns_clean}_{id_clean}"


@dataclass(frozen=True, slots=True)
class EntityStamp:
    """Primary PIT entity stamp stored directly on catalog dataset rows."""

    entity_id: str
    match_status: MatchStatus
    pit_primary_lei: str | None
    pit_primary_figi: str | None
    pit_primary_cik: str | None
    pit_primary_ticker: str | None
    pit_primary_ownership_share: float
    entity_mapping_known_time_utc: datetime

    def as_row_dict(self) -> dict[str, object]:
        """Convert stamp to column dictionary matching ENTITY_STAMP_FIELDS."""
        return {
            "entity_id": self.entity_id,
            "match_status": self.match_status,
            "pit_primary_lei": self.pit_primary_lei,
            "pit_primary_figi": self.pit_primary_figi,
            "pit_primary_cik": self.pit_primary_cik,
            "pit_primary_ticker": self.pit_primary_ticker,
            "pit_primary_ownership_share": float(self.pit_primary_ownership_share),
            "entity_mapping_known_time_utc": ensure_utc(self.entity_mapping_known_time_utc),
        }


@dataclass(frozen=True, slots=True)
class EntityBridgeRecord:
    """Single bitemporal ownership record in entity_ownership_pit."""

    dataset_id: str
    raw_facility_key: str
    raw_authority_id: str | None
    raw_owner_name: str
    effective_start_utc: datetime
    effective_end_utc: datetime | None
    mapping_known_time_utc: datetime
    entity_id: str
    ultimate_parent_lei: str | None
    sec_cik: str | None
    composite_figi: str | None
    ticker: str | None
    exchange_mic: str | None
    security_status: str
    match_status: MatchStatus
    ownership_share: float
    evidence_source: str
    evidence_uri: str

    def to_dict(self) -> dict[str, object]:
        """Serialize record into dictionary conforming to ENTITY_OWNERSHIP_PIT_SCHEMA."""
        return {
            "dataset_id": self.dataset_id,
            "raw_facility_key": self.raw_facility_key,
            "raw_authority_id": self.raw_authority_id,
            "raw_owner_name": self.raw_owner_name,
            "effective_start_utc": ensure_utc(self.effective_start_utc),
            "effective_end_utc": (
                ensure_utc(self.effective_end_utc)
                if self.effective_end_utc is not None
                else None
            ),
            "mapping_known_time_utc": ensure_utc(self.mapping_known_time_utc),
            "entity_id": self.entity_id,
            "ultimate_parent_lei": self.ultimate_parent_lei,
            "sec_cik": self.sec_cik,
            "composite_figi": self.composite_figi,
            "ticker": self.ticker,
            "exchange_mic": self.exchange_mic,
            "security_status": self.security_status,
            "match_status": self.match_status,
            "ownership_share": float(self.ownership_share),
            "evidence_source": self.evidence_source,
            "evidence_uri": self.evidence_uri,
        }


def bridge_records_to_table(records: Sequence[EntityBridgeRecord]) -> pa.Table:
    """Convert EntityBridgeRecord sequence into a strictly typed 18-column Arrow Table."""
    columns: dict[str, list[object]] = {field.name: [] for field in ENTITY_OWNERSHIP_PIT_FIELDS}
    for rec in records:
        row = rec.to_dict()
        for key, value in row.items():
            columns[key].append(value)
    return cast("pa.Table", pa.table(columns, schema=ENTITY_OWNERSHIP_PIT_SCHEMA))


def _record_from_mapping(row: Mapping[str, object]) -> EntityBridgeRecord:
    raw_end = row["effective_end_utc"]
    effective_end = ensure_utc(raw_end) if isinstance(raw_end, datetime) else None
    raw_share = row["ownership_share"]
    share_val = float(raw_share) if isinstance(raw_share, (int, float)) else 0.0
    return EntityBridgeRecord(
        dataset_id=str(row["dataset_id"]),
        raw_facility_key=str(row["raw_facility_key"]),
        raw_authority_id=str(row["raw_authority_id"])
        if row["raw_authority_id"] is not None
        else None,
        raw_owner_name=str(row["raw_owner_name"]),
        effective_start_utc=ensure_utc(cast("datetime", row["effective_start_utc"])),
        effective_end_utc=effective_end,
        mapping_known_time_utc=ensure_utc(cast("datetime", row["mapping_known_time_utc"])),
        entity_id=str(row["entity_id"]),
        ultimate_parent_lei=(
            str(row["ultimate_parent_lei"])
            if row["ultimate_parent_lei"] is not None
            else None
        ),
        sec_cik=str(row["sec_cik"]) if row["sec_cik"] is not None else None,
        composite_figi=str(row["composite_figi"]) if row["composite_figi"] is not None else None,
        ticker=str(row["ticker"]) if row["ticker"] is not None else None,
        exchange_mic=str(row["exchange_mic"]) if row["exchange_mic"] is not None else None,
        security_status=str(row["security_status"]),
        match_status=cast("MatchStatus", str(row["match_status"])),
        ownership_share=share_val,
        evidence_source=str(row["evidence_source"]),
        evidence_uri=str(row["evidence_uri"]),
    )


def table_to_bridge_records(table: pa.Table) -> list[EntityBridgeRecord]:
    """Convert an entity_ownership_pit Arrow table into typed EntityBridgeRecord objects."""
    rows = cast("list[dict[str, object]]", table.to_pylist())
    return [_record_from_mapping(row) for row in rows]


def validate_entity_bridge(table: pa.Table) -> list[str]:
    """Validate schema, UNRES_* fallback invariants, and ownership share conservation."""
    errors: list[str] = []
    if len(table.schema) != len(ENTITY_OWNERSHIP_PIT_SCHEMA):
        errors.append(
            f"Expected {len(ENTITY_OWNERSHIP_PIT_SCHEMA)} columns, got {len(table.schema)}"
        )
        return errors

    for expected, actual in zip(ENTITY_OWNERSHIP_PIT_SCHEMA, table.schema, strict=True):
        if (
            actual.name != expected.name
            or actual.type != expected.type
            or bool(actual.nullable) != bool(expected.nullable)
        ):
            errors.append(
                f"Schema mismatch on {expected.name}: expected ({expected.type}, "
                f"nullable={expected.nullable}), got ({actual.type}, nullable={actual.nullable})"
            )

    for field in ENTITY_OWNERSHIP_PIT_SCHEMA:
        if not field.nullable and field.name in table.column_names:
            null_count = int(table[field.name].null_count)
            if null_count > 0:
                errors.append(f"Non-nullable bridge column {field.name} has {null_count} nulls")

    if errors:
        return errors

    records = table_to_bridge_records(table)
    grouped: dict[tuple[str, str], list[EntityBridgeRecord]] = defaultdict(list)

    for idx, rec in enumerate(records):
        if rec.match_status not in VALID_MATCH_STATUSES:
            errors.append(f"Row {idx}: invalid match_status {rec.match_status!r}")
        if rec.security_status not in VALID_SECURITY_STATUSES:
            errors.append(f"Row {idx}: invalid security_status {rec.security_status!r}")
        if not math.isfinite(rec.ownership_share) or not (0.0 < rec.ownership_share <= 1.0001):
            errors.append(f"Row {idx}: invalid ownership_share {rec.ownership_share!r}")
        if rec.effective_end_utc is not None and rec.effective_end_utc <= rec.effective_start_utc:
            errors.append(f"Row {idx}: effective_end_utc <= effective_start_utc")
        if rec.ultimate_parent_lei is None and not rec.entity_id.startswith("UNRES_"):
            errors.append(
                f"Row {idx}: ultimate_parent_lei is NULL but entity_id={rec.entity_id!r} "
                "lacks 'UNRES_' prefix"
            )
        if rec.match_status == "MATCHED_LISTED" and (
            rec.composite_figi is None or rec.ticker is None
        ):
            errors.append(f"Row {idx}: MATCHED_LISTED requires non-null composite_figi and ticker")
        if rec.match_status in {"NON_PUBLIC_GOV_COOP", "NON_PUBLIC_PRIVATE_PE", "UNRESOLVED"} and (
            rec.composite_figi is not None or rec.ticker is not None
        ):
            errors.append(
                f"Row {idx}: {rec.match_status} must have NULL composite_figi and ticker"
            )
        grouped[(rec.dataset_id, rec.raw_facility_key)].append(rec)

    for (ds_id, fac_key), group_rows in grouped.items():
        as_of_times = sorted({r.mapping_known_time_utc for r in group_rows})
        eff_times = sorted({r.effective_start_utc for r in group_rows})
        for as_of in as_of_times:
            known_rows = [r for r in group_rows if r.mapping_known_time_utc <= as_of]
            for eff_t in eff_times:
                active_by_owner: dict[str, EntityBridgeRecord] = {}
                for row in known_rows:
                    in_window = row.effective_start_utc <= eff_t and (
                        row.effective_end_utc is None or eff_t < row.effective_end_utc
                    )
                    if not in_window:
                        continue
                    prev = active_by_owner.get(row.raw_owner_name)
                    if prev is None or row.mapping_known_time_utc > prev.mapping_known_time_utc:
                        active_by_owner[row.raw_owner_name] = row
                if active_by_owner:
                    total_share = sum(r.ownership_share for r in active_by_owner.values())
                    if not (0.999 <= total_share <= 1.001):
                        errors.append(
                            f"Ownership share sum={total_share:.4f} outside [0.999, 1.001] "
                            f"for ({ds_id}, {fac_key}) at as_of={as_of.isoformat()}, "
                            f"eff={eff_t.isoformat()}"
                        )

    return errors


def _status_priority(match_status: str) -> int:
    if match_status == "MATCHED_LISTED":
        return 0
    if match_status == "MATCHED_DELISTED_OR_BANKRUPT":
        return 1
    if match_status == "NON_PUBLIC_PRIVATE_PE":
        return 2
    if match_status == "NON_PUBLIC_GOV_COOP":
        return 3
    return 4


def resolve_pit_entity_stamp(
    bridge_records: Sequence[EntityBridgeRecord],
    *,
    dataset_id: str,
    raw_facility_key: str,
    event_period_end_utc: datetime,
    known_time_utc: datetime,
    fallback_namespace: str,
    fallback_raw_id: str,
) -> EntityStamp:
    """Resolve causal PIT primary entity stamp without survivorship or look-ahead leakage."""
    ev_utc = ensure_utc(event_period_end_utc)
    kt_utc = ensure_utc(known_time_utc)

    candidate_keys = [raw_facility_key]
    if ":" in raw_facility_key:
        candidate_keys.append(f"{raw_facility_key.split(':', 1)[0]}:*")

    selected_candidates: list[EntityBridgeRecord] = []
    for key in candidate_keys:
        matches = [
            rec
            for rec in bridge_records
            if rec.dataset_id == dataset_id
            and rec.raw_facility_key == key
            and rec.mapping_known_time_utc <= kt_utc
            and rec.effective_start_utc <= ev_utc
            and (rec.effective_end_utc is None or ev_utc < rec.effective_end_utc)
        ]
        if matches:
            selected_candidates = matches
            break

    if not selected_candidates:
        return EntityStamp(
            entity_id=make_unresolved_entity_id(fallback_namespace, fallback_raw_id),
            match_status="UNRESOLVED",
            pit_primary_lei=None,
            pit_primary_figi=None,
            pit_primary_cik=None,
            pit_primary_ticker=None,
            pit_primary_ownership_share=1.0,
            entity_mapping_known_time_utc=kt_utc,
        )

    latest_by_owner: dict[str, EntityBridgeRecord] = {}
    for rec in selected_candidates:
        prev = latest_by_owner.get(rec.raw_owner_name)
        if prev is None or rec.mapping_known_time_utc > prev.mapping_known_time_utc:
            latest_by_owner[rec.raw_owner_name] = rec

    primary = min(
        latest_by_owner.values(),
        key=lambda r: (
            -round(float(r.ownership_share), 6),
            _status_priority(r.match_status),
            r.entity_id,
        ),
    )

    fallback_id = primary.raw_authority_id or fallback_raw_id
    entity_id = (
        primary.entity_id
        if primary.ultimate_parent_lei is not None or primary.entity_id.startswith("UNRES_")
        else make_unresolved_entity_id(fallback_namespace, fallback_id)
    )
    return EntityStamp(
        entity_id=entity_id,
        match_status=primary.match_status,
        pit_primary_lei=primary.ultimate_parent_lei,
        pit_primary_figi=primary.composite_figi,
        pit_primary_cik=primary.sec_cik,
        pit_primary_ticker=primary.ticker,
        pit_primary_ownership_share=float(primary.ownership_share),
        entity_mapping_known_time_utc=primary.mapping_known_time_utc,
    )
