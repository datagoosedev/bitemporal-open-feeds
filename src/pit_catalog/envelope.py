"""Universal Bitemporal Envelope schema, provenance enums, and canonical hashing."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Literal, cast

import pyarrow as pa

VintageSource = Literal[
    "LIVE_OBSERVED_INGEST",
    "ARCHIVE_EXACT_TIMESTAMP",
    "STATUTORY_DEADLINE_PROXY",
]
RecordOp = Literal["ORIGINAL", "AMEND", "RETRACT", "DELETE"]
MatchStatus = Literal[
    "MATCHED_LISTED",
    "MATCHED_DELISTED_OR_BANKRUPT",
    "NON_PUBLIC_GOV_COOP",
    "NON_PUBLIC_PRIVATE_PE",
    "UNRESOLVED",
]

VALID_VINTAGE_SOURCES: frozenset[str] = frozenset(
    {
        "LIVE_OBSERVED_INGEST",
        "ARCHIVE_EXACT_TIMESTAMP",
        "STATUTORY_DEADLINE_PROXY",
    }
)
TOMBSTONE_RECORD_OPS: frozenset[str] = frozenset({"RETRACT", "DELETE"})
VALID_RECORD_OPS: frozenset[str] = frozenset({"ORIGINAL", "AMEND", "RETRACT", "DELETE"})
VALID_MATCH_STATUSES: frozenset[str] = frozenset(
    {
        "MATCHED_LISTED",
        "MATCHED_DELISTED_OR_BANKRUPT",
        "NON_PUBLIC_GOV_COOP",
        "NON_PUBLIC_PRIVATE_PE",
        "UNRESOLVED",
    }
)

RETRACT_PAYLOAD_SHA256: str = hashlib.sha256(b"RETRACT").hexdigest()
DELETE_PAYLOAD_SHA256: str = hashlib.sha256(b"DELETE").hexdigest()


def tombstone_hash_for_op(record_op: object) -> str | None:
    """Return canonical sentinel hash if record_op is a RETRACT or DELETE tombstone."""
    if record_op == "RETRACT":
        return RETRACT_PAYLOAD_SHA256
    if record_op == "DELETE":
        return DELETE_PAYLOAD_SHA256
    return None
UTC_TIMESTAMP_MS: pa.DataType = pa.timestamp("ms", tz="UTC")

TEMPORAL_ENVELOPE_FIELDS: tuple[pa.Field, ...] = (
    pa.field("event_period_end_utc", UTC_TIMESTAMP_MS, nullable=False),
    pa.field("known_time_utc", UTC_TIMESTAMP_MS, nullable=False),
    pa.field("initial_known_time_utc", UTC_TIMESTAMP_MS, nullable=False),
    pa.field("prior_known_time_utc", UTC_TIMESTAMP_MS, nullable=True),
    pa.field("revision_seq", pa.uint16(), nullable=False),
    pa.field("record_op", pa.string(), nullable=False),
    pa.field("vintage_source", pa.string(), nullable=False),
    pa.field("payload_sha256", pa.string(), nullable=False),
)

ENTITY_STAMP_FIELDS: tuple[pa.Field, ...] = (
    pa.field("entity_id", pa.string(), nullable=False),
    pa.field("match_status", pa.string(), nullable=False),
    pa.field("pit_primary_lei", pa.string(), nullable=True),
    pa.field("pit_primary_figi", pa.string(), nullable=True),
    pa.field("pit_primary_cik", pa.string(), nullable=True),
    pa.field("pit_primary_ticker", pa.string(), nullable=True),
    pa.field("pit_primary_ownership_share", pa.float32(), nullable=False),
    pa.field("entity_mapping_known_time_utc", UTC_TIMESTAMP_MS, nullable=False),
)

HIVE_PARTITION_FIELDS: tuple[pa.Field, ...] = (
    pa.field("event_year", pa.int16(), nullable=False),
    pa.field("event_quarter", pa.int8(), nullable=False),
    pa.field("pub_date", pa.date32(), nullable=False),
)

TEMPORAL_FIELD_NAMES: tuple[str, ...] = tuple(f.name for f in TEMPORAL_ENVELOPE_FIELDS)
ENTITY_STAMP_FIELD_NAMES: tuple[str, ...] = tuple(f.name for f in ENTITY_STAMP_FIELDS)
HIVE_PARTITION_FIELD_NAMES: tuple[str, ...] = tuple(f.name for f in HIVE_PARTITION_FIELDS)


def ensure_utc(dt: datetime) -> datetime:
    """Validate timezone-aware datetime and normalize to UTC with millisecond precision."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"Naive datetime is forbidden in PIT envelope: {dt!r}")
    utc_dt = dt.astimezone(UTC)
    return utc_dt.replace(microsecond=(utc_dt.microsecond // 1000) * 1000)


def quarter_for_date(d: date) -> int:
    """Return calendar quarter (1..4) for a date."""
    return ((d.month - 1) // 3) + 1


def build_contract_schema(
    natural_key_fields: Sequence[pa.Field],
    payload_fields: Sequence[pa.Field],
) -> pa.Schema:
    """Assemble deterministic Arrow schema for a DatasetContract plugin."""
    payload_list = list(payload_fields)
    if not any(f.name == "raw_payload_json" for f in payload_list):
        payload_list.append(pa.field("raw_payload_json", pa.string(), nullable=True))
    fields: list[pa.Field] = [
        *natural_key_fields,
        *TEMPORAL_ENVELOPE_FIELDS,
        *payload_list,
        *ENTITY_STAMP_FIELDS,
        *HIVE_PARTITION_FIELDS,
    ]
    return cast("pa.Schema", pa.schema(fields))


def compute_schema_sha256(schema: pa.Schema) -> str:
    """Compute a stable SHA-256 fingerprint over field names, types, and nullability."""
    spec = [
        {"name": field.name, "type": str(field.type), "nullable": bool(field.nullable)}
        for field in schema
    ]
    encoded = json.dumps(spec, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _normalize_hash_value(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"Non-finite float cannot be hashed in PIT payload: {value!r}")
        normalized = 0.0 if value == 0.0 else value
        return f"{normalized:.6f}"
    if isinstance(value, datetime):
        return ensure_utc(value).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def canonical_payload_hash(items: Sequence[tuple[str, object]]) -> str:
    """Compute canonical SHA-256 hex digest over ordered (column, value) payload pairs."""
    payload = {key: _normalize_hash_value(val) for key, val in items}
    encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
