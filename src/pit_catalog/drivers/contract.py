"""Generic DatasetContract compiler for declarative YAML specifications."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime

import pyarrow as pa

from pit_catalog.contracts._helpers import (
    check_non_empty_str,
    check_retract_nullness,
    derive_utc_hive_fields,
)
from pit_catalog.contracts.base import ContractViolation
from pit_catalog.drivers.spec import ArrowColType, DeclarativeColumnSpec, DeclarativeDatasetSpec
from pit_catalog.envelope import (
    TOMBSTONE_RECORD_OPS,
    UTC_TIMESTAMP_MS,
    build_contract_schema,
    canonical_payload_hash,
    compute_schema_sha256,
    ensure_utc,
    tombstone_hash_for_op,
)

ARROW_TYPE_MAP: dict[ArrowColType, pa.DataType] = {
    "string": pa.string(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "float32": pa.float32(),
    "float64": pa.float64(),
    "bool": pa.bool_(),
    "date32": pa.date32(),
    "timestamp_utc_ms": UTC_TIMESTAMP_MS,
}

_SLASH_DATE_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{2,4})$")
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_COMPACT_DATE_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})$")


def arrow_field_from_spec(
    col: DeclarativeColumnSpec, *, force_nullable: bool | None = None
) -> pa.Field:
    """Convert a DeclarativeColumnSpec to a typed PyArrow Field."""
    nullable = col.nullable if force_nullable is None else force_nullable
    return pa.field(col.name, ARROW_TYPE_MAP[col.arrow_type], nullable=nullable)


def _parse_epoch_utc(raw: object) -> datetime | None:
    """Parse 10-digit seconds or 13-digit milliseconds POSIX timestamps into UTC datetime."""
    if isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
    else:
        txt = str(raw or "").strip()
        if not (txt.isdigit() and len(txt) >= 10):
            return None
        val = float(txt)
    if 100_000_000_000 <= val <= 4_102_444_800_000:
        return datetime.fromtimestamp(val / 1000.0, tz=UTC)
    if 100_000_000 <= val <= 4_102_444_800:
        return datetime.fromtimestamp(val, tz=UTC)
    return None


def parse_flexible_date(raw: object, *, day_first: bool = False) -> date | None:
    """Parse ISO, slash, compact YYYYMMDD, or POSIX epoch dates within 1900..2065."""
    ep = _parse_epoch_utc(raw)
    if ep is not None:
        d = ep.date()
    elif isinstance(raw, datetime):
        d = raw.date()
    elif isinstance(raw, date):
        d = raw
    else:
        txt = str(raw or "").strip()
        if not txt:
            return None
        iso_m = _ISO_DATE_RE.match(txt)
        if iso_m is not None:
            try:
                d = date(int(iso_m.group(1)), int(iso_m.group(2)), int(iso_m.group(3)))
            except ValueError:
                return None
        elif (cmp_m := _COMPACT_DATE_RE.match(txt)) is not None:
            try:
                d = date(int(cmp_m.group(1)), int(cmp_m.group(2)), int(cmp_m.group(3)))
            except ValueError:
                return None
        else:
            sl_m = _SLASH_DATE_RE.match(txt)
            if sl_m is None:
                return None
            p1, p2, yr = int(sl_m.group(1)), int(sl_m.group(2)), int(sl_m.group(3))
            if yr < 100:
                yr += 2000 if yr < 70 else 1900
            try:
                use_dm = p1 > 12 or (day_first and p2 <= 12)
                d = date(yr, p2, p1) if use_dm else date(yr, p1, p2)
            except ValueError:
                return None
    return d if date(1900, 1, 1) <= d <= date(2065, 12, 31) else None


def parse_flexible_datetime(raw: object, *, day_first: bool = False) -> datetime | None:
    """Parse ISO-8601, RFC-2822, POSIX epoch, or plain dates into tz-aware UTC datetime."""
    ep = _parse_epoch_utc(raw)
    if ep is not None:
        return ensure_utc(ep)
    if isinstance(raw, datetime):
        return ensure_utc(raw if raw.tzinfo is not None else raw.replace(tzinfo=UTC))
    if isinstance(raw, date):
        return ensure_utc(datetime(raw.year, raw.month, raw.day, tzinfo=UTC))
    txt = str(raw or "").strip()
    if not txt:
        return None
    norm = txt[:-1] + "+00:00" if txt.endswith("Z") else txt
    try:
        dt = datetime.fromisoformat(norm)
        return ensure_utc(dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC))
    except ValueError:
        pass
    try:
        dt_rfc = parsedate_to_datetime(txt)
        return ensure_utc(dt_rfc if dt_rfc.tzinfo is not None else dt_rfc.replace(tzinfo=UTC))
    except (TypeError, ValueError, IndexError):
        pass
    d = parse_flexible_date(txt, day_first=day_first)
    if d is not None:
        return ensure_utc(datetime(d.year, d.month, d.day, tzinfo=UTC))
    return None


def _unwrap_value(val: object) -> object:
    if isinstance(val, list):
        if not val:
            return None
        if len(val) == 1:
            return _unwrap_value(val[0])
        if all(isinstance(v, (str, int, float, bool)) for v in val):
            return "; ".join(str(v).strip() for v in val if str(v).strip())
        return val
    return val


def _walk_dotted_path(record: object, path: str) -> object:
    cur: object = record
    for part in path.split("."):
        if isinstance(cur, Mapping):
            cur = cur.get(part)
        elif isinstance(cur, list) and cur and isinstance(cur[0], Mapping):
            cur = cur[0].get(part)
        else:
            return None
    return cur


def extract_source_expr(
    record: Mapping[str, object],
    expr: str | tuple[str, ...],
    *,
    now_utc: datetime,
) -> object:
    """Extract a raw field value from a record using dotted path, len:, json:, or $vars."""
    if isinstance(expr, tuple):
        for option in expr:
            val = extract_source_expr(record, option, now_utc=now_utc)
            if val is not None and (not isinstance(val, str) or val.strip() != ""):
                return val
        return None
    if expr == "$ingested_at_utc":
        return ensure_utc(now_utc)
    if expr.startswith("len:"):
        target = _walk_dotted_path(record, expr[4:].strip())
        if isinstance(target, (list, dict, tuple)):
            return len(target)
        return 0 if target is None else 1
    if expr.startswith("json:"):
        target = _walk_dotted_path(record, expr[5:].strip())
        if target is None:
            return "[]"
        return json.dumps(target, separators=(",", ":"), sort_keys=True, ensure_ascii=True)
    if expr in record:
        return _unwrap_value(record.get(expr))
    return _unwrap_value(_walk_dotted_path(record, expr))


def coerce_typed_value(
    raw: object,
    col_type: ArrowColType,
    *,
    day_first: bool = False,
) -> object:
    """Coerce an extracted upstream value into the contract's Python/Arrow type."""
    if raw is None:
        return None
    if col_type == "string":
        if isinstance(raw, (dict, list)):
            s = json.dumps(raw, separators=(",", ":"), sort_keys=True, ensure_ascii=True)
        else:
            s = str(raw).strip()
        return s if s != "" else None
    if col_type in ("int32", "int64"):
        if isinstance(raw, bool):
            return int(raw)
        if isinstance(raw, int):
            return raw
        if isinstance(raw, float):
            return int(raw) if math.isfinite(raw) else None
        txt = str(raw).strip().replace(",", "")
        if not txt:
            return None
        try:
            parsed_num = float(txt)
            if not math.isfinite(parsed_num):
                return None
            return int(parsed_num)
        except (ValueError, OverflowError):
            return None
    if col_type in ("float32", "float64"):
        if isinstance(raw, (int, float)) and not isinstance(raw, bool):
            fval = float(raw)
            return fval if math.isfinite(fval) else None
        txt = str(raw).strip().replace(",", "")
        if not txt:
            return None
        try:
            fval = float(txt)
            return fval if math.isfinite(fval) else None
        except ValueError:
            return None
    if col_type == "bool":
        if isinstance(raw, bool):
            return raw
        txt = str(raw).strip().lower()
        if txt in {"true", "1", "yes", "y"}:
            return True
        if txt in {"false", "0", "no", "n"}:
            return False
        return None
    if col_type == "date32":
        return parse_flexible_date(raw, day_first=day_first)
    if col_type == "timestamp_utc_ms":
        return parse_flexible_datetime(raw, day_first=day_first)
    return raw


class DeclarativeDatasetContract:
    """Runtime DatasetContract compiled from a validated DeclarativeDatasetSpec."""

    def __init__(self, spec: DeclarativeDatasetSpec) -> None:
        self.spec = spec
        self.dataset_id = spec.dataset_id
        self.version = spec.version
        self.description = spec.description
        self.natural_key_columns = spec.natural_key_columns
        self.sort_columns = (*spec.natural_key_columns, "revision_seq")

        nk_fields = tuple(
            arrow_field_from_spec(c, force_nullable=False) for c in spec.natural_key_specs()
        )
        # Keep payload fields nullable=True so DELETE/RETRACT tombstones null cleanly.
        payload_fields = tuple(
            arrow_field_from_spec(c, force_nullable=True) for c in spec.payload_specs()
        )
        self.arrow_schema: pa.Schema = build_contract_schema(nk_fields, payload_fields)
        self.schema_sha256: str = compute_schema_sha256(self.arrow_schema)
        self.drift_ignore_columns: tuple[str, ...] = spec.drift_ignore_columns

        self._hash_columns: tuple[str, ...] = tuple(
            c.name for c in spec.payload_specs() if not c.exclude_from_hash
        )
        self._required_active_cols: tuple[str, ...] = tuple(
            c.name for c in spec.payload_specs() if c.required_on_active
        )
        self._optional_cols: tuple[str, ...] = tuple(
            c.name for c in spec.payload_specs() if not c.required_on_active
        )

    def compute_payload_sha256(self, row: Mapping[str, object]) -> str:
        """Compute canonical SHA-256 over declarative payload fields (or tombstone)."""
        tomb = tombstone_hash_for_op(row.get("record_op"))
        if tomb is not None:
            return tomb
        return canonical_payload_hash([(col, row.get(col)) for col in self._hash_columns])

    def derive_hive_and_event_fields(self, row: Mapping[str, object]) -> dict[str, object]:
        """Derive normalized UTC event_period_end_utc and Hive partition columns."""
        return derive_utc_hive_fields(row)

    def validate_domain_invariants(
        self, rows: Sequence[Mapping[str, object]]
    ) -> list[ContractViolation]:
        """Validate non-null natural keys and RETRACT/DELETE tombstone invariants."""
        violations: list[ContractViolation] = []
        nk_specs = {c.name: c for c in self.spec.natural_key_specs()}
        for idx, row in enumerate(rows):
            for nk_name, nk_col in nk_specs.items():
                val = row.get(nk_name)
                if nk_col.arrow_type == "string":
                    check_non_empty_str(
                        val,
                        f"G2_DOMAIN_{nk_name.upper()}",
                        nk_name,
                        idx,
                        violations,
                    )
                elif nk_col.arrow_type == "date32":
                    if not isinstance(val, date) or isinstance(val, datetime):
                        violations.append(
                            ContractViolation(
                                f"G2_DOMAIN_{nk_name.upper()}",
                                f"{nk_name} must be date, got {val!r}",
                                idx,
                            )
                        )
                elif val is None:
                    violations.append(
                        ContractViolation(
                            f"G2_DOMAIN_{nk_name.upper()}",
                            f"{nk_name} must not be null",
                            idx,
                        )
                    )

            is_tomb = check_retract_nullness(
                row,
                required_active_cols=self._required_active_cols,
                optional_cols=self._optional_cols,
                code_non_null_on_retract="G2_RETRACT_NON_NULL_PAYLOAD",
                idx=idx,
                violations=violations,
            )
            if is_tomb:
                continue
            if row.get("record_op") in TOMBSTONE_RECORD_OPS:
                continue
        return violations
