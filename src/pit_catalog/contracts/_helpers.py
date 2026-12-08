"""Shared helpers for declarative DatasetContract plugins."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import datetime

from pit_catalog.contracts.base import ContractViolation
from pit_catalog.envelope import TOMBSTONE_RECORD_OPS, ensure_utc, quarter_for_date


def derive_utc_hive_fields(row: Mapping[str, object]) -> dict[str, object]:
    """Derive normalized UTC event_period_end_utc and Hive partition columns."""
    event_end = row["event_period_end_utc"]
    known_time = row["known_time_utc"]
    if not isinstance(event_end, datetime):
        raise TypeError(f"Expected datetime for event_period_end_utc, got {event_end!r}")
    if not isinstance(known_time, datetime):
        raise TypeError(f"Expected datetime for known_time_utc, got {known_time!r}")
    ev_utc = ensure_utc(event_end)
    kt_utc = ensure_utc(known_time)
    return {
        "event_period_end_utc": ev_utc,
        "event_year": ev_utc.year,
        "event_quarter": quarter_for_date(ev_utc.date()),
        "pub_date": kt_utc.date(),
    }


def check_retract_nullness(
    row: Mapping[str, object],
    *,
    required_active_cols: Sequence[str],
    optional_cols: Sequence[str],
    code_non_null_on_retract: str,
    idx: int,
    violations: list[ContractViolation],
) -> bool:
    """Validate RETRACT/DELETE nullability biconditionals and return True if tombstone."""
    is_retract = row["record_op"] in TOMBSTONE_RECORD_OPS
    for col in required_active_cols:
        if (row[col] is None) != is_retract:
            code = code_non_null_on_retract if is_retract else "G2_RETRACT_BICONDITIONAL"
            violations.append(
                ContractViolation(
                    code,
                    f"Field {col} nullness must equal (record_op == 'RETRACT')",
                    idx,
                )
            )
    if is_retract:
        for col in optional_cols:
            if row[col] is not None:
                violations.append(
                    ContractViolation(
                        code_non_null_on_retract,
                        f"RETRACT row must have NULL optional field {col}",
                        idx,
                    )
                )
    return is_retract


def check_non_empty_str(
    val: object, code: str, label: str, idx: int, violations: list[ContractViolation]
) -> None:
    if not isinstance(val, str) or not val.strip():
        violations.append(ContractViolation(code, f"Empty or invalid {label}: {val!r}", idx))


def check_enum_str(
    val: object,
    allowed: frozenset[str],
    code: str,
    label: str,
    idx: int,
    violations: list[ContractViolation],
) -> None:
    if not isinstance(val, str) or val not in allowed:
        violations.append(ContractViolation(code, f"Invalid {label}: {val!r}", idx))


def check_nonneg_int(
    val: object,
    code: str,
    label: str,
    idx: int,
    violations: list[ContractViolation],
    *,
    min_val: int = 0,
) -> None:
    if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
        violations.append(
            ContractViolation(code, f"{label} must be int >= {min_val}, got {val!r}", idx)
        )


def check_finite_number(
    val: object,
    code: str,
    label: str,
    idx: int,
    violations: list[ContractViolation],
    *,
    strictly_positive: bool = False,
) -> None:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        violations.append(ContractViolation(code, f"Invalid numeric {label}: {val!r}", idx))
        return
    fval = float(val)
    if not math.isfinite(fval) or (fval <= 0.0 if strictly_positive else fval < 0.0):
        op = "> 0.0" if strictly_positive else ">= 0.0"
        violations.append(ContractViolation(code, f"{label} must be {op}, got {val!r}", idx))
