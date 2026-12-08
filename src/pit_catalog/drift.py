"""Completeness circuit-breaker and pre-Silver schema & null-rate drift checks."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import pyarrow as pa
import pyarrow.compute as pc

from pit_catalog.contracts.base import DatasetContract
from pit_catalog.envelope import TOMBSTONE_RECORD_OPS


class SilverQuarantineError(RuntimeError):
    """Base error raised when pre-Silver safety gates abort a Silver Parquet write."""


class CompletenessCircuitBreakerError(SilverQuarantineError):
    """Raised when incoming snapshot drops >25% vs. baseline active keys."""


class SchemaDriftQuarantineError(SilverQuarantineError):
    """Raised when required upstream natural key / schema columns are missing."""


class NullRateDriftQuarantineError(SilverQuarantineError):
    """Raised when an active payload column's null rate jumps >15% vs. prior run."""


def count_active_keys(table: pa.Table, natural_key_columns: Sequence[str]) -> int:
    """Count distinct natural keys whose latest revision is not RETRACT or DELETE."""
    if table.num_rows == 0:
        return 0
    rows = table.select([*natural_key_columns, "revision_seq", "record_op"]).to_pylist()
    latest: dict[tuple[object, ...], tuple[int, str]] = {}
    for row in rows:
        nk = tuple(row[c] for c in natural_key_columns)
        rev = int(row["revision_seq"])
        op = str(row["record_op"])
        prev = latest.get(nk)
        if prev is None or rev > prev[0]:
            latest[nk] = (rev, op)
    return sum(1 for _, op in latest.values() if op not in TOMBSTONE_RECORD_OPS)


def check_completeness_circuit_breaker(
    dataset_id: str,
    *,
    active_baseline_count: int,
    incoming_unique_count: int,
    missing_baseline_count: int | None = None,
    max_drop_fraction: float = 0.25,
) -> None:
    """Abort Silver write if a full-snapshot feed drops or deletes >max_drop_fraction of keys."""
    if active_baseline_count <= 0:
        return
    drop_fraction = (active_baseline_count - incoming_unique_count) / active_baseline_count
    if drop_fraction > max_drop_fraction:
        raise CompletenessCircuitBreakerError(
            f"Completeness circuit-breaker tripped for {dataset_id}: "
            f"incoming {incoming_unique_count} vs baseline active {active_baseline_count} "
            f"(drop {drop_fraction * 100:.1f}% > {max_drop_fraction * 100:.1f}%)"
        )
    if missing_baseline_count is not None:
        delete_fraction = missing_baseline_count / active_baseline_count
        if delete_fraction > max_drop_fraction:
            raise CompletenessCircuitBreakerError(
                f"Completeness circuit-breaker tripped for {dataset_id}: "
                f"{missing_baseline_count} of {active_baseline_count} active keys vanished "
                f"(delete churn {delete_fraction * 100:.1f}% > {max_drop_fraction * 100:.1f}%)"
            )


def _active_rows_table(table: pa.Table) -> pa.Table:
    if table.num_rows == 0 or "record_op" not in table.column_names:
        return table
    mask = pc.invert(pc.is_in(table["record_op"], value_set=pa.array(["RETRACT", "DELETE"])))
    return table.filter(mask)


def _validate_active_candidates(
    dataset_id: str,
    *,
    candidates: Sequence[Mapping[str, object]],
    contract: DatasetContract,
) -> list[Mapping[str, object]]:
    req_non_null = [f.name for f in contract.arrow_schema if not f.nullable]
    auto_populated = {
        "event_year",
        "event_quarter",
        "pub_date",
        "revision_seq",
        "record_op",
        "initial_known_time_utc",
        "prior_known_time_utc",
        "payload_sha256",
        "vintage_source",
    }
    active_cands: list[Mapping[str, object]] = []
    for idx, cand in enumerate(candidates):
        op = str(cand.get("record_op") or "ORIGINAL")
        if op in TOMBSTONE_RECORD_OPS:
            continue
        enriched_cand: Mapping[str, object] = cand
        if any(k not in cand or cand[k] is None for k in contract.natural_key_columns):
            try:
                derived = contract.derive_hive_and_event_fields(cand)
            except (KeyError, TypeError, ValueError):
                derived = {}
            if derived:
                enriched_cand = {**cand, **derived}
        active_cands.append(enriched_cand)
        for key_col in contract.natural_key_columns:
            if key_col not in enriched_cand or enriched_cand[key_col] is None:
                raise SchemaDriftQuarantineError(
                    f"Schema drift on {dataset_id}: candidate[{idx}] missing natural key {key_col}"
                )
        for col in req_non_null:
            if col in auto_populated:
                continue
            if enriched_cand.get(col) is None:
                raise SchemaDriftQuarantineError(
                    f"Schema drift on {dataset_id}: required column {col} is NULL"
                )
    return active_cands


def validate_candidate_schema_drift(
    dataset_id: str,
    *,
    candidates: Sequence[Mapping[str, object]],
    contract: DatasetContract,
) -> None:
    """Validate candidate natural keys and required non-null columns before Silver merge."""
    _validate_active_candidates(dataset_id, candidates=candidates, contract=contract)


def check_pre_silver_schema_and_null_drift(
    dataset_id: str,
    *,
    baseline_table: pa.Table,
    merged_table: pa.Table,
    candidates: Sequence[Mapping[str, object]],
    contract: DatasetContract,
    full_snapshot: bool = False,
    max_null_jump: float = 0.15,
) -> None:
    """Validate required keys on candidates and check <=15% null-rate drift on active columns."""
    active_cands = _validate_active_candidates(dataset_id, candidates=candidates, contract=contract)

    base_active = _active_rows_table(baseline_table)
    merged_active = _active_rows_table(merged_table)
    if base_active.num_rows == 0 or merged_active.num_rows == 0:
        return

    raw_ignore = getattr(contract, "drift_ignore_columns", ())
    drift_ignore = (
        {str(c) for c in raw_ignore}
        if isinstance(raw_ignore, (tuple, list, set, frozenset))
        else set()
    )
    skip_cols = {"raw_payload_json", "prior_known_time_utc", *drift_ignore}
    envelope_skip = {
        "event_period_end_utc",
        "known_time_utc",
        "initial_known_time_utc",
        "revision_seq",
        "record_op",
        "vintage_source",
        "payload_sha256",
        "entity_id",
        "match_status",
        "pit_primary_lei",
        "pit_primary_figi",
        "pit_primary_cik",
        "pit_primary_ticker",
        "pit_primary_ownership_share",
        "entity_mapping_known_time_utc",
        "event_year",
        "event_quarter",
        "pub_date",
        *contract.natural_key_columns,
    }
    for field in contract.arrow_schema:
        col = field.name
        if col in skip_cols or col not in base_active.column_names:
            continue
        before_rate = float(base_active[col].null_count) / float(base_active.num_rows)
        after_rate = float(merged_active[col].null_count) / float(merged_active.num_rows)
        if active_cands and col not in envelope_skip and full_snapshot:
            cand_nulls = sum(1 for c in active_cands if c.get(col) is None)
            cand_rate = float(cand_nulls) / float(len(active_cands))
            after_rate = max(after_rate, cand_rate)
        if after_rate - before_rate > max_null_jump:
            raise NullRateDriftQuarantineError(
                f"Null-rate drift quarantined {dataset_id} on column {col}: "
                f"{before_rate * 100:.1f}% -> {after_rate * 100:.1f}% "
                f"(+{max_null_jump * 100:.0f}% threshold exceeded)"
            )
