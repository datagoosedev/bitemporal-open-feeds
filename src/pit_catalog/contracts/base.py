"""Base DatasetContract protocol and violation types for PIT catalog plugins."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

import pyarrow as pa


@dataclass(frozen=True, slots=True)
class ContractViolation:
    """Single deterministic domain or schema violation emitted by a gate/contract."""

    code: str
    message: str
    row_index: int | None = None


class DatasetContract(Protocol):
    """Declarative plugin contract shared across all PIT Parquet catalog registries."""

    @property
    def dataset_id(self) -> str: ...

    @property
    def version(self) -> str: ...

    @property
    def description(self) -> str: ...

    @property
    def natural_key_columns(self) -> tuple[str, ...]: ...

    @property
    def sort_columns(self) -> tuple[str, ...]: ...

    @property
    def arrow_schema(self) -> pa.Schema: ...

    @property
    def schema_sha256(self) -> str: ...

    @property
    def drift_ignore_columns(self) -> tuple[str, ...]: ...

    def compute_payload_sha256(self, row: Mapping[str, object]) -> str:
        """Compute deterministic canonical payload SHA-256 for a row."""
        ...

    def derive_hive_and_event_fields(self, row: Mapping[str, object]) -> dict[str, object]:
        """Derive event_period_end_utc, event_year, event_quarter, and pub_date."""
        ...

    def validate_domain_invariants(
        self, rows: Sequence[Mapping[str, object]]
    ) -> list[ContractViolation]:
        """Validate dataset-specific domain constraints and RETRACT biconditionals."""
        ...
