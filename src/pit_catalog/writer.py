"""Deterministic ZSTD-9 Parquet partition writer with sorting_columns & page statistics."""

from __future__ import annotations

import hashlib
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq

from pit_catalog.contracts.base import DatasetContract
from pit_catalog.envelope import ensure_utc

_PUB_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")


def _coerce_row_value(field: pa.Field, value: object) -> object:
    if value is None:
        return None
    if pa.types.is_timestamp(field.type) and isinstance(value, datetime):
        return ensure_utc(value)
    return value


def rows_to_arrow_table(
    rows: Sequence[Mapping[str, object]],
    contract: DatasetContract,
) -> pa.Table:
    """Convert row mappings into a strictly typed Arrow Table matching contract.arrow_schema."""
    columns: dict[str, list[object]] = {field.name: [] for field in contract.arrow_schema}
    for row in rows:
        for field in contract.arrow_schema:
            columns[field.name].append(_coerce_row_value(field, row.get(field.name)))
    return cast("pa.Table", pa.table(columns, schema=contract.arrow_schema))


def sort_table_for_contract(table: pa.Table, contract: DatasetContract) -> pa.Table:
    """Sort an Arrow Table ascending by contract.sort_columns."""
    sort_spec = [(col, "ascending") for col in contract.sort_columns]
    return cast("pa.Table", table.sort_by(sort_spec))


def serialize_parquet_bytes(
    table: pa.Table,
    contract: DatasetContract,
    *,
    sort_rows: bool = True,
    compression: str = "zstd",
    compression_level: int | None = 9,
    include_sorting_columns: bool = True,
    write_statistics: bool = True,
    row_group_size: int = 250_000,
) -> bytes:
    """Serialize an Arrow Table to canonical ZSTD-9 Parquet bytes."""
    prepared = sort_table_for_contract(table, contract) if sort_rows else table
    sorting_cols = (
        pq.SortingColumn.from_ordering(
            prepared.schema,
            [(col, "ascending") for col in contract.sort_columns],
        )
        if include_sorting_columns
        else None
    )

    sink = pa.BufferOutputStream()
    write_kwargs: dict[str, object] = {
        "compression": compression,
        "use_dictionary": True,
        "write_statistics": write_statistics,
        "write_page_index": True,
        "row_group_size": row_group_size,
        "data_page_version": "2.0",
    }
    if compression_level is not None and compression.lower() in {"zstd", "gzip", "brotli"}:
        write_kwargs["compression_level"] = compression_level
    if sorting_cols is not None:
        write_kwargs["sorting_columns"] = sorting_cols

    pq.write_table(prepared, sink, **write_kwargs)
    return bytes(sink.getvalue().to_pybytes())


def hive_partition_rel_dir(
    event_year: int, event_quarter: int, pub_month: str | date
) -> str:
    """Format three-key Hive partition directory relative path using pub_month=YYYY-MM."""
    pm_str = pub_month.strftime("%Y-%m") if isinstance(pub_month, date) else pub_month.strip()
    if _PUB_MONTH_RE.match(pm_str) is None:
        raise ValueError(f"Invalid pub_month {pub_month!r}; expected YYYY-MM")
    return (
        f"event_year={event_year}/"
        f"event_quarter={event_quarter}/"
        f"pub_month={pm_str}"
    )


def stage_partitioned_rows(
    rows: Sequence[Mapping[str, object]],
    contract: DatasetContract,
    staging_dir: Path,
    *,
    row_group_size: int = 250_000,
) -> list[Path]:
    """Group rows by (event_year, event_quarter, pub_month) and write ZSTD-9 Parquet files."""
    if not rows:
        raise ValueError("Cannot stage zero rows")

    grouped: dict[tuple[int, int, str], list[Mapping[str, object]]] = defaultdict(list)
    for row in rows:
        ev_year = row["event_year"]
        ev_quarter = row["event_quarter"]
        pub_dt = row["pub_date"]
        if not isinstance(ev_year, int) or not isinstance(ev_quarter, int):
            raise TypeError("event_year and event_quarter must be integers")
        if not isinstance(pub_dt, date) or isinstance(pub_dt, datetime):
            raise TypeError(f"pub_date must be a date, got {pub_dt!r}")
        grouped[(ev_year, ev_quarter, pub_dt.strftime("%Y-%m"))].append(row)

    staged_paths: list[Path] = []
    for ev_year, ev_quarter, pub_month in sorted(grouped):
        part_rows = grouped[(ev_year, ev_quarter, pub_month)]
        table = rows_to_arrow_table(part_rows, contract)
        parquet_bytes = serialize_parquet_bytes(
            table,
            contract,
            sort_rows=True,
            compression="zstd",
            compression_level=9,
            include_sorting_columns=True,
            write_statistics=True,
            row_group_size=row_group_size,
        )
        digest12 = hashlib.sha256(parquet_bytes).hexdigest()[:12]
        rel_dir = hive_partition_rel_dir(ev_year, ev_quarter, pub_month)
        out_dir = staging_dir / rel_dir
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"part-00000-{digest12}.parquet"
        out_path.write_bytes(parquet_bytes)
        staged_paths.append(out_path)

    return staged_paths
