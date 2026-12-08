"""Offline unit tests for the bitemporal-dev Python client."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

import bitemporal


def test_dataset_url_builders() -> None:
    assert (
        bitemporal.dataset_url("us_cftc_cot_tff_pit_v1")
        == "https://bitemporal.dev/v1/sample/us_cftc_cot_tff_pit_v1.parquet"
    )
    assert (
        bitemporal.dataset_url("us_cftc_cot_tff_pit_v1", sample=False)
        == "https://bitemporal.dev/v1/datasets/us_cftc_cot_tff_pit_v1.parquet"
    )


def test_load_as_of_point_in_time_filter(tmp_path: Path) -> None:
    pq_path = tmp_path / "sample.parquet"
    tbl = pa.table(
        {
            "entity": ["AAPL", "AAPL", "MSFT"],
            "metric": [100.0, 105.0, 200.0],
            "known_time_utc": [
                datetime(2025, 1, 10, 12, 0, tzinfo=UTC),
                datetime(2025, 6, 15, 12, 0, tzinfo=UTC),
                datetime(2025, 2, 1, 12, 0, tzinfo=UTC),
            ],
        }
    )
    pq.write_table(tbl, pq_path)

    rows = bitemporal.load(
        "us_sec_xbrl_fundamentals_pit_v1",
        as_of="2025-03-01",
        parquet_path=str(pq_path),
        backend="dicts",
    )
    assert len(rows) == 2
    assert [r["metric"] for r in rows] == [100.0, 200.0]

    limited = bitemporal.load(
        "us_sec_xbrl_fundamentals_pit_v1",
        as_of="2025-12-31",
        where="entity = 'AAPL'",
        limit=1,
        parquet_path=str(pq_path),
        backend="dicts",
    )
    assert len(limited) == 1
    assert limited[0]["entity"] == "AAPL"
