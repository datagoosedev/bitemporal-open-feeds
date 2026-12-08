"""Offline validation suite for bitemporal-open-feeds YAML specs and drivers."""

from __future__ import annotations

import json
from pathlib import Path

from pit_catalog.drivers.contract import DeclarativeDatasetContract
from pit_catalog.drivers.spec import export_spec_json_schema, load_declarative_specs
from pit_catalog.envelope import TEMPORAL_ENVELOPE_FIELDS


def test_all_declarative_specs_valid_and_schema_in_sync() -> None:
    specs = load_declarative_specs()
    assert len(specs) >= 50

    schema_path = Path(__file__).resolve().parents[1] / "registry" / "schema" / "dataset_spec.schema.json"
    committed = json.loads(schema_path.read_text(encoding="utf-8"))
    assert committed == export_spec_json_schema()

    envelope_names = {f.name for f in TEMPORAL_ENVELOPE_FIELDS}
    for ds_id, spec in specs.items():
        assert spec.dataset_id == ds_id
        contract = DeclarativeDatasetContract(spec)
        col_names = {f.name for f in contract.arrow_schema}
        assert envelope_names.issubset(col_names), f"{ds_id} missing temporal envelope columns"
        for nk in spec.natural_key_columns:
            assert nk in col_names, f"{ds_id} natural key {nk} missing from schema"
