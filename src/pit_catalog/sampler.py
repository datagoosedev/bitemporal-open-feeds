"""Deterministic stratified 1,000-row public DuckDB evaluation extract builder."""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Sequence
from typing import cast

import pyarrow as pa

from pit_catalog.contracts.base import DatasetContract
from pit_catalog.writer import rows_to_arrow_table, sort_table_for_contract


def _natural_key_tuple(row: dict[str, object], cols: Sequence[str]) -> tuple[object, ...]:
    return tuple(row[col] for col in cols)


def _deterministic_key_rank(key: tuple[object, ...]) -> str:
    joined = "|".join(repr(item) for item in key).encode("utf-8")
    return hashlib.sha256(joined).hexdigest()


def build_eval_extract(
    table: pa.Table,
    contract: DatasetContract,
    *,
    target_rows: int = 1000,
) -> pa.Table:
    """Build deterministic stratified eval extract preserving contiguous 0..k revisions."""
    if table.num_rows == 0:
        raise ValueError("Cannot build eval extract from empty table")
    if table.num_rows <= target_rows:
        return sort_table_for_contract(table, contract)

    rows = cast("list[dict[str, object]]", table.to_pylist())
    chains: dict[tuple[object, ...], list[dict[str, object]]] = defaultdict(list)
    for row in rows:
        nk = _natural_key_tuple(row, contract.natural_key_columns)
        chains[nk].append(row)

    for nk in chains:
        chains[nk].sort(key=lambda r: int(cast("int", r["revision_seq"])))

    multi_rev_keys = sorted(
        [nk for nk, grp in chains.items() if len(grp) > 1],
        key=_deterministic_key_rank,
    )
    non_live_or_special_keys = sorted(
        [
            nk
            for nk, grp in chains.items()
            if len(grp) == 1
            and (
                grp[0]["vintage_source"] != "LIVE_OBSERVED_INGEST"
                or grp[0]["match_status"]
                in {
                    "MATCHED_DELISTED_OR_BANKRUPT",
                    "NON_PUBLIC_GOV_COOP",
                    "NON_PUBLIC_PRIVATE_PE",
                    "UNRESOLVED",
                }
            )
        ],
        key=_deterministic_key_rank,
    )
    non_live_set = set(non_live_or_special_keys)
    remaining_single_keys = sorted(
        [
            nk
            for nk, grp in chains.items()
            if len(grp) == 1 and nk not in non_live_set
        ],
        key=_deterministic_key_rank,
    )

    selected_rows: list[dict[str, object]] = []
    selected_keys: set[tuple[object, ...]] = set()

    def _try_add_chains(candidates: list[tuple[object, ...]], budget_limit: int) -> None:
        for nk in candidates:
            if nk in selected_keys:
                continue
            grp = chains[nk]
            if len(selected_rows) + len(grp) <= budget_limit:
                selected_keys.add(nk)
                selected_rows.extend(grp)
            if len(selected_rows) >= budget_limit:
                break

    multi_budget = int(target_rows * 0.60)
    special_budget = min(target_rows, multi_budget + int(target_rows * 0.20))

    _try_add_chains(multi_rev_keys, multi_budget)
    _try_add_chains(non_live_or_special_keys, special_budget)
    _try_add_chains(remaining_single_keys, target_rows)
    _try_add_chains(non_live_or_special_keys, target_rows)
    _try_add_chains(multi_rev_keys, target_rows)

    result_table = rows_to_arrow_table(selected_rows, contract)
    return sort_table_for_contract(result_table, contract)
