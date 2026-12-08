#!/usr/bin/env python3
"""Open-source CLI for running declarative bitemporal.dev Parquet feeds locally or to R2."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
from datetime import UTC, datetime, date
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from pit_catalog.drivers.contract import DeclarativeDatasetContract
from pit_catalog.drivers.engine import make_declarative_fetcher
from pit_catalog.drivers.spec import DeclarativeDatasetSpec, load_declarative_specs
from pit_catalog.envelope import canonical_payload_hash
from pit_catalog.r2_client import CloudflareR2RestAdapter, CloudflareR2S3Adapter
from pit_catalog.sampler import build_eval_extract
from pit_catalog.writer import rows_to_arrow_table, sort_table_for_contract


def _select_specs(
    all_specs: dict[str, DeclarativeDatasetSpec], selector: str
) -> list[DeclarativeDatasetSpec]:
    sel = selector.strip()
    if sel in {"all", "tier:all"}:
        return [s for s in all_specs.values() if s.cron_enabled]
    if sel.startswith("tier:"):
        cadence = sel.split(":", 1)[1].strip()
        return [s for s in all_specs.values() if s.cron_enabled and s.cadence == cadence]
    wanted = [x.strip() for x in sel.split(",") if x.strip()]
    out: list[DeclarativeDatasetSpec] = []
    for ds_id in wanted:
        if ds_id not in all_specs:
            raise SystemExit(f"Unknown dataset_id: {ds_id}")
        out.append(all_specs[ds_id])
    return out


def _table_to_parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="zstd")
    return buf.getvalue()


def _serialize_preview_value(val: object) -> object:
    if val is None or isinstance(val, (bool, int, float, str)):
        return val
    if isinstance(val, datetime):
        return val.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(val, date):
        return val.isoformat()
    return str(val)


def _timestamp_bounds(table: pa.Table, col_name: str) -> tuple[str | None, str | None]:
    if col_name not in table.column_names or table.num_rows == 0:
        return None, None
    vals = [v for v in table.column(col_name).to_pylist() if v is not None]
    if not vals:
        return None, None
    lo, hi = min(vals), max(vals)
    return str(_serialize_preview_value(lo)), str(_serialize_preview_value(hi))


def _build_sync_sidecar(
    ds_id: str,
    merged: pa.Table,
    sample: pa.Table,
    full_bytes: bytes,
    sample_bytes: bytes,
    now_utc: datetime,
) -> dict[str, object]:
    min_ev, max_ev = _timestamp_bounds(merged, "event_period_end_utc")
    min_obs, max_obs = _timestamp_bounds(merged, "known_time_utc")
    preview_slice = sample.slice(0, min(5, sample.num_rows))
    preview_rows = [
        {
            str(k): _serialize_preview_value(v)
            for k, v in row.items()
            if str(k) != "raw_payload_json"
        }
        for row in preview_slice.to_pylist()
    ]
    return {
        "dataset_id": ds_id,
        "row_count": int(merged.num_rows),
        "sample_row_count": int(sample.num_rows),
        "size_bytes": len(full_bytes),
        "sample_size_bytes": len(sample_bytes),
        "sha256": hashlib.sha256(full_bytes).hexdigest(),
        "sample_sha256": hashlib.sha256(sample_bytes).hexdigest(),
        "min_event_time": min_ev,
        "max_event_time": max_ev,
        "event_time_range": [min_ev, max_ev],
        "min_observed_at": min_obs,
        "max_observed_at": max_obs,
        "observed_at_range": [min_obs, max_obs],
        "schema": [
            {"name": f.name, "type": str(f.type), "nullable": f.nullable}
            for f in merged.schema
        ],
        "preview_rows": preview_rows,
        "updated_at_utc": now_utc.astimezone(UTC).isoformat().replace("+00:00", "Z"),
    }


def _merge_append_only(
    baseline: pa.Table | None, incoming: pa.Table, key_cols: tuple[str, ...]
) -> pa.Table:
    if baseline is None or baseline.num_rows == 0:
        return incoming
    if incoming.num_rows == 0:
        return baseline
    combined = pa.concat_tables([baseline, incoming], promote_options="default")
    seen: set[tuple[object, ...]] = set()
    keep_indices: list[int] = []
    cols = [combined.column(c).to_pylist() for c in (*key_cols, "payload_sha256")]
    for idx in range(combined.num_rows):
        sig = tuple(col[idx] for col in cols)
        if sig not in seen:
            seen.add(sig)
            keep_indices.append(idx)
    return combined.take(keep_indices)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Fetch declarative bitemporal.dev Parquet feeds")
    parser.add_argument("--list", action="store_true", help="List all available open-source feeds")
    parser.add_argument("--dataset", default="", help="Dataset ID(s) or tier:<hourly|daily|weekly|monthly|all>")
    parser.add_argument("--out", default="./out", help="Local output directory for Parquet files")
    parser.add_argument("--source", choices=["local", "r2"], default="local", help="Output destination")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and validate without writing")
    args = parser.parse_args(argv)

    all_specs = load_declarative_specs()
    if args.list:
        for ds_id, spec in sorted(all_specs.items()):
            print(f"{ds_id:45s}  {spec.cadence:8s}  {spec.vertical}")
        print(f"\nTotal declarative feeds: {len(all_specs)}")
        return 0

    if not args.dataset:
        parser.error("Provide --list or --dataset <id|tier:...>")

    specs = _select_specs(all_specs, args.dataset)
    r2: CloudflareR2RestAdapter | CloudflareR2S3Adapter | None = None
    if args.source == "r2" and not args.dry_run:
        account_id = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "").strip()
        bucket = os.environ.get("R2_BUCKET_NAME", "bitemporal-catalog-prod").strip()
        access_key = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
        secret_key = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
        api_token = os.environ.get("CLOUDFLARE_API_TOKEN", "").strip()
        if account_id and access_key and secret_key:
            r2 = CloudflareR2S3Adapter(
                account_id=account_id,
                access_key_id=access_key,
                secret_access_key=secret_key,
                bucket_name=bucket,
            )
        elif account_id and api_token:
            r2 = CloudflareR2RestAdapter(account_id=account_id, api_token=api_token, bucket_name=bucket)
        else:
            raise SystemExit(
                "Set CLOUDFLARE_ACCOUNT_ID + (R2_ACCESS_KEY_ID & R2_SECRET_ACCESS_KEY) or CLOUDFLARE_API_TOKEN"
            )

    out_dir = Path(args.out)
    now_utc = datetime.now(UTC)
    failures: list[str] = []
    results: list[dict[str, object]] = []

    with httpx.Client(timeout=60.0, follow_redirects=True) as client:
        for spec in specs:
            ds_id = spec.dataset_id
            try:
                contract = DeclarativeDatasetContract(spec)
                baseline: pa.Table | None = None
                if r2 is not None:
                    raw_prev = r2.get_bytes(f"datasets/{ds_id}/latest.parquet")
                    if raw_prev is not None:
                        baseline = pq.read_table(io.BytesIO(raw_prev))
                elif (out_dir / f"{ds_id}.parquet").exists():
                    baseline = pq.read_table(out_dir / f"{ds_id}.parquet")

                fetcher = make_declarative_fetcher(spec)
                rows, notes = fetcher(
                    ds_id,
                    baseline,
                    client=client,
                    now_utc=now_utc,
                    lookback_days=14,
                    max_epa_quarters=1,
                )
                hash_cols = [c.name for c in spec.columns if not c.exclude_from_hash]
                for r in rows:
                    if r.get("revision_seq") is None:
                        r["revision_seq"] = 0
                    if not r.get("record_op"):
                        r["record_op"] = "ORIGINAL"
                    if r.get("initial_known_time_utc") is None:
                        r["initial_known_time_utc"] = r.get("known_time_utc", now_utc)
                    if not r.get("payload_sha256"):
                        r["payload_sha256"] = canonical_payload_hash(
                            [(c, r.get(c)) for c in hash_cols]
                        )
                incoming = rows_to_arrow_table(rows, contract)
                merged = _merge_append_only(baseline, incoming, spec.natural_key_columns)
                merged = sort_table_for_contract(merged, contract)
                sample = build_eval_extract(merged, contract)

                if not args.dry_run:
                    full_bytes = _table_to_parquet_bytes(merged)
                    sample_bytes = _table_to_parquet_bytes(sample)
                    if r2 is not None:
                        r2.put_bytes(
                            f"datasets/{ds_id}/latest.parquet",
                            full_bytes,
                            content_type="application/vnd.apache.parquet",
                        )
                        r2.put_bytes(
                            f"public/samples/{ds_id}.parquet",
                            sample_bytes,
                            content_type="application/vnd.apache.parquet",
                        )
                        sidecar = _build_sync_sidecar(
                            ds_id, merged, sample, full_bytes, sample_bytes, now_utc
                        )
                        r2.put_bytes(
                            f"public/open_feeds_sync/{ds_id}.json",
                            (json.dumps(sidecar, indent=2, sort_keys=True) + "\n").encode("utf-8"),
                            content_type="application/json; charset=utf-8",
                        )
                    else:
                        out_dir.mkdir(parents=True, exist_ok=True)
                        (out_dir / f"{ds_id}.parquet").write_bytes(full_bytes)
                        (out_dir / f"{ds_id}.sample.parquet").write_bytes(sample_bytes)

                results.append(
                    {"dataset_id": ds_id, "rows": merged.num_rows, "fetched": len(rows), "notes": notes}
                )
                print(f"[ok] {ds_id}: fetched={len(rows)} total_rows={merged.num_rows}")
            except Exception as exc:
                failures.append(f"{ds_id}: {exc}")
                print(f"[err] {ds_id}: {exc}", file=sys.stderr)

    print(json.dumps({"ok": len(results), "failed": len(failures), "results": results}, indent=2))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
