# bitemporal-dev

Thin Python client for [bitemporal.dev](https://bitemporal.dev) point-in-time Parquet datasets — zero-lookahead `as_of` filtering over 111+ regulatory, SEC EDGAR, CFTC COT, US Treasury, macro, and derivatives feeds via DuckDB, Arrow, Polars, or Pandas.

## Install

```bash
pip install bitemporal-dev
# Optional dataframe backends:
pip install "bitemporal-dev[polars]"
pip install "bitemporal-dev[pandas]"
```

## Quickstart

```python
import bitemporal

# Load a free public sample directly into Arrow, Polars, or Pandas
tbl = bitemporal.load("us_cftc_cot_tff_pit_v1", as_of="2025-01-01", backend="arrow")

# Filter & search the live catalog
feeds = bitemporal.list_datasets(query="treasury")

# Full archive (set BITEMPORAL_API_KEY env var or pass api_key=...)
df = bitemporal.load(
    "us_sec_xbrl_fundamentals_pit_v1",
    sample=False,
    as_of="2025-06-30",
    backend="polars",
)
```

## License

MIT — see [bitemporal-dev/bitemporal-open-feeds](https://github.com/bitemporal-dev/bitemporal-open-feeds).
