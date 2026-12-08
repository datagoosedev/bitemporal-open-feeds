# bitemporal-open-feeds

Open-source declarative YAML specifications, point-in-time Parquet ingestion drivers, and the [`bitemporal-dev`](https://pypi.org/project/bitemporal-dev/) Python client powering public regulatory, financial, macro, healthcare, and energy datasets on **[bitemporal.dev](https://bitemporal.dev)**.

Every feed enforces a strict 20-column bitemporal Parquet envelope (`event_period_end_utc`, `known_time_utc`, `initial_known_time_utc`, `revision_seq`, `record_op`, `payload_sha256`) so quantitative backtests and ML pipelines stay free of look-ahead bias and silent upstream overwrites.

## Python Quickstart (`pip install bitemporal-dev`)

```bash
pip install bitemporal-dev
```

```python
import bitemporal

# Load a free public sample directly into Arrow, Polars, Pandas, or DuckDB
tbl = bitemporal.load("us_cftc_cot_tff_pit_v1", as_of="2026-01-01", backend="arrow")

# Search all 111+ live datasets
feeds = bitemporal.list_datasets(query="treasury")
```

## Hosted Parquet & DuckDB Guides

Query live sample and full point-in-time Parquet files directly over HTTPS without running scrapers yourself:

- **Catalog & Schemas:** https://bitemporal.dev/datasets
- **DuckDB & Python Guides:** https://bitemporal.dev/guides
- **PyPI Client:** https://pypi.org/project/bitemporal-dev/
- **Live Revision Feed:** https://bitemporal.dev/revisions

```sql
INSTALL httpfs; LOAD httpfs;

SELECT effective_date, rate_type, percent_rate, volume_in_billions
FROM 'https://bitemporal.dev/v1/sample/us_nyfed_reference_rates_pit_v1.parquet'
WHERE rate_type IN ('SOFR', 'EFFR')
ORDER BY effective_date DESC
LIMIT 20;
```

## Run Feeds Locally

```bash
uv sync --extra dev
uv run pytest -q
uv run python scripts/ingest_open_feeds.py --list
uv run python scripts/ingest_open_feeds.py --dataset us_nyfed_reference_rates_pit_v1 --out ./out
```

## Open-Source Feed Registry (81 feeds)

| Dataset ID | Title | Vertical | Cadence |
| --- | --- | --- | --- |
| [`ai_huggingface_models_pit_v1`](https://bitemporal.dev/datasets/ai_huggingface_models_pit_v1) | Hugging Face Top 500 AI Models Download & Adoption Velocity | AI & Cloud Compute | daily |
| [`ai_provider_status_degradation_pit_v1`](https://bitemporal.dev/datasets/ai_provider_status_degradation_pit_v1) | Frontier AI & Inference Provider Component Status & Degradation Log | AI & Cloud Compute | hourly |
| [`at_basg_drug_shortages_pit_v1`](https://bitemporal.dev/datasets/at_basg_drug_shortages_pit_v1) | Austria BASG Medicine Shortages & Parallel Export Bans | Healthcare & Pharma | daily |
| [`be_elia_unit_outages_pit_v1`](https://bitemporal.dev/datasets/be_elia_unit_outages_pit_v1) | Belgium Elia Power Generation & BESS Unit Unavailabilities (ods202) | Energy & Utilities | daily |
| [`ca_hc_drug_product_status_pit_v1`](https://bitemporal.dev/datasets/ca_hc_drug_product_status_pit_v1) | Health Canada Drug Product Database Status History | Healthcare & Pharma | daily |
| [`ca_hc_drug_products_pit_v1`](https://bitemporal.dev/datasets/ca_hc_drug_products_pit_v1) | Health Canada Drug Product Database Master Products | Healthcare & Pharma | daily |
| [`ch_swissmedic_packages_pit_v1`](https://bitemporal.dev/datasets/ch_swissmedic_packages_pit_v1) | Swissmedic Authorized Medicinal Packages & Discontinuations | Healthcare & Pharma | daily |
| [`ch_swissmedic_preparations_pit_v1`](https://bitemporal.dev/datasets/ch_swissmedic_preparations_pit_v1) | Swissmedic Authorized Human & Veterinary Medicinal Preparations | Healthcare & Pharma | daily |
| [`crypto_defillama_protocols_pit_v1`](https://bitemporal.dev/datasets/crypto_defillama_protocols_pit_v1) | DeFi Protocol Total Value Locked (TVL) & Market Cap Snapshots (DeFiLlama) | Capital Markets & Short Interest | daily |
| [`crypto_defillama_stablecoins_pit_v1`](https://bitemporal.dev/datasets/crypto_defillama_stablecoins_pit_v1) | Global Stablecoin Circulating Supply History (DeFiLlama) | Macro & Sovereign Finance | daily |
| [`crypto_deribit_options_pit_v1`](https://bitemporal.dev/datasets/crypto_deribit_options_pit_v1) | Deribit BTC & ETH Options Surface, Futures & Funding Rate Snapshots | Capital Markets & Short Interest | hourly |
| [`ct_dcp_liquor_suspensions_pit_v1`](https://bitemporal.dev/datasets/ct_dcp_liquor_suspensions_pit_v1) | Connecticut DCP Active & Scheduled Liquor Suspensions | Alcohol & Regulatory | daily |
| [`de_bfarm_drug_shortages_pit_v1`](https://bitemporal.dev/datasets/de_bfarm_drug_shortages_pit_v1) | Germany BfArM PharmNet Medicine Supply Shortages Register | Healthcare & Pharma | daily |
| [`es_aemps_drug_shortages_pit_v1`](https://bitemporal.dev/datasets/es_aemps_drug_shortages_pit_v1) | Spain AEMPS CIMA Medicine Supply Problems (Problemas de Suministro) | Healthcare & Pharma | daily |
| [`eu_dgcomp_cases_pit_v1`](https://bitemporal.dev/datasets/eu_dgcomp_cases_pit_v1) | EC DG COMP Mergers, Foreign Subsidies & DMA Cases | Competition & M&A | daily |
| [`eu_ecb_fx_rates_pit_v1`](https://bitemporal.dev/datasets/eu_ecb_fx_rates_pit_v1) | ECB Historical Euro Foreign Exchange Reference Rates (1999 to Present) | Macro & Sovereign Finance | daily |
| [`eu_ema_shortages_referrals_pit_v1`](https://bitemporal.dev/datasets/eu_ema_shortages_referrals_pit_v1) | EMA Drug Shortages, Referrals & Post-Authorisation | Healthcare & Pharma | daily |
| [`fr_amf_short_positions_pit_v1`](https://bitemporal.dev/datasets/fr_amf_short_positions_pit_v1) | France AMF Public Net Short Positions | Capital Markets | daily |
| [`global_noaa_geomagnetic_kp_pit_v1`](https://bitemporal.dev/datasets/global_noaa_geomagnetic_kp_pit_v1) | NOAA SWPC Planetary Geomagnetic Storm Index (Kp & A-Index) | Energy & Utilities | daily |
| [`global_usgs_earthquakes_pit_v1`](https://bitemporal.dev/datasets/global_usgs_earthquakes_pit_v1) | USGS Global M4.5+ Seismic & Catastrophe Events (30-Day Rolling) | Energy & Utilities | daily |
| [`global_worldbank_gdp_pit_v1`](https://bitemporal.dev/datasets/global_worldbank_gdp_pit_v1) | Global World Bank GDP (Current USD, 200+ Countries, 2005 to Present) | Macro & Sovereign Finance | weekly |
| [`it_aifa_drug_shortages_pit_v1`](https://bitemporal.dev/datasets/it_aifa_drug_shortages_pit_v1) | Italy AIFA Temporarily Deficient Medicines Register (Farmaci Carenti) | Healthcare & Pharma | daily |
| [`nasdaq_listing_deficiencies_pit_v1`](https://bitemporal.dev/datasets/nasdaq_listing_deficiencies_pit_v1) | NASDAQ Listed Deficiency & Financial Status Alerts (D/E/Q/G/H/J/K) | Capital Markets & Short Interest | daily |
| [`no_finanstilsynet_ssr_pit_v1`](https://bitemporal.dev/datasets/no_finanstilsynet_ssr_pit_v1) | Norway Finanstilsynet Short Sale Register (SSR) | Capital Markets | daily |
| [`nyfed_soma_seclending_specials_pit_v1`](https://bitemporal.dev/datasets/nyfed_soma_seclending_specials_pit_v1) | NY Fed SOMA Treasury Securities Lending Specials & Operations | Macro & Sovereign Finance | daily |
| [`nyse_noncompliant_issuers_pit_v1`](https://bitemporal.dev/datasets/nyse_noncompliant_issuers_pit_v1) | NYSE Noncompliant & Delinquent Listed Issuers Register | Capital Markets & Short Interest | daily |
| [`occ_options_position_limits_pit_v1`](https://bitemporal.dev/datasets/occ_options_position_limits_pit_v1) | OCC Equity Options Position Limits & Tiers Register | Capital Markets & Short Interest | daily |
| [`tech_pypi_ai_sdk_downloads_pit_v1`](https://bitemporal.dev/datasets/tech_pypi_ai_sdk_downloads_pit_v1) | AI & Data Python SDK Daily PyPI Downloads (OpenAI, Anthropic, LangChain, Transformers, DuckDB, Polars) | AI & Cloud Compute | daily |
| [`tx_tabc_credit_delinquent_pit_v1`](https://bitemporal.dev/datasets/tx_tabc_credit_delinquent_pit_v1) | Texas TABC Alcohol Credit Law Delinquent Retailers | Alcohol & Regulatory | daily |
| [`uk_fca_short_positions_pit_v1`](https://bitemporal.dev/datasets/uk_fca_short_positions_pit_v1) | UK FCA Aggregated Net Short Positions | Capital Markets | daily |
| [`uk_fcdo_sanctions_entities_pit_v1`](https://bitemporal.dev/datasets/uk_fcdo_sanctions_entities_pit_v1) | UK FCDO Sanctions List (Entities & Ships) | Sanctions & Export Controls | daily |
| [`uk_hmrc_tariff_quotas_pit_v1`](https://bitemporal.dev/datasets/uk_hmrc_tariff_quotas_pit_v1) | UK HMRC Trade Tariff Quotas & Balance Definitions | Trade & Customs | daily |
| [`uk_neso_embedded_capacity_pit_v1`](https://bitemporal.dev/datasets/uk_neso_embedded_capacity_pit_v1) | UK NESO Embedded Capacity Register | Energy & Utilities | monthly |
| [`uk_neso_tec_register_pit_v1`](https://bitemporal.dev/datasets/uk_neso_tec_register_pit_v1) | UK NESO Transmission Entry Capacity (TEC) Register | Energy & Utilities | daily |
| [`us_bls_macro_releases_pit_v1`](https://bitemporal.dev/datasets/us_bls_macro_releases_pit_v1) | US BLS Macroeconomic Releases (CPI, Core CPI, Nonfarm Payrolls, Unemployment & PPI) | Macro & Sovereign Finance | daily |
| [`us_cftc_cot_disaggregated_pit_v1`](https://bitemporal.dev/datasets/us_cftc_cot_disaggregated_pit_v1) | US CFTC Disaggregated Commitments of Traders (COT) Futures Positioning | Capital Markets & Short Interest | weekly |
| [`us_cftc_cot_tff_pit_v1`](https://bitemporal.dev/datasets/us_cftc_cot_tff_pit_v1) | US CFTC Traders in Financial Futures (TFF) COT Positioning | Capital Markets & Short Interest | weekly |
| [`us_cisa_kev_exploited_vulns_pit_v1`](https://bitemporal.dev/datasets/us_cisa_kev_exploited_vulns_pit_v1) | US CISA Known Exploited Vulnerabilities Catalog | Cybersecurity & Threats | daily |
| [`us_cpsc_product_recalls_pit_v1`](https://bitemporal.dev/datasets/us_cpsc_product_recalls_pit_v1) | US CPSC Consumer Product Safety Recalls (Full History) | Consumer & Retail Safety | daily |
| [`us_dol_msha_mines_pit_v1`](https://bitemporal.dev/datasets/us_dol_msha_mines_pit_v1) | US DOL MSHA Active & Historical Mines Registry | Mining & Industrials | weekly |
| [`us_drought_monitor_pit_v1`](https://bitemporal.dev/datasets/us_drought_monitor_pit_v1) | US Drought Monitor Weekly Area Severity (D0 to D4, 2000 to Present) | Energy & Utilities | weekly |
| [`us_equity_trading_halts_pit_v1`](https://bitemporal.dev/datasets/us_equity_trading_halts_pit_v1) | US Equity Intraday Trading Halts & Resumptions (NASDAQ Trader RSS) | Capital Markets & Short Interest | hourly |
| [`us_fda_device_recalls_pit_v1`](https://bitemporal.dev/datasets/us_fda_device_recalls_pit_v1) | US FDA Medical Device Enforcement Reports & Recalls (2025+) | Healthcare & Pharma | weekly |
| [`us_fda_drug_approvals_pit_v1`](https://bitemporal.dev/datasets/us_fda_drug_approvals_pit_v1) | US FDA Drugs@FDA Drug Approvals & Regulatory Submissions | Healthcare & Pharma | weekly |
| [`us_fda_drug_recalls_pit_v1`](https://bitemporal.dev/datasets/us_fda_drug_recalls_pit_v1) | US FDA Drug Enforcement Reports & Recalls (2025+) | Healthcare & Pharma | weekly |
| [`us_fda_drug_shortages_pit_v1`](https://bitemporal.dev/datasets/us_fda_drug_shortages_pit_v1) | US openFDA Package-NDC Shortages & Therapeutic Classes | Healthcare & Pharma | daily |
| [`us_fda_food_recalls_pit_v1`](https://bitemporal.dev/datasets/us_fda_food_recalls_pit_v1) | US FDA Food Enforcement Reports & Recalls (Full History) | Healthcare & Pharma | weekly |
| [`us_fda_rems_programs_pit_v1`](https://bitemporal.dev/datasets/us_fda_rems_programs_pit_v1) | US FDA Risk Evaluation & Mitigation Strategies (REMS) Products | Healthcare & Pharma | daily |
| [`us_fdic_failed_banks_pit_v1`](https://bitemporal.dev/datasets/us_fdic_failed_banks_pit_v1) | US FDIC Bank Failures & Assistance Transactions (1934 to Present) | Macro & Sovereign Finance | daily |
| [`us_federal_register_rules_pit_v1`](https://bitemporal.dev/datasets/us_federal_register_rules_pit_v1) | US Federal Register Rules, Proposed Rules & Executive Orders | Government & Procurement | daily |
| [`us_fhfa_hpi_pit_v1`](https://bitemporal.dev/datasets/us_fhfa_hpi_pit_v1) | US FHFA House Price Index (National, State & Metro, 1975 to Present) | Macro & Sovereign Finance | monthly |
| [`us_finra_ats_darkpool_pit_v1`](https://bitemporal.dev/datasets/us_finra_ats_darkpool_pit_v1) | US FINRA ATS & Off-Exchange Dark Pool Weekly Summary | Capital Markets & Short Interest | weekly |
| [`us_finra_regsho_short_volume_pit_v1`](https://bitemporal.dev/datasets/us_finra_regsho_short_volume_pit_v1) | US FINRA Daily Reg SHO Short Sale Volume (Off-Exchange TRFs) | Capital Markets & Short Interest | daily |
| [`us_fred_high_yield_oas_pit_v1`](https://bitemporal.dev/datasets/us_fred_high_yield_oas_pit_v1) | US High-Yield Credit Spreads (ICE BofA HY Option-Adjusted Spread via FRED) | Macro & Sovereign Finance | daily |
| [`us_fred_retail_sales_pit_v1`](https://bitemporal.dev/datasets/us_fred_retail_sales_pit_v1) | US Monthly Retail & Food Services Sales (Census MARTS via FRED, 1992 to Present) | Macro & Sovereign Finance | daily |
| [`us_freddie_mac_pmms_pit_v1`](https://bitemporal.dev/datasets/us_freddie_mac_pmms_pit_v1) | US Freddie Mac Weekly Mortgage Rates (PMMS 30Y & 15Y, 1971 to Present) | Macro & Sovereign Finance | weekly |
| [`us_ita_csl_entities_pit_v1`](https://bitemporal.dev/datasets/us_ita_csl_entities_pit_v1) | US ITA Consolidated Screening List (Entities, Vessels & Aircraft) | Sanctions & Export Controls | daily |
| [`us_kalshi_markets_pit_v1`](https://bitemporal.dev/datasets/us_kalshi_markets_pit_v1) | Kalshi CFTC-Regulated Prediction Market Odds & Open Interest | Capital Markets & Short Interest | hourly |
| [`us_miso_gi_queue_pit_v1`](https://bitemporal.dev/datasets/us_miso_gi_queue_pit_v1) | US MISO Generator Interconnection Queue | Energy & Utilities | daily |
| [`us_nasa_firms_modis_thermal_pit_v1`](https://bitemporal.dev/datasets/us_nasa_firms_modis_thermal_pit_v1) | NASA FIRMS MODIS Satellite Active Fire & Thermal Anomalies (USA 7-Day) | Energy & Utilities | daily |
| [`us_nhtsa_odi_investigations_pit_v1`](https://bitemporal.dev/datasets/us_nhtsa_odi_investigations_pit_v1) | US NHTSA ODI Auto Defect Investigations (FLAT_INV) | Automotive & Mobility | daily |
| [`us_nyfed_reference_rates_pit_v1`](https://bitemporal.dev/datasets/us_nyfed_reference_rates_pit_v1) | NY Fed Benchmark Reference Rates (SOFR, EFFR, OBFR, TGCR & BGCR) | Macro & Sovereign Finance | daily |
| [`us_nyfed_repo_rrp_pit_v1`](https://bitemporal.dev/datasets/us_nyfed_repo_rrp_pit_v1) | NY Fed Repo & Overnight Reverse Repo (ON RRP) Operations | Macro & Sovereign Finance | daily |
| [`us_polymarket_odds_pit_v1`](https://bitemporal.dev/datasets/us_polymarket_odds_pit_v1) | Polymarket Active Prediction Market Odds & Volume Snapshots | Capital Markets & Short Interest | hourly |
| [`us_sec_10k_10q_filings_pit_v1`](https://bitemporal.dev/datasets/us_sec_10k_10q_filings_pit_v1) | US SEC Form 10-K & 10-Q Periodic Financial Filings | SEC Filings | hourly |
| [`us_sec_6k_20f_foreign_pit_v1`](https://bitemporal.dev/datasets/us_sec_6k_20f_foreign_pit_v1) | US SEC Form 6-K & 20-F Foreign Private Issuer (ADR) Filings | SEC Filings | hourly |
| [`us_sec_form13f_holdings_pit_v1`](https://bitemporal.dev/datasets/us_sec_form13f_holdings_pit_v1) | US SEC Form 13F-HR Institutional Investment Manager Filings | SEC Filings | hourly |
| [`us_sec_form144_sales_pit_v1`](https://bitemporal.dev/datasets/us_sec_form144_sales_pit_v1) | US SEC Form 144 Planned Restricted Stock Sales | SEC Filings | hourly |
| [`us_sec_form8k_events_pit_v1`](https://bitemporal.dev/datasets/us_sec_form8k_events_pit_v1) | US SEC Form 8-K Current Report Material Events & Item Codes | SEC Filings | hourly |
| [`us_sec_formd_offerings_pit_v1`](https://bitemporal.dev/datasets/us_sec_formd_offerings_pit_v1) | US SEC Form D Private Placement & Startup Fundraising Filings | SEC Filings | hourly |
| [`us_sec_forms1_ipo_pit_v1`](https://bitemporal.dev/datasets/us_sec_forms1_ipo_pit_v1) | US SEC Form S-1 & S-1/A IPO Registration Filings | SEC Filings | hourly |
| [`us_sec_nport_etf_filings_pit_v1`](https://bitemporal.dev/datasets/us_sec_nport_etf_filings_pit_v1) | US SEC Form NPORT-P Mutual Fund & ETF Portfolio Filings | SEC Filings | hourly |
| [`us_sec_sc13d_activist_pit_v1`](https://bitemporal.dev/datasets/us_sec_sc13d_activist_pit_v1) | US SEC Schedule 13D & 13D/A Activist Beneficial Ownership Filings | SEC Filings | hourly |
| [`us_sec_sc13g_ownership_pit_v1`](https://bitemporal.dev/datasets/us_sec_sc13g_ownership_pit_v1) | US SEC Schedule 13G & 13G/A Passive Beneficial Ownership Filings | SEC Filings | hourly |
| [`us_sec_xbrl_fundamentals_pit_v1`](https://bitemporal.dev/datasets/us_sec_xbrl_fundamentals_pit_v1) | US SEC XBRL Financial Statement Core Fundamentals (DERA Quarterly) | SEC Filings | weekly |
| [`us_treasury_auctions_pit_v1`](https://bitemporal.dev/datasets/us_treasury_auctions_pit_v1) | US Treasury Securities Auction Results & Bid-to-Cover | Macro & Sovereign Finance | daily |
| [`us_treasury_avg_interest_rates_pit_v1`](https://bitemporal.dev/datasets/us_treasury_avg_interest_rates_pit_v1) | US Treasury Average Interest Rates on Sovereign Debt (2001 to Present) | Macro & Sovereign Finance | monthly |
| [`us_treasury_debt_to_penny_pit_v1`](https://bitemporal.dev/datasets/us_treasury_debt_to_penny_pit_v1) | US National Debt to the Penny (Daily, 1993 to Present) | Macro & Sovereign Finance | daily |
| [`us_treasury_dts_cash_pit_v1`](https://bitemporal.dev/datasets/us_treasury_dts_cash_pit_v1) | US Daily Treasury Statement (TGA Operating Cash Balance) | Macro & Sovereign Finance | daily |
| [`us_treasury_yield_curve_pit_v1`](https://bitemporal.dev/datasets/us_treasury_yield_curve_pit_v1) | US Treasury Daily Par Yield Curve Rates (1M to 30Y) | Macro & Sovereign Finance | daily |
| [`us_usaspending_contracts_pit_v1`](https://bitemporal.dev/datasets/us_usaspending_contracts_pit_v1) | US Federal Contracts ($1M+ Awards & Modifications, USAspending) | Government & Procurement | daily |

## License

MIT
