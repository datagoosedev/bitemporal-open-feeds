"""Shared SEC ticker/CIK/entity resolution helpers for declarative and expansion feeds."""

from __future__ import annotations

import os
import re
import threading
import time
import weakref
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import cast

import httpx

from pit_catalog.entity_bridge import make_unresolved_entity_id
from pit_catalog.envelope import MatchStatus, ensure_utc

SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
_DEFAULT_SEC_UA = "bitemporal.dev support@bitemporal.dev"

_RESOLVER_CORP_SUFFIX_RE = re.compile(
    r"\b(?:incorporated|inc|corporation|corp|company|co|limited|ltd|llc|llp|lp|plc|"
    r"holdings|holding|group|usa|us|the|and|sa|sas|ag|gmbh|bv|nv|sp|spa|srl|ab|as|asa)\b",
    re.IGNORECASE,
)
_TRAILING_PARENS_RE = re.compile(r"\s*\([^)]*\)\s*")
_GOV_COOP_RE = re.compile(
    r"\b(?:authority|municipal|muni|city\s+of|town\s+of|county|public\s+utility|"
    r"pud|cooperative|co-op|coop|electric\s+membership|emc|tva|tennessee\s+valley|"
    r"santee\s+cooper|bonneville|reclamation|water\s+&\s+power|power\s+board|"
    r"utilities\s+board|light\s+department|forest\s+service|usda|blm|bia|fws|nps|dod)\b",
    re.IGNORECASE,
)

# Normalized entity name -> (10-digit SEC CIK, primary ticker) for listed subsidiaries/parents
SUBSIDIARY_CIK_MAP: dict[str, tuple[str, str]] = {
    "KINDER MORGAN": ("0001506307", "KMI"),
    "TENNESSEE GAS PIPELINE": ("0001506307", "KMI"),
    "EL PASO NATURAL GAS": ("0001506307", "KMI"),
    "PACIFIC GAS ELECTRIC": ("0001004980", "PCG"),
    "SOUTHERN CALIFORNIA EDISON": ("0000827052", "EIX"),
    "SAN DIEGO GAS ELECTRIC": ("0001032208", "SRE"),
    "AMERICAN ELECTRIC POWER": ("0000004904", "AEP"),
    "ENTERGY": ("0000065984", "ETR"),
    "XCEL ENERGY": ("0000072903", "XEL"),
    "AMEREN": ("0001002910", "AEE"),
    "CONSUMERS ENERGY": ("0000811156", "CMS"),
    "DTE ELECTRIC": ("0000936340", "DTE"),
    "EVERGY": ("0001711269", "EVRG"),
    "OKLAHOMA GAS ELECTRIC": ("0001021635", "OGE"),
    "FLORIDA POWER LIGHT": ("0000753308", "NEE"),
    "NEXTERA ENERGY": ("0000753308", "NEE"),
    "DUKE ENERGY": ("0001326160", "DUK"),
    "ALABAMA POWER": ("0000092122", "SO"),
    "GEORGIA POWER": ("0000092122", "SO"),
    "DOMINION ENERGY": ("0000715957", "D"),
    "CONSTELLATION ENERGY": ("0001868275", "CEG"),
    "NRG ENERGY": ("0001013871", "NRG"),
    "VISTRA": ("0001692819", "VST"),
    "EVERSOURCE": ("0000072741", "ES"),
    "NATIONAL GRID": ("0001004315", "NGG"),
    "MICRON TECHNOLOGY": ("0000723125", "MU"),
    "ITC": ("0001122304", "FTS"),
    "JANSSEN PHARMACEUTICALS": ("0000200406", "JNJ"),
    "JANSSEN RESEARCH DEVELOPMENT": ("0000200406", "JNJ"),
    "JANSSEN BIOTECH": ("0000200406", "JNJ"),
    "JOHNSON JOHNSON": ("0000200406", "JNJ"),
    "PFIZER": ("0000078003", "PFE"),
    "HOSPIRA": ("0000078003", "PFE"),
    "WYETH": ("0000078003", "PFE"),
    "SEAGEN": ("0000078003", "PFE"),
    "ABBVIE": ("0001551152", "ABBV"),
    "ALLERGAN": ("0001551152", "ABBV"),
    "MERCK SHARP DOHME": ("0000310158", "MRK"),
    "ELI LILLY": ("0000059478", "LLY"),
    "BRISTOL MYERS SQUIBB": ("0000014272", "BMY"),
    "CELGENE": ("0000014272", "BMY"),
    "AMGEN": ("0000318154", "AMGN"),
    "GILEAD SCIENCES": ("0000882095", "GILD"),
    "BAXTER HEALTHCARE": ("0000010456", "BAX"),
    "BAXTER INTERNATIONAL": ("0000010456", "BAX"),
    "MYLAN": ("0001792044", "VTRS"),
    "VIATRIS": ("0001792044", "VTRS"),
    "TEVA PHARMACEUTICALS": ("0000818686", "TEVA"),
    "TEVA": ("0000818686", "TEVA"),
    "ACTAVIS": ("0000818686", "TEVA"),
    "ASTRAZENECA": ("0000901832", "AZN"),
    "NOVARTIS": ("0001114448", "NVS"),
    "NOVO NORDISK": ("0000353278", "NVO"),
    "TAKEDA": ("0001395064", "TAK"),
    "BIOGEN": ("0000875045", "BIIB"),
    "ALNYLAM": ("0001178670", "ALNY"),
    "SANOFI": ("0001121404", "SNY"),
    "GSK": ("0001131399", "GSK"),
    "GLAXOSMITHKLINE": ("0001131399", "GSK"),
    "REGENERON": ("0000872589", "REGN"),
    "VERTEX PHARMACEUTICALS": ("0000875320", "VRTX"),
    "MODERNA": ("0001682852", "MRNA"),
    "DIGITALOCEAN": ("0001582961", "DOCN"),
    "COREWEAVE": ("0001769628", "CRWV"),
    "CHEMOURS": ("0001627223", "CC"),
    "DOW CHEMICAL": ("0001751788", "DOW"),
    "EXXONMOBIL": ("0000034088", "XOM"),
    "EXXON MOBIL": ("0000034088", "XOM"),
    "CHEVRON": ("0000093410", "CVX"),
    "COMMONWEALTH EDISON": ("0001109357", "EXC"),
    "COMED": ("0001109357", "EXC"),
    "PECO ENERGY": ("0001109357", "EXC"),
    "FIRSTENERGY": ("0001031296", "FE"),
    "ALLIANT ENERGY": ("0000352541", "LNT"),
    "CENTERPOINT ENERGY": ("0001130310", "CNP"),
    "NISOURCE": ("0001111711", "NI"),
    "NIPSCO": ("0001111711", "NI"),
    "BERKSHIRE HATHAWAY ENERGY": ("0001067983", "BRK-B"),
    "PACIFICORP": ("0001067983", "BRK-B"),
    "CATERPILLAR": ("0000018230", "CAT"),
    "GENERAL MOTORS": ("0001467858", "GM"),
    "FORD MOTOR": ("0000037996", "F"),
    "BOOZ ALLEN HAMILTON": ("0001443646", "BAH"),
    "LEIDOS": ("0001336920", "LDOS"),
    "LEIDOS INNOVATIONS": ("0001336920", "LDOS"),
    "SCIENCE APPLICATIONS INTERNATIONAL": ("0001571123", "SAIC"),
    "SAIC": ("0001571123", "SAIC"),
    "CACI": ("0000016058", "CACI"),
    "CACI NSS": ("0000016058", "CACI"),
    "CACI ENTERPRISE SOLUTIONS": ("0000016058", "CACI"),
    "CACI FEDERAL": ("0000016058", "CACI"),
    "ACCENTURE": ("0001467373", "ACN"),
    "ACCENTURE FEDERAL SERVICES": ("0001467373", "ACN"),
    "GENERAL DYNAMICS": ("0000040533", "GD"),
    "GENERAL DYNAMICS INFORMATION TECHNOLOGY": ("0000040533", "GD"),
    "GENERAL DYNAMICS ONE SOURCE": ("0000040533", "GD"),
    "NORTHROP GRUMMAN": ("0001133421", "NOC"),
    "NORTHROP GRUMMAN SYSTEMS": ("0001133421", "NOC"),
    "LOCKHEED MARTIN": ("0000936468", "LMT"),
    "RAYTHEON": ("0000101829", "RTX"),
    "RTX": ("0000101829", "RTX"),
    "PARSONS": ("0000275880", "PSN"),
    "PARSONS GOVERNMENT SERVICES": ("0000275880", "PSN"),
    "JACOBS": ("0000052988", "J"),
    "JACOBS TECHNOLOGY": ("0000052988", "J"),
    "KBR": ("0001357615", "KBR"),
    "KBR WYLE SERVICES": ("0001357615", "KBR"),
    "ICF": ("0001362004", "ICFI"),
    "MAXIMUS": ("0001032220", "MMS"),
    "MAXIMUS FEDERAL SERVICES": ("0001032220", "MMS"),
    "CGI": ("0001061574", "GIB"),
    "CGI FEDERAL": ("0001061574", "GIB"),
    "TETRA TECH": ("0000831641", "TTEK"),
    "UNISYS": ("0000746838", "UIS"),
    "PALANTIR": ("0001321655", "PLTR"),
    "PALANTIR USG": ("0001321655", "PLTR"),
    "INTERNATIONAL BUSINESS MACHINES": ("0000051143", "IBM"),
    "IBM": ("0000051143", "IBM"),
    "ORACLE AMERICA": ("0001341439", "ORCL"),
    "CDW GOVERNMENT": ("0001402057", "CDW"),
    "V2X": ("0001601548", "VVX"),
    "ENSIGN": ("0001125376", "ENSG"),
    "ENSIGN SERVICES": ("0001125376", "ENSG"),
    "PACS": ("0002001184", "PACS"),
    "WELLTOWER": ("0000766704", "WELL"),
    "WELLTOWER OP": ("0000766704", "WELL"),
    "WELLTOWER NNN": ("0000766704", "WELL"),
    "HEALTH CARE REIT": ("0000766704", "WELL"),
    "CARETRUST REIT": ("0001590717", "CTRE"),
    "SABRA HEALTH CARE REIT": ("0001492298", "SBRA"),
    "OMEGA HEALTHCARE INVESTORS": ("0000888491", "OHI"),
    "HEALTHPEAK PROPERTIES": ("0000765880", "DOC"),
    "NATIONAL HEALTH INVESTORS": ("0000877860", "NHI"),
    "VENTAS": ("0000740260", "VTR"),
    "LTC PROPERTIES": ("0000887905", "LTC"),
    "SENIOR HOUSING PROPERTIES TRUST": ("0001075415", "DHC"),
    "DIVERSIFIED HEALTHCARE TRUST": ("0001075415", "DHC"),
    "SPTIHS PROPERTIES TRUST": ("0001075415", "DHC"),
    "SPTMNR PROPERTIES TRUST": ("0001075415", "DHC"),
    "NATIONAL HEALTHCARE": ("0001047335", "NHC"),
    "NHC OP": ("0001047335", "NHC"),
    "BROOKDALE SENIOR LIVING": ("0001332349", "BKD"),
    "BLACKROCK": ("0002012383", "BLK"),
    "WESTROCK": ("0002005951", "SW"),
    "SMURFIT WESTROCK": ("0002005951", "SW"),
}

AI_VENDOR_PARENT_MAP: dict[str, tuple[str, str]] = {
    "azure": ("0000789019", "MSFT"),
    "microsoft": ("0000789019", "MSFT"),
    "google": ("0001652044", "GOOGL"),
    "gemini": ("0001652044", "GOOGL"),
    "vertex": ("0001652044", "GOOGL"),
    "bedrock": ("0001018724", "AMZN"),
    "amazon": ("0001018724", "AMZN"),
    "aws": ("0001018724", "AMZN"),
    "meta": ("0001326801", "META"),
    "meta-llama": ("0001326801", "META"),
    "nvidia": ("0001045810", "NVDA"),
    "coreweave": ("0001769628", "CRWV"),
}

_SUBSIDIARY_EFFECTIVE_FROM_UTC: dict[str, datetime] = {
    "ALLERGAN": datetime(2020, 5, 8, tzinfo=UTC),
    "CELGENE": datetime(2019, 11, 20, tzinfo=UTC),
    "COREWEAVE": datetime(2025, 3, 28, tzinfo=UTC),
    "MYLAN": datetime(2020, 11, 16, tzinfo=UTC),
    "SEAGEN": datetime(2023, 12, 14, tzinfo=UTC),
    "SMURFIT WESTROCK": datetime(2024, 7, 5, tzinfo=UTC),
    "VIATRIS": datetime(2020, 11, 16, tzinfo=UTC),
    "WESTROCK": datetime(2024, 7, 5, tzinfo=UTC),
}

_TICKER_EFFECTIVE_FROM_UTC: dict[str, datetime] = {
    "CRWV": datetime(2025, 3, 28, tzinfo=UTC),
    "SW": datetime(2024, 7, 5, tzinfo=UTC),
    "VTRS": datetime(2020, 11, 16, tzinfo=UTC),
}

_CLIENT_SEC_CACHE: weakref.WeakKeyDictionary[
    httpx.Client, tuple[dict[str, str], dict[str, tuple[str, str]]]
] = weakref.WeakKeyDictionary()
SEC_RATE_LOCK = threading.Lock()
_last_sec_ts = 0.0


def _sec_user_agent() -> str:
    raw = os.environ.get("BITEMPORAL_SEC_USER_AGENT", "").replace("\r", "").strip()
    return raw or _DEFAULT_SEC_UA


def normalize_entity_name(name: str | None) -> str:
    """Normalize corporate entity name for deterministic SEC/subsidiary dictionary lookups."""
    if not name:
        return ""
    clean = re.sub(r"[^A-Za-z0-9\s]", " ", str(name).upper())
    clean = _RESOLVER_CORP_SUFFIX_RE.sub(" ", clean)
    return re.sub(r"\s+", " ", clean).strip()


def normalize_ticker_candidates(raw_symbol: object) -> list[str]:
    """Extract normalized candidate equity tickers from exchange symbol strings."""
    text = str(raw_symbol or "").strip().upper()
    if not text:
        return []
    first_token = text.split(",")[0].strip()
    if not first_token:
        return []
    out: list[str] = []

    def _add(sym: str) -> None:
        s = sym.strip()
        if s and s not in out:
            out.append(s)

    if "$" in first_token:
        base, _, suffix = first_token.partition("$")
        if base and suffix:
            _add(f"{base}-P{suffix}")
        _add(base)
    if " PR" in first_token:
        base, _, suffix = first_token.partition(" PR")
        if base and suffix:
            _add(f"{base}-P{suffix.strip()}")
        _add(base)
    _add(first_token)
    if "." in first_token:
        _add(first_token.replace(".", "-"))
    if "/" in first_token:
        _add(first_token.replace("/", "-"))
    if " " in first_token:
        _add(first_token.split()[0])
    return out


def sec_entity_stamp(
    cik_10: str,
    ticker: str,
    *,
    match_status: MatchStatus = "MATCHED_LISTED",
    map_kt: datetime | None = None,
    figi: str | None = None,
) -> dict[str, object]:
    """Return canonical matched PIT entity stamp columns."""
    resolved_map_kt = map_kt or datetime(2020, 1, 1, 0, 0, tzinfo=UTC)
    resolved_figi = figi.strip() if figi and figi.strip() else f"SECFIGI{cik_10}"
    return {
        "entity_id": f"CIK_{cik_10}",
        "match_status": match_status,
        "pit_primary_lei": f"SEC_EDGAR_{cik_10}",
        "pit_primary_figi": resolved_figi,
        "pit_primary_cik": cik_10,
        "pit_primary_ticker": ticker,
        "pit_primary_ownership_share": 1.0,
        "entity_mapping_known_time_utc": resolved_map_kt,
    }


def _parse_sec_tickers_json(raw: object) -> tuple[dict[str, str], dict[str, tuple[str, str]]]:
    by_ticker: dict[str, str] = {}
    by_norm_name: dict[str, tuple[str, str]] = {}
    if not isinstance(raw, Mapping):
        return by_ticker, by_norm_name
    for entry in raw.values():
        if not isinstance(entry, Mapping):
            continue
        cik_raw = entry.get("cik_str")
        tkr = str(entry.get("ticker") or "").strip().upper()
        title = str(entry.get("title") or "").strip()
        if isinstance(cik_raw, bool) or not isinstance(cik_raw, (int, str)) or not tkr:
            continue
        try:
            cik_int = int(cik_raw)
        except ValueError:
            continue
        cik_10 = f"{cik_int:010d}"
        if tkr not in by_ticker:
            by_ticker[tkr] = cik_10
        norm_nm = normalize_entity_name(title)
        if len(norm_nm) >= 4 and norm_nm not in by_norm_name:
            by_norm_name[norm_nm] = (cik_10, tkr)
    return by_ticker, by_norm_name


def is_subsidiary_effective(key_upper: str, record_known_time_utc: datetime | None) -> bool:
    """Return False when a static subsidiary/IPO mapping postdates the record's known_time_utc."""
    if record_known_time_utc is None:
        return True
    eff_dt = _SUBSIDIARY_EFFECTIVE_FROM_UTC.get(key_upper)
    if eff_dt is None:
        return True
    return ensure_utc(record_known_time_utc) >= eff_dt


def is_ticker_effective(ticker_upper: str, record_known_time_utc: datetime | None) -> bool:
    """Return False when a listed ticker did not exist at the record's known_time_utc."""
    if record_known_time_utc is None:
        return True
    eff_dt = _TICKER_EFFECTIVE_FROM_UTC.get(ticker_upper.strip().upper())
    if eff_dt is None:
        return True
    return ensure_utc(record_known_time_utc) >= eff_dt


_is_subsidiary_effective = is_subsidiary_effective


def _throttle_sec_tick() -> None:
    global _last_sec_ts
    with SEC_RATE_LOCK:
        now_m = time.monotonic()
        wait = 0.14 - (now_m - _last_sec_ts)
        if wait > 0:
            time.sleep(wait)
        _last_sec_ts = time.monotonic()


def fetch_sec_ticker_maps_safe(
    client: httpx.Client,
) -> tuple[dict[str, str], dict[str, tuple[str, str]]]:
    """Fetch and cache SEC ticker/name maps per httpx.Client, failing safely to empty maps."""
    with SEC_RATE_LOCK:
        cached = _CLIENT_SEC_CACHE.get(client)
    if cached is not None:
        return cached
    for attempt in range(3):
        try:
            _throttle_sec_tick()
            resp = client.get(
                SEC_TICKERS_URL,
                headers={"User-Agent": _sec_user_agent(), "Accept-Encoding": "gzip, deflate"},
            )
            if resp.status_code in {429, 500, 502, 503, 504} and attempt < 2:
                time.sleep(0.5 * (2**attempt))
                continue
            if resp.status_code != 200:
                return {}, {}
            maps = _parse_sec_tickers_json(cast("object", resp.json()))
            if maps[0] or maps[1]:
                with SEC_RATE_LOCK:
                    _CLIENT_SEC_CACHE[client] = maps
            return maps
        except Exception:
            if attempt < 2:
                time.sleep(0.5 * (2**attempt))
                continue
            return {}, {}
    return {}, {}


def clear_sec_ticker_cache() -> None:
    """Clear per-client SEC ticker map cache (for isolated tests)."""
    with SEC_RATE_LOCK:
        _CLIENT_SEC_CACHE.clear()


def resolve_declarative_entity(
    *,
    raw_ticker: object,
    raw_name: object,
    entity_id_prefix: str,
    fallback_raw_id: str,
    map_kt: datetime,
    sec_by_ticker: Mapping[str, str],
    sec_by_name: Mapping[str, tuple[str, str]],
    apply_static_maps: bool = True,
    record_known_time_utc: datetime | None = None,
) -> dict[str, object]:
    """Resolve a declarative row's ticker or company name to an SEC CIK/ticker or UNRES stamp."""
    for cand_tkr in normalize_ticker_candidates(raw_ticker):
        cik_10 = sec_by_ticker.get(cand_tkr)
        if cik_10 is not None and is_ticker_effective(cand_tkr, record_known_time_utc):
            return sec_entity_stamp(cik_10, cand_tkr, map_kt=map_kt)

    name_str = str(raw_name or "").strip()
    if name_str:
        lower_key = name_str.lower()
        if (
            apply_static_maps
            and lower_key in AI_VENDOR_PARENT_MAP
            and is_subsidiary_effective(lower_key.upper(), record_known_time_utc)
        ):
            cik_10, tkr = AI_VENDOR_PARENT_MAP[lower_key]
            if is_ticker_effective(tkr, record_known_time_utc):
                return sec_entity_stamp(cik_10, tkr, map_kt=map_kt)

        cleaned = _TRAILING_PARENS_RE.sub(" ", name_str).split(",")[0].strip()
        norm = normalize_entity_name(cleaned) or normalize_entity_name(name_str)
        if norm:
            hit: tuple[str, str] | None = None
            if is_subsidiary_effective(norm, record_known_time_utc):
                cand_sec = sec_by_name.get(norm)
                if cand_sec is not None and is_ticker_effective(cand_sec[1], record_known_time_utc):
                    hit = cand_sec
            if hit is None and apply_static_maps:
                cand_hit = SUBSIDIARY_CIK_MAP.get(norm)
                if (
                    cand_hit is not None
                    and is_subsidiary_effective(norm, record_known_time_utc)
                    and is_ticker_effective(cand_hit[1], record_known_time_utc)
                ):
                    hit = cand_hit
                else:
                    for prefix, target in SUBSIDIARY_CIK_MAP.items():
                        if (
                            len(prefix) >= 4
                            and norm.startswith(prefix + " ")
                            and is_subsidiary_effective(prefix, record_known_time_utc)
                            and is_ticker_effective(target[1], record_known_time_utc)
                        ):
                            hit = target
                            break
            if hit is not None:
                return sec_entity_stamp(hit[0], hit[1], map_kt=map_kt)

    fallback = name_str or fallback_raw_id
    ms: MatchStatus = "NON_PUBLIC_GOV_COOP" if _GOV_COOP_RE.search(name_str) else "UNRESOLVED"
    return {
        "entity_id": make_unresolved_entity_id(entity_id_prefix, fallback),
        "match_status": ms,
        "pit_primary_lei": None,
        "pit_primary_figi": None,
        "pit_primary_cik": None,
        "pit_primary_ticker": None,
        "pit_primary_ownership_share": 1.0,
        "entity_mapping_known_time_utc": map_kt,
    }
