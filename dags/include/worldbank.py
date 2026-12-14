"""World Bank API access for the population denominator.

The warehouse uses ``SP.POP.1564.TO`` (population ages 15-64, total) as the
denominator that turns UNODC prevalence percentages into estimated user
headcounts.
"""
from __future__ import annotations

import json
from typing import Any

import pandas as pd
import requests

# ---------------------------------------------------------------------------
# World Bank aggregate (non country) ISO3 codes.
#
# The indicator endpoint returns every economy including the regional and
# income group aggregates.  These codes are filtered out so that only real
# countries reach `dim_geography`.
# ---------------------------------------------------------------------------
WB_AGGREGATE_CODES: frozenset[str] = frozenset(
    {
        "AFE", "AFR", "AFW", "ARB", "BEA", "BEC", "BHI", "BLA", "BMN", "BSS",
        "CAA", "CEA", "CEB", "CEU", "CLA", "CME", "CSA", "CSS", "DEA", "DEC",
        "DLA", "DMN", "DNS", "DSA", "DSF", "DSS", "EAP", "EAR", "EAS", "ECA",
        "ECS", "EMU", "EUU", "FCV", "FXS", "HIC", "HPC", "IBB", "IBD", "IBT",
        "IDA", "IDB", "IDX", "INX", "LAC", "LCN", "LDC", "LIC", "LMC", "LMY",
        "LTE", "MDE", "MEA", "MIC", "MNA", "NAC", "NAF", "NRS", "NXS", "OED",
        "OSS", "PRE", "PSS", "PST", "RRS", "SAS", "SSA", "SSF", "SST", "SXZ",
        "TEA", "TEC", "TLA", "TMN", "TSA", "TSS", "UMC", "WLD", "XZN",
    }
)

WORLD_BANK_INDICATOR = "SP.POP.1564.TO"


def is_country_iso3(code: str | None) -> bool:
    """True for a real ISO3 country code (aggregates are rejected)."""
    if not code:
        return False
    code = code.strip().upper()
    if len(code) != 3 or not code.isalpha():
        return False
    return code not in WB_AGGREGATE_CODES


def fetch_world_bank(url: str, timeout: int = 120, retries: int = 3) -> dict[str, Any]:
    """Download the indicator payload (the raw JSON is staged as-is)."""
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, timeout=timeout)
            response.raise_for_status()
            return response.json()
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            if attempt < retries:
                continue
    raise RuntimeError(f"World Bank API request failed: {last_error}")


def unwrap_payload(payload: Any) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Split the ``[metadata, records]`` response envelope."""
    if isinstance(payload, list) and len(payload) >= 2:
        metadata = payload[0] if isinstance(payload[0], dict) else {}
        records = payload[1] if isinstance(payload[1], list) else []
        return metadata, records
    if isinstance(payload, dict) and isinstance(payload.get("data"), list):
        return {}, payload["data"]
    raise ValueError("unexpected World Bank payload structure")


def parse_population(payload: Any, wb_regions: dict[str, str] | None = None) -> pd.DataFrame:
    """Turn the raw payload into a tidy population frame (countries only)."""
    _, records = unwrap_payload(payload)
    wb_regions = wb_regions or {}
    rows: list[dict] = []
    for record in records:
        if not isinstance(record, dict):
            continue
        iso3 = str(record.get("countryiso3code") or "").strip().upper()
        if not is_country_iso3(iso3):
            continue
        country = record.get("country") or {}
        country_name = country.get("value") if isinstance(country, dict) else None
        value = record.get("value")
        try:
            year = int(str(record.get("date")))
        except (TypeError, ValueError):
            continue
        if value is None:
            continue
        rows.append(
            {
                "iso3_code": iso3,
                "country_name": country_name,
                "world_bank_region": wb_regions.get(iso3),
                "year": year,
                "population_15_64": float(value),
                "indicator_id": record.get("indicator", {}).get("id")
                if isinstance(record.get("indicator"), dict)
                else WORLD_BANK_INDICATOR,
            }
        )
    frame = pd.DataFrame.from_records(rows)
    if not frame.empty:
        frame = frame.drop_duplicates(subset=["iso3_code", "year"], keep="last")
        frame = frame.sort_values(["iso3_code", "year"]).reset_index(drop=True)
    return frame


def fetch_country_directory(url: str, timeout: int = 60) -> list[dict]:
    """Download the country directory (used for region / income metadata)."""
    response = requests.get(url, timeout=timeout)
    response.raise_for_status()
    payload = response.json()
    _, rows = unwrap_payload(payload)
    countries: list[dict] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        iso3 = str(row.get("id") or "").strip().upper()
        if not is_country_iso3(iso3):
            continue
        region = row.get("region") if isinstance(row.get("region"), dict) else {}
        income = row.get("incomeLevel") if isinstance(row.get("incomeLevel"), dict) else {}
        countries.append(
            {
                "iso3_code": iso3,
                "iso2_code": row.get("iso2Code"),
                "country_name": row.get("name"),
                "world_bank_region": region.get("value"),
                "income_level": income.get("value"),
                "capital_city": row.get("capitalCity"),
            }
        )
    return countries


def country_directory(payload: Any) -> list[tuple[str, str, str]]:
    """(iso3, country name, world bank region) tuples for dim_geography."""
    _, records = unwrap_payload(payload)
    seen: dict[str, tuple[str, str]] = {}
    for record in records:
        if not isinstance(record, dict):
            continue
        iso3 = str(record.get("countryiso3code") or "").strip().upper()
        if not is_country_iso3(iso3):
            continue
        country = record.get("country") or {}
        name = country.get("value") if isinstance(country, dict) else None
        if iso3 not in seen:
            seen[iso3] = (name or iso3, "")
    return [(iso3, name, region) for iso3, (name, region) in sorted(seen.items())]


def dumps(payload: Any) -> bytes:
    """Serialise a payload for staging into the landing bucket."""
    return json.dumps(payload, indent=2).encode("utf-8")
