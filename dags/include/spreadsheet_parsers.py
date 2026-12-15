"""Parsers for the three UNODC workbooks that ship with the project.

All parsers return tidy, long-format :class:`pandas.DataFrame` objects with
explicit column names so that the ETL stage never has to deal with the
workbook quirks again:

* the prevalence workbook has a two row title, a blank first column and
  merged ``Region`` / ``Sub-region`` cells,
* the price and purity workbooks order ``LevelOfSale`` and ``DrugGroup``
  differently,
* the seizure workbook carries the ISO3 codes used to build ``dim_geography``.
"""
from __future__ import annotations

import re
from typing import Iterable

import numpy as np
import pandas as pd

from taxonomy import (
    PREVALENCE_CATEGORY_MAP,
    normalize_drug_group,
    normalize_drug_name,
    normalize_level_of_sale,
    normalize_unit_type,
    price_per_gram,
)

PREVALENCE_SHEETS = [
    "Cannabis",
    "Cocaine",
    "Amphetamines",
    "Ecstasy",
    "Prescription Stimulants",
    "Opioids",
    "Opiates",
    "Prescription opioids",
    "Tranquillizers and sedatives",
    "NPS",
]

# Rows of the prevalence workbook that are footnotes rather than observations
_FOOTNOTE_MARKERS = (
    "except where",
    "the data from household",
    "note:",
    "method:",
    "where a country",
    "unodc adjustments",
    "*http",
)


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------
def _blank_to_nan(value):
    if isinstance(value, str):
        stripped = value.strip()
        if stripped == "" or stripped == "...":
            return np.nan
    return value


def _clean_text(value) -> str | None:
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return None
    text = str(value).strip()
    if text == "" or text == "..." or text.lower() == "nan":
        return None
    return text


def _to_number(value) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float, np.integer, np.floating)):
        if pd.isna(value):
            return None
        return float(value)
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _to_year(value) -> int | None:
    number = _to_number(value)
    if number is None:
        return None
    year = int(number)
    if year < 1900 or year > 2100:
        return None
    return year


def _is_footnote_row(country, year) -> bool:
    """Detect the explanatory footnote rows at the bottom of every sheet."""
    if year is None:
        return True
    if country is None:
        return True
    lowered = str(country).strip().lower()
    return any(lowered.startswith(marker) for marker in _FOOTNOTE_MARKERS)


def resolve_geography(region_col, sub_region_col):
    """Fill merged / blank ``Region`` and ``Sub-region`` cells.

    The workbooks only repeat a region label when it changes, and a new
    sub-region can appear without its parent region being repeated.  The
    algorithm therefore keeps a lookup of "sub-region -> region" pairs that
    were observed together and uses it to re-attach a missing parent region.
    """
    sub_to_region: dict[str, str] = {}
    cleaned = [
        (_clean_text(region), _clean_text(sub_region))
        for region, sub_region in zip(region_col, sub_region_col)
    ]
    for region, sub_region in cleaned:
        if region and sub_region and sub_region not in sub_to_region:
            sub_to_region[sub_region] = region

    regions: list[str | None] = []
    sub_regions: list[str | None] = []
    last_region: str | None = None
    last_sub: str | None = None

    for region, sub_region in cleaned:
        if region:
            last_region = region
            if sub_region:
                last_sub = sub_region
            elif last_sub and sub_to_region.get(last_sub, last_region) != last_region:
                last_sub = None
        elif sub_region:
            last_region = sub_to_region.get(sub_region) or last_region
            last_sub = sub_region
        regions.append(last_region)
        sub_regions.append(last_sub)
    return regions, sub_regions


def _strip_blank_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Drop columns that are completely empty (the workbook's column A)."""
    keep = []
    for column in df.columns:
        values = df[column]
        if values.isna().all():
            continue
        keep.append(column)
    return df.loc[:, keep]


# ---------------------------------------------------------------------------
# 1. Prevalence workbook
# ---------------------------------------------------------------------------
def _prevalence_column_map(columns: list[str]) -> dict[str, str]:
    """Map the canonical field names onto the actual workbook columns."""
    lookup = {str(c).strip().lower(): c for c in columns}
    mapping: dict[str, str] = {}

    def pick(target: str, *candidates: str) -> None:
        for candidate in candidates:
            key = candidate.strip().lower()
            if key in lookup:
                mapping[target] = lookup[key]
                return

    pick("region", "Region")
    pick("sub_region", "Sub-region", "SubRegion")
    pick("country", "Country/Territory", "Country")
    pick("prevalence", "Best", "Total")
    pick("low", "Low")
    pick("high", "High")
    pick("male", "Male")
    pick("female", "Female")
    pick("year", "Year")
    pick("age", "Age")
    pick("source", "Source")
    pick("method", "Method")
    pick("adjustment", "Adjustment/ notes", "Adjustment/notes", "Adjustment")
    pick("notes", "Specific notes")
    return mapping


def _parse_prevalence_standard(path: str, sheet: str) -> pd.DataFrame:
    df = pd.read_excel(path, sheet_name=sheet, header=2)
    df = _strip_blank_columns(df)
    mapping = _prevalence_column_map(list(df.columns))
    if "prevalence" not in mapping or "year" not in mapping:
        return pd.DataFrame()

    regions, sub_regions = resolve_geography(
        df[mapping["region"]].tolist() if "region" in mapping else [None] * len(df),
        df[mapping["sub_region"]].tolist() if "sub_region" in mapping else [None] * len(df),
    )

    def column(field: str):
        if field in mapping:
            return df[mapping[field]].tolist()
        return [None] * len(df)

    records: list[dict] = []
    for row in range(len(df)):
        country = _clean_text(
            df[mapping["country"]].iloc[row] if "country" in mapping else None
        )
        year = _to_year(df[mapping["year"]].iloc[row])
        if _is_footnote_row(country, year):
            continue
        prevalence = _to_number(
            df[mapping["prevalence"]].iloc[row] if "prevalence" in mapping else None
        )
        if prevalence is None:
            continue
        records.append(
            {
                "drug_category": sheet,
                "substance_name": sheet,
                "region": regions[row],
                "sub_region": sub_regions[row],
                "country": country,
                "year": year,
                "prevalence_pct": prevalence,
                "low_pct": _to_number(df[mapping["low"]].iloc[row]) if "low" in mapping else None,
                "high_pct": _to_number(df[mapping["high"]].iloc[row]) if "high" in mapping else None,
                "male_pct": _to_number(df[mapping["male"]].iloc[row]) if "male" in mapping else None,
                "female_pct": _to_number(df[mapping["female"]].iloc[row]) if "female" in mapping else None,
                "age_range": _clean_text(df[mapping["age"]].iloc[row]) if "age" in mapping else None,
                "source": _clean_text(df[mapping["source"]].iloc[row]) if "source" in mapping else None,
                "method": _clean_text(df[mapping["method"]].iloc[row]) if "method" in mapping else None,
                "adjustment_notes": _clean_text(df[mapping["adjustment"]].iloc[row]) if "adjustment" in mapping else None,
                "specific_notes": _clean_text(df[mapping["notes"]].iloc[row]) if "notes" in mapping else None,
                "prevalence_period": "Annual",
                "nps_type": None,
            }
        )
    return pd.DataFrame.from_records(records)


def _flatten_nps_columns(df: pd.DataFrame) -> dict[str, str]:
    """Turn the two row NPS header into flat, unique column names."""
    mapping: dict[str, str] = {}
    for column in df.columns:
        if isinstance(column, tuple):
            top, bottom = column
        else:
            top, bottom = column, ""
        top = str(top)
        bottom = str(bottom)
        if top.startswith("Unnamed:") and "_level_0" in top:
            top = ""
        if bottom.startswith("Unnamed:") or bottom.endswith("_level_1"):
            bottom = ""
        name = f"{top} {bottom}".strip() if bottom else top
        mapping[column] = name or f"col_{abs(hash(column)) % 100000}"
    return mapping


def _parse_prevalence_nps(path: str) -> pd.DataFrame:
    df = pd.read_excel(path, sheet_name="NPS", header=[2, 3])
    df = _strip_blank_columns(df)
    rename = _flatten_nps_columns(df)
    # MultiIndex columns have to be replaced outright - `rename` would only
    # rewrite the individual levels.
    df.columns = pd.Index([rename[column] for column in df.columns])

    def find(*candidates: str) -> str | None:
        for candidate in candidates:
            for column in df.columns:
                if str(column).strip().lower() == candidate.lower():
                    return column
        return None

    col_nps_type = find("NPS Type")
    col_region = find("Region")
    col_sub = find("Sub-region")
    col_country = find("Country/Territory")
    col_substance = find("Substance")
    col_year = find("Year")
    col_age = find("Age")
    col_source = find("Source")

    period_columns = {
        "Lifetime": [c for c in df.columns if str(c).startswith("Lifetime")],
        "Past year": [c for c in df.columns if str(c).startswith("Past year")],
        "Past Month": [c for c in df.columns if str(c).startswith("Past Month")],
    }

    regions, sub_regions = resolve_geography(
        df[col_region].tolist() if col_region else [None] * len(df),
        df[col_sub].tolist() if col_sub else [None] * len(df),
    )

    # the NPS type label is merged across whole blocks of rows
    nps_types: list[str | None] = []
    last_type: str | None = None
    for value in df[col_nps_type].tolist() if col_nps_type else [None] * len(df):
        cleaned = _clean_text(value)
        if cleaned:
            last_type = cleaned
        nps_types.append(last_type)

    records: list[dict] = []
    for row in range(len(df)):
        country = _clean_text(df[col_country].iloc[row]) if col_country else None
        year = _to_year(df[col_year].iloc[row]) if col_year else None
        if _is_footnote_row(country, year):
            continue
        substance = _clean_text(df[col_substance].iloc[row]) if col_substance else None
        nps_type = nps_types[row]
        for period, columns in period_columns.items():
            # One record per (row, period): Total / Male / Female are *columns*
            # of the same observation, not separate observations.  Emitting
            # them as separate rows made them collide on the natural key and
            # silently lose the substance level breakdown.
            values: dict[str, float] = {"Total": None, "Male": None, "Female": None}
            for column in columns:
                value = _to_number(df[column].iloc[row])
                if value is None:
                    continue
                label = str(column)
                gender = "Total"
                if label.endswith("Male"):
                    gender = "Male"
                elif label.endswith("Female"):
                    gender = "Female"
                values[gender] = value
            total, male, female = values["Total"], values["Male"], values["Female"]
            if total is None and male is None and female is None:
                continue
            if total is None:
                # UNODC occasionally reports only a gender breakdown; the
                # best available estimate is then the widest one.
                total = max(value for value in (male, female) if value is not None)
            records.append(
                {
                    "drug_category": "NPS",
                    "substance_name": substance or nps_type or "NPS",
                    "region": regions[row],
                    "sub_region": sub_regions[row],
                    "country": country,
                    "year": year,
                    "prevalence_pct": total,
                    "low_pct": None,
                    "high_pct": None,
                    "male_pct": male,
                    "female_pct": female,
                    "age_range": _clean_text(df[col_age].iloc[row]) if col_age else None,
                    "source": _clean_text(df[col_source].iloc[row]) if col_source else None,
                    "method": None,
                    "adjustment_notes": None,
                    "specific_notes": nps_type,
                    "prevalence_period": period,
                    "nps_type": nps_type,
                }
            )
    return pd.DataFrame.from_records(records)


def parse_prevalence(path: str) -> pd.DataFrame:
    """Parse the full prevalence workbook into a long format frame."""
    frames = []
    for sheet in PREVALENCE_SHEETS:
        if sheet == "NPS":
            frame = _parse_prevalence_nps(path)
        else:
            frame = _parse_prevalence_standard(path, sheet)
        if not frame.empty:
            frames.append(frame)
    if not frames:
        return pd.DataFrame()
    out = pd.concat(frames, ignore_index=True)
    out["drug_group"] = out["drug_category"].map(PREVALENCE_CATEGORY_MAP).fillna(
        out["drug_category"].map(normalize_drug_group)
    )
    out["is_nps"] = out["drug_group"].eq("NPS") | out["nps_type"].notna()
    return out


# ---------------------------------------------------------------------------
# 2. Prices and purities workbook
# ---------------------------------------------------------------------------
def _normalise_market_frame(df: pd.DataFrame, value_columns: Iterable[str],
                            level_column: str, group_column: str) -> pd.DataFrame:
    """Normalise a price/purity sheet onto the canonical market schema."""
    df = df.rename(columns={c: str(c).strip() for c in df.columns})
    df = df.copy()

    # The two sheets order "LevelOfSale" and "DrugGroup" differently; select
    # them by name and validate the values so that a genuinely swapped
    # header is detected and corrected.
    if level_column in df.columns and group_column in df.columns:
        level_values = {
            str(v).strip().lower()
            for v in df[level_column].dropna().unique()
        }
        group_values = {
            str(v).strip().lower()
            for v in df[group_column].dropna().unique()
        }
        level_tokens = {"wholesale", "retail"}
        level_looks_valid = bool(level_values) and level_values <= level_tokens
        group_looks_swapped = bool(group_values) and group_values <= level_tokens
        if group_looks_swapped and not level_looks_valid:
            # the headers are swapped relative to the data - swap them back
            df[level_column], df[group_column] = df[group_column], df[level_column]

    records: list[dict] = []
    for _, row in df.iterrows():
        year = _to_year(row.get("Year"))
        country = _clean_text(row.get("Country/Territory"))
        if year is None or country is None:
            continue
        drug_group = normalize_drug_group(row.get(group_column))
        drug_name = normalize_drug_name(row.get("Drug"))
        specify = _clean_text(row.get("Specify"))
        level = normalize_level_of_sale(row.get(level_column), "UNODC")
        unit = normalize_unit_type(row.get("Unit"))
        measurement = _clean_text(row.get("Measurement"))
        record = {
            "region": _clean_text(row.get("Region")),
            "sub_region": _clean_text(row.get("SubRegion")),
            "country": country,
            "drug_group": drug_group,
            "drug_name": drug_name,
            "drug_subgroup": None,
            "specify": specify,
            "level_of_sale": level,
            "year": year,
            "unit_type": unit,
            "measurement": measurement,
        }
        for column in value_columns:
            record[column] = _to_number(row.get(column))
        records.append(record)
    return pd.DataFrame.from_records(records)


def parse_prices(path: str) -> pd.DataFrame:
    """Parse the ``Prices in USD`` sheet."""
    df = pd.read_excel(path, sheet_name="Prices in USD", header=1)
    out = _normalise_market_frame(
        df,
        value_columns=("Typical_USD", "Minimum_USD", "Maximum_USD"),
        level_column="LevelOfSale",
        group_column="DrugGroup",
    )
    if out.empty:
        return out
    out = out.rename(
        columns={
            "Typical_USD": "typical_price_usd",
            "Minimum_USD": "min_price_usd",
            "Maximum_USD": "max_price_usd",
        }
    )
    out["typical_purity_pct"] = None
    out["min_purity_pct"] = None
    out["max_purity_pct"] = None
    out["price_per_gram_usd"] = [
        price_per_gram(price, unit)
        for price, unit in zip(out["typical_price_usd"], out["unit_type"])
    ]
    return out


def parse_purities(path: str) -> pd.DataFrame:
    """Parse the ``Purities`` sheet."""
    df = pd.read_excel(path, sheet_name="Purities", header=1)
    out = _normalise_market_frame(
        df,
        value_columns=("Typical", "Minimum", "Maximum"),
        level_column="LevelOfSale",
        group_column="DrugGroup",
    )
    if out.empty:
        return out
    out = out.rename(
        columns={
            "Typical": "typical_purity_pct",
            "Minimum": "min_purity_pct",
            "Maximum": "max_purity_pct",
        }
    )
    out["typical_price_usd"] = None
    out["min_price_usd"] = None
    out["max_price_usd"] = None
    out["price_per_gram_usd"] = None
    # mg/tablet measurements are not percentages
    non_percent = out["measurement"].fillna("").str.lower().str.contains("mg")
    for column in ("typical_purity_pct", "min_purity_pct", "max_purity_pct"):
        out.loc[non_percent, column] = np.nan
    return out


# ---------------------------------------------------------------------------
# 3. Seizure workbook
# ---------------------------------------------------------------------------
def parse_unodc_seizures(path: str) -> pd.DataFrame:
    """Parse the ``Seizures`` sheet of the 2015-2024 seizure workbook."""
    df = pd.read_excel(path, sheet_name="Seizures", header=1)
    df = df.rename(columns={str(c).strip(): str(c).strip() for c in df.columns})

    records: list[dict] = []
    for _, row in df.iterrows():
        year = _to_year(row.get("Reference year"))
        iso3 = _clean_text(row.get("Iso3_code"))
        if year is None or not iso3:
            continue
        kilograms = _to_number(row.get("Kilograms"))
        drug_group = normalize_drug_group(row.get("DrugGroup"))
        records.append(
            {
                "iso3_code": iso3.upper(),
                "country": _clean_text(row.get("Country")),
                "region": _clean_text(row.get("Region")),
                "sub_region": _clean_text(row.get("SubRegion")),
                "drug_group": drug_group,
                "drug_subgroup": _clean_text(row.get("DrugSubGroup")),
                "drug_name": normalize_drug_name(row.get("DrugName")),
                "year": year,
                "kilograms": kilograms if kilograms is not None else 0.0,
                "source": _clean_text(row.get("Source")),
                "footnote": _clean_text(row.get("Footnote")),
            }
        )
    return pd.DataFrame.from_records(records)


def seizure_geography_lookup(seizures: pd.DataFrame) -> list[tuple[str, str, str, str]]:
    """(iso3, country, region, sub_region) tuples used to build dim_geography."""
    if seizures.empty:
        return []
    seen: dict[str, tuple[str, str, str]] = {}
    for _, row in seizures.iterrows():
        iso3 = (row.get("iso3_code") or "").strip().upper()
        if len(iso3) != 3:
            continue
        if iso3 not in seen:
            seen[iso3] = (
                row.get("country") or iso3,
                row.get("region") or "Unknown",
                row.get("sub_region") or "Unclassified",
            )
    return [(iso3, name, region, sub) for iso3, (name, region, sub) in seen.items()]


def clean_country_label(label: str | None) -> str | None:
    """Normalise a country label for matching purposes."""
    if label is None:
        return None
    text = re.sub(r"\s+", " ", str(label).strip())
    return text or None
