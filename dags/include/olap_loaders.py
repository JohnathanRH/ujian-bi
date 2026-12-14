"""Star schema loaders.

Dimensions are loaded first (they own the surrogate keys), then the fact
tables are transformed and upserted using those keys.  All writes are
idempotent so the ETL DAG can be re-run safely.
"""
from __future__ import annotations

from typing import Any, Iterable, Sequence

import pandas as pd

import db


# ---------------------------------------------------------------------------
# dim_date
# ---------------------------------------------------------------------------
def build_dim_date_rows(years: Iterable[int]) -> list[dict[str, Any]]:
    years = sorted({int(y) for y in years})
    if not years:
        years = list(range(2000, 2031))
    newest = max(years)
    rows = []
    for year in years:
        decade_start = (year // 10) * 10
        period_start = (year // 5) * 5
        rows.append(
            {
                "date_key": year,
                "year": year,
                "decade": f"{decade_start}-{decade_start + 9}",
                "period_label": f"{period_start}-{period_start + 4}",
                "is_recent": 1 if year >= newest - 4 else 0,
            }
        )
    return rows


def load_dim_date(connection, years: Iterable[int]) -> int:
    rows = build_dim_date_rows(years)
    return db.upsert_rows(
        connection,
        "dim_date",
        rows,
        key_columns=["date_key"],
        update_columns=["year", "decade", "period_label", "is_recent"],
    )


# ---------------------------------------------------------------------------
# dim_geography
# ---------------------------------------------------------------------------
def load_dim_geography(connection, rows: Sequence[dict[str, Any]]) -> dict[str, int]:
    """Load the geography dimension and return an iso3 -> geo_key lookup."""
    payload: dict[str, dict[str, Any]] = {}
    for row in rows:
        iso3 = str(row.get("iso3_code") or "").strip().upper()
        if len(iso3) != 3 or not iso3.isalpha():
            continue
        existing = payload.get(iso3)
        if existing is None:
            payload[iso3] = {
                "iso3_code": iso3,
                "country_name": row.get("country_name") or iso3,
                "region": row.get("region") or "Unknown",
                "sub_region": row.get("sub_region") or "Unclassified",
                "world_bank_region": row.get("world_bank_region"),
                "iso2_code": row.get("iso2_code"),
                "is_aggregate": 1 if row.get("is_aggregate") else 0,
            }
        else:
            # keep the most specific information we have
            for field in ("country_name", "region", "sub_region", "world_bank_region", "iso2_code"):
                value = row.get(field)
                if value and (not existing.get(field) or existing[field] in ("Unknown", "Unclassified")):
                    existing[field] = value
    db.upsert_rows(
        connection,
        "dim_geography",
        list(payload.values()),
        key_columns=["iso3_code"],
        update_columns=[
            "country_name", "region", "sub_region", "world_bank_region",
            "iso2_code", "is_aggregate",
        ],
    )
    # the lookup is keyed by the plain ISO3 code (not by a tuple)
    return {
        key[0]: value
        for key, value in db.fetch_key_map(
            connection, "dim_geography", ["iso3_code"], "geo_key"
        ).items()
    }


# ---------------------------------------------------------------------------
# dim_substance
# ---------------------------------------------------------------------------
def load_dim_substance(connection, rows: Sequence[dict[str, Any]]) -> dict[tuple, int]:
    payload: dict[tuple, dict[str, Any]] = {}
    for row in rows:
        drug_group = str(row.get("drug_group") or "Unknown").strip()
        drug_subgroup = str(row.get("drug_subgroup") or "Unclassified").strip()
        drug_name = str(row.get("drug_name") or "Non-specified").strip()
        key = (drug_group, drug_subgroup, drug_name)
        payload[key] = {
            "drug_group": drug_group,
            "drug_subgroup": drug_subgroup,
            "drug_name": drug_name,
            "is_synthetic_or_nps": 1 if row.get("is_synthetic_or_nps") else 0,
            "is_controlled": 1 if row.get("is_controlled", True) else 0,
        }
    db.upsert_rows(
        connection,
        "dim_substance",
        list(payload.values()),
        key_columns=["drug_group", "drug_subgroup", "drug_name"],
        update_columns=["is_synthetic_or_nps", "is_controlled"],
    )
    return db.fetch_key_map(
        connection,
        "dim_substance",
        ["drug_group", "drug_subgroup", "drug_name"],
        "substance_key",
    )


# ---------------------------------------------------------------------------
# dim_market_level
# ---------------------------------------------------------------------------
def load_dim_market_level(connection, rows: Sequence[dict[str, Any]]) -> dict[tuple, int]:
    payload: dict[tuple, dict[str, Any]] = {}
    for row in rows:
        level = str(row.get("level_of_sale") or "Unspecified").strip()
        unit = str(row.get("unit_type") or "Unspecified").strip()
        source = str(row.get("source_system") or "UNODC").strip()
        payload[(level, unit, source)] = {
            "level_of_sale": level,
            "unit_type": unit,
            "source_system": source,
        }
    db.upsert_rows(
        connection,
        "dim_market_level",
        list(payload.values()),
        key_columns=["level_of_sale", "unit_type", "source_system"],
        update_columns=[],
    )
    return db.fetch_key_map(
        connection,
        "dim_market_level",
        ["level_of_sale", "unit_type", "source_system"],
        "market_level_key",
    )


# ---------------------------------------------------------------------------
# facts
# ---------------------------------------------------------------------------
def load_fact_macro_seizures(connection, rows: Sequence[dict[str, Any]]) -> int:
    return db.upsert_rows(
        connection,
        "fact_macro_seizures",
        rows,
        key_columns=["record_id"],
        update_columns=[
            "geo_key", "substance_key", "date_key", "seizure_kg", "incident_count",
            "street_value_usd", "source_system", "source_ref", "source_detail", "footnote",
        ],
    )


def load_fact_price_purity(connection, rows: Sequence[dict[str, Any]]) -> int:
    return db.upsert_rows(
        connection,
        "fact_price_purity",
        rows,
        key_columns=["record_id"],
        update_columns=[
            "geo_key", "substance_key", "market_level_key", "date_key",
            "typical_price_usd", "min_price_usd", "max_price_usd",
            "typical_purity_pct", "min_purity_pct", "max_purity_pct",
            "price_per_gram_usd", "unit_type", "measurement", "platform_type",
            "adulterants", "adulterant_detected", "is_novel_psychoactive",
            "source_system", "source_ref",
        ],
    )


def load_fact_population_prevalence(connection, rows: Sequence[dict[str, Any]]) -> int:
    return db.upsert_rows(
        connection,
        "fact_population_prevalence",
        rows,
        key_columns=["record_id"],
        update_columns=[
            "geo_key", "substance_key", "date_key", "prevalence_pct",
            "prevalence_low_pct", "prevalence_high_pct", "male_pct", "female_pct",
            "prevalence_period", "population_15_64", "estimated_users", "age_range",
            "source", "method", "source_system", "source_ref",
        ],
    )


# ---------------------------------------------------------------------------
# reporting helpers
# ---------------------------------------------------------------------------
def table_counts(connection) -> dict[str, int]:
    counts: dict[str, int] = {}
    for table in (
        "dim_date", "dim_geography", "dim_substance", "dim_market_level",
        "fact_macro_seizures", "fact_price_purity", "fact_population_prevalence",
    ):
        with connection.cursor() as cursor:
            cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
            counts[table] = int(cursor.fetchone()[0])
    return counts


def years_present(connection) -> list[int]:
    years: set[int] = set()
    for table in ("fact_macro_seizures", "fact_price_purity", "fact_population_prevalence"):
        with connection.cursor() as cursor:
            cursor.execute(f"SELECT DISTINCT date_key FROM `{table}`")
            years.update(int(row[0]) for row in cursor.fetchall())
    return sorted(years)


def frame_to_records(frame: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert a frame into plain dicts with numpy scalars converted."""
    if frame is None or frame.empty:
        return []
    records = frame.to_dict("records")
    cleaned = []
    for record in records:
        cleaned.append({key: (None if pd.isna(value) else value) for key, value in record.items()})
    return cleaned
