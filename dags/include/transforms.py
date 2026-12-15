"""Transformation layer: parsed source frames -> star schema fact rows.

Every function returns plain dictionaries that can be handed to
``db.upsert_rows``.  Each row carries a deterministic ``record_id`` which is
the natural key of the fact table.
"""
from __future__ import annotations

import hashlib
from typing import Any, Iterable, Sequence

import pandas as pd

from taxonomy import (
    canonical_subgroup,
    derive_subgroup,
    is_synthetic_or_nps,
    normalize_drug_group,
    normalize_drug_name,
    normalize_level_of_sale,
    normalize_unit_type,
    price_per_gram,
)

# Unit used for forensic laboratory observations (purity is reported per gram
# of seized material).
FORENSIC_UNIT_TYPE = "Gram"


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _hash(*parts: Any) -> str:
    raw = "|".join("" if p is None else str(p) for p in parts)
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:32]


def _record_id(prefix: str, *parts: Any) -> str:
    """Build a deterministic, bounded natural key for a fact row.

    The natural key used to be the raw source values joined with ``|``.  Those
    values include free text (long UNODC aggregate drug names, methodological
    notes), so the key could grow past the ``VARCHAR(191)`` column and the
    whole load aborted with ``Data too long for column 'record_id'``.
    Hashing the identifying values keeps the key short and stable while
    remaining a pure function of the row's identity, which is what makes the
    UPSERTs idempotent.
    """
    return f"{prefix}|{_hash(*parts)}"


def _clean(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, float) and value != value:
        return None
    text = str(value).strip()
    return text or None


def _number(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return None if value != value else float(value)
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return None


def deduplicate(rows: Sequence[dict], key_fields: Sequence[str],
                aggregates: dict[str, str] | None = None) -> list[dict]:
    """Collapse duplicate natural keys, aggregating the measures.

    ``aggregates`` maps a field onto ``sum`` | ``avg`` | ``max`` | ``min``;
    fields that are not listed keep the value of the first occurrence.
    """
    if not rows:
        return []
    aggregates = aggregates or {}
    buckets: dict[tuple, list[dict]] = {}
    for row in rows:
        key = tuple(str(row.get(field)) for field in key_fields)
        buckets.setdefault(key, []).append(row)

    result: list[dict] = []
    for key, group in buckets.items():
        if len(group) == 1:
            result.append(group[0])
            continue
        merged = dict(group[0])
        for field, mode in aggregates.items():
            values = [
                float(row[field])
                for row in group
                if row.get(field) is not None and _number(row.get(field)) is not None
            ]
            if not values:
                continue
            if mode == "sum":
                merged[field] = sum(values)
            elif mode == "avg":
                merged[field] = sum(values) / len(values)
            elif mode == "max":
                merged[field] = max(values)
            elif mode == "min":
                merged[field] = min(values)
        result.append(merged)
    return result


# ---------------------------------------------------------------------------
# dimension candidates
# ---------------------------------------------------------------------------
def collect_substances(
    unodc_seizures: pd.DataFrame | None = None,
    prices: pd.DataFrame | None = None,
    purities: pd.DataFrame | None = None,
    osint: pd.DataFrame | None = None,
    forensic: pd.DataFrame | None = None,
    prevalence: pd.DataFrame | None = None,
    agency_seizures: pd.DataFrame | None = None,
) -> list[dict]:
    """Every (group, subgroup, name) triple that appears in any source."""
    candidates: dict[tuple, dict] = {}

    def add(group, subgroup, name, synthetic=None):
        group = normalize_drug_group(group)
        subgroup = canonical_subgroup(subgroup) or derive_subgroup(name, group)
        name = normalize_drug_name(name)
        key = (group, subgroup, name)
        entry = candidates.setdefault(
            key,
            {
                "drug_group": group,
                "drug_subgroup": subgroup,
                "drug_name": name,
                "is_synthetic_or_nps": 1 if is_synthetic_or_nps(group, name) else 0,
                "is_controlled": 1,
            },
        )
        if synthetic:
            entry["is_synthetic_or_nps"] = 1

    if unodc_seizures is not None and not unodc_seizures.empty:
        for _, row in unodc_seizures.iterrows():
            add(row.get("drug_group"), row.get("drug_subgroup"), row.get("drug_name"))
    if agency_seizures is not None and not agency_seizures.empty:
        for _, row in agency_seizures.iterrows():
            add(row.get("drug_group"), None, row.get("drug_name"))
    for frame in (prices, purities):
        if frame is not None and not frame.empty:
            for _, row in frame.iterrows():
                add(row.get("drug_group"), None, row.get("drug_name"))
    if osint is not None and not osint.empty:
        for _, row in osint.iterrows():
            add(row.get("drug_group") or row.get("drug_name"), None, row.get("drug_name"))
    if forensic is not None and not forensic.empty:
        for _, row in forensic.iterrows():
            add(
                row.get("drug_group") or row.get("detected_substance"),
                None,
                row.get("detected_substance"),
            )
    if prevalence is not None and not prevalence.empty:
        for _, row in prevalence.iterrows():
            group = row.get("drug_group") or row.get("drug_category")
            if row.get("drug_category") == "NPS":
                add(group, row.get("nps_type"), row.get("substance_name"))
            else:
                add(group, row.get("drug_category"), row.get("drug_category"))
    return list(candidates.values())


def collect_market_levels(
    prices: pd.DataFrame | None = None,
    purities: pd.DataFrame | None = None,
    osint: pd.DataFrame | None = None,
    forensic: pd.DataFrame | None = None,
) -> list[dict]:
    """Every (level of sale, unit type, source system) combination."""
    levels: dict[tuple, dict] = {}

    def add(level, unit, source):
        key = (level, unit, source)
        levels.setdefault(key, {"level_of_sale": level, "unit_type": unit, "source_system": source})

    for frame in (prices, purities):
        if frame is not None and not frame.empty:
            for _, row in frame.iterrows():
                add(
                    normalize_level_of_sale(row.get("level_of_sale"), "UNODC"),
                    normalize_unit_type(row.get("unit_type")),
                    "UNODC",
                )
    if osint is not None and not osint.empty:
        for _, row in osint.iterrows():
            add("Retail", normalize_unit_type(row.get("unit_type")), "OSINT")
    if forensic is not None and not forensic.empty:
        for _, row in forensic.iterrows():
            add("Seized/Confiscated", FORENSIC_UNIT_TYPE, "FORENSIC")
    return list(levels.values())


# ---------------------------------------------------------------------------
# fact builders
# ---------------------------------------------------------------------------
def build_macro_seizure_rows(
    unodc_seizures: pd.DataFrame | None,
    agency_seizures: pd.DataFrame | None,
    geo_map: dict[str, int],
    substance_map: dict[tuple, int],
    resolver=None,
) -> list[dict]:
    """UNODC macro seizures + agency operational seizures."""
    rows: list[dict] = []

    if unodc_seizures is not None and not unodc_seizures.empty:
        for _, row in unodc_seizures.iterrows():
            iso3 = str(row.get("iso3_code") or "").strip().upper()
            geo_key = geo_map.get(iso3)
            if geo_key is None:
                continue
            group = normalize_drug_group(row.get("drug_group"))
            subgroup = canonical_subgroup(row.get("drug_subgroup"))
            name = normalize_drug_name(row.get("drug_name"))
            substance_key = substance_map.get((group, subgroup, name))
            if substance_key is None:
                continue
            year = int(row["year"])
            kilograms = _number(row.get("kilograms")) or 0.0
            source_detail = _clean(row.get("source"))
            rows.append(
                {
                    "record_id": _record_id(
                        "UNODC-SEIZ", iso3, year, group, subgroup, name, source_detail
                    ),
                    "geo_key": geo_key,
                    "substance_key": substance_key,
                    "date_key": year,
                    "seizure_kg": kilograms,
                    "incident_count": 1,
                    "street_value_usd": None,
                    "source_system": "UNODC",
                    "source_ref": f"{iso3}-{year}-{name}",
                    "source_detail": source_detail,
                    "footnote": _clean(row.get("footnote")),
                }
            )

    if agency_seizures is not None and not agency_seizures.empty:
        for _, row in agency_seizures.iterrows():
            iso3 = str(row.get("iso3_code") or "").strip().upper()
            geo_key = geo_map.get(iso3)
            if geo_key is None:
                continue
            group = normalize_drug_group(row.get("drug_group"))
            name = normalize_drug_name(row.get("drug_name"))
            subgroup = derive_subgroup(name, group)
            substance_key = substance_map.get((group, subgroup, name))
            if substance_key is None:
                continue
            incident_date = row.get("incident_date")
            year = int(getattr(incident_date, "year", incident_date))
            rows.append(
                {
                    "record_id": _record_id("AGENCY-SEIZ", row.get("incident_id")),
                    "geo_key": geo_key,
                    "substance_key": substance_key,
                    "date_key": year,
                    "seizure_kg": _number(row.get("quantity_kg")) or 0.0,
                    "incident_count": 1,
                    "street_value_usd": _number(row.get("estimated_street_value_usd")),
                    "source_system": "AGENCY",
                    "source_ref": str(row.get("incident_id")),
                    "source_detail": _clean(row.get("port_or_city")),
                    "footnote": _clean(row.get("trafficking_mode")),
                }
            )

    rows = deduplicate(
        rows,
        key_fields=["record_id"],
        aggregates={"seizure_kg": "sum", "incident_count": "sum", "street_value_usd": "sum"},
    )
    return rows


def build_price_purity_rows(
    prices: pd.DataFrame | None,
    purities: pd.DataFrame | None,
    osint: pd.DataFrame | None,
    forensic: pd.DataFrame | None,
    geo_map: dict[str, int],
    substance_map: dict[tuple, int],
    market_map: dict[tuple, int],
    resolver=None,
    incident_geo: dict[str, str] | None = None,
) -> list[dict]:
    """UNODC prices, UNODC purities, OSINT listings and forensic results."""
    rows: list[dict] = []

    def resolve_geo(country: str | None) -> tuple[str, int] | None:
        """Resolve a country label onto (iso3, geo_key)."""
        if not country or resolver is None:
            return None
        iso3 = resolver.resolve(country)
        if not iso3:
            return None
        geo_key = geo_map.get(iso3)
        if geo_key is None:
            return None
        return iso3, geo_key

    if prices is not None and not prices.empty:
        for _, row in prices.iterrows():
            resolved = resolve_geo(row.get("country"))
            if resolved is None:
                continue
            iso3, geo_key = resolved
            group = normalize_drug_group(row.get("drug_group"))
            name = normalize_drug_name(row.get("drug_name"))
            subgroup = derive_subgroup(name, group)
            substance_key = substance_map.get((group, subgroup, name))
            if substance_key is None:
                continue
            level = normalize_level_of_sale(row.get("level_of_sale"), "UNODC")
            unit = normalize_unit_type(row.get("unit_type"))
            market_key = market_map.get((level, unit, "UNODC"))
            if market_key is None:
                continue
            typical = _number(row.get("typical_price_usd"))
            rows.append(
                {
                    "record_id": _record_id(
                        "UNODC-PRICE", iso3, row.get("year"), group, name,
                        level, unit, _clean(row.get("specify")),
                        typical, _number(row.get("min_price_usd")),
                        _number(row.get("max_price_usd")),
                    ),
                    "geo_key": geo_key,
                    "substance_key": substance_key,
                    "market_level_key": market_key,
                    "date_key": int(row["year"]),
                    "typical_price_usd": typical,
                    "min_price_usd": _number(row.get("min_price_usd")),
                    "max_price_usd": _number(row.get("max_price_usd")),
                    "typical_purity_pct": None,
                    "min_purity_pct": None,
                    "max_purity_pct": None,
                    "price_per_gram_usd": price_per_gram(typical, unit),
                    "unit_type": unit,
                    "measurement": None,
                    "platform_type": None,
                    "adulterants": None,
                    "adulterant_detected": 0,
                    "is_novel_psychoactive": 0,
                    "source_system": "UNODC",
                    "source_ref": f"PRICE|{row.get('country')}|{row.get('year')}|{name}",
                }
            )

    if purities is not None and not purities.empty:
        for _, row in purities.iterrows():
            resolved = resolve_geo(row.get("country"))
            if resolved is None:
                continue
            iso3, geo_key = resolved
            group = normalize_drug_group(row.get("drug_group"))
            name = normalize_drug_name(row.get("drug_name"))
            subgroup = derive_subgroup(name, group)
            substance_key = substance_map.get((group, subgroup, name))
            if substance_key is None:
                continue
            level = normalize_level_of_sale(row.get("level_of_sale"), "UNODC")
            unit = normalize_unit_type(row.get("unit_type"))
            measurement = _clean(row.get("measurement")) or "% (percent)"
            market_key = market_map.get((level, unit, "UNODC"))
            if market_key is None:
                continue
            rows.append(
                {
                    "record_id": _record_id(
                        "UNODC-PURITY", iso3, row.get("year"), group, name,
                        level, measurement, _number(row.get("typical_purity_pct")),
                        _number(row.get("min_purity_pct")),
                        _number(row.get("max_purity_pct")),
                    ),
                    "geo_key": geo_key,
                    "substance_key": substance_key,
                    "market_level_key": market_key,
                    "date_key": int(row["year"]),
                    "typical_price_usd": None,
                    "min_price_usd": None,
                    "max_price_usd": None,
                    "typical_purity_pct": _number(row.get("typical_purity_pct")),
                    "min_purity_pct": _number(row.get("min_purity_pct")),
                    "max_purity_pct": _number(row.get("max_purity_pct")),
                    "price_per_gram_usd": None,
                    "unit_type": unit,
                    "measurement": measurement,
                    "platform_type": None,
                    "adulterants": None,
                    "adulterant_detected": 0,
                    "is_novel_psychoactive": 1 if is_synthetic_or_nps(group, name) else 0,
                    "source_system": "UNODC",
                    "source_ref": f"PURITY|{row.get('country')}|{row.get('year')}|{name}",
                }
            )

    if osint is not None and not osint.empty:
        for _, row in osint.iterrows():
            iso3 = str(row.get("vendor_region_iso3") or "").strip().upper()
            geo_key = geo_map.get(iso3)
            if geo_key is None:
                continue
            name = normalize_drug_name(row.get("drug_name"))
            group = normalize_drug_group(row.get("drug_group") or name)
            subgroup = derive_subgroup(name, group)
            substance_key = substance_map.get((group, subgroup, name))
            if substance_key is None:
                continue
            unit = normalize_unit_type(row.get("unit_type"))
            market_key = market_map.get(("Retail", unit, "OSINT"))
            if market_key is None:
                continue
            price = _number(row.get("unit_price_usd"))
            scraped = row.get("scraped_date")
            year = int(getattr(scraped, "year", scraped))
            rows.append(
                {
                    "record_id": f"OSINT|{row.get('listing_id')}",
                    "geo_key": geo_key,
                    "substance_key": substance_key,
                    "market_level_key": market_key,
                    "date_key": year,
                    "typical_price_usd": price,
                    "min_price_usd": None,
                    "max_price_usd": None,
                    "typical_purity_pct": _number(row.get("advertised_purity_pct")),
                    "min_purity_pct": None,
                    "max_purity_pct": None,
                    "price_per_gram_usd": price_per_gram(price, unit),
                    "unit_type": unit,
                    "measurement": "% (percent)",
                    "platform_type": _clean(row.get("platform_type")),
                    "adulterants": None,
                    "adulterant_detected": 0,
                    "is_novel_psychoactive": 1 if is_synthetic_or_nps(group, name) else 0,
                    "source_system": "OSINT",
                    "source_ref": str(row.get("listing_id")),
                }
            )

    if forensic is not None and not forensic.empty:
        for _, row in forensic.iterrows():
            incident_id = str(row.get("seizure_incident_id") or "")
            iso3 = (incident_geo or {}).get(incident_id)
            if not iso3:
                continue
            geo_key = geo_map.get(iso3)
            if geo_key is None:
                continue
            name = normalize_drug_name(row.get("detected_substance"))
            group = normalize_drug_group(row.get("drug_group") or name)
            subgroup = derive_subgroup(name, group)
            substance_key = substance_map.get((group, subgroup, name))
            if substance_key is None:
                continue
            market_key = market_map.get(
                ("Seized/Confiscated", FORENSIC_UNIT_TYPE, "FORENSIC")
            )
            if market_key is None:
                continue
            test_date = row.get("test_date")
            year = int(getattr(test_date, "year", test_date))
            adulterants = _clean(row.get("adulterants"))
            rows.append(
                {
                    "record_id": f"FORENSIC|{row.get('sample_id')}",
                    "geo_key": geo_key,
                    "substance_key": substance_key,
                    "market_level_key": market_key,
                    "date_key": year,
                    "typical_price_usd": None,
                    "min_price_usd": None,
                    "max_price_usd": None,
                    "typical_purity_pct": _number(row.get("purity_pct")),
                    "min_purity_pct": None,
                    "max_purity_pct": None,
                    "price_per_gram_usd": None,
                    "unit_type": FORENSIC_UNIT_TYPE,
                    "measurement": "% (percent)",
                    "platform_type": None,
                    "adulterants": adulterants,
                    "adulterant_detected": 1 if adulterants else 0,
                    "is_novel_psychoactive": 1 if row.get("is_novel_psychoactive") else 0,
                    "source_system": "FORENSIC",
                    "source_ref": str(row.get("sample_id")),
                }
            )

    rows = deduplicate(
        rows,
        key_fields=["record_id"],
        aggregates={
            "typical_price_usd": "avg",
            "min_price_usd": "min",
            "max_price_usd": "max",
            "typical_purity_pct": "avg",
            "price_per_gram_usd": "avg",
        },
    )
    return rows


def build_prevalence_rows(
    prevalence: pd.DataFrame | None,
    population: pd.DataFrame | None,
    geo_map: dict[str, int],
    substance_map: dict[tuple, int],
    resolver=None,
) -> list[dict]:
    """UNODC prevalence + World Bank population -> estimated user headcounts."""
    if prevalence is None or prevalence.empty:
        return []

    population_lookup: dict[tuple[str, int], float] = {}
    if population is not None and not population.empty:
        for _, row in population.iterrows():
            iso3 = str(row.get("iso3_code") or "").strip().upper()
            year = int(row.get("year"))
            value = _number(row.get("population_15_64"))
            if value is not None:
                population_lookup[(iso3, year)] = value

    rows: list[dict] = []
    for _, row in prevalence.iterrows():
        country = row.get("country")
        if not country or resolver is None:
            continue
        iso3 = resolver.resolve(country)
        if not iso3:
            continue
        geo_key = geo_map.get(iso3)
        if geo_key is None:
            continue
        category = row.get("drug_category")
        group = normalize_drug_group(row.get("drug_group") or category)
        if category == "NPS":
            subgroup = canonical_subgroup(row.get("nps_type")) or "NPS"
            name = normalize_drug_name(row.get("substance_name") or row.get("nps_type"))
        else:
            subgroup = canonical_subgroup(category) or category
            name = normalize_drug_name(category)
        substance_key = substance_map.get((group, subgroup, name))
        if substance_key is None:
            continue
        year = int(row["year"])
        prevalence_pct = _number(row.get("prevalence_pct"))
        if prevalence_pct is None:
            continue
        population_15_64 = population_lookup.get((iso3, year))
        estimated_users = None
        if population_15_64:
            estimated_users = round(prevalence_pct / 100.0 * population_15_64, 2)
        rows.append(
            {
                "record_id": _record_id(
                    "UNODC-PREV", iso3, group, subgroup, name, year,
                    row.get("prevalence_period"), _clean(row.get("age_range")),
                    _clean(row.get("source")), _clean(row.get("method")),
                ),
                "geo_key": geo_key,
                "substance_key": substance_key,
                "date_key": year,
                "prevalence_pct": prevalence_pct,
                "prevalence_low_pct": _number(row.get("low_pct")),
                "prevalence_high_pct": _number(row.get("high_pct")),
                "male_pct": _number(row.get("male_pct")),
                "female_pct": _number(row.get("female_pct")),
                "prevalence_period": row.get("prevalence_period") or "Annual",
                "population_15_64": int(population_15_64) if population_15_64 else None,
                "estimated_users": estimated_users,
                "age_range": _clean(row.get("age_range")),
                "source": _clean(row.get("source")),
                "method": _clean(row.get("method")),
                "source_system": "UNODC",
                "source_ref": f"PREV|{iso3}|{category}|{year}",
            }
        )

    rows = deduplicate(
        rows,
        key_fields=["record_id"],
        aggregates={
            "prevalence_pct": "avg",
            "prevalence_low_pct": "min",
            "prevalence_high_pct": "max",
            "estimated_users": "avg",
        },
    )
    return rows


def geography_candidates(
    seizure_lookup: Iterable[tuple[str, str, str, str]],
    population_frame: pd.DataFrame | None = None,
    extra_countries: Iterable[tuple[str, str, str, str]] = (),
) -> list[dict]:
    """Build the dim_geography candidate rows from every source.

    ``extra_countries`` carries ``(iso3, country, region, sub_region)``
    tuples for countries that only appear in the price / purity / prevalence
    workbooks.  Without them those countries are resolved to an ISO3 code but
    have no row in ``dim_geography``, so every fact row that references them
    is silently dropped.
    """
    rows: dict[str, dict] = {}

    def add(iso3, country_name, region=None, sub_region=None, wb_region=None, iso2=None):
        iso3 = str(iso3 or "").strip().upper()
        if len(iso3) != 3 or not iso3.isalpha():
            return
        entry = rows.setdefault(
            iso3,
            {
                "iso3_code": iso3,
                "country_name": country_name or iso3,
                "region": region or "Unknown",
                "sub_region": sub_region or "Unclassified",
                "world_bank_region": wb_region,
                "iso2_code": iso2,
                "is_aggregate": 0,
            },
        )
        for field, value in (
            ("country_name", country_name),
            ("region", region),
            ("sub_region", sub_region),
            ("world_bank_region", wb_region),
            ("iso2_code", iso2),
        ):
            if value and (not entry.get(field) or entry[field] in ("Unknown", "Unclassified")):
                entry[field] = value

    for iso3, country, region, sub_region in seizure_lookup:
        add(iso3, country, region, sub_region)

    for iso3, country, region, sub_region in extra_countries:
        add(iso3, country, region, sub_region)

    if population_frame is not None and not population_frame.empty:
        for _, row in population_frame.iterrows():
            add(
                row.get("iso3_code"),
                row.get("country_name"),
                None,
                None,
                row.get("world_bank_region"),
            )
    return list(rows.values())
