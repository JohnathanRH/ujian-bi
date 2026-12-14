"""Drug taxonomy harmonisation.

The UNODC workbooks, the operational OLTP tables and the World Bank sheets
all describe the same drugs with slightly different groupings.  This module
normalises them onto the vocabulary used by `dim_substance`.
"""
from __future__ import annotations

import re

# ---------------------------------------------------------------------------
# Canonical drug groups
# ---------------------------------------------------------------------------
CANONICAL_DRUG_GROUPS: dict[str, str] = {
    "cannabis type drugs excluding synthetic cannabinoids": "Cannabis-type drugs",
    "cannabis type drugs": "Cannabis-type drugs",
    "opioids": "Opioids",
    "cocaine type": "Cocaine-type drugs",
    "cocaine type drugs": "Cocaine-type drugs",
    "amphetamine type stimulants excluding ecstasy": "Amphetamine-type stimulants",
    "amphetamine type stimulants": "Amphetamine-type stimulants",
    "ecstasy type substances": "Ecstasy-type substances",
    "nps": "NPS",
    "sedatives and tranquillizers": "Sedatives and tranquillizers",
    "sedatives and tranquilizers please specify": "Sedatives and tranquillizers",
    "sedatives and tranquilizers": "Sedatives and tranquillizers",
    "hallucinogens": "Hallucinogens",
    "precursors": "Precursors",
    "any other drugs substances": "Other drugs/substances",
    "other drugs substances": "Other drugs/substances",
    "solvents and inhalants": "Solvents and inhalants",
}

# Prevalence workbook category -> canonical drug group
PREVALENCE_CATEGORY_MAP: dict[str, str] = {
    "Cannabis": "Cannabis-type drugs",
    "Cocaine": "Cocaine-type drugs",
    "Amphetamines": "Amphetamine-type stimulants",
    "Ecstasy": "Ecstasy-type substances",
    "Prescription Stimulants": "Amphetamine-type stimulants",
    "Opioids": "Opioids",
    "Opiates": "Opioids",
    "Prescription opioids": "Opioids",
    "Tranquillizers and sedatives": "Sedatives and tranquillizers",
    "NPS": "NPS",
}

# Substances that are novel psychoactive / synthetic even when they are
# reported under a legacy drug group.
NPS_SUBSTANCES = {
    "synthetic cannabinoids",
    "synthetic cannabinoids spice",
    "synthetic cathinones",
    "alpha pyrrolidinohexiophenone alpha php",
    "alpha pyrrolidinohexiophenone",
    "nitazenes",
    "gamma hydroxybutyric acid ghb",
    "gamma butyrolactone gbl",
    "gbl ghb",
    "research chemicals",
    "piperazine",
    "benzimidazole",
    "phenazepam",
    "new psychoactive substances",
    "other novel psychoactive substances",
}

# drug_name -> drug_subgroup for the substances that do not carry a subgroup
# in the price / purity workbooks.
NAME_TO_SUBGROUP: dict[str, str] = {
    "heroin": "Opiates",
    "illicit morphine": "Opiates",
    "opium": "Opiates",
    "morphine": "Opiates",
    "codeine": "Opiates",
    "fentanyl": "Pharmaceutical opioids",
    "tramadol": "Pharmaceutical opioids",
    "methadone": "Pharmaceutical opioids",
    "buprenorphine": "Pharmaceutical opioids",
    "oxycodone": "Pharmaceutical opioids",
    "cocaine hydrochloride": "Cocaine",
    "crack cocaine": "Cocaine",
    "coca leaf": "Coca-type",
    "methamphetamine powder": "Methamphetamine",
    "methamphetamine tablets": "Methamphetamine",
    "methamphetamine": "Methamphetamine",
    "amphetamine powder": "Amphetamine",
    "amphetamine tablets": "Amphetamine",
    "amphetamine": "Amphetamine",
    "mdma": "Ecstasy-type substances",
    "non specified ecstasy type substances": "Ecstasy-type substances",
    "cannabis herb marijuana": "Cannabis herb (marijuana)",
    "cannabis resin hashish": "Cannabis resin (hashish)",
    "cannabis hashish oil": "Cannabis oil",
    "cannabis oil": "Cannabis oil",
    "cannabis plants": "Cannabis plants",
    "cannabis seed": "Cannabis seed",
    "other types of cannabis": "Other types of cannabis",
    "synthetic cannabinoids spice": "Synthetic cannabinoids (Spice)",
    "synthetic cathinones": "Synthetic cathinones",
    "lysergic acid diethylamide lsd": "LSD",
    "lsd": "LSD",
    "ketamine and phencyclidine type substances": "Ketamine and phencyclidine-type substances",
    "benzodiazepines": "Benzodiazepines",
    "barbiturates": "Barbiturates",
    "gamma hydroxybutyric acid ghb": "GBL/GHB",
    "gamma butyrolactone gbl": "GBL/GHB",
    "plant based nps": "Plant-based NPS",
    "non specified precursors": "Non-specified precursors",
    "other precursors": "Other precursors",
}

# ---------------------------------------------------------------------------
# Units
# ---------------------------------------------------------------------------
UNIT_TO_GRAMS: dict[str, float] = {
    "gram": 1.0,
    "grams": 1.0,
    "g": 1.0,
    "kilogram": 1000.0,
    "kilograms": 1000.0,
    "kg": 1000.0,
    "milligram": 0.001,
    "milligrams": 0.001,
    "mg": 0.001,
    "ounce": 28.3495,
    "ounces": 28.3495,
    "oz": 28.3495,
    "pound": 453.592,
    "pounds": 453.592,
    "litre": 1000.0,
    "litres": 1000.0,
    "liter": 1000.0,
    "liters": 1000.0,
    "millilitre": 1.0,
    "millilitres": 1.0,
    "milliliter": 1.0,
    "milliliters": 1.0,
    "ml": 1.0,
}

# Units that carry a count rather than a weight - they cannot be converted
# into a price per gram without an assumed unit dose.
COUNT_UNITS = {"tablets", "units", "1000 tablets", "1000 units", "10 tablets", "..."}


def _clean(text: str | None) -> str:
    if text is None:
        return ""
    if isinstance(text, float) and text != text:  # NaN
        return ""
    out = str(text)
    out = out.replace("“", '"').replace("”", '"')
    out = out.replace("‘", "'").replace("’", "'")
    out = re.sub(r"\s+", " ", out).strip()
    return out


def normalize_drug_group(group: str | None) -> str:
    """Map a raw drug group label onto the canonical vocabulary."""
    text = _clean(group)
    if not text:
        return "Unknown"
    key = re.sub(r"[^a-z0-9]+", " ", text.lower())
    key = re.sub(r"\s+", " ", key).strip()
    # "amphetamine type stimulants excluding ecstasy" also matches the
    # "ecstasy type substances" key, so look the exclusion up first.
    if "excluding" in key:
        for candidate, canonical in CANONICAL_DRUG_GROUPS.items():
            if candidate in key:
                return canonical
    if key in CANONICAL_DRUG_GROUPS:
        return CANONICAL_DRUG_GROUPS[key]
    for candidate, canonical in CANONICAL_DRUG_GROUPS.items():
        if candidate in key:
            return canonical
    return text


def normalize_drug_name(name: str | None) -> str:
    """Clean a drug name (quotes normalised, whitespace collapsed)."""
    text = _clean(name)
    if not text or text == "...":
        return "Non-specified"
    return text


def is_synthetic_or_nps(drug_group: str | None, drug_name: str | None) -> bool:
    """True when a substance is a novel psychoactive / synthetic substance."""
    group = normalize_drug_group(drug_group)
    if group == "NPS":
        return True
    name_key = re.sub(r"[^a-z0-9]+", " ", _clean(drug_name).lower())
    name_key = re.sub(r"\s+", " ", name_key).strip()
    if name_key in NPS_SUBSTANCES:
        return True
    if "synthetic" in name_key or "nitazene" in name_key:
        return True
    return False


def derive_subgroup(drug_name: str | None, drug_group: str | None = None,
                    explicit: str | None = None) -> str:
    """Resolve the drug subgroup for a substance."""
    if explicit and _clean(explicit) not in ("", "..."):
        return canonical_subgroup(explicit)
    key = re.sub(r"[^a-z0-9]+", " ", _clean(drug_name).lower())
    key = re.sub(r"\s+", " ", key).strip()
    if key in NAME_TO_SUBGROUP:
        return NAME_TO_SUBGROUP[key]
    return normalize_drug_group(drug_group)


# ---------------------------------------------------------------------------
# Canonical drug subgroups
# ---------------------------------------------------------------------------
CANONICAL_SUBGROUPS: dict[str, str] = {
    "ecstasy type substances": "Ecstasy-type substances",
    "reported total ecstasy type substances": "Ecstasy-type substances",
    "non specified ecstasy type substances": "Ecstasy-type substances",
    "reported total cocaine": "Cocaine",
    "cocaine": "Cocaine",
    "coca type": "Coca-type",
    "reported total ats excluding ecstasy": "Amphetamine-type stimulants",
    "other stimulants": "Amphetamine-type stimulants",
    "prescription stimulants": "Amphetamine-type stimulants",
    "reported total sedatives and tranquillizers": "Sedatives and tranquillizers",
    "other hallucinogens": "Hallucinogens",
    "other miscellaneous": "Other miscellaneous",
    "non specified precursors": "Non-specified precursors",
    "other precursors": "Other precursors",
    "cannabis seed": "Cannabis seed",
    "cannabis plants": "Cannabis plants",
    "cannabis oil": "Cannabis oil",
    "cannabis herb marijuana": "Cannabis herb (marijuana)",
    "cannabis resin hashish": "Cannabis resin (hashish)",
    "other types of cannabis": "Other types of cannabis",
    "synthetic cannabinoids spice": "Synthetic cannabinoids (Spice)",
    "synthetic cannabinoids": "Synthetic cannabinoids (Spice)",
    "plant based nps": "Plant-based NPS",
    "gbl ghb": "GBL/GHB",
    "gamma hydroxybutyric acid ghb": "GBL/GHB",
    "gamma butyrolactone gbl": "GBL/GHB",
    "other nps": "Other NPS",
    "pharmaceutical opioids": "Pharmaceutical opioids",
    "reported total opioid": "Opiates",
    "non specified opioid": "Opiates",
    "tramadol": "Pharmaceutical opioids",
    "methadone": "Pharmaceutical opioids",
    "buprenorphine": "Pharmaceutical opioids",
    "oxycodone": "Pharmaceutical opioids",
    "fentanyl": "Pharmaceutical opioids",
    "ketamine and phencyclidine type substances": "Ketamine and phencyclidine-type substances",
    "lsd": "LSD",
    "lysergic acid diethylamide lsd": "LSD",
    "benzodiazepines": "Benzodiazepines",
    "barbiturates": "Barbiturates",
    "methamphetamine": "Methamphetamine",
    "amphetamine": "Amphetamine",
}


def canonical_subgroup(subgroup: str | None) -> str | None:
    """Map a raw subgroup label onto the canonical subgroup vocabulary."""
    if subgroup is None:
        return None
    text = _clean(subgroup)
    if not text or text == "...":
        return None
    key = re.sub(r"[^a-z0-9]+", " ", text.lower())
    key = re.sub(r"\s+", " ", key).strip()
    if key in CANONICAL_SUBGROUPS:
        return CANONICAL_SUBGROUPS[key]
    return text


def unit_to_grams(unit: str | None) -> float | None:
    """Grams represented by one unit of the given measurement."""
    if not unit:
        return None
    key = re.sub(r"[^a-z0-9]+", " ", _clean(unit).lower())
    key = re.sub(r"\s+", " ", key).strip()
    return UNIT_TO_GRAMS.get(key)


def price_per_gram(price_usd: float | None, unit: str | None) -> float | None:
    """Convert a quoted price into USD per gram (None when not convertible)."""
    if price_usd is None:
        return None
    grams = unit_to_grams(unit)
    if not grams:
        return None
    return round(float(price_usd) / grams, 6)


def normalize_level_of_sale(level: str | None, source_system: str = "") -> str:
    """Canonical level of sale label."""
    text = _clean(level)
    low = text.lower()
    if source_system.upper() == "OSINT":
        return "Retail"
    if source_system.upper() == "FORENSIC":
        return "Seized/Confiscated"
    if "whole" in low:
        return "Wholesale"
    if "retail" in low or "street" in low:
        return "Retail"
    if low in ("", "..."):
        return "Unspecified"
    return text


def normalize_unit_type(unit: str | None) -> str:
    """Canonical unit label used by dim_market_level."""
    text = _clean(unit)
    if not text or text == "...":
        return "Unspecified"
    return text


# Platform types used by the OSINT marketplace listings
PLATFORM_TYPES = {
    "Darknet Marketplace",
    "Telegram Channel",
    "Encrypted Forum",
    "Surface Web Listing",
    "Social Media Marketplace",
}
