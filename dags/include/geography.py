"""Country / geography harmonisation.

The three UNODC workbooks name countries with their own conventions
("United States of America", "Bahamas, The", "Netherlands (Kingdom of the)",
...), while the World Bank API uses yet another set ("United States",
"Bahamas", "Netherlands").  This module builds a single lookup that maps any
of those spellings onto one ISO3 code so that `dim_geography` can be shared by
every fact table.
"""
from __future__ import annotations

import re
import unicodedata
from typing import Iterable

# ---------------------------------------------------------------------------
# Name normalisation
# ---------------------------------------------------------------------------
_PUNCT = re.compile(r"[^a-z0-9]+")
_PAREN = re.compile(r"\([^)]*\)")

# Tokens that carry no distinguishing meaning once the rest of the name is
# known - used to build secondary lookup keys.
_GENERIC_TOKENS = {
    "republic", "democratic", "state", "states", "kingdom", "people", "arab",
    "rep", "the", "of", "s", "sr", "islamic", "bolivarian", "plurinational",
    "federation", "socialist", "federal", "commonwealth",
}

# Leading tokens of compound country labels ("China, Hong Kong SAR")
_COMPOUND_HEADS = {
    "china", "united", "korea", "south", "north", "central", "southern",
    "eastern", "western", "soviet", "democratic",
}


def normalize_name(name: str | None) -> str:
    """Lower-case, de-accent and strip punctuation from a country label."""
    if name is None:
        return ""
    text = str(name)
    text = unicodedata.normalize("NFKD", text)
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = text.replace("&", " and ")
    text = _PAREN.sub(" ", text)
    text = text.lower()
    text = _PUNCT.sub(" ", text)
    return " ".join(text.split())


def name_variants(name: str) -> list[str]:
    """Generate the lookup keys for a single country label.

    Only conservative transformations are used so that genuinely ambiguous
    labels ("Congo", "Korea") never collapse onto the wrong country:

    * the fully normalised name ("congo, dem. rep." -> "congo dem rep")
    * the leading element of an "X, The" label ("Bahamas, The" -> "bahamas")
    * the qualifier of a compound label ("China, Hong Kong SAR" ->
      "hong kong sar")
    """
    base = normalize_name(name)
    if not base:
        return []
    variants = {base}
    parts = base.split()
    if len(parts) > 1:
        head, rest = parts[0], " ".join(parts[1:])
        if set(parts[1:]) <= {"the"}:
            variants.add(head)
        if head in _COMPOUND_HEADS and len(rest) >= 4:
            variants.add(rest)
    return [v for v in variants if v]


# ---------------------------------------------------------------------------
# Explicit alias table (ISO3 -> alternative spellings)
# ---------------------------------------------------------------------------
COUNTRY_ALIASES: dict[str, list[str]] = {
    "USA": ["United States", "United States of America", "US", "U.S. of America",
            "America", "United States (of America)"],
    "GBR": ["United Kingdom", "United Kingdom of Great Britain and Northern Ireland",
            "UK", "Great Britain", "England", "Wales", "Scotland", "Northern Ireland",
            "Ireland and Northern Ireland", "England and Wales",
            "United Kingdom (England and Wales)", "United Kingdom (England)",
            "United Kingdom (Scotland)", "United Kingdom (Northern Ireland)",
            "United Kingdom (Great Britain)", "England and Wales (United Kingdom)"],
    "NLD": ["Netherlands", "Netherlands (Kingdom of the)", "Kingdom of the Netherlands",
            "the Netherlands", "Holland"],
    "CHE": ["Switzerland", "Swiss Confederation"],
    "TUR": ["Turkiye", "Turkey", "Turkiye (Republic of)"],
    "RUS": ["Russian Federation", "Russia", "Russian Federation (the)"],
    "KOR": ["Republic of Korea", "Korea, Rep.", "Korea (the Republic of)",
            "South Korea", "Korea, Republic of"],
    "PRK": ["Democratic People's Republic of Korea", "Korea, Dem. People's Rep.",
            "North Korea", "Korea (the Democratic People's Republic of)"],
    "CIV": ["Cote d'Ivoire", "Côte d'Ivoire", "Ivory Coast"],
    "COD": ["Democratic Republic of the Congo", "Congo, Dem. Rep.",
            "Congo (Kinshasa)", "DR Congo", "Congo-Kinshasa",
            "Democratic Republic of Congo"],
    "COG": ["Congo", "Congo (Brazzaville)", "Republic of the Congo",
            "Congo-Brazzaville", "Congo, Rep."],
    "BOL": ["Bolivia (Plurinational State of)", "Plurinational State of Bolivia",
            "Bolivia, Plurinational State of"],
    "EGY": ["Egypt, Arab Rep.", "Egypt", "Arab Republic of Egypt"],
    "GMB": ["Gambia, The", "The Gambia", "Gambia"],
    "HKG": ["China, Hong Kong SAR", "Hong Kong SAR, China", "Hong Kong",
            "China, Hong Kong SAR, China"],
    "MAC": ["China, Macao SAR", "Macao SAR, China", "Macao, China", "Macao",
            "China, Macao SAR, China"],
    "CHN": ["China", "People's Republic of China", "Mainland China"],
    "TWN": ["China, Taiwan Province of China", "Taiwan, Province of China",
            "Taiwan", "Chinese Taipei"],
    "IRN": ["Iran (Islamic Republic of)", "Iran, Islamic Rep.", "Iran",
            "Islamic Republic of Iran"],
    "KGZ": ["Kyrgyz Republic", "Kyrgyzstan"],
    "LAO": ["Lao People's Democratic Republic", "Lao PDR", "Laos",
            "Lao People's Republic"],
    "MDA": ["Republic of Moldova", "Moldova", "Moldova, Rep."],
    "PRI": ["Puerto Rico (US)", "Puerto Rico"],
    "PSE": ["State of Palestine", "West Bank and Gaza", "Palestine",
            "occupied Palestinian territory"],
    "SVK": ["Slovak Republic", "Slovakia"],
    "TZA": ["United Republic of Tanzania", "Tanzania", "Tanzania, United Rep."],
    "VEN": ["Venezuela (Bolivarian Republic of)", "Venezuela, RB", "Venezuela"],
    "YEM": ["Yemen, Rep.", "Yemen"],
    "BHS": ["Bahamas, The", "Bahamas", "The Bahamas"],
    "VNM": ["Viet Nam", "Vietnam"],
    "BRN": ["Brunei Darussalam", "Brunei"],
    "CPV": ["Cabo Verde", "Cape Verde"],
    "CPY": ["Cote d'Ivoire", "Côte d'Ivoire"],
    "SWZ": ["Eswatini", "Swaziland"],
    "MKD": ["North Macedonia", "Macedonia"],
    "CZE": ["Czechia", "Czech Republic"],
    "VAT": ["Holy See", "Holy See (Vatican City State)", "Vatican City"],
    "XKX": ["Kosovo", "Kosovo under UNSCR 1244", "Republic of Kosovo"],
    "SSD": ["South Sudan", "Republic of South Sudan"],
    "SDS": ["South Sudan"],
    "CAF": ["Central African Republic"],
    "DOM": ["Dominican Republic"],
    "TTO": ["Trinidad and Tobago"],
    "ARE": ["United Arab Emirates"],
    "SAU": ["Saudi Arabia"],
    "ISR": ["Israel"],
    "PSE2": ["Palestine"],
    "BMU": ["Bermuda"],
    "GRD": ["Grenada"],
    "LCA": ["Saint Lucia"],
    "LIE": ["Liechtenstein"],
    "MCO": ["Monaco"],
    "RWA": ["Rwanda"],
    "SOM": ["Somalia"],
    "FJI": ["Fiji"],
    "SGP": ["Singapore"],
    "BTN": ["Bhutan"],
    "MDV": ["Maldives"],
    "KIR": ["Kiribati"],
    "WSM": ["Samoa"],
    "TKM": ["Turkmenistan"],
    "NPL": ["Nepal"],
    "PRY": ["Paraguay"],
    "GUY": ["Guyana"],
    "SUR": ["Suriname"],
    "BLZ": ["Belize"],
    "HTI": ["Haiti"],
    "JAM": ["Jamaica"],
    "TTO2": ["Trinidad and Tobago"],
    "GUY2": ["Guyana"],
    "FLK": ["Falkland Islands"],
    "GRL": ["Greenland"],
    "MNP": ["Northern Mariana Islands"],
    "ASM": ["American Samoa"],
    "GUM": ["Guam"],
    "VIR": ["Virgin Islands (U.S.)", "United States Virgin Islands"],
    "ABW2": ["Aruba"],
    "CUW": ["Curacao", "Curaçao"],
    "SXM": ["Sint Maarten (Dutch part)"],
    "BES": ["Bonaire, Sint Eustatius and Saba"],
    "SHN": ["Saint Helena"],
    "MSR": ["Montserrat"],
    "AIA": ["Anguilla"],
    "VCT": ["Saint Vincent and the Grenadines"],
    "KNA": ["Saint Kitts and Nevis"],
    "ATG": ["Antigua and Barbuda"],
    "BRB": ["Barbados"],
    "DMA": ["Dominica"],
    "GRD2": ["Grenada"],
    "SLB": ["Solomon Islands"],
    "PNG": ["Papua New Guinea"],
    "VUT": ["Vanuatu"],
    "TON": ["Tonga"],
    "SLV": ["El Salvador"],
    "GTM": ["Guatemala"],
    "HND": ["Honduras"],
    "NIC": ["Nicaragua"],
    "CRI": ["Costa Rica"],
    "PAN": ["Panama"],
    "CUB": ["Cuba"],
    "JAM2": ["Jamaica"],
    "HTI2": ["Haiti"],
    "SWZ2": ["Eswatini"],
    "MMR": ["Myanmar", "Burma"],
    "KHM": ["Cambodia"],
    "LAO2": ["Laos"],
    "PHL2": ["Philippines"],
    "MNG": ["Mongolia"],
    "NZL2": ["New Zealand"],
    "PNG2": ["Papua New Guinea"],
    "WSM2": ["Samoa"],
}

# World Bank macro regions -> UNODC macro regions used by dim_geography
WB_REGION_TO_UNODC = {
    "East Asia & Pacific": "Asia",
    "South Asia": "Asia",
    "Middle East & North Africa": "Africa",
    "Europe & Central Asia": "Europe",
    "Latin America & Caribbean": "Americas",
    "North America": "Americas",
    "Sub-Saharan Africa": "Africa",
}


class GeographyResolver:
    """Resolves country labels of any provenance onto a single ISO3 code."""

    def __init__(self) -> None:
        self._alias_to_iso: dict[str, str] = {}
        self._iso_to_name: dict[str, str] = {}
        self._iso_to_region: dict[str, str] = {}
        self._iso_to_subregion: dict[str, str] = {}
        self._unmatched: dict[str, int] = {}

    # -- registration -------------------------------------------------------
    def register(self, iso3: str | None, name: str | None,
                 region: str | None = None, sub_region: str | None = None) -> None:
        iso3 = (iso3 or "").strip().upper()
        if len(iso3) != 3 or not iso3.isalpha():
            return
        name = (name or "").strip()
        if name:
            self._iso_to_name.setdefault(iso3, name)
            for variant in name_variants(name):
                self._alias_to_iso.setdefault(variant, iso3)
        if region:
            self._iso_to_region.setdefault(iso3, region.strip())
        if sub_region:
            self._iso_to_subregion.setdefault(iso3, sub_region.strip())

    def register_aliases(self) -> None:
        """Register the curated alias table."""
        for iso3, aliases in COUNTRY_ALIASES.items():
            if len(iso3) != 3:
                continue
            for alias in aliases:
                for variant in name_variants(alias):
                    self._alias_to_iso.setdefault(variant, iso3)

    # -- resolution ---------------------------------------------------------
    def resolve(self, name: str | None) -> str | None:
        if not name:
            return None
        for variant in name_variants(name):
            iso3 = self._alias_to_iso.get(variant)
            if iso3:
                return iso3
        key = normalize_name(name)
        self._unmatched[key] = self._unmatched.get(key, 0) + 1
        return None

    def canonical_name(self, iso3: str) -> str:
        return self._iso_to_name.get(iso3, iso3)

    def region(self, iso3: str) -> str:
        return self._iso_to_region.get(iso3, "Unknown")

    def sub_region(self, iso3: str) -> str:
        return self._iso_to_subregion.get(iso3, "Unclassified")

    def known_iso3(self) -> list[str]:
        return sorted(self._iso_to_name)

    @property
    def unmatched(self) -> dict[str, int]:
        return dict(sorted(self._unmatched.items(), key=lambda kv: -kv[1]))


def build_resolver(
    seizure_countries: Iterable[tuple[str, str, str, str]] = (),
    worldbank_countries: Iterable[tuple[str, str, str]] = (),
) -> GeographyResolver:
    """Create a resolver seeded from every dataset in the warehouse.

    seizure_countries: (iso3, country, region, sub_region)
    worldbank_countries: (iso3, country_name, world_bank_region)
    """
    resolver = GeographyResolver()
    resolver.register_aliases()

    for iso3, country, region, sub_region in seizure_countries:
        resolver.register(iso3, country, region, sub_region)

    for iso3, country, wb_region in worldbank_countries:
        resolver.register(iso3, country)
        if iso3 not in resolver._iso_to_region:
            resolver._iso_to_region[iso3] = WB_REGION_TO_UNODC.get(
                (wb_region or "").strip(), "Unknown"
            )
            resolver._iso_to_subregion.setdefault(iso3, "Unclassified")
    return resolver
