"""End-to-end verification of the ETL logic (no database or Docker required).

Runs the real parsers against the real workbooks, mimics the operational
OLTP extract, and validates the transformed fact rows.

    pip install pandas==2.2.3 openpyxl pyarrow requests
    python tools/verify_etl_offline.py
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags", "include"))

import pandas as pd

import dw_pipeline
import spreadsheet_parsers as sp
import transforms
import worldbank
from geography import build_resolver

ROOT = os.path.join(os.path.dirname(__file__), "..")
PREV = os.path.join(ROOT, "1.2_prevalence_of_drug_use_in_the_general_population_national_data.xlsx")
PRICES = os.path.join(ROOT, "8.1_Prices_and_purities_of_drugs(1).xlsx")
SEIZ = os.path.join(ROOT, "7.1_Drug_seizures_2015-2024(1).xlsx")

failures = []


def check(name, condition, detail=""):
    status = "PASS" if condition else "FAIL"
    print(f"  [{status}] {name} {detail}")
    if not condition:
        failures.append(name)


print("=" * 78)
print("1. PARSING")
prevalence = sp.parse_prevalence(PREV)
prices = sp.parse_prices(PRICES)
purities = sp.parse_purities(PRICES)
seizures = sp.parse_unodc_seizures(SEIZ)
check("prevalence rows", len(prevalence) > 2500, f"({len(prevalence)})")
check("prevalence has no missing region", prevalence["region"].isna().sum() == 0)
check("prevalence NPS periods", set(prevalence["prevalence_period"]) >= {"Annual", "Lifetime", "Past year", "Past Month"})
# The NPS sheet reports Total / Male / Female as *columns* of one
# observation.  They must be pivoted into a single row per (country,
# substance, year, period) - emitting them as separate rows used to triple
# the NPS row count and collapse onto the natural key.
_nps = prevalence[prevalence["drug_category"] == "NPS"]
check("NPS is pivoted, not triple counted",
      len(_nps) < 700 and _nps["male_pct"].notna().any() and _nps["female_pct"].notna().any(),
      f"(nps rows={len(_nps)}, male={int(_nps['male_pct'].notna().sum())}, "
      f"female={int(_nps['female_pct'].notna().sum())})")
check("price rows", len(prices) == 4711, f"({len(prices)})")
check("price levels", set(prices["level_of_sale"]) == {"Retail", "Wholesale"})
check("price groups canonical", "Cannabis-type drugs" in set(prices["drug_group"]))
check("purity rows", len(purities) == 1792, f"({len(purities)})")
check("seizure rows", len(seizures) > 17000, f"({len(seizures)})")
check("seizure years", set(seizures["year"]) == set(range(2015, 2025)))

print("=" * 78)
print("2. WORLD BANK")
CACHE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".wb_cache.json")
WB_URL = ("https://api.worldbank.org/v2/country/all/indicator/SP.POP.1564.TO"
          "?format=json&per_page=20000")
if os.path.isfile(CACHE):
    with open(CACHE, encoding="utf-8") as fh:
        payload = json.load(fh)
else:
    import requests
    print("  downloading the World Bank indicator payload ...")
    response = requests.get(WB_URL, timeout=120)
    response.raise_for_status()
    payload = response.json()
    with open(CACHE, "w", encoding="utf-8") as fh:
        json.dump(payload, fh)
population = worldbank.parse_population(payload)
check("population rows", len(population) > 10000, f"({len(population)})")
check("population countries", population["iso3_code"].nunique() > 200,
      f"({population['iso3_code'].nunique()})")
check("no aggregates", not population["iso3_code"].isin(worldbank.WB_AGGREGATE_CODES).any())

print("=" * 78)
print("3. GEOGRAPHY RESOLUTION")
seizure_lookup = sp.seizure_geography_lookup(seizures)
wb_countries = []
seen = {}
for _, row in population.iterrows():
    iso3 = row["iso3_code"]
    if iso3 not in seen:
        seen[iso3] = (row["country_name"], "")
wb_countries = [(iso3, v[0], v[1]) for iso3, v in sorted(seen.items())]
resolver = build_resolver(seizure_lookup, wb_countries)

for country in sorted(set(prices["country"].dropna())):
    resolver.resolve(country)
for country in sorted(set(prevalence["country"].dropna())):
    resolver.resolve(country)
for country in sorted(set(purities["country"].dropna())):
    resolver.resolve(country)
check("all countries resolved", not resolver.unmatched, str(resolver.unmatched))

print("=" * 78)
print("4. DIMENSION CANDIDATES")
extra_countries = dw_pipeline.collect_workbook_countries(
    (prices, purities, prevalence), resolver
)
geo_candidates = transforms.geography_candidates(
    seizure_lookup, population, extra_countries
)
check("geo candidates", len(geo_candidates) > 200, f"({len(geo_candidates)})")
check("geo unique iso3", len({g["iso3_code"] for g in geo_candidates}) == len(geo_candidates))
# Taiwan appears only in the prevalence workbook - it must still get a row in
# dim_geography, otherwise every fact row that references it is dropped.
check("workbook-only countries reach dim_geography",
      "TWN" in {g["iso3_code"] for g in geo_candidates})

# simulated operational data (mirrors the seeder output)
rng = __import__("random").Random(7)
agency_rows = []
for i in range(1500):
    iso3 = rng.choice(sorted({g["iso3_code"] for g in geo_candidates}))
    year = rng.randint(2015, 2024)
    drug = rng.choice(["Heroin", "Cannabis herb (marijuana)", "Methamphetamine powder", "MDMA"])
    group = {"Heroin": "Opioids", "Cannabis herb (marijuana)": "Cannabis-type drugs",
             "Methamphetamine powder": "Amphetamine-type stimulants", "MDMA": "Ecstasy-type substances"}[drug]
    agency_rows.append({
        "incident_id": f"SEZ-{year}-{i:06d}", "incident_date": pd.Timestamp(f"{year}-0{1 + i % 9}-15"),
        "iso3_code": iso3, "port_or_city": "Test Port", "trafficking_mode": "Maritime",
        "drug_name": drug, "drug_group": group, "quantity_kg": round(rng.uniform(0.5, 500), 3),
        "estimated_street_value_usd": round(rng.uniform(1000, 9e6), 2),
    })
agency = pd.DataFrame(agency_rows)

osint_rows = []
for i in range(800):
    iso3 = rng.choice(sorted({g["iso3_code"] for g in geo_candidates}))
    year = rng.randint(2015, 2024)
    osint_rows.append({
        "listing_id": f"LST-{year}-{i:06d}", "scraped_date": pd.Timestamp(f"{year}-03-01"),
        "vendor_region_iso3": iso3, "drug_name": rng.choice(["Heroin", "Cocaine hydrochloride", "MDMA"]),
        "unit_price_usd": round(rng.uniform(50, 5000), 2), "unit_type": rng.choice(["Gram", "Kilogram"]),
        "advertised_purity_pct": round(rng.uniform(5, 95), 2),
        "platform_type": rng.choice(["Darknet Marketplace", "Telegram Channel"]),
    })
osint = pd.DataFrame(osint_rows)

forensic_rows = []
for i, incident in enumerate(agency_rows[:600]):
    forensic_rows.append({
        "sample_id": f"LAB-{i:06d}", "seizure_incident_id": incident["incident_id"],
        "test_date": incident["incident_date"] + pd.Timedelta(days=30),
        "detected_substance": incident["drug_name"], "purity_pct": round(rng.uniform(5, 95), 2),
        "adulterants": rng.choice(["Caffeine, Levamisole", None]),
        "is_novel_psychoactive": 1 if incident["drug_name"] == "MDMA" else 0,
        "drug_group": incident["drug_group"],
    })
forensic = pd.DataFrame(forensic_rows)

substances = transforms.collect_substances(seizures, prices, purities, osint, forensic, prevalence)
markets = transforms.collect_market_levels(prices, purities, osint, forensic)
check("substance candidates", len(substances) > 100, f"({len(substances)})")
check("market levels", len(markets) > 5, f"({len(markets)})")

substance_map = {(s["drug_group"], s["drug_subgroup"], s["drug_name"]): i + 1
                 for i, s in enumerate(substances)}
geo_map = {g["iso3_code"]: i + 1 for i, g in enumerate(geo_candidates)}
market_map = {(m["level_of_sale"], m["unit_type"], m["source_system"]): i + 1
              for i, m in enumerate(markets)}

print("=" * 78)
print("5. FACT TRANSFORMS")
macro = transforms.build_macro_seizure_rows(seizures, agency, geo_map, substance_map, resolver)
check("macro rows", len(macro) > 17000, f"({len(macro)})")
check("macro record ids unique", len({r["record_id"] for r in macro}) == len(macro))
# the natural key is stored in a VARCHAR(191) column, so it has to stay
# bounded no matter how long the source drug names are
check("macro record ids bounded",
      all(len(r["record_id"]) <= 191 for r in macro),
      f"(max {max(len(r['record_id']) for r in macro)})")
check("macro has UNODC + AGENCY",
      {r["source_system"] for r in macro} == {"UNODC", "AGENCY"})
check("macro keys valid", all(r["geo_key"] in geo_map.values() and r["substance_key"] in substance_map.values()
                              for r in macro))

incident_geo = {r["incident_id"]: r["iso3_code"] for r in agency_rows}
market = transforms.build_price_purity_rows(
    prices, purities, osint, forensic, geo_map, substance_map, market_map, resolver, incident_geo)
from collections import Counter
_per_source = Counter(r["source_system"] for r in market)
check("market rows", len(market) > 7000, f"({len(market)}) {_per_source}")
check("market row count matches sources", len(market) <= 4711 + 1792 + 800 + 600)
check("market record ids unique", len({r["record_id"] for r in market}) == len(market))
check("market sources", {r["source_system"] for r in market} == {"UNODC", "OSINT", "FORENSIC"})
check("market purity present", any(r["typical_purity_pct"] for r in market))
check("market price present", any(r["typical_price_usd"] for r in market))
check("market gram price present", any(r["price_per_gram_usd"] for r in market))
check("adulterants flagged", any(r["adulterant_detected"] for r in market))

prev = transforms.build_prevalence_rows(prevalence, population, geo_map, substance_map, resolver)
check("prevalence rows", len(prev) > 2000, f"({len(prev)})")
check("prevalence record ids unique", len({r["record_id"] for r in prev}) == len(prev))
check("prevalence population joined", any(r["population_15_64"] for r in prev))
check("prevalence estimated users", any(r["estimated_users"] for r in prev))
annual = [r for r in prev if r["prevalence_period"] == "Annual"]
check("annual prevalence with population", len([r for r in annual if r["population_15_64"]]) > 500,
      f"({len([r for r in annual if r['population_15_64']])})")

print("=" * 78)
print("6. SAMPLE FACT ROWS")
for label, rows in (("macro", macro), ("market", market), ("prevalence", prev)):
    print(f"  {label}: {rows[0]}")

print("=" * 78)
if failures:
    print(f"FAILED CHECKS ({len(failures)}): {failures}")
    sys.exit(1)
print("ALL CHECKS PASSED")
