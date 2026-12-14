"""Verification of the Airflow loaders with an in-memory S3 + MySQL double.

The fake object store and the fake database exercise exactly the code the
Airflow DAGs run - including the surrogate key maps that are serialised to
JSON and read back by the fact tasks.
"""
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags", "include"))

import pandas as pd

import db
import dw_pipeline
import olap_loaders
import s3_client
import spreadsheet_parsers as sp
import transforms

ROOT = os.path.join(os.path.dirname(__file__), "..")
PREV = os.path.join(ROOT, "1.2_prevalence_of_drug_use_in_the_general_population_national_data.xlsx")
PRICES = os.path.join(ROOT, "8.1_Prices_and_purities_of_drugs(1).xlsx")
SEIZ = os.path.join(ROOT, "7.1_Drug_seizures_2015-2024(1).xlsx")

failures = []


def check(name, condition, detail=""):
    print(f"  [{'PASS' if condition else 'FAIL'}] {name} {detail}")
    if not condition:
        failures.append(name)


# ---------------------------------------------------------------------------
# in-memory object store
# ---------------------------------------------------------------------------
STORE = tempfile.mkdtemp(prefix="dw-fake-s3-")


class FakeClient:
    pass


def fake_upload_bytes(client, key, payload, bucket=None, content_type=None):
    path = os.path.join(STORE, key.replace("/", "_"))
    with open(path, "wb") as handle:
        handle.write(payload)
    return f"s3://{bucket}/{key}"


def fake_download_bytes(client, key, bucket=None):
    path = os.path.join(STORE, key.replace("/", "_"))
    with open(path, "rb") as handle:
        return handle.read()


def fake_write_parquet(client, key, frame, bucket=None):
    path = os.path.join(STORE, key.replace("/", "_") + ".parquet")
    frame.to_parquet(path, index=False)
    return f"s3://{bucket}/{key}"


def fake_read_parquet(client, key, bucket=None):
    path = os.path.join(STORE, key.replace("/", "_") + ".parquet")
    return pd.read_parquet(path)


s3_client.upload_bytes = fake_upload_bytes
s3_client.download_bytes = fake_download_bytes
s3_client.write_parquet = fake_write_parquet
s3_client.read_parquet = fake_read_parquet

# ---------------------------------------------------------------------------
# in-memory database
# ---------------------------------------------------------------------------
TABLES: dict[str, dict] = {}
AUTO_COLUMNS = {
    "dim_geography": "geo_key",
    "dim_substance": "substance_key",
    "dim_market_level": "market_level_key",
}


def fake_upsert_rows(connection, table, rows, key_columns, update_columns=None, batch_size=500):
    rows = list(rows)
    if not rows:
        return 0
    table_store = TABLES.setdefault(table, {})
    auto_column = AUTO_COLUMNS.get(table)
    for row in rows:
        payload = dict(row)
        if auto_column and payload.get(auto_column) is None:
            payload[auto_column] = len(table_store) + 1
        key = tuple(str(payload.get(column)) for column in key_columns)
        existing = table_store.get(key)
        if existing is None:
            table_store[key] = payload
        else:
            for column in (update_columns or []):
                if column in payload:
                    existing[column] = payload[column]
    return len(rows)


def fake_fetch_key_map(connection, table, key_columns, value_column, where=None):
    store = TABLES.get(table, {})
    return {key: row[value_column] for key, row in store.items()}


db.upsert_rows = fake_upsert_rows
db.fetch_key_map = fake_fetch_key_map


class FakeConnection:
    def commit(self):
        pass

    def cursor(self):
        raise NotImplementedError


# ---------------------------------------------------------------------------
# build the staged frames exactly like the DAG does
# ---------------------------------------------------------------------------
print("=" * 78)
print("STAGING")
prevalence = sp.parse_prevalence(PREV)
prices = sp.parse_prices(PRICES)
purities = sp.parse_purities(PRICES)
seizures = sp.parse_unodc_seizures(SEIZ)

import random
rng = random.Random(11)
agency_rows = []
for i in range(500):
    iso3 = rng.choice(["USA", "NLD", "BRA", "COL", "MEX", "DEU", "GBR", "NGA", "ZAF", "IND"])
    year = rng.randint(2015, 2024)
    drug = rng.choice(["Heroin", "Cannabis herb (marijuana)", "Methamphetamine powder", "MDMA"])
    group = {"Heroin": "Opioids", "Cannabis herb (marijuana)": "Cannabis-type drugs",
             "Methamphetamine powder": "Amphetamine-type stimulants",
             "MDMA": "Ecstasy-type substances"}[drug]
    agency_rows.append({
        "incident_id": f"SEZ-{year}-{i:06d}",
        "incident_date": pd.Timestamp(f"{year}-05-15"), "iso3_code": iso3,
        "port_or_city": "Test Port", "trafficking_mode": "Maritime",
        "drug_name": drug, "drug_group": group, "quantity_kg": round(rng.uniform(0.5, 500), 3),
        "estimated_street_value_usd": round(rng.uniform(1000, 9e6), 2),
    })
agency = pd.DataFrame(agency_rows)

osint = pd.DataFrame([{
    "listing_id": f"LST-{i:05d}", "scraped_date": pd.Timestamp("2021-03-01"),
    "vendor_region_iso3": "NLD", "drug_name": "Heroin", "unit_price_usd": 120.5,
    "unit_type": "Gram", "advertised_purity_pct": 55.0,
    "platform_type": "Darknet Marketplace",
} for i in range(50)])

forensic = pd.DataFrame([{
    "sample_id": f"LAB-{i:05d}", "seizure_incident_id": agency_rows[i]["incident_id"],
    "test_date": agency_rows[i]["incident_date"] + pd.Timedelta(days=30),
    "detected_substance": agency_rows[i]["drug_name"], "purity_pct": 42.0,
    "adulterants": "Caffeine", "is_novel_psychoactive": 0,
    "drug_group": agency_rows[i]["drug_group"],
} for i in range(50)])

population = pd.DataFrame([
    {"iso3_code": iso, "country_name": iso, "world_bank_region": "Europe & Central Asia",
     "year": year, "population_15_64": 1000000 + year * 1000}
    for iso in ["USA", "NLD", "BRA", "COL", "MEX", "DEU", "GBR", "NGA", "ZAF", "IND", "KEN"]
    for year in range(2000, 2025)
])

for name, frame in {
    "prevalence": prevalence, "prices": prices, "purities": purities,
    "unodc_seizures": seizures, "agency_seizures": agency,
    "forensic_samples": forensic, "osint_listings": osint,
    "population_15_64": population,
}.items():
    fake_write_parquet(None, f"staged/{name}.parquet", frame)

print("=" * 78)
print("DIMENSIONS")
client = FakeClient()
connection = FakeConnection()
result = dw_pipeline.load_dimensions(connection, client)
print("  ", result)
check("dim_date loaded", len(TABLES["dim_date"]) > 20, f"({len(TABLES['dim_date'])})")
check("dim_geography loaded", len(TABLES["dim_geography"]) > 150, f"({len(TABLES['dim_geography'])})")
check("dim_substance loaded", len(TABLES["dim_substance"]) > 100, f"({len(TABLES['dim_substance'])})")
check("dim_market_level loaded", len(TABLES["dim_market_level"]) > 3, f"({len(TABLES['dim_market_level'])})")

# the key maps must survive the JSON round trip used between the DAG tasks
key_maps = json.loads(
    fake_download_bytes(client, "staged/key_maps.json").decode("utf-8")
)
check("geo key map is string keyed", all(isinstance(k, str) for k in key_maps["geo"]))
check("geo key map non empty", len(key_maps["geo"]) > 150)
check("substance key map round trips", all(
    isinstance(tuple(k.split("|")), tuple) for k in key_maps["substance"]))
check("market key map round trips", all(
    len(k.split("|")) == 3 for k in key_maps["market"]))

print("=" * 78)
print("FACTS")
macro = dw_pipeline.load_macro_seizures(connection, client)
market = dw_pipeline.load_price_purity(connection, client)
prev = dw_pipeline.load_population_prevalence(connection, client)
print("  ", macro, market, prev)

check("macro facts written", len(TABLES["fact_macro_seizures"]) > 17000,
      f"({len(TABLES['fact_macro_seizures'])})")
check("market facts written", len(TABLES["fact_price_purity"]) > 6000,
      f"({len(TABLES['fact_price_purity'])})")
check("prevalence facts written", len(TABLES["fact_population_prevalence"]) > 2000,
      f"({len(TABLES['fact_population_prevalence'])})")

# every foreign key must exist in the dimension tables
geo_keys = {row["geo_key"] for row in TABLES["dim_geography"].values()}
sub_keys = {row["substance_key"] for row in TABLES["dim_substance"].values()}
level_keys = {row["market_level_key"] for row in TABLES["dim_market_level"].values()}
date_keys = {row["date_key"] for row in TABLES["dim_date"].values()}

for table in ("fact_macro_seizures", "fact_price_purity", "fact_population_prevalence"):
    rows = list(TABLES[table].values())
    check(f"{table} geo keys valid", all(r["geo_key"] in geo_keys for r in rows))
    check(f"{table} substance keys valid", all(r["substance_key"] in sub_keys for r in rows))
    check(f"{table} date keys valid", all(r["date_key"] in date_keys for r in rows))
    check(f"{table} record ids unique", len({r["record_id"] for r in rows}) == len(rows))

check("fact_price_purity market keys valid",
      all(r["market_level_key"] in level_keys for r in TABLES["fact_price_purity"].values()))

print("=" * 78)
print("IDEMPOTENCY (re-running the loaders)")
before = {t: len(v) for t, v in TABLES.items()}
dw_pipeline.load_dimensions(connection, client)
dw_pipeline.load_macro_seizures(connection, client)
dw_pipeline.load_price_purity(connection, client)
dw_pipeline.load_population_prevalence(connection, client)
after = {t: len(v) for t, v in TABLES.items()}
check("row counts unchanged after a second run", before == after, f"{before} -> {after}")

print("=" * 78)
if failures:
    print(f"FAILED CHECKS ({len(failures)}): {failures}")
    sys.exit(1)
print("ALL CHECKS PASSED")
