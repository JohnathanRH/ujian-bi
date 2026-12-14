#!/usr/bin/env python3
"""
Operational narcotics intelligence data seeder.

Populates the source OLTP database with deterministic, realistic operational
records spanning 2015-2024 across three tables:

    operational_seizures   - interception incidents with quantity / street value
    forensic_lab_samples   - laboratory confirmations (purity + adulterants)
    osint_market_listings  - darknet / surface-web marketplace snapshots

The seeder is idempotent: tables are truncated before every run so that
`docker compose up` can be executed repeatedly without duplicating rows.
"""
from __future__ import annotations

import datetime as dt
import os
import random
import sys
import time

import pymysql

HOST = os.getenv("DW_OLTP_HOST", "oltp-mysql")
PORT = int(os.getenv("DW_OLTP_PORT", "3306"))
DB = os.getenv("DW_OLTP_DB", "oltrafficking")
USER = os.getenv("DW_OLTP_USER", "oltp_app")
PASSWORD = os.getenv("DW_OLTP_PASSWORD", "oltp_app_pw")
ROOT_PASSWORD = os.getenv("DW_OLTP_ROOT_PASSWORD", "root_pw_change_me")

SEED = int(os.getenv("SEEDER_RANDOM_SEED", "20240601"))
START_YEAR = int(os.getenv("SEEDER_START_YEAR", "2015"))
END_YEAR = int(os.getenv("SEEDER_END_YEAR", "2024"))

N_SEIZURES = int(os.getenv("SEEDER_N_SEIZURES", "6000"))
N_LISTINGS = int(os.getenv("SEEDER_N_LISTINGS", "4200"))

# ---------------------------------------------------------------------------
# Reference data: trafficking-relevant countries with realistic entry points
# ---------------------------------------------------------------------------
LOCATIONS: dict[str, dict] = {
    "USA": {"city": ["Port of Los Angeles", "Port of Miami", "O'Hare Intl Airport", "Laredo Border Crossing", "Port of New York"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 3.0},
    "MEX": {"city": ["Port of Manzanillo", "Tijuana Crossing", "Mexico City Airport", "Puerto Vallarta"], "mode": ["Maritime", "Land/Road", "Air"], "weight": 3.0},
    "COL": {"city": ["Port of Cartagena", "Bogota El Dorado", "Medellin Cargo Hub", "San Andres Port"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.2},
    "BRA": {"city": ["Port of Santos", "Rio Galeao Airport", "Foz do Iguacu Crossing", "Port of Manaus"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.4},
    "ARG": {"city": ["Port of Buenos Aires", "Ezeiza International Airport", "Puerto Iguazu"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.8},
    "CHL": {"city": ["Port of Valparaiso", "Santiago Artemro Airport", "Los Andes Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.0},
    "PER": {"city": ["Callao Port", "Jorge Chavez Airport", "Tumbes Border Post"], "mode": ["Maritime", "Land/Road", "Air"], "weight": 1.6},
    "VEN": {"city": ["Port of La Guaira", "Simon Bolivar Airport", "San Antonio del Tachira"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.2},
    "NLD": {"city": ["Port of Rotterdam", "Schiphol Airport", "Venlo Truck Park"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.6},
    "BEL": {"city": ["Port of Antwerp", "Brussels Airport", "Luxembourg Truck Stop"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.8},
    "GBR": {"city": ["Port of Felixstowe", "Heathrow Airport", "Dover Ferry Terminal"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.4},
    "DEU": {"city": ["Hamburg Port", "Frankfurt Airport", "Aach Border Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.4},
    "FRA": {"city": ["Marseille Port", "Charles de Gaulle Airport", "Mentana Trucking"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.0},
    "ESP": {"city": ["Port of Algeciras", "Madrid Barajas Airport", "La Jonquera Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.0},
    "ITA": {"city": ["Port of Gioia Tauro", "Fiumicino Airport", "Trieste Truck Yard"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.8},
    "GRC": {"city": ["Port of Piraeus", "Athens International Airport", "Egnatia Border Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.2},
    "TUR": {"city": ["Port of Mersin", "Istanbul Airport", "Kapikule Border Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.6},
    "UKR": {"city": ["Odesa Sea Port", "Kyiv Boryspil Airport", "Zaporizhzhia Border Post"], "mode": ["Land/Road", "Maritime", "Rail"], "weight": 1.2},
    "RUS": {"city": ["Port of Novorossiysk", "Sheremetyevo Airport", "Rostov Border Crossing"], "mode": ["Land/Road", "Maritime", "Rail"], "weight": 1.8},
    "POL": {"city": ["Gdansk Port", "Warsaw Chopin Airport", "Terezin Truck Stop"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.4},
    "NGA": {"city": ["Port of Lagos (Apapa)", "Murtala Muhammed Airport", "Idiroko Border Post"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.4},
    "ZAF": {"city": ["Port of Durban", "OR Tambo Airport", "Beitbridge Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.6},
    "MAR": {"city": ["Port of Tanger Med", "Casablanca Airport", "Oujda Border Post"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.2},
    "EGY": {"city": ["Port of Alexandria", "Cairo Airport", "Suez Canal Transit"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.0},
    "KEN": {"city": ["Port of Mombasa", "Jomo Kenyatta Airport", "Malaba Border Post"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 0.9},
    "SEN": {"city": ["Port of Dakar", "Blaise Diagne Airport", "Bakel Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 0.8},
    "IND": {"city": ["Nhava Sheva Port", "Mumbai Airport", "Attari Border Post", "Chennai Port"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.6},
    "PAK": {"city": ["Karachi Port", "Jinnah Airport", "Torkham Border Post"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.8},
    "AFG": {"city": ["Kandahar Airport", "Spin Boldak Crossing", "Kabul Freight Terminal"], "mode": ["Air", "Land/Road"], "weight": 1.2},
    "IDN": {"city": ["Port of Tanjung Priok", "Soekarno-Hatta Airport", "Batumi Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.4},
    "MYS": {"city": ["Port Klang", "Kuala Lumpur Intl Airport", "Bukit Kayu Hitam"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.6},
    "THA": {"city": ["Port of Laem Chabang", "Suvarnabhumi Airport", "Mawlamyine Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.6},
    "VNM": {"city": ["Haiphong Port", "Noi Bai Airport", "Moc Bai Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.6},
    "PHL": {"city": ["Port of Manila", "Ninoy Aquino Airport", "Zamboanga Port"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.4},
    "CHN": {"city": ["Port of Guangzhou", "Shenzhen Bay Port", "Kunming Airport"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 2.4},
    "HKG": {"city": ["Kwai Tsing Container Terminals", "Hong Kong Intl Airport"], "mode": ["Maritime", "Air"], "weight": 1.0},
    "ARE": {"city": ["Jebel Ali Port", "Dubai Intl Airport", "Al Ghafra Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.4},
    "SAU": {"city": ["King Abdulaziz Port", "Jeddah Airport", "Al Batha Crossing"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.0},
    "IRN": {"city": ["Bandar Abbas Port", "Imam Khomeini Airport", "Mehran Border Post"], "mode": ["Maritime", "Air", "Land/Road"], "weight": 1.2},
    "AUS": {"city": ["Port of Sydney", "Melbourne Airport", "Post Office Parcel Hub"], "mode": ["Maritime", "Air", "Postal/Parcel"], "weight": 1.0},
    "NZL": {"city": ["Port of Auckland", "Auckland Airport", "Post Office Parcel Hub"], "mode": ["Maritime", "Air", "Postal/Parcel"], "weight": 0.6},
    "CYP": {"city": ["Port of Limassol", "Larnaca Airport", "Cyprus Mail Sorting Office"], "mode": ["Maritime", "Air", "Postal/Parcel"], "weight": 0.8},
}

# ---------------------------------------------------------------------------
# Drug taxonomy (mirrors the UNODC groupings used across the warehouse)
# ---------------------------------------------------------------------------
DRUG_GROUPS: dict[str, list[tuple[str, float, float, float]]] = {
    # group -> (drug_name, min_kg, max_kg, street value USD per kg)
    "Cannabis-type drugs (excluding synthetic cannabinoids)": [
        ("Cannabis herb (marijuana)", 0.5, 900.0, 4200.0),
        ("Cannabis resin (hashish)", 0.1, 220.0, 18500.0),
        ("Cannabis oil", 0.05, 60.0, 42000.0),
    ],
    "Opioids": [
        ("Heroin", 0.05, 480.0, 62000.0),
        ("Illicit morphine", 0.05, 60.0, 95000.0),
        ("Opium", 0.2, 850.0, 14500.0),
        ("Fentanyl", 0.001, 22.0, 320000.0),
        ("Tramadol", 0.5, 240.0, 5400.0),
        ("Methadone", 0.1, 40.0, 28000.0),
    ],
    "Cocaine-type": [
        ("Cocaine hydrochloride", 0.05, 420.0, 88000.0),
        ("'Crack' cocaine", 0.02, 55.0, 165000.0),
        ("Coca leaf", 5.0, 4000.0, 900.0),
    ],
    "Amphetamine-type stimulants (excluding 'ecstasy')": [
        ("Methamphetamine powder", 0.05, 260.0, 72000.0),
        ("Methamphetamine tablets", 0.01, 12.0, 185000.0),
        ("Amphetamine powder", 0.05, 140.0, 41000.0),
        ("Amphetamine tablets", 0.01, 8.0, 96000.0),
    ],
    "'Ecstasy'-type substances": [
        ("MDMA", 0.02, 190.0, 78000.0),
        ("'Ecstasy'-type substances", 0.02, 85.0, 54000.0),
    ],
    "NPS": [
        ("Synthetic cannabinoids ('Spice')", 0.02, 48.0, 220000.0),
        ("Synthetic cathinones", 0.01, 26.0, 145000.0),
        ("Alpha-Pyrrolidinohexiophenone (alpha-PHP)", 0.005, 18.0, 210000.0),
        ("Nitazenes (unnamed isomer)", 0.0005, 6.0, 940000.0),
    ],
    "Sedatives and tranquillizers": [
        ("Benzodiazepines", 0.5, 320.0, 12500.0),
        ("Barbiturates", 0.2, 90.0, 31000.0),
    ],
    "Hallucinogens": [
        ("Lysergic acid diethylamide (LSD)", 0.001, 3.0, 480000.0),
        ("Ketamine and phencyclidine-type substances", 0.05, 45.0, 68000.0),
    ],
    "Precursors": [
        ("Non-specified precursors", 10.0, 6000.0, 900.0),
    ],
}

# Synthetic / NPS substances flagged by the forensic lab
NPS_SUBSTANCES = {
    "Synthetic cannabinoids ('Spice')",
    "Synthetic cathinones",
    "Alpha-Pyrrolidinohexiophenone (alpha-PHP)",
    "Nitazenes (unnamed isomer)",
}

# Typical forensic purity ranges per substance
PURITY_RANGES: dict[str, tuple[float, float]] = {
    "Cannabis herb (marijuana)": (3.0, 22.0),
    "Cannabis resin (hashish)": (25.0, 75.0),
    "Cannabis oil": (45.0, 92.0),
    "Heroin": (12.0, 82.0),
    "Illicit morphine": (20.0, 88.0),
    "Opium": (3.0, 18.0),
    "Fentanyl": (55.0, 98.0),
    "Tramadol": (70.0, 99.0),
    "Methadone": (72.0, 99.0),
    "Cocaine hydrochloride": (35.0, 95.0),
    "'Crack' cocaine": (12.0, 85.0),
    "Coca leaf": (0.2, 1.5),
    "Methamphetamine powder": (18.0, 92.0),
    "Methamphetamine tablets": (45.0, 98.0),
    "Amphetamine powder": (8.0, 70.0),
    "Amphetamine tablets": (30.0, 95.0),
    "MDMA": (28.0, 95.0),
    "'Ecstasy'-type substances": (20.0, 90.0),
    "Synthetic cannabinoids ('Spice')": (2.0, 18.0),
    "Synthetic cathinones": (30.0, 95.0),
    "Alpha-Pyrrolidinohexiophenone (alpha-PHP)": (40.0, 98.0),
    "Nitazenes (unnamed isomer)": (70.0, 99.5),
    "Benzodiazepines": (80.0, 99.5),
    "Barbiturates": (85.0, 99.5),
    "Lysergic acid diethylamide (LSD)": (90.0, 99.9),
    "Ketamine and phencyclidine-type substances": (55.0, 97.0),
    "Non-specified precursors": (30.0, 99.0),
}

ADULTERANTS = [
    "Caffeine", "Levamisole", "Phenylpropanolamine", "Paracetamol", "Diphenhydramine",
    "Mescaline", "Ethylene glycol", "Diethylene glycol", "Tapered CBD", "Vitamin B12",
    "Dextromethorphan", "Diazepam", "Naphthalene", "Sildenafil", "Ketamine (cross-contamination)",
    "Tramadol (cross-contamination)", "Difenoxin", "Methadone (cross-contamination)",
]

PLATFORMS = [
    "Darknet Marketplace", "Darknet Marketplace", "Telegram Channel",
    "Encrypted Forum", "Surface Web Listing", "Social Media Marketplace",
]

UNIT_TYPES = ["Gram", "Gram", "Gram", "Kilogram", "1000 Tablets", "10 Tablets", "Ounce", "Millilitre"]

VENDOR_REGIONS = [
    "USA", "NLD", "GBR", "DEU", "RUS", "BRA", "COL", "MEX", "CAN", "AUS",
    "CHN", "IND", "NGA", "ZAF", "CYP", "ARE", "MYS", "TUR",
]


def wait_for_db(timeout: int = 180) -> None:
    """Block until the OLTP MySQL server accepts connections."""
    deadline = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            conn = pymysql.connect(
                host=HOST, port=PORT, user=USER, password=PASSWORD,
                database=DB, connect_timeout=5, autocommit=True,
            )
            conn.close()
            print(f"[seeder] connected to {DB} at {HOST}:{PORT}")
            return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            print(f"[seeder] waiting for OLTP ({exc})")
            time.sleep(3)
    raise SystemExit(f"[seeder] could not reach OLTP database: {last_err}")


def weighted_country(rng: random.Random) -> str:
    codes = list(LOCATIONS)
    weights = [LOCATIONS[c]["weight"] for c in codes]
    return rng.choices(codes, weights=weights, k=1)[0]


def make_seizures(rng: random.Random) -> list[tuple]:
    rows = []
    total_days = (END_YEAR - START_YEAR + 1) * 365
    for i in range(N_SEIZURES):
        iso3 = weighted_country(rng)
        loc = LOCATIONS[iso3]
        group = rng.choices(
            list(DRUG_GROUPS),
            weights=[26, 24, 16, 12, 9, 6, 4, 2, 1],
            k=1,
        )[0]
        drug, min_kg, max_kg, usd_per_kg = rng.choice(DRUG_GROUPS[group])

        # log-normal-ish quantity: many small hauls, a few very large ones
        qty = float(rng.lognormvariate(0.6, 1.35))
        qty = max(min_kg, min(max_kg, qty))
        qty = round(qty, 4)

        incident_date = dt.date(START_YEAR, 1, 1) + dt.timedelta(
            days=rng.randint(0, total_days - 1)
        )
        # seizures trend upward over time with noise
        trend = 1.0 + 0.06 * (incident_date.year - START_YEAR)
        street_value = round(qty * usd_per_kg * trend * rng.uniform(0.8, 1.25), 2)

        rows.append(
            (
                f"SEZ-{incident_date.year}-{i:06d}",
                incident_date,
                iso3,
                rng.choice(loc["city"]),
                rng.choice(loc["mode"]),
                drug,
                group,
                qty,
                street_value,
            )
        )
    rows.sort(key=lambda r: r[1])
    return rows


def make_samples(rng: random.Random, seizures: list[tuple]) -> list[tuple]:
    rows = []
    for i, seizure in enumerate(seizures):
        # not every incident is submitted to a laboratory
        if rng.random() > 0.62:
            continue
        incident_id, incident_date = seizure[0], seizure[1]
        substance = seizure[5]
        lo, hi = PURITY_RANGES.get(substance, (20.0, 90.0))
        purity = round(rng.uniform(lo, hi), 2)
        test_date = incident_date + dt.timedelta(days=rng.randint(3, 120))
        if test_date.year > END_YEAR + 1:
            test_date = dt.date(END_YEAR, 12, 31)
        adulterants = ", ".join(rng.sample(ADULTERANTS, rng.randint(0, 3)))
        rows.append(
            (
                f"LAB-{test_date.year}-{i:06d}",
                incident_id,
                test_date,
                substance,
                purity,
                adulterants or None,
                1 if substance in NPS_SUBSTANCES else 0,
            )
        )
    return rows


def make_listings(rng: random.Random) -> list[tuple]:
    rows = []
    total_days = (END_YEAR - START_YEAR + 1) * 365
    for i in range(N_LISTINGS):
        scraped = dt.date(START_YEAR, 1, 1) + dt.timedelta(days=rng.randint(0, total_days - 1))
        group = rng.choices(
            list(DRUG_GROUPS),
            weights=[18, 22, 14, 12, 10, 12, 6, 3, 3],
            k=1,
        )[0]
        drug = rng.choice(DRUG_GROUPS[group])[0]
        unit_type = rng.choice(UNIT_TYPES)
        lo, hi = PURITY_RANGES.get(drug, (20.0, 90.0))
        purity = round(rng.uniform(lo, hi), 2) if rng.random() < 0.78 else None

        # typical darknet unit prices in USD
        if unit_type in ("Gram",):
            price = rng.uniform(45, 620)
        elif unit_type == "Kilogram":
            price = rng.uniform(12000, 240000)
        elif unit_type == "Ounce":
            price = rng.uniform(700, 9000)
        elif unit_type in ("10 Tablets", "1000 Tablets"):
            price = rng.uniform(80, 45000)
        else:
            price = rng.uniform(12, 1800)
        if group == "NPS":
            price *= rng.uniform(1.1, 1.9)

        rows.append(
            (
                f"LST-{scraped.year}-{i:06d}",
                scraped,
                rng.choice(VENDOR_REGIONS),
                drug,
                round(price, 4),
                unit_type,
                purity,
                rng.choice(PLATFORMS),
            )
        )
    rows.sort(key=lambda r: r[1])
    return rows


def main() -> int:
    random.seed(SEED)
    rng = random.Random(SEED)

    print(f"[seeder] generating {N_SEIZURES} seizure incidents, "
          f"{N_LISTINGS} OSINT listings (seed={SEED})")
    seizures = make_seizures(rng)
    samples = make_samples(rng, seizures)
    listings = make_listings(rng)

    wait_for_db()
    conn = pymysql.connect(
        host=HOST, port=PORT, user=USER, password=PASSWORD,
        database=DB, connect_timeout=10, autocommit=False, charset="utf8mb4",
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SET FOREIGN_KEY_CHECKS=0")
            for table in ("forensic_lab_samples", "operational_seizures", "osint_market_listings"):
                cur.execute(f"DELETE FROM {table}")
            conn.commit()

            cur.executemany(
                "INSERT INTO operational_seizures "
                "(incident_id, incident_date, iso3_code, port_or_city, trafficking_mode, "
                " drug_name, drug_group, quantity_kg, estimated_street_value_usd) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                seizures,
            )
            print(f"[seeder] operational_seizures  -> {len(seizures):,} rows")

            cur.executemany(
                "INSERT INTO forensic_lab_samples "
                "(sample_id, seizure_incident_id, test_date, detected_substance, purity_pct, "
                " adulterants, is_novel_psychoactive) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                samples,
            )
            print(f"[seeder] forensic_lab_samples  -> {len(samples):,} rows")

            cur.executemany(
                "INSERT INTO osint_market_listings "
                "(listing_id, scraped_date, vendor_region_iso3, drug_name, unit_price_usd, "
                " unit_type, advertised_purity_pct, platform_type) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                listings,
            )
            print(f"[seeder] osint_market_listings -> {len(listings):,} rows")
        conn.commit()

        with conn.cursor() as cur:
            for table in ("operational_seizures", "forensic_lab_samples", "osint_market_listings"):
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                print(f"[seeder] verify {table}: {cur.fetchone()[0]:,} rows")
    finally:
        conn.close()

    print("[seeder] done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
