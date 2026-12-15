"""End-to-end pipeline logic used by the two Airflow DAGs.

``extract_to_rustfs``      -> :func:`extract_oltp_tables`, :func:`sync_spreadsheets`,
                              :func:`extract_worldbank_api`
``etl_rustfs_to_olap``     -> :func:`parse_and_stage`, :func:`load_dimensions`,
                              :func:`load_macro_seizures`, :func:`load_price_purity`,
                              :func:`load_population_prevalence`
"""
from __future__ import annotations

import json
import os
from typing import Any

import pandas as pd

import config
import db
import olap_loaders
import s3_client
import spreadsheet_parsers
import transforms
import worldbank
from geography import build_resolver
from taxonomy import normalize_drug_group, normalize_drug_name

# ---------------------------------------------------------------------------
# spreadsheet discovery
# ---------------------------------------------------------------------------
SPREADSHEET_CANDIDATE_DIRS = [
    config.LOCAL_SPREADSHEET_DIR,
    config.PROJECT_DIR,
    os.path.join(config.PROJECT_DIR, "spreadsheets"),
    "/spreadsheets",
    "/opt/airflow/project",
]


def find_spreadsheet(filename: str) -> str | None:
    """Locate one of the project spreadsheets on the mounted filesystem."""
    for directory in SPREADSHEET_CANDIDATE_DIRS:
        if not directory:
            continue
        candidate = os.path.join(directory, filename)
        if os.path.isfile(candidate):
            return candidate
    return None


# ---------------------------------------------------------------------------
# DAG 1 - extraction into the RustFS landing zone
# ---------------------------------------------------------------------------
def extract_oltp_tables(client) -> dict[str, str]:
    """Extract the operational OLTP tables into parquet on the landing zone."""
    tables = ["operational_seizures", "forensic_lab_samples", "osint_market_listings"]
    written: dict[str, str] = {}
    with db.oltp_connection() as connection:
        for table in tables:
            frame = db.read_sql(connection, f"SELECT * FROM `{table}`")
            key = f"{config.OLTP_PREFIX}{table}.parquet"
            s3_client.write_parquet(client, key, frame)
            written[table] = key
    return written


def sync_spreadsheets(client) -> dict[str, Any]:
    """Make sure the three workbooks are present (and current) in the bucket."""
    manifest_key = f"{config.SPREADSHEET_PREFIX}_manifest.json"
    remote_manifest: dict[str, dict] = {}
    try:
        payload = s3_client.download_bytes(client, manifest_key)
        remote_manifest = json.loads(payload.decode("utf-8")).get("files", {})
    except Exception:  # noqa: BLE001 - no manifest yet
        remote_manifest = {}

    uploaded: list[str] = []
    unchanged: list[str] = []
    missing: list[str] = []
    manifest: dict[str, dict] = {}

    for role, filename in config.SPREADSHEET_FILENAMES.items():
        local = find_spreadsheet(filename)
        if not local:
            missing.append(filename)
            continue
        digest = s3_client.file_sha256(local)
        key = f"{config.SPREADSHEET_PREFIX}{filename}"
        manifest[filename] = {
            "key": key,
            "role": role,
            "size_bytes": os.path.getsize(local),
            "sha256": digest,
        }
        existing = remote_manifest.get(filename)
        if existing and existing.get("sha256") == digest:
            unchanged.append(filename)
            continue
        s3_client.upload_file(client, key, local)
        uploaded.append(filename)

    s3_client.upload_bytes(
        client,
        manifest_key,
        json.dumps({"bucket": config.S3_BUCKET, "files": manifest}, indent=2, sort_keys=True).encode("utf-8"),
        content_type="application/json",
    )
    return {"uploaded": uploaded, "unchanged": unchanged, "missing": missing}


def extract_worldbank_api(client) -> dict[str, Any]:
    """Pull the World Bank population indicator and stage the raw JSON."""
    payload = worldbank.fetch_world_bank(config.WORLD_BANK_URL)
    key = f"{config.API_PREFIX}worldbank_pop_1564/worldbank_pop_1564.json"
    s3_client.upload_bytes(client, key, worldbank.dumps(payload), content_type="application/json")

    directory_key = f"{config.API_PREFIX}worldbank_country_directory/country_directory.json"
    try:
        directory_url = (
            "https://api.worldbank.org/v2/country?format=json&per_page=400"
        )
        directory_payload = worldbank.fetch_world_bank(directory_url)
        s3_client.upload_bytes(
            client, directory_key, worldbank.dumps(directory_payload), content_type="application/json"
        )
    except Exception:  # noqa: BLE001 - the directory is a nice-to-have
        directory_payload = None

    frame = worldbank.parse_population(payload)
    return {
        "key": key,
        "directory_key": directory_key if directory_payload else None,
        "rows": int(len(frame)),
        "countries": int(frame["iso3_code"].nunique()) if not frame.empty else 0,
    }


# ---------------------------------------------------------------------------
# DAG 2 - transformation and loading
# ---------------------------------------------------------------------------
def parse_and_stage(client) -> dict[str, Any]:
    """Parse every staged source and write normalised parquet back to S3."""
    staged: dict[str, Any] = {}

    # --- UNODC workbooks ---------------------------------------------------
    prevalence = pd.DataFrame()
    prices = pd.DataFrame()
    purities = pd.DataFrame()
    seizures = pd.DataFrame()

    for role, filename in config.SPREADSHEET_FILENAMES.items():
        key = f"{config.SPREADSHEET_PREFIX}{filename}"
        try:
            payload = s3_client.download_bytes(client, key)
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"spreadsheet {filename} is not staged in the landing zone") from exc
        local = f"/tmp/{filename}"
        with open(local, "wb") as handle:
            handle.write(payload)
        if role == "prevalence":
            prevalence = spreadsheet_parsers.parse_prevalence(local)
        elif role == "prices":
            prices = spreadsheet_parsers.parse_prices(local)
            purities = spreadsheet_parsers.parse_purities(local)
        elif role == "seizures":
            seizures = spreadsheet_parsers.parse_unodc_seizures(local)

    # --- operational OLTP --------------------------------------------------
    agency_seizures = pd.DataFrame()
    forensic = pd.DataFrame()
    osint = pd.DataFrame()
    for table in ("operational_seizures", "forensic_lab_samples", "osint_market_listings"):
        key = f"{config.OLTP_PREFIX}{table}.parquet"
        try:
            frame = s3_client.read_parquet(client, key)
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"operational table {table} has not been extracted") from exc
        if table == "operational_seizures":
            agency_seizures = frame
        elif table == "forensic_lab_samples":
            forensic = frame
        else:
            osint = frame

    # --- World Bank --------------------------------------------------------
    population = pd.DataFrame()
    wb_regions: dict[str, str] = {}
    try:
        payload = json.loads(
            s3_client.download_bytes(
                client, f"{config.API_PREFIX}worldbank_pop_1564/worldbank_pop_1564.json"
            ).decode("utf-8")
        )
        try:
            directory = json.loads(
                s3_client.download_bytes(
                    client, f"{config.API_PREFIX}worldbank_country_directory/country_directory.json"
                ).decode("utf-8")
            )
            _, directory_rows = worldbank.unwrap_payload(directory)
            for row in directory_rows:
                if isinstance(row, dict):
                    iso3 = str(row.get("id") or "").strip().upper()
                    region = row.get("region") if isinstance(row.get("region"), dict) else {}
                    if worldbank.is_country_iso3(iso3):
                        wb_regions[iso3] = (region or {}).get("value")
        except Exception:  # noqa: BLE001 - region metadata is optional
            wb_regions = {}
        population = worldbank.parse_population(payload, wb_regions)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError("World Bank population data has not been extracted") from exc

    # --- normalise the operational frames ----------------------------------
    if not agency_seizures.empty:
        agency_seizures["drug_group"] = agency_seizures["drug_group"].map(normalize_drug_group)
        agency_seizures["drug_name"] = agency_seizures["drug_name"].map(normalize_drug_name)
    if not osint.empty:
        osint["drug_group"] = osint["drug_name"].map(normalize_drug_group)
        osint["drug_name"] = osint["drug_name"].map(normalize_drug_name)
    if not forensic.empty:
        forensic["drug_group"] = forensic["detected_substance"].map(normalize_drug_group)
        forensic["drug_name"] = forensic["detected_substance"].map(normalize_drug_name)

    # --- write the staged frames back to the landing zone ------------------
    staged_keys: dict[str, str] = {}
    frames = {
        "prevalence": prevalence,
        "prices": prices,
        "purities": purities,
        "unodc_seizures": seizures,
        "agency_seizures": agency_seizures,
        "forensic_samples": forensic,
        "osint_listings": osint,
        "population_15_64": population,
    }
    for name, frame in frames.items():
        key = f"{config.STAGED_PREFIX}{name}.parquet"
        s3_client.write_parquet(client, key, frame)
        staged_keys[name] = key

    staged = {
        "keys": staged_keys,
        "rows": {name: int(len(frame)) for name, frame in frames.items()},
    }
    s3_client.upload_bytes(
        client,
        f"{config.STAGED_PREFIX}_stage_summary.json",
        json.dumps(staged, indent=2).encode("utf-8"),
        content_type="application/json",
    )
    return staged


def _read_staged(client, name: str) -> pd.DataFrame:
    key = f"{config.STAGED_PREFIX}{name}.parquet"
    return s3_client.read_parquet(client, key)


def build_geography_resolver(seizures: pd.DataFrame, population: pd.DataFrame):
    """Resolve country labels onto ISO3 using every available source."""
    seizure_lookup = spreadsheet_parsers.seizure_geography_lookup(seizures)
    wb_countries: list[tuple[str, str, str]] = []
    if not population.empty:
        seen: dict[str, tuple[str, str]] = {}
        for _, row in population.iterrows():
            iso3 = str(row.get("iso3_code") or "").strip().upper()
            if iso3 not in seen:
                seen[iso3] = (row.get("country_name") or iso3, row.get("world_bank_region") or "")
        wb_countries = [(iso3, name, region) for iso3, (name, region) in sorted(seen.items())]
    return build_resolver(seizure_lookup, wb_countries), seizure_lookup


def collect_workbook_countries(frames, resolver) -> list[tuple[str, str, str, str]]:
    """Countries that only appear in the price / purity / prevalence workbooks.

    ``dim_geography`` is seeded from the seizure workbook and the World Bank
    population extract.  A country that occurs in none of those two - Taiwan
    is the only one in the current data set - still resolves to an ISO3 code
    through the alias table, but without a row in ``dim_geography`` every
    fact row that references it is dropped on the foreign key lookup.

    Returns ``(iso3, country, region, sub_region)`` tuples.
    """
    found: dict[str, tuple[str, str, str]] = {}
    for frame in frames:
        if frame is None or frame.empty:
            continue
        for _, row in frame.iterrows():
            country = row.get("country")
            if not country:
                continue
            iso3 = resolver.resolve(country)
            if not iso3 or iso3 in found:
                continue
            found[iso3] = (
                str(country).strip(),
                str(row.get("region") or "Unknown").strip() or "Unknown",
                str(row.get("sub_region") or "Unclassified").strip() or "Unclassified",
            )
    return [(iso3, name, region, sub) for iso3, (name, region, sub) in sorted(found.items())]


def load_dimensions(connection, client) -> dict[str, Any]:
    """Load every dimension and publish the surrogate key maps to S3."""
    seizures = _read_staged(client, "unodc_seizures")
    population = _read_staged(client, "population_15_64")
    prices = _read_staged(client, "prices")
    purities = _read_staged(client, "purities")
    osint = _read_staged(client, "osint_listings")
    forensic = _read_staged(client, "forensic_samples")
    prevalence = _read_staged(client, "prevalence")

    resolver, seizure_lookup = build_geography_resolver(seizures, population)

    # --- dim_date ---------------------------------------------------------
    years = set()
    for frame, column in (
        (seizures, "year"), (prices, "year"), (purities, "year"),
        (prevalence, "year"), (population, "year"),
    ):
        if not frame.empty and column in frame.columns:
            years.update(int(value) for value in frame[column].dropna().unique())
    years.update(agency_years(client))
    olap_loaders.load_dim_date(connection, years)

    # --- dim_geography ----------------------------------------------------
    workbook_countries = collect_workbook_countries(
        (prices, purities, prevalence), resolver
    )
    geo_candidates = transforms.geography_candidates(
        seizure_lookup, population, workbook_countries
    )
    geo_map = olap_loaders.load_dim_geography(connection, geo_candidates)

    # --- dim_substance ----------------------------------------------------
    agency = _read_staged(client, "agency_seizures")
    substance_candidates = transforms.collect_substances(
        seizures, prices, purities, osint, forensic, prevalence, agency
    )
    substance_map = olap_loaders.load_dim_substance(connection, substance_candidates)

    # --- dim_market_level -------------------------------------------------
    market_candidates = transforms.collect_market_levels(prices, purities, osint, forensic)
    market_map = olap_loaders.load_dim_market_level(connection, market_candidates)

    key_maps = {
        "geo": {key: int(value) for key, value in geo_map.items()},
        "substance": {"|".join(key): int(value) for key, value in substance_map.items()},
        "market": {"|".join(key): int(value) for key, value in market_map.items()},
    }
    s3_client.upload_bytes(
        client,
        f"{config.STAGED_PREFIX}key_maps.json",
        json.dumps(key_maps, indent=2).encode("utf-8"),
        content_type="application/json",
    )
    return {
        "dates": len(years),
        "geographies": len(geo_map),
        "substances": len(substance_map),
        "market_levels": len(market_map),
        "unmatched_countries": resolver.unmatched,
    }


def agency_years(client) -> set[int]:
    """Years present in the operational seizure extract."""
    try:
        frame = s3_client.read_parquet(client, f"{config.OLTP_PREFIX}operational_seizures.parquet")
    except Exception:  # noqa: BLE001
        return set()
    if frame.empty or "incident_date" not in frame.columns:
        return set()
    return {int(getattr(value, "year", value)) for value in frame["incident_date"].dropna().unique()}


def _load_key_maps(client) -> dict[str, Any]:
    payload = s3_client.download_bytes(client, f"{config.STAGED_PREFIX}key_maps.json")
    return json.loads(payload.decode("utf-8"))


def load_macro_seizures(connection, client) -> dict[str, Any]:
    """Load fact_macro_seizures (UNODC macro + agency operational seizures)."""
    key_maps = _load_key_maps(client)
    geo_map = {key: int(value) for key, value in key_maps["geo"].items()}
    substance_map = {
        tuple(key.split("|")): int(value) for key, value in key_maps["substance"].items()
    }
    seizures = _read_staged(client, "unodc_seizures")
    agency = _read_staged(client, "agency_seizures")
    population = _read_staged(client, "population_15_64")
    resolver, _ = build_geography_resolver(seizures, population)

    rows = transforms.build_macro_seizure_rows(
        seizures, agency, geo_map, substance_map, resolver
    )
    written = olap_loaders.load_fact_macro_seizures(connection, rows)
    return {"rows": len(rows), "written": written}


def load_price_purity(connection, client) -> dict[str, Any]:
    """Load fact_price_purity (UNODC + OSINT + forensic)."""
    key_maps = _load_key_maps(client)
    geo_map = {key: int(value) for key, value in key_maps["geo"].items()}
    substance_map = {
        tuple(key.split("|")): int(value) for key, value in key_maps["substance"].items()
    }
    market_map = {
        tuple(key.split("|")): int(value) for key, value in key_maps["market"].items()
    }
    prices = _read_staged(client, "prices")
    purities = _read_staged(client, "purities")
    osint = _read_staged(client, "osint_listings")
    forensic = _read_staged(client, "forensic_samples")
    seizures = _read_staged(client, "unodc_seizures")
    population = _read_staged(client, "population_15_64")
    resolver, _ = build_geography_resolver(seizures, population)

    incident_geo: dict[str, str] = {}
    agency = _read_staged(client, "agency_seizures")
    if not agency.empty:
        for _, row in agency.iterrows():
            incident_geo[str(row.get("incident_id"))] = str(row.get("iso3_code") or "").upper()

    rows = transforms.build_price_purity_rows(
        prices, purities, osint, forensic,
        geo_map, substance_map, market_map, resolver, incident_geo,
    )
    written = olap_loaders.load_fact_price_purity(connection, rows)
    return {"rows": len(rows), "written": written}


def load_population_prevalence(connection, client) -> dict[str, Any]:
    """Load fact_population_prevalence (UNODC prevalence + World Bank pop)."""
    key_maps = _load_key_maps(client)
    geo_map = {key: int(value) for key, value in key_maps["geo"].items()}
    substance_map = {
        tuple(key.split("|")): int(value) for key, value in key_maps["substance"].items()
    }
    prevalence = _read_staged(client, "prevalence")
    population = _read_staged(client, "population_15_64")
    seizures = _read_staged(client, "unodc_seizures")
    resolver, _ = build_geography_resolver(seizures, population)

    rows = transforms.build_prevalence_rows(
        prevalence, population, geo_map, substance_map, resolver
    )
    written = olap_loaders.load_fact_population_prevalence(connection, rows)
    return {"rows": len(rows), "written": written}
