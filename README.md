# Drug Intelligence & Public Health Analytics Data Warehouse

A complete, containerised **Star Schema Data Warehouse** for a national narcotics
intelligence and public-health analytics agency.  It combines

* **UNODC macro-market datasets** (World Drug Report prevalence, price/purity and
  seizure workbooks),
* **World Bank demographic indicators** (population aged 15–64),
* **operational intelligence** (agency seizure incidents, forensic laboratory
  results, OSINT / darknet marketplace listings),

to track trafficking flows, price–purity shifts and emerging synthetic threats.

Everything runs with a single command:

```bash
docker compose up -d --build
```

---

## 1. Architecture

```
┌──────────────────────────── Sources (outside the DW bridge network) ──────────────┐
│  oltp-mysql:3306        ./spreadsheets (bind mount)        api.worldbank.org (HTTPS) │
└───────────────┬───────────────────────┬───────────────────────────┬─────────────────┘
                │ read-only SQL         │ volume mount              │ REST / JSON
                ▼                       ▼                           ▼
┌──────────────────────────── dw_net (internal Docker bridge) ───────────────────────┐
│                                                                                    │
│  ┌── Apache Airflow stack ──────────────────────────────────────────────────────┐ │
│  │  DAG 1 extract_to_rustfs  →  DAG 2 etl_rustfs_to_olap                      │ │
│  └─────────────────────────────────────────────────────────────────────────────┘ │
│            │ upload parquet / JSON                │ read staged files            │
│            ▼                                     ▼                              │
│  ┌── rustfs :9000 / :9001 ──┐        ┌── olap-mysql :3307 ────────────────┐     │
│  │  s3://dw-landing/        │        │  star schema + analytical views   │     │
│  │    raw/…  staged/…       │        │  dim_* / fact_* / vw_*            │     │
│  └──────────────────────────┘        └────────────────┬────────────────────┘     │
│                                                     │ analytical SQL            │
│                                                     ▼                           │
│                                            ┌── dashboard :3000 (Metabase) ──┐  │
└────────────────────────────────────────────────────────────────────────────────────┘
```

### Networks

| Network     | Purpose                                                                 |
|-------------|-------------------------------------------------------------------------|
| `dw_net`    | Internal bridge shared by Airflow, RustFS, the OLAP MySQL and Metabase. Also carries the outbound HTTPS used for the World Bank API. |
| `oltp_net`  | Separate application network hosting **only** the source OLTP MySQL. Airflow joins it so it can read the OLTP database with a read-only account — the OLTP database itself knows nothing about the warehouse. |

### Services

| Service           | Image                        | Host port | Purpose |
|-------------------|------------------------------|-----------|---------|
| `oltp-mysql`      | `mysql:8.0`                  | 3306      | Source operational database (schema + `dw_reader` read-only user). |
| `oltp-seeder`     | built from `images/seeder`   | –         | One-shot: fills `operational_seizures`, `forensic_lab_samples`, `osint_market_listings` with realistic 2015–2024 records. |
| `rustfs`          | `rustfs/rustfs:latest`       | 9000 / 9001 | S3-compatible landing zone (`dw-landing` bucket). |
| `rustfs-init`     | built from `images/rustfs-init` | –      | One-shot: waits for RustFS, creates the bucket and uploads the three workbooks to `s3://dw-landing/raw/spreadsheets/`. |
| `airflow-postgres`| `postgres:15-alpine`         | –         | Airflow metadata database. |
| `airflow-init`    | built from `images/airflow`  | –         | One-shot: `airflow db migrate` + admin user. |
| `airflow`         | built from `images/airflow`  | 8080      | Webserver + scheduler (LocalExecutor). |
| `olap-mysql`      | `mysql:8.0`                  | 3307      | Target star schema, initialised from `db/olap/init/*.sql`. |
| `dashboard`       | `metabase/metabase:latest`   | 3000      | BI dashboard, connected read-only to `olap-mysql`. |
| `dashboard-init`  | built from `images/metabase-init` | –    | One-shot: registers the OLAP connection in Metabase. |

All ports, credentials and image tags are configured through `.env`
(copy of `.env.example`).

---

## 2. Quick start

```bash
cp .env.example .env          # already present in this repository
docker compose up -d --build  # build the three custom images and start everything
docker compose ps             # wait until all services are healthy
```

Then trigger the pipeline:

```bash
# 1. extract every source into the RustFS landing zone
docker compose exec airflow airflow dags trigger extract_to_rustfs

# 2. the ETL DAG is triggered automatically by the sensor in DAG 2
#    (or trigger it manually)
docker compose exec airflow airflow dags trigger etl_rustfs_to_olap
```

### Service URLs

| Service        | URL                                   | Credentials |
|----------------|---------------------------------------|-------------|
| Airflow        | http://localhost:8080                  | `admin` / `admin` |
| Metabase       | http://localhost:3000                  | `admin@example.gov` / `Metabase!2345` |
| RustFS console | http://localhost:9001                  | `dw_admin_access` / `dw_admin_secret_change_me` |
| RustFS S3 API  | http://localhost:9000                  | same key/secret (path style: `http://localhost:9000/dw-landing`) |
| OLTP MySQL     | `localhost:3306`                       | `dw_reader` / `dw_reader_pw` (read-only) |
| OLAP MySQL     | `localhost:3307`                       | `dw_bi` / `dw_bi_pw` (read-only) or `dw_admin` / `dw_admin_pw` (write) |

---

## 3. Data model (star schema in `olap-mysql`)

### Dimensions

| Table | Grain | Key columns |
|-------|-------|--------------|
| `dim_date` | calendar year | `date_key`, `year`, `decade`, `period_label`, `is_recent` |
| `dim_geography` | country | `geo_key`, `iso3_code`, `country_name`, `region`, `sub_region`, `world_bank_region` |
| `dim_substance` | drug group / subgroup / substance | `substance_key`, `drug_group`, `drug_subgroup`, `drug_name`, `is_synthetic_or_nps` |
| `dim_market_level` | level of sale × unit × source system | `market_level_key`, `level_of_sale`, `unit_type`, `source_system` |

### Facts

| Table | Content | Grain |
|-------|---------|-------|
| `fact_macro_seizures` | UNODC macro seizures **and** agency operational seizures harmonised into kilograms / incident counts | country × substance × year × source |
| `fact_price_purity` | UNODC prices, UNODC purities, OSINT listings and forensic laboratory results (USD prices, purity %, price per gram, adulterants) | country × substance × market level × year |
| `fact_population_prevalence` | UNODC prevalence % joined with World Bank population 15–64 → estimated user headcounts | country × substance × year × period |

Every fact table carries a deterministic `record_id` natural key, so all loads
are **idempotent UPSERTs** — re-running a DAG never duplicates a row.

The natural key is `<source>|<sha1 of the identifying values>`.  The
identifying values include free text (long UNODC aggregate drug names,
methodological notes), so they are hashed rather than concatenated: the key
then always fits its `VARCHAR(191)` column no matter how verbose the source
label is, while remaining a pure function of the row's identity.

### Analytical views

| View | Question it answers |
|------|---------------------|
| `vw_trafficking_volume_trends` | Seizure volumes by region, drug group and year, comparing UNODC macro totals with agency operational seizures (plus the agency coverage ratio). |
| `vw_price_purity_arbitrage` | Wholesale vs. retail price-per-gram spread and purity spread per country and substance — the arbitrage margin of a trafficking leg. |
| `vw_estimated_users_by_country` | Estimated drug-using population (15–64) from prevalence rates × World Bank population, with low/high sensitivity ranges. |
| `vw_emerging_synthetic_threats` | NPS prevalence, synthetic seizure share/growth and forensic adulterant detection rates — the emerging-threat early warning. |

---

## 4. Ingestion pipeline

### DAG 1 — `extract_to_rustfs` (daily at 02:00)

| Task | Output in `s3://dw-landing` |
|------|------------------------------|
| `extract_oltp_to_rustfs` | `raw/oltp/operational_seizures.parquet`, `…/forensic_lab_samples.parquet`, `…/osint_market_listings.parquet` |
| `sync_spreadsheets_to_rustfs` | `raw/spreadsheets/*.xlsx` + `_manifest.json` (sha256 based change detection) |
| `extract_worldbank_api_to_rustfs` | `raw/api/worldbank_pop_1564/worldbank_pop_1564.json` (+ country directory JSON) |

### DAG 2 — `etl_rustfs_to_olap` (triggered by DAG 1)

| Task | Action |
|------|--------|
| `parse_and_stage_sources` | Parses the workbooks / parquet / JSON and writes normalised parquet to `staged/`. |
| `load_star_dimensions` | Upserts the four dimensions and publishes the surrogate-key maps to `staged/key_maps.json`. |
| `load_fact_macro_seizures` | UNODC + agency seizures → `fact_macro_seizures`. |
| `load_fact_price_purity` | UNODC prices/purities + OSINT + forensic → `fact_price_purity`. |
| `load_fact_population_prevalence` | UNODC prevalence + World Bank population → `fact_population_prevalence`. |
| `report_load_statistics` | Logs the row count of every table. |

### Spreadsheet parsing specifics

* **`1.2_prevalence…xlsx`** – ten sheets are read with `header=2`; the blank first
  column is dropped, the merged `Region` / `Sub-region` cells are re-attached with a
  *"sub-region → region"* lookup (a new sub-region without its parent region still
  resolves correctly), the `Total` column of the *Tranquillizers and sedatives* sheet
  is normalised onto `Best`, and the **NPS** sheet is read with the two-row header
  `header=[2, 3]` so `Lifetime / Past year / Past Month` × `Total / Male / Female`
  are flattened into 14 unique columns.  On the NPS sheet `Total`, `Male` and
  `Female` are **columns of one observation**, so they are pivoted into a single
  row per (country, substance, year, period) with the gender breakdown kept in
  `male_pct` / `female_pct` — emitting them as three separate rows used to
  triple-count the NPS observations and collapse them onto the natural key.
* **`8.1_Prices_and_purities…xlsx`** – both sheets are read with `header=1`.  The
  sheets order `LevelOfSale` and `DrugGroup` differently, so the columns are selected
  **by name** and the values are validated (a genuinely swapped header is detected
  and corrected).
* **`7.1_Drug_seizures…xlsx`** – read with `header=1`; its `Iso3_code` / `Country`
  / `Region` / `SubRegion` columns build the shared `dim_geography` lookup that all
  other datasets are mapped onto.

### Country harmonisation

`dags/include/geography.py` resolves every spelling used by the three workbooks
(`United States of America`, `Bahamas, The`, `Netherlands (Kingdom of the)`, …) and
by the World Bank (`United States`, `Bahamas`, `Netherlands`) onto one ISO3 code,
with an explicit alias table for the remaining 20-odd variants.  The result is a
single `dim_geography` shared by every fact table.

`dim_geography` is seeded from the seizure workbook and the World Bank
population extract, plus any country that appears **only** in the price /
purity / prevalence workbooks (Taiwan is the only one in the current data
set).  Without that third source such a country resolves to an ISO3 code but
has no dimension row, and every fact row referencing it is silently dropped.

---

## 5. Verification

### 5.1 Services are up

```bash
docker compose ps
curl -s http://localhost:8080/health          # {"status":"healthy"}
curl -s http://localhost:3000/api/health      # {"status":"ok"}
curl -s http://localhost:9000/health
```

### 5.2 The landing zone contains the sources

```bash
docker compose exec airflow airflow dags trigger extract_to_rustfs
docker compose exec airflow python - <<'PY'
import sys; sys.path.insert(0, "/opt/airflow/dags/include")
import s3_client
c = s3_client.get_client()
for key in s3_client.list_keys(c):
    print(key)
PY
```

Expected keys: `raw/oltp/*.parquet`, `raw/spreadsheets/*.xlsx`,
`raw/api/worldbank_pop_1564/worldbank_pop_1564.json`.

### 5.3 The warehouse is populated

```bash
docker compose exec olap-mysql mysql -udw_admin -pdw_admin_pw olap_dw -e "
SELECT 'dim_geography' t, COUNT(*) n FROM dim_geography
UNION ALL SELECT 'dim_substance', COUNT(*) FROM dim_substance
UNION ALL SELECT 'dim_date', COUNT(*) FROM dim_date
UNION ALL SELECT 'dim_market_level', COUNT(*) FROM dim_market_level
UNION ALL SELECT 'fact_macro_seizures', COUNT(*) FROM fact_macro_seizures
UNION ALL SELECT 'fact_price_purity', COUNT(*) FROM fact_price_purity
UNION ALL SELECT 'fact_population_prevalence', COUNT(*) FROM fact_population_prevalence;"
```

Roughly 220 countries, ~290 substances, ~23 700 seizure rows (~17 700 UNODC
macro rows plus ~6 000 agency incidents), ~14 400 price/purity/OSINT/forensic
rows and ~2 900 prevalence observations are expected.

### 5.4 The analytical views answer real questions

```sql
-- seizure volumes by region and year
SELECT * FROM vw_trafficking_volume_trends ORDER BY year, region LIMIT 20;

-- wholesale/retail arbitrage
SELECT country_name, drug_name, wholesale_usd_per_gram, retail_usd_per_gram,
       retail_premium_pct
FROM vw_price_purity_arbitrage
WHERE wholesale_usd_per_gram IS NOT NULL AND retail_usd_per_gram IS NOT NULL
ORDER BY retail_premium_pct DESC LIMIT 20;

-- estimated users (prevalence x World Bank population)
SELECT country_name, drug_group, year, prevalence_pct, population_15_64, estimated_users
FROM vw_estimated_users_by_country
WHERE estimated_users > 100000 ORDER BY estimated_users DESC LIMIT 20;

-- emerging synthetic threats
SELECT country_name, year, synthetic_seizure_kg, synthetic_share_pct,
       adulterant_detection_rate_pct, forensic_avg_purity_pct
FROM vw_emerging_synthetic_threats
WHERE synthetic_seizure_kg > 0 ORDER BY year DESC LIMIT 20;
```

### 5.5 Idempotency

Trigger both DAGs a second time and confirm the row counts do not change
(the ETL uses `INSERT … ON DUPLICATE KEY UPDATE` on the `record_id` natural key).

### 5.6 Upgrading an existing deployment

`db/olap/init/*.sql` only runs when MySQL initialises an **empty** data
directory, so a deployment that was created before the wide-text columns were
introduced keeps the original narrow ones and the ETL aborts with
`Data too long for column 'record_id'`.  Apply the migration once:

```bash
docker compose exec -T olap-mysql \
  mysql -udw_admin -pdw_admin_pw olap_dw \
  < db/olap/migrations/01_widen_text_columns.sql
```

The script is idempotent, so it is safe to run more than once.  A fresh
`docker compose up -d --build` already creates the columns at the right
width and needs no migration.

### 5.7 Offline checks (no Docker required)

Two offline suites exercise the parsers, the transformation layer and the
Airflow loaders (with an in-memory S3 + MySQL double) against the real
workbooks:

```bash
pip install pandas==2.2.3 openpyxl pyarrow requests pymysql boto3
python tools/verify_etl_offline.py      # parsing + transformation
python tools/verify_loaders_offline.py  # loaders, key maps, idempotency
```

`tools/xlsx_inspect.py` is a dependency-free workbook inspector (standard
library only) that is handy when the UNODC workbooks are updated.

### 5.8 The BI connection is registered

`dashboard-init` registers the read-only OLAP connection inside Metabase and
then syncs the schema.  Both steps are logged by the one-shot container:

```bash
docker compose logs dashboard-init
```

Expected output:

```
[metabase-init] first-run setup completed (admin: admin@example.gov)
[metabase-init] admin session established (admin@example.gov)
[metabase-init] registered 'UNODC Drug Intelligence DW' (id=2)
[metabase-init] schema synced: dim_date, dim_geography, …, vw_trafficking_volume_trends
```

The connection is then listed at **http://localhost:3000 → Browse data →
UNODC Drug Intelligence DW**.

If the connection is missing, `dashboard-init` failed before it could register
it; the log shows why.  Re-run it at any time — it is idempotent and skips a
database that already exists:

```bash
docker compose run --rm dashboard-init
```

Two situations need different remedies:

| Symptom in the log | Cause | Fix |
|--------------------|-------|-----|
| `could not authenticate as <email> (401)` | The Metabase instance was initialised in the browser with a *different* admin account, so `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` in `.env` do not match. | Put the admin you actually created into `.env` and re-run `dashboard-init` — or start over with a fresh instance (below). |
| `instance already initialised (has-user-setup=true)` | The instance was set up previously. | Expected on a re-run; harmless. |

Starting over with a clean Metabase (the warehouse data is **not** touched):

```bash
docker compose rm -sf dashboard
docker volume rm $(docker volume ls -q | grep metabase-data)
docker compose up -d --build
```

### 5.9 Metabase API notes

`scripts/init_metabase.py` talks to the Metabase REST API, whose shape has
changed over the years.  The script targets the API of `metabase/metabase`
v0.64.x and handles the following, which older versions of the script got
wrong:

* `POST /api/setup` expects `{token, user: {...}, prefs: {...}}`; the `token`
  comes from `GET /api/session/properties` (`setup-token`).  The flat
  `{email, password, site_name}` payload of older Metabase versions is
  rejected with HTTP 400.
* API calls authenticate with the `metabase.SESSION` **cookie**.  The
  `X-Autogen-Session-Id` header that older versions accepted is ignored and
  answers with HTTP 401.
* `POST /api/database` rejects `"schedules": []` — the field has to be a map
  of schedule maps, so it is omitted.

---

## 6. Repository layout

```
.
├── docker-compose.yml            # the whole topology
├── .env / .env.example           # ports, credentials, image tags
├── db/
│   ├── oltp/init/                # source OLTP schema + read-only user
│   ├── olap/init/                # dimensions, facts, analytical views, grants
│   └── olap/migrations/          # idempotent upgrades for existing deployments
├── dags/
│   ├── extract_to_rustfs.py      # DAG 1
│   ├── etl_rustfs_to_olap.py     # DAG 2
│   └── include/                  # shared warehouse library
│       ├── config.py             # environment driven configuration
│       ├── db.py                 # MySQL access + idempotent upserts
│       ├── dw_pipeline.py        # end-to-end pipeline logic
│       ├── geography.py          # country name → ISO3 harmonisation
│       ├── olap_loaders.py       # dimension / fact loaders
│       ├── s3_client.py          # RustFS helpers
│       ├── spreadsheet_parsers.py# the three UNODC workbooks
│       ├── taxonomy.py           # drug group / subgroup / unit harmonisation
│       ├── transforms.py         # frames → fact rows
│       └── worldbank.py          # World Bank API client + aggregate filter
├── images/                       # Dockerfiles (airflow, seeder, rustfs-init, metabase-init)
├── scripts/                      # one-shot bootstrap scripts
└── tools/                        # offline verification helpers
```

---

## 7. Operational notes

* **RustFS health check** – the `rustfs` container is health-checked with
  `curl`/`wget`; if neither binary is present in the image the container is
  reported as `unhealthy` while remaining fully functional, because
  `rustfs-init` polls the S3 endpoint itself before uploading.
* **Credentials** – every default password lives in `.env`; change them before
  deploying anywhere that matters.
* **Airflow executor** – `LocalExecutor` with a Postgres metadata database.
  Set `AIRFLOW_EXECUTOR=CeleryExecutor` in `.env` and add a Celery worker if you
  need distributed execution.
* **Re-running from scratch** – `docker compose down -v` removes the volumes and
  the next `up` rebuilds the OLTP data, the landing zone and the warehouse.
