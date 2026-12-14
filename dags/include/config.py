"""Central configuration for the Drug Intelligence Data Warehouse.

Every value is resolved from environment variables so the same code runs
unchanged inside Airflow, the seeder container and the RustFS bootstrap.
"""
from __future__ import annotations

import os

# --------------------------------------------------------------------------
# Object storage (RustFS / S3 landing zone)
# --------------------------------------------------------------------------
S3_ENDPOINT_URL = os.getenv("DW_S3_ENDPOINT_URL", "http://rustfs:9000")
S3_ACCESS_KEY = os.getenv("DW_S3_ACCESS_KEY", "rustfsadmin")
S3_SECRET_KEY = os.getenv("DW_S3_SECRET_KEY", "rustfsadmin")
S3_BUCKET = os.getenv("DW_S3_BUCKET", "dw-landing")
S3_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

RAW_PREFIX = "raw/"
STAGED_PREFIX = "staged/"
SPREADSHEET_PREFIX = "raw/spreadsheets/"
API_PREFIX = "raw/api/"
OLTP_PREFIX = "raw/oltp/"

# --------------------------------------------------------------------------
# Source OLTP (read-only)
# --------------------------------------------------------------------------
OLTP_HOST = os.getenv("DW_OLTP_HOST", "oltp-mysql")
OLTP_PORT = int(os.getenv("DW_OLTP_PORT", "3306"))
OLTP_DB = os.getenv("DW_OLTP_DB", "oltrafficking")
OLTP_USER = os.getenv("DW_OLTP_USER", "dw_reader")
OLTP_PASSWORD = os.getenv("DW_OLTP_PASSWORD", "dw_reader_pw")

# --------------------------------------------------------------------------
# Target OLAP (star schema)
# --------------------------------------------------------------------------
OLAP_HOST = os.getenv("DW_OLAP_HOST", "olap-mysql")
OLAP_PORT = int(os.getenv("DW_OLAP_PORT", "3306"))
OLAP_DB = os.getenv("DW_OLAP_DB", "olap_dw")
OLAP_USER = os.getenv("DW_OLAP_USER", "dw_admin")
OLAP_PASSWORD = os.getenv("DW_OLAP_PASSWORD", "dw_admin_pw")

# --------------------------------------------------------------------------
# External API
# --------------------------------------------------------------------------
WORLD_BANK_URL = os.getenv(
    "DW_WORLD_BANK_URL",
    "https://api.worldbank.org/v2/country/all/indicator/SP.POP.1564.TO"
    "?format=json&per_page=20000",
)
WORLD_BANK_INDICATOR_ID = "SP.POP.1564.TO"

# --------------------------------------------------------------------------
# Filesystem
# --------------------------------------------------------------------------
# The whole project folder is bind mounted into Airflow at /opt/airflow/project
PROJECT_DIR = os.getenv("DW_PROJECT_DIR", "/opt/airflow/project")
LOCAL_SPREADSHEET_DIR = os.getenv("DW_SPREADSHEET_DIR", PROJECT_DIR)
# Fallback: the spreadsheets live in the project root in this repository
SPREADSHEET_FILENAMES = {
    "prevalence": "1.2_prevalence_of_drug_use_in_the_general_population_national_data.xlsx",
    "seizures": "7.1_Drug_seizures_2015-2024(1).xlsx",
    "prices": "8.1_Prices_and_purities_of_drugs(1).xlsx",
}

# Reference year window for the operational data
START_YEAR = 2000
END_YEAR = 2030

BATCH_SIZE = 500
