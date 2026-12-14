"""DAG 1 - extract the operational database, the spreadsheets and the World Bank
API into the RustFS landing zone.

Every source is snapshotted as an immutable object so that the ETL DAG can
replay any historical state of the warehouse:

    s3://dw-landing/raw/oltp/<table>.parquet
    s3://dw-landing/raw/spreadsheets/<workbook>.xlsx
    s3://dw-landing/raw/api/worldbank_pop_1564/worldbank_pop_1564.json
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta

# make the shared warehouse library importable no matter how Airflow is started
_INCLUDE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "include")
if _INCLUDE not in sys.path:
    sys.path.insert(0, _INCLUDE)

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

import dw_pipeline
import s3_client

LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-warehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}


def extract_oltp_to_rustfs(**context) -> dict:
    client = s3_client.get_client()
    s3_client.ensure_bucket(client)
    written = dw_pipeline.extract_oltp_tables(client)
    LOGGER.info("Staged operational tables: %s", written)
    return written


def sync_spreadsheets_to_rustfs(**context) -> dict:
    client = s3_client.get_client()
    s3_client.ensure_bucket(client)
    result = dw_pipeline.sync_spreadsheets(client)
    LOGGER.info(
        "Spreadsheet sync: uploaded=%s unchanged=%s missing=%s",
        result["uploaded"], result["unchanged"], result["missing"],
    )
    if result["missing"]:
        raise RuntimeError(
            "missing spreadsheets in the project folder: %s" % result["missing"]
        )
    return result


def extract_worldbank_api_to_rustfs(**context) -> dict:
    client = s3_client.get_client()
    s3_client.ensure_bucket(client)
    result = dw_pipeline.extract_worldbank_api(client)
    LOGGER.info(
        "World Bank extract: %s rows for %s countries",
        result["rows"], result["countries"],
    )
    return result


with DAG(
    dag_id="extract_to_rustfs",
    description="Extract OLTP, spreadsheet and World Bank sources into RustFS",
    schedule="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["extract", "rustfs", "landing-zone"],
) as dag:
    extract_oltp = PythonOperator(
        task_id="extract_oltp_to_rustfs",
        python_callable=extract_oltp_to_rustfs,
        doc_md="Snapshot the operational seizures, lab samples and OSINT listings as parquet.",
    )

    sync_spreadsheets = PythonOperator(
        task_id="sync_spreadsheets_to_rustfs",
        python_callable=sync_spreadsheets_to_rustfs,
        doc_md="Upload the UNODC workbooks when their checksum changed.",
    )

    extract_worldbank = PythonOperator(
        task_id="extract_worldbank_api_to_rustfs",
        python_callable=extract_worldbank_api_to_rustfs,
        doc_md="Pull the World Bank population (15-64) indicator as raw JSON.",
    )

    trigger_etl = TriggerDagRunOperator(
        task_id="trigger_etl_rustfs_to_olap",
        trigger_dag_id="etl_rustfs_to_olap",
        wait_for_completion=False,
        reset_dag_run=True,
        conf={"triggered_by": "extract_to_rustfs"},
        doc_md="Start the ETL that loads the star schema from the landing zone.",
    )

    extract_oltp >> sync_spreadsheets >> extract_worldbank >> trigger_etl
