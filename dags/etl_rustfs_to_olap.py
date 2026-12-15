"""DAG 2 - transform the staged objects in RustFS and load the star schema.

The DAG is triggered by ``extract_to_rustfs`` (an ExternalTaskSensor) and
performs idempotent UPSERTs into the OLAP MySQL instance:

    staged parquet  ->  dim_date / dim_geography / dim_substance / dim_market_level
                    ->  fact_macro_seizures / fact_price_purity / fact_population_prevalence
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
from airflow.sensors.external_task import ExternalTaskSensor

import db
import dw_pipeline
import olap_loaders
import s3_client

LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-warehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}


def parse_and_stage_sources(**context) -> dict:
    client = s3_client.get_client()
    s3_client.ensure_bucket(client)
    result = dw_pipeline.parse_and_stage(client)
    LOGGER.info("Staged row counts: %s", result["rows"])
    return result


def load_star_dimensions(**context) -> dict:
    client = s3_client.get_client()
    with db.olap_connection() as connection:
        result = dw_pipeline.load_dimensions(connection, client)
        connection.commit()
    LOGGER.info("Dimensions loaded: %s", result)
    return result


def load_macro_seizures(**context) -> dict:
    client = s3_client.get_client()
    with db.olap_connection() as connection:
        result = dw_pipeline.load_macro_seizures(connection, client)
        connection.commit()
    LOGGER.info("fact_macro_seizures: %s", result)
    return result


def load_price_purity(**context) -> dict:
    client = s3_client.get_client()
    with db.olap_connection() as connection:
        result = dw_pipeline.load_price_purity(connection, client)
        connection.commit()
    LOGGER.info("fact_price_purity: %s", result)
    return result


def load_population_prevalence(**context) -> dict:
    client = s3_client.get_client()
    with db.olap_connection() as connection:
        result = dw_pipeline.load_population_prevalence(connection, client)
        connection.commit()
    LOGGER.info("fact_population_prevalence: %s", result)
    return result


def report_load_statistics(**context) -> dict:
    with db.olap_connection() as connection:
        counts = olap_loaders.table_counts(connection)
    LOGGER.info("Warehouse row counts: %s", counts)
    return counts


def latest_extract_execution_date(logical_date, **kwargs):
    """Execution date of the most recent ``extract_to_rustfs`` run.

    The sensor would otherwise look for a run with exactly the same logical
    date, which never matches when a DAG is triggered manually.

    Airflow calls ``execution_date_fn`` as ``fn(logical_date, **context_keys)``
    where ``context_keys`` always contains a ``"context"`` entry.  The
    parameter must therefore *not* be named ``context`` — naming it that
    collides with the reserved key and raises
    ``ValueError: The key 'context' in args is a part of kwargs and therefore
    reserved.`` before the sensor ever pokes.
    """
    try:
        from airflow.models.dagrun import DagRun
        from airflow.utils.session import create_session

        with create_session() as session:
            run = (
                session.query(DagRun)
                .filter(DagRun.dag_id == "extract_to_rustfs")
                .order_by(DagRun.execution_date.desc())
                .first()
            )
        if run is not None:
            return run.execution_date
    except Exception as exc:  # noqa: BLE001
        LOGGER.warning("could not resolve the latest extract run: %s", exc)
    return logical_date - timedelta(minutes=5)


with DAG(
    dag_id="etl_rustfs_to_olap",
    description="Transform the RustFS landing zone into the drug intelligence star schema",
    schedule=None,  # triggered by extract_to_rustfs
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["etl", "olap", "star-schema"],
) as dag:
    wait_for_extract = ExternalTaskSensor(
        task_id="wait_for_extract_to_rustfs",
        external_dag_id="extract_to_rustfs",
        external_task_id="extract_worldbank_api_to_rustfs",
        execution_date_fn=latest_extract_execution_date,
        mode="reschedule",
        timeout=60 * 60 * 6,
        poke_interval=60,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    parse_and_stage = PythonOperator(
        task_id="parse_and_stage_sources",
        python_callable=parse_and_stage_sources,
        doc_md="Parse the workbooks / parquet / JSON into normalised staged frames.",
    )

    load_dimensions = PythonOperator(
        task_id="load_star_dimensions",
        python_callable=load_star_dimensions,
        doc_md="Upsert dim_date, dim_geography, dim_substance and dim_market_level.",
    )

    load_seizures = PythonOperator(
        task_id="load_fact_macro_seizures",
        python_callable=load_macro_seizures,
    )

    load_prices = PythonOperator(
        task_id="load_fact_price_purity",
        python_callable=load_price_purity,
    )

    load_prevalence = PythonOperator(
        task_id="load_fact_population_prevalence",
        python_callable=load_population_prevalence,
    )

    report = PythonOperator(
        task_id="report_load_statistics",
        python_callable=report_load_statistics,
        doc_md="Log the row counts of every table in the warehouse.",
    )

    wait_for_extract >> parse_and_stage >> load_dimensions
    load_dimensions >> [load_seizures, load_prices, load_prevalence] >> report
