# syntax=docker/dockerfile:1
# =============================================================================
#  Airflow image for the Drug Intelligence Data Warehouse
#
#  The official Apache Airflow image already ships the whole analytical stack
#  we need (pandas, pyarrow, boto3, PyMySQL, psycopg2 and the postgres /
#  common-sql providers).  Only openpyxl - the engine that reads the UNODC
#  .xlsx workbooks - has to be added.
#
#  Note: the Airflow image installs python packages into a virtualenv owned by
#  the "airflow" user and refuses to run pip as root or with --user, so every
#  pip call below runs as the airflow user without the --user flag.
# =============================================================================
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.12

FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    AIRFLOW_HOME=/opt/airflow \
    AIRFLOW__CORE__LOAD_EXAMPLES=False

# curl is used by the container health check.
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl netcat-openbsd \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# openpyxl: reads the three UNODC workbooks (.xlsx) during the ETL.
RUN pip install --no-cache-dir "openpyxl>=3.1,<4"

WORKDIR /opt/airflow

# Project code is bind-mounted at runtime:
#   ./dags      -> /opt/airflow/dags
#   ./scripts   -> /opt/airflow/scripts
#   ./          -> /opt/airflow/project   (spreadsheets)
