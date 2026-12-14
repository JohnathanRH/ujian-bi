#!/usr/bin/env python3
"""
Metabase bootstrap.

Registers the OLAP star-schema database as a read-only analytical connection
inside Metabase so the BI dashboard works out of the box:

    1. wait for the Metabase health endpoint
    2. complete the first-run setup (admin user) if the instance is fresh
    3. create an admin session
    4. create the "UNODC Drug Intelligence DW" MySQL connection
       pointing at olap-mysql with the read-only `dw_bi` account
    5. tag it so it is easy to find in the dashboard
"""
from __future__ import annotations

import os
import sys
import time

import requests

MB_URL = os.getenv("METABASE_URL", "http://dashboard:3000").rstrip("/")
MB_EMAIL = os.getenv("METABASE_ADMIN_EMAIL", "admin@example.gov")
MB_PASSWORD = os.getenv("METABASE_ADMIN_PASSWORD", "Metabase!2345")

OLAP_HOST = os.getenv("DW_OLAP_HOST", "olap-mysql")
OLAP_PORT = int(os.getenv("DW_OLAP_PORT", "3306"))
OLAP_DB = os.getenv("DW_OLAP_DB", "olap_dw")
OLAP_USER = os.getenv("DW_OLAP_USER", "dw_bi")
OLAP_PASSWORD = os.getenv("DW_OLAP_PASSWORD", "dw_bi_pw")
S3_BUCKET = os.getenv("DW_S3_BUCKET", "dw-landing")

DB_NAME = "UNODC Drug Intelligence DW"
TIMEOUT = int(os.getenv("METABASE_WAIT_TIMEOUT", "300"))


def wait_for_metabase() -> None:
    deadline = time.time() + TIMEOUT
    while time.time() < deadline:
        try:
            r = requests.get(f"{MB_URL}/api/health", timeout=5)
            if r.status_code == 200:
                print(f"[metabase-init] metabase is up: {r.text[:120]}")
                return
        except requests.RequestException:
            pass
        print("[metabase-init] waiting for metabase ...")
        time.sleep(5)
    raise SystemExit("[metabase-init] metabase did not become healthy")


def ensure_setup(session: requests.Session) -> None:
    """Complete first-run setup if this is a brand new Metabase instance."""
    payload = {
        "email": MB_EMAIL,
        "password": MB_PASSWORD,
        "site_name": "Drug Intelligence Warehouse",
        "lang": "en",
        "allow_tracking": False,
        "details": {
            "email": MB_EMAIL,
            "password": MB_PASSWORD,
            "site_name": "Drug Intelligence Warehouse",
            "allow_tracking": False,
        },
        "settings": {"site_name": "Drug Intelligence Warehouse"},
        "prefs": {"site_name": "Drug Intelligence Warehouse", "allow_tracking": False},
    }
    try:
        r = session.post(f"{MB_URL}/api/setup", json=payload, timeout=30)
        if r.status_code in (200, 201):
            print("[metabase-init] first-run setup completed")
        else:
            print(f"[metabase-init] setup skipped ({r.status_code}: {r.text[:200]})")
    except requests.RequestException as exc:
        print(f"[metabase-init] setup call failed (ignored): {exc}")


def get_token(session: requests.Session) -> str:
    r = session.post(
        f"{MB_URL}/api/session",
        json={"username": MB_EMAIL, "password": MB_PASSWORD},
        timeout=30,
    )
    r.raise_for_status()
    token = r.json().get("id")
    if not token:
        raise SystemExit(f"[metabase-init] no session token returned: {r.text[:300]}")
    print("[metabase-init] admin session established")
    return token


def main() -> int:
    wait_for_metabase()
    session = requests.Session()
    ensure_setup(session)
    token = get_token(session)
    session.headers.update({"X-Autogen-Session-Id": token, "Content-Type": "application/json"})

    # already registered?
    r = session.get(f"{MB_URL}/api/database", timeout=30)
    existing = r.json().get("data", []) if r.ok else []
    for db in existing:
        if db.get("name") == DB_NAME:
            print(f"[metabase-init] database '{DB_NAME}' already registered (id={db.get('id')})")
            return 0

    body = {
        "name": DB_NAME,
        "engine": "mysql",
        "details": {
            "host": OLAP_HOST,
            "port": OLAP_PORT,
            "dbname": OLAP_DB,
            "user": OLAP_USER,
            "password": OLAP_PASSWORD,
            "ssl": False,
            "tunnel-enabled": False,
            "additional-options": "",
        },
        "is_full_sync": True,
        "is_on_demand": False,
        "auto_run_queries": True,
        "schedules": [],
        "tags": ["drug-intelligence", "unodc", "star-schema"],
        "description": (
            "National Narcotics Intelligence & Public Health Analytics warehouse "
            f"(star schema, bucket {S3_BUCKET}). Read-only connection."
        ),
    }
    r = session.post(f"{MB_URL}/api/database", json=body, timeout=60)
    if not r.ok:
        print(f"[metabase-init] failed to register database: {r.status_code} {r.text[:400]}")
        return 1
    db_id = r.json().get("id")
    print(f"[metabase-init] registered '{DB_NAME}' (id={db_id})")

    # trigger the initial field sync so the dashboard has metadata to browse
    session.post(f"{MB_URL}/api/database/{db_id}/sync_schema", timeout=60)
    print("[metabase-init] initial schema sync requested")
    print("[metabase-init] done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
