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
    5. trigger the schema sync so the dashboard has metadata to browse

API notes (verified against metabase/metabase v0.64.x):

  * `POST /api/setup` expects `{token, user: {...}, prefs: {...}}` — the setup
    token comes from `GET /api/session/properties` (`setup-token`).  The older
    flat `{email, password, site_name}` payload is rejected with HTTP 400.
  * Sessions are cookie based.  The `X-Autogen-Session-Id` header that used to
    authenticate API calls is no longer accepted (HTTP 401); the session id has
    to be sent as the `metabase.SESSION` cookie.
  * `POST /api/database` rejects `"schedules": []` — the field has to be a map
    of schedule maps, so it is simply omitted.
"""
from __future__ import annotations

import os
import sys
import time

import requests

MB_URL = os.getenv("METABASE_URL", "http://dashboard:3000").rstrip("/")
MB_EMAIL = os.getenv("METABASE_ADMIN_EMAIL", "admin@example.gov")
MB_PASSWORD = os.getenv("METABASE_ADMIN_PASSWORD", "Metabase!2345")
MB_FIRST_NAME = os.getenv("METABASE_ADMIN_FIRST_NAME", "Drug Intelligence")
MB_LAST_NAME = os.getenv("METABASE_ADMIN_LAST_NAME", "Administrator")
MB_SITE_NAME = os.getenv("METABASE_SITE_NAME", "Drug Intelligence Warehouse")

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
    r = session.get(f"{MB_URL}/api/session/properties", timeout=30)
    if not r.ok:
        print(f"[metabase-init] could not read session properties ({r.status_code}); skipping setup")
        return
    props = r.json()

    if props.get("has-user-setup"):
        print("[metabase-init] instance already initialised (has-user-setup=true); skipping setup")
        return

    token = props.get("setup-token")
    if not token:
        raise SystemExit("[metabase-init] fresh instance but no setup-token was offered; cannot initialise")

    payload = {
        "token": token,
        "user": {
            "email": MB_EMAIL,
            "password": MB_PASSWORD,
            "first_name": MB_FIRST_NAME,
            "last_name": MB_LAST_NAME,
        },
        "prefs": {
            "site_name": MB_SITE_NAME,
            "site_locale": "en",
        },
    }
    r = session.post(f"{MB_URL}/api/setup", json=payload, timeout=60)
    if r.status_code in (200, 201):
        print(f"[metabase-init] first-run setup completed (admin: {MB_EMAIL})")
    else:
        raise SystemExit(
            f"[metabase-init] setup failed ({r.status_code}): {r.text[:400]}\n"
            f"[metabase-init] hint: check METABASE_ADMIN_EMAIL / METABASE_ADMIN_PASSWORD in .env"
        )


def get_session(session: requests.Session) -> str:
    """Authenticate as the admin and keep the session cookie on `session`."""
    r = session.post(
        f"{MB_URL}/api/session",
        json={"username": MB_EMAIL, "password": MB_PASSWORD},
        timeout=30,
    )
    if not r.ok:
        raise SystemExit(
            f"[metabase-init] could not authenticate as {MB_EMAIL} ({r.status_code}).\n"
            f"[metabase-init] the Metabase instance was initialised with a different admin account.\n"
            f"[metabase-init] fix: set METABASE_ADMIN_EMAIL / METABASE_ADMIN_PASSWORD in .env to the\n"
            f"[metabase-init] admin you created, then re-run:  docker compose run --rm dashboard-init\n"
            f"[metabase-init] (or start over with a fresh Metabase, keeping the warehouse data:\n"
            f"[metabase-init]    docker compose rm -sf dashboard\n"
            f"[metabase-init]    docker volume rm $(docker volume ls -q | grep metabase-data)\n"
            f"[metabase-init]    docker compose up -d --build)"
        )
    token = r.json().get("id")
    if not token:
        raise SystemExit(f"[metabase-init] no session token returned: {r.text[:300]}")
    # Metabase authenticates API calls with the metabase.SESSION cookie; the
    # X-Autogen-Session-Id header is ignored since v0.64.
    session.cookies.set("metabase.SESSION", token)
    session.headers.update({"Content-Type": "application/json"})

    check = session.get(f"{MB_URL}/api/user", timeout=30)
    if not check.ok:
        raise SystemExit(f"[metabase-init] session was rejected by the API ({check.status_code})")
    print(f"[metabase-init] admin session established ({MB_EMAIL})")
    return token


def main() -> int:
    wait_for_metabase()
    session = requests.Session()
    ensure_setup(session)
    get_session(session)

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

    # wait until the schema sync has actually produced tables
    deadline = time.time() + 120
    tables: list[str] = []
    while time.time() < deadline:
        m = session.get(f"{MB_URL}/api/database/{db_id}/metadata", timeout=30)
        if m.ok:
            tables = sorted(t.get("name", "") for t in m.json().get("tables", []))
            if tables:
                break
        time.sleep(3)
    if tables:
        print(f"[metabase-init] schema synced: {', '.join(tables)}")
    else:
        print("[metabase-init] schema sync did not report any tables yet; run a sync from Admin -> Databases")

    print("[metabase-init] done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
