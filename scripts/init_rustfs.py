#!/usr/bin/env python3
"""
RustFS landing-zone bootstrap.

* waits until the RustFS S3 endpoint answers
* creates the `dw-landing` bucket (idempotent)
* uploads the three UNODC spreadsheets that live in the project folder to
  s3://dw-landing/raw/spreadsheets/
* writes a manifest (name -> size + sha256) to s3://dw-landing/raw/spreadsheets/_manifest.json
  so the Airflow DAG can detect changes without re-uploading unchanged files.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

ENDPOINT = os.getenv("DW_S3_ENDPOINT_URL", "http://rustfs:9000")
ACCESS_KEY = os.getenv("DW_S3_ACCESS_KEY", "rustfsadmin")
SECRET_KEY = os.getenv("DW_S3_SECRET_KEY", "rustfsadmin")
BUCKET = os.getenv("DW_S3_BUCKET", "dw-landing")
SPREADSHEET_DIR = os.getenv("DW_SPREADSHEET_DIR", "/spreadsheets")
PREFIX = "raw/spreadsheets/"
TIMEOUT = int(os.getenv("DW_S3_WAIT_TIMEOUT", "300"))

EXPECTED_SPREADSHEETS = [
    "1.2_prevalence_of_drug_use_in_the_general_population_national_data.xlsx",
    "7.1_Drug_seizures_2015-2024(1).xlsx",
    "8.1_Prices_and_purities_of_drugs(1).xlsx",
]


def make_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
        ),
    )


def wait_for_endpoint(client) -> None:
    deadline = time.time() + TIMEOUT
    last: Exception | None = None
    while time.time() < deadline:
        try:
            client.list_buckets()
            print(f"[rustfs-init] endpoint {ENDPOINT} is up")
            return
        except (ClientError, EndpointConnectionError, Exception) as exc:  # noqa: BLE001
            last = exc
            print(f"[rustfs-init] waiting for RustFS ({exc})")
            time.sleep(3)
    raise SystemExit(f"[rustfs-init] RustFS not reachable at {ENDPOINT}: {last}")


def sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> int:
    client = make_client()
    wait_for_endpoint(client)

    # --- bucket -----------------------------------------------------------
    try:
        client.head_bucket(Bucket=BUCKET)
        print(f"[rustfs-init] bucket {BUCKET} already exists")
    except ClientError:
        client.create_bucket(Bucket=BUCKET)
        print(f"[rustfs-init] created bucket {BUCKET}")

    # --- spreadsheets ------------------------------------------------------
    manifest: dict[str, dict] = {}
    found = 0
    for name in sorted(os.listdir(SPREADSHEET_DIR)):
        if not name.lower().endswith((".xlsx", ".xls", ".csv")):
            continue
        if name.startswith("~$"):
            continue
        local = os.path.join(SPREADSHEET_DIR, name)
        if not os.path.isfile(local):
            continue
        found += 1
        key = f"{PREFIX}{name}"
        client.upload_file(local, BUCKET, key)
        manifest[name] = {
            "key": key,
            "size_bytes": os.path.getsize(local),
            "sha256": sha256(local),
        }
        print(f"[rustfs-init] uploaded {key} ({manifest[name]['size_bytes']:,} bytes)")

    missing = [s for s in EXPECTED_SPREADSHEETS if s not in manifest]
    if missing:
        print(f"[rustfs-init] WARNING missing expected spreadsheets: {missing}")

    client.put_object(
        Bucket=BUCKET,
        Key=f"{PREFIX}_manifest.json",
        Body=json.dumps(
            {"bucket": BUCKET, "prefix": PREFIX, "files": manifest},
            indent=2,
            sort_keys=True,
        ).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"[rustfs-init] manifest written, {found} spreadsheet(s) staged")
    print("[rustfs-init] done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
