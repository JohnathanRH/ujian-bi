"""Helpers around the RustFS / S3 landing zone."""
from __future__ import annotations

import io
import os
import tempfile
from typing import Iterable

import boto3
import pandas as pd
from botocore.config import Config

import config


def get_client():
    """Return a path-style S3 client pointed at RustFS."""
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT_URL,
        aws_access_key_id=config.S3_ACCESS_KEY,
        aws_secret_access_key=config.S3_SECRET_KEY,
        region_name=config.S3_REGION,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            connect_timeout=15,
            read_timeout=120,
        ),
    )


def ensure_bucket(client, bucket: str | None = None) -> str:
    bucket = bucket or config.S3_BUCKET
    try:
        client.head_bucket(Bucket=bucket)
    except Exception:  # noqa: BLE001 - bucket does not exist yet
        client.create_bucket(Bucket=bucket)
    return bucket


def upload_bytes(client, key: str, payload: bytes, bucket: str | None = None,
                 content_type: str = "application/octet-stream") -> str:
    bucket = bucket or config.S3_BUCKET
    client.put_object(Bucket=bucket, Key=key, Body=payload, ContentType=content_type)
    return f"s3://{bucket}/{key}"


def upload_file(client, key: str, path: str, bucket: str | None = None) -> str:
    bucket = bucket or config.S3_BUCKET
    client.upload_file(path, bucket, key)
    return f"s3://{bucket}/{key}"


def download_bytes(client, key: str, bucket: str | None = None) -> bytes:
    bucket = bucket or config.S3_BUCKET
    buffer = io.BytesIO()
    client.download_fileobj(bucket, key, buffer)
    return buffer.getvalue()


def list_keys(client, prefix: str = "", bucket: str | None = None) -> list[str]:
    bucket = bucket or config.S3_BUCKET
    keys: list[str] = []
    token: str | None = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        response = client.list_objects_v2(**kwargs)
        for item in response.get("Contents", []):
            keys.append(item["Key"])
        if not response.get("IsTruncated"):
            break
        token = response.get("NextContinuationToken")
    return sorted(keys)


def read_parquet(client, key: str, bucket: str | None = None) -> pd.DataFrame:
    """Download a parquet object and return it as a DataFrame."""
    payload = download_bytes(client, key, bucket)
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as handle:
        handle.write(payload)
        temp_path = handle.name
    try:
        return pd.read_parquet(temp_path)
    finally:
        try:
            os.unlink(temp_path)
        except OSError:
            pass


def write_parquet(client, key: str, frame: pd.DataFrame, bucket: str | None = None) -> str:
    """Serialise a DataFrame to parquet and upload it to the landing zone."""
    buffer = io.BytesIO()
    frame.to_parquet(buffer, index=False, engine="pyarrow")
    return upload_bytes(client, key, buffer.getvalue(), bucket, "application/vnd.apache.parquet")


def write_csv(client, key: str, frame: pd.DataFrame, bucket: str | None = None) -> str:
    payload = frame.to_csv(index=False).encode("utf-8")
    return upload_bytes(client, key, payload, bucket, "text/csv")


def read_csv(client, key: str, bucket: str | None = None) -> pd.DataFrame:
    import io as _io

    payload = download_bytes(client, key, bucket)
    return pd.read_csv(_io.BytesIO(payload))


def file_sha256(path: str) -> str:
    import hashlib

    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def existing_keys(client, prefix: str, bucket: str | None = None) -> Iterable[str]:
    return list_keys(client, prefix, bucket)
