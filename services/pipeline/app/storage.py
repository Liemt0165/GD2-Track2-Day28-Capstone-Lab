from __future__ import annotations

import json
from typing import Any

import boto3
import pyarrow as pa
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from .config import settings


def delta_storage_options() -> dict[str, str]:
    return {
        "AWS_ACCESS_KEY_ID": settings.minio_access_key,
        "AWS_SECRET_ACCESS_KEY": settings.minio_secret_key,
        "AWS_ENDPOINT_URL": settings.minio_endpoint,
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        "AWS_REGION": "us-east-1",
    }


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name="us-east-1",
    )


def ensure_buckets(buckets: tuple[str, ...] = ("lake", "artifacts", "langfuse")) -> None:
    client = s3_client()
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    for bucket in buckets:
        if bucket not in existing:
            try:
                client.create_bucket(Bucket=bucket)
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                if code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                    raise


def table_uri(rel_path: str) -> str:
    clean = rel_path.lstrip("/")
    return f"s3://{settings.lake_bucket}/{clean}"


def delta_exists(rel_path: str) -> bool:
    try:
        DeltaTable(table_uri(rel_path), storage_options=delta_storage_options())
        return True
    except TableNotFoundError:
        return False


def read_delta_arrow(rel_path: str) -> tuple[pa.Table | None, int | None]:
    try:
        dt = DeltaTable(table_uri(rel_path), storage_options=delta_storage_options())
        return dt.to_pyarrow_table(), int(dt.version())
    except TableNotFoundError:
        return None, None


def write_delta_arrow(
    rel_path: str,
    table: pa.Table,
    mode: str = "overwrite",
) -> int:
    write_deltalake(
        table_uri(rel_path),
        table,
        mode=mode,
        schema_mode="overwrite" if mode == "overwrite" else "merge",
        storage_options=delta_storage_options(),
    )
    dt = DeltaTable(table_uri(rel_path), storage_options=delta_storage_options())
    return int(dt.version())


def get_table_summary(rel_path: str) -> dict[str, Any]:
    try:
        dt = DeltaTable(table_uri(rel_path), storage_options=delta_storage_options())
        tbl = dt.to_pyarrow_table()
        return {
            "table": rel_path,
            "exists": True,
            "version": int(dt.version()),
            "rows": int(tbl.num_rows),
        }
    except TableNotFoundError:
        return {
            "table": rel_path,
            "exists": False,
            "version": None,
            "rows": 0,
        }


def put_json(key: str, payload: Any) -> str:
    client = s3_client()
    body = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    client.put_object(
        Bucket=settings.lake_bucket,
        Key=key.lstrip("/"),
        Body=body,
        ContentType="application/json",
    )
    return f"s3://{settings.lake_bucket}/{key.lstrip('/')}"


def get_json(key: str) -> Any | None:
    client = s3_client()
    try:
        obj = client.get_object(Bucket=settings.lake_bucket, Key=key.lstrip("/"))
        return json.loads(obj["Body"].read().decode("utf-8"))
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404"):
            return None
        raise


def list_json_keys(prefix: str, limit: int = 50) -> list[str]:
    client = s3_client()
    paginator = client.get_paginator("list_objects_v2")
    keys: list[str] = []
    for page in paginator.paginate(Bucket=settings.lake_bucket, Prefix=prefix.lstrip("/")):
        for item in page.get("Contents", []):
            k = item["Key"]
            if k.endswith(".json"):
                keys.append(k)
    keys.sort(reverse=True)
    return keys[:limit]
