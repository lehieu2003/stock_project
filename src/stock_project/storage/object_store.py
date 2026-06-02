from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from stock_project.config import AppConfig


@dataclass(frozen=True)
class ObjectStoreCheckResult:
    bucket: str
    key: str


def check_object_store(config: AppConfig) -> ObjectStoreCheckResult:
    try:
        import boto3
        from botocore.client import Config
    except ImportError as exc:
        raise RuntimeError("boto3 is required for MinIO/S3 object store checks") from exc

    client = boto3.client(
        "s3",
        endpoint_url=config.minio_endpoint,
        aws_access_key_id=config.aws_access_key_id,
        aws_secret_access_key=config.aws_secret_access_key,
        region_name=config.aws_region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    key = f"logs/smoke/object_store_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.txt"
    body = b"stock_project object store smoke check\n"
    client.put_object(Bucket=config.minio_bucket, Key=key, Body=body)
    response = client.get_object(Bucket=config.minio_bucket, Key=key)
    if response["Body"].read() != body:
        raise RuntimeError("Object store smoke check readback did not match written payload")
    return ObjectStoreCheckResult(bucket=config.minio_bucket, key=key)
