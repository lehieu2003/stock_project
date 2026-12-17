from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from stock_project.config import AppConfig
from stock_project.spark_ops.incremental import raw_partitions_for_date


@dataclass(frozen=True)
class ObjectStoreCheckResult:
    bucket: str
    key: str


@dataclass(frozen=True)
class ObjectStoreSyncResult:
    bucket: str
    prefix: str
    files: int


def check_object_store(config: AppConfig) -> ObjectStoreCheckResult:
    client = _s3_client(config)
    key = f"logs/smoke/object_store_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.txt"
    body = b"stock_project object store smoke check\n"
    client.put_object(Bucket=config.minio_bucket, Key=key, Body=body)
    response = client.get_object(Bucket=config.minio_bucket, Key=key)
    if response["Body"].read() != body:
        raise RuntimeError("Object store smoke check readback did not match written payload")
    return ObjectStoreCheckResult(bucket=config.minio_bucket, key=key)


def sync_local_raw_to_object_store(config: AppConfig, process_date: date | None = None) -> ObjectStoreSyncResult:
    """Upload local raw JSON to the object store; only that date's partitions when process_date is set."""
    raw_root = config.local_data_lake_path / "raw"
    if not raw_root.exists():
        raise RuntimeError(f"Local raw path does not exist: {raw_root}")

    client = _s3_client(config)
    files = 0
    for path in select_raw_files(raw_root, process_date):
        key = _object_key(config.local_data_lake_path, path)
        client.upload_file(str(path), config.minio_bucket, key)
        files += 1

    return ObjectStoreSyncResult(bucket=config.minio_bucket, prefix="raw/", files=files)


def select_raw_files(raw_root: Path, process_date: date | None = None) -> list[Path]:
    paths = sorted(raw_root.rglob("*.json"))
    if process_date is None:
        return paths
    partitions = raw_partitions_for_date(process_date)
    return [path for path in paths if path.parent.name in partitions]


def _s3_client(config: AppConfig):
    try:
        import boto3
        from botocore.client import Config
    except ImportError as exc:
        raise RuntimeError("boto3 is required for MinIO/S3 object store checks") from exc

    return boto3.client(
        "s3",
        endpoint_url=config.minio_endpoint,
        aws_access_key_id=config.aws_access_key_id,
        aws_secret_access_key=config.aws_secret_access_key,
        region_name=config.aws_region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _object_key(base_path: Path, path: Path) -> str:
    return path.relative_to(base_path).as_posix()
