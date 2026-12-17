from __future__ import annotations

import os
from typing import Any


def configure_minio_s3a(builder: Any) -> Any:
    endpoint = os.environ.get("MINIO_INTERNAL_ENDPOINT", "http://object-store:9000")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "stock_minio")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "stock_minio_password")
    region = os.environ.get("AWS_REGION", "us-east-1")

    return (
        builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )


def s3a_path(*parts: str) -> str:
    bucket = os.environ.get("MINIO_BUCKET", "stock-lake").strip().strip("/")
    suffix = "/".join(part.strip("/") for part in parts if part)
    return f"s3a://{bucket}/{suffix}"
