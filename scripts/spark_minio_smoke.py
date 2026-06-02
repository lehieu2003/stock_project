from __future__ import annotations

from datetime import datetime, timezone
import os
import uuid

from pyspark.sql import SparkSession


def main() -> None:
    endpoint = os.environ.get("MINIO_INTERNAL_ENDPOINT", "http://minio:9000")
    bucket = os.environ.get("MINIO_BUCKET", "stock-lake")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "stock_minio")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "stock_minio_password")
    region = os.environ.get("AWS_REGION", "us-east-1")

    spark = (
        SparkSession.builder.appName("stock-project-minio-smoke")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    output_path = f"s3a://{bucket}/logs/spark_smoke/run_id={run_id}"

    rows = [(run_id, "spark-minio-smoke")]
    df = spark.createDataFrame(rows, ["run_id", "check_name"])
    df.write.mode("overwrite").parquet(output_path)

    count = spark.read.parquet(output_path).count()
    if count != 1:
        raise RuntimeError(f"Expected one Spark smoke row, got {count}")

    print(f"Spark MinIO OK: {output_path}")
    spark.stop()


if __name__ == "__main__":
    main()
