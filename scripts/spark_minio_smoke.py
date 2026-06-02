from __future__ import annotations

from datetime import datetime, timezone
import uuid

from pyspark.sql import SparkSession

from stock_project.spark_ops.minio import configure_minio_s3a, s3a_path


def main() -> None:
    spark = configure_minio_s3a(SparkSession.builder.appName("stock-project-minio-smoke")).getOrCreate()

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    output_path = s3a_path("logs", "spark_smoke", f"run_id={run_id}")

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
