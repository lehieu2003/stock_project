from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from stock_project.spark_ops.incremental import partition_path, resolve_process_date, write_partitioned_parquet
from stock_project.spark_ops.minio import configure_minio_s3a, s3a_path


def main(argv: list[str] | None = None) -> None:
    process_date = resolve_process_date(argv if argv is not None else sys.argv[1:])
    incremental = process_date is not None

    input_path = os.environ.get("SILVER_OHLCV_INPUT_PATH", s3a_path("bronze", "polygon", "ohlcv"))
    output_path = os.environ.get("SILVER_OHLCV_OUTPUT_PATH", s3a_path("silver", "polygon", "ohlcv"))

    spark = configure_minio_s3a(SparkSession.builder.appName("stock-project-silver-ohlcv")).getOrCreate()

    if incremental:
        # Read only the one partition directory; basePath keeps trading_date as a column.
        bronze = spark.read.option("basePath", input_path).parquet(
            partition_path(input_path, "trading_date", process_date)
        )
    else:
        bronze = spark.read.parquet(input_path)

    cleaned = (
        bronze.select(
            F.upper(F.trim(F.col("ticker"))).alias("ticker"),
            F.col("trading_date").cast("date").alias("trading_date"),
            F.col("open").cast("double").alias("open"),
            F.col("high").cast("double").alias("high"),
            F.col("low").cast("double").alias("low"),
            F.col("close").cast("double").alias("close"),
            F.col("volume").cast("long").alias("volume"),
            F.col("source_file").alias("source_file"),
            F.col("bronze_loaded_at").alias("bronze_loaded_at"),
            F.current_timestamp().alias("silver_loaded_at"),
        )
        .where(F.col("ticker").isNotNull() & (F.length(F.col("ticker")) > 0))
        .where(F.col("trading_date").isNotNull())
        .where(F.col("open").isNotNull() & (F.col("open") >= 0))
        .where(F.col("high").isNotNull() & (F.col("high") >= 0))
        .where(F.col("low").isNotNull() & (F.col("low") >= 0))
        .where(F.col("close").isNotNull() & (F.col("close") >= 0))
        .where(F.col("volume").isNotNull() & (F.col("volume") >= 0))
        .where(F.col("high") >= F.col("low"))
        .where(F.col("open").between(F.col("low"), F.col("high")))
        .where(F.col("close").between(F.col("low"), F.col("high")))
    )

    # Raw file names embed a UTC run timestamp, so the latest ingestion run wins deterministically.
    window = Window.partitionBy("ticker", "trading_date").orderBy(
        F.col("source_file").desc_nulls_last(),
        F.col("bronze_loaded_at").desc_nulls_last(),
    )
    silver = (
        cleaned.withColumn("row_number", F.row_number().over(window))
        .where(F.col("row_number") == 1)
        .drop("row_number", "bronze_loaded_at")
    )

    rows = silver.count()
    if rows == 0:
        raise RuntimeError(f"No valid silver OHLCV rows found at {input_path}")

    write_partitioned_parquet(silver, output_path, "trading_date", incremental)
    scope = f"date={process_date.isoformat()}" if incremental else "full"
    print(f"Silver OHLCV OK: scope={scope} rows={rows} output={output_path}")
    spark.stop()


if __name__ == "__main__":
    main()
