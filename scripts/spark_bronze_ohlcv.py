from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from stock_project.spark_ops.incremental import ohlcv_raw_partition, resolve_process_date, write_partitioned_parquet
from stock_project.spark_ops.minio import configure_minio_s3a, s3a_path


def main(argv: list[str] | None = None) -> None:
    process_date = resolve_process_date(argv if argv is not None else sys.argv[1:])
    incremental = process_date is not None

    raw_root = os.environ.get("BRONZE_OHLCV_RAW_ROOT", s3a_path("raw", "polygon", "ohlcv"))
    default_input = (
        f"{raw_root.rstrip('/')}/{ohlcv_raw_partition(process_date)}/*.json"
        if incremental
        else f"{raw_root.rstrip('/')}/*/*.json"
    )
    input_path = os.environ.get("BRONZE_OHLCV_INPUT_PATH", default_input)
    output_path = os.environ.get("BRONZE_OHLCV_OUTPUT_PATH", s3a_path("bronze", "polygon", "ohlcv"))

    spark = configure_minio_s3a(SparkSession.builder.appName("stock-project-bronze-ohlcv")).getOrCreate()

    raw = spark.read.option("multiLine", "true").json(input_path)
    ticker_col = _first_existing_column(raw.columns, "symbol", "ticker")
    trading_date_col = _first_existing_column(raw.columns, "from", "date")
    bronze = (
        raw.select(
            F.upper(ticker_col).alias("ticker"),
            F.to_date(trading_date_col).alias("trading_date"),
            F.col("open").cast("double").alias("open"),
            F.col("high").cast("double").alias("high"),
            F.col("low").cast("double").alias("low"),
            F.col("close").cast("double").alias("close"),
            F.col("volume").cast("long").alias("volume"),
            F.input_file_name().alias("source_file"),
            F.current_timestamp().alias("bronze_loaded_at"),
        )
        .where(F.col("ticker").isNotNull())
        .where(F.col("trading_date").isNotNull())
        .where(F.col("open").isNotNull())
        .where(F.col("high").isNotNull())
        .where(F.col("low").isNotNull())
        .where(F.col("close").isNotNull())
        .where(F.col("volume").isNotNull())
    )
    if incremental:
        # Never let a stray record rewrite a partition other than the one being processed.
        bronze = bronze.where(F.col("trading_date") == F.lit(process_date.isoformat()).cast("date"))

    rows = bronze.count()
    if rows == 0:
        raise RuntimeError(f"No valid OHLCV rows found at {input_path}")

    write_partitioned_parquet(bronze, output_path, "trading_date", incremental)
    scope = f"date={process_date.isoformat()}" if incremental else "full"
    print(f"Bronze OHLCV OK: scope={scope} rows={rows} output={output_path}")
    spark.stop()


def _first_existing_column(columns: list[str], *names: str):
    for name in names:
        if name in columns:
            return F.col(name)
    raise RuntimeError(f"None of the expected columns exist: {', '.join(names)}")


if __name__ == "__main__":
    main()
