from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from stock_project.spark_ops.minio import configure_minio_s3a, s3a_path


def main() -> None:
    input_path = os.environ.get("BRONZE_OHLCV_INPUT_PATH", s3a_path("raw", "polygon", "ohlcv", "*", "*.json"))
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

    rows = bronze.count()
    if rows == 0:
        raise RuntimeError(f"No valid OHLCV rows found at {input_path}")

    bronze.write.mode("overwrite").partitionBy("trading_date").parquet(output_path)
    print(f"Bronze OHLCV OK: rows={rows} output={output_path}")
    spark.stop()


def _first_existing_column(columns: list[str], *names: str):
    for name in names:
        if name in columns:
            return F.col(name)
    return F.lit(None)


if __name__ == "__main__":
    main()
