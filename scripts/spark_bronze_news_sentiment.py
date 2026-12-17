from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from stock_project.spark_ops.incremental import news_raw_partition, resolve_process_date, write_partitioned_parquet
from stock_project.spark_ops.minio import configure_minio_s3a, s3a_path


def main(argv: list[str] | None = None) -> None:
    process_date = resolve_process_date(argv if argv is not None else sys.argv[1:])
    incremental = process_date is not None

    raw_root = os.environ.get("BRONZE_NEWS_RAW_ROOT", s3a_path("raw", "alpha_vantage", "news_sentiment"))
    default_input = (
        f"{raw_root.rstrip('/')}/{news_raw_partition(process_date)}/*.json"
        if incremental
        else f"{raw_root.rstrip('/')}/*/*.json"
    )
    input_path = os.environ.get("BRONZE_NEWS_INPUT_PATH", default_input)
    output_path = os.environ.get(
        "BRONZE_NEWS_OUTPUT_PATH",
        s3a_path("bronze", "alpha_vantage", "news_sentiment"),
    )

    spark = configure_minio_s3a(SparkSession.builder.appName("stock-project-bronze-news")).getOrCreate()

    raw = spark.read.option("multiLine", "true").json(input_path).withColumn("source_file", F.input_file_name())
    article = F.explode_outer(F.col("feed")).alias("article")
    bronze = (
        raw.select(article, F.col("source_file"))
        .select(
            F.col("article.title").alias("title"),
            F.col("article.url").alias("url"),
            F.col("article.time_published").alias("time_published_raw"),
            F.col("article.authors").alias("authors"),
            F.col("article.summary").alias("summary"),
            F.col("article.source").alias("source"),
            F.col("article.source_domain").alias("source_domain"),
            F.col("article.overall_sentiment_score").cast("double").alias("overall_sentiment_score"),
            F.col("article.overall_sentiment_label").alias("overall_sentiment_label"),
            F.col("article.topics").alias("topics"),
            F.col("article.ticker_sentiment").alias("ticker_sentiment"),
            F.col("source_file"),
            # The ingestion window start (raw partition time_from=YYYYMMDD) is the batch key.
            F.to_date(F.regexp_extract(F.col("source_file"), r"time_from=(\d{8})", 1), "yyyyMMdd").alias(
                "ingest_date"
            ),
            F.current_timestamp().alias("bronze_loaded_at"),
        )
        .where(F.col("title").isNotNull())
        .where(F.col("url").isNotNull())
        .where(F.col("ingest_date").isNotNull())
    )
    if incremental:
        bronze = bronze.where(F.col("ingest_date") == F.lit(process_date.isoformat()).cast("date"))

    rows = bronze.count()
    if rows == 0:
        raise RuntimeError(f"No valid news sentiment rows found at {input_path}")

    write_partitioned_parquet(bronze, output_path, "ingest_date", incremental)
    scope = f"date={process_date.isoformat()}" if incremental else "full"
    print(f"Bronze news sentiment OK: scope={scope} rows={rows} output={output_path}")
    spark.stop()


if __name__ == "__main__":
    main()
