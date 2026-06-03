from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from stock_project.spark_ops.minio import configure_minio_s3a, s3a_path


def main() -> None:
    input_path = os.environ.get(
        "SILVER_NEWS_INPUT_PATH",
        s3a_path("bronze", "alpha_vantage", "news_sentiment"),
    )
    output_path = os.environ.get(
        "SILVER_NEWS_OUTPUT_PATH",
        s3a_path("silver", "alpha_vantage", "news_sentiment"),
    )

    spark = configure_minio_s3a(SparkSession.builder.appName("stock-project-silver-news")).getOrCreate()

    bronze = spark.read.parquet(input_path)
    cleaned = (
        bronze.select(
            F.sha2(
                F.concat_ws(
                    "|",
                    F.lower(F.trim(F.col("url"))),
                    F.lower(F.trim(F.col("title"))),
                ),
                256,
            ).alias("news_hash"),
            F.trim(F.col("title")).alias("title"),
            F.trim(F.col("url")).alias("url"),
            F.to_timestamp(F.col("time_published_raw"), "yyyyMMdd'T'HHmmss").alias("time_published"),
            F.concat_ws(", ", F.col("authors")).alias("authors"),
            F.col("summary").alias("summary"),
            F.col("source").alias("source"),
            F.col("source_domain").alias("source_domain"),
            F.col("overall_sentiment_score").cast("double").alias("overall_sentiment_score"),
            F.col("overall_sentiment_label").alias("overall_sentiment_label"),
            F.transform(
                F.col("topics"),
                lambda topic: F.struct(
                    topic["topic"].alias("topic_name"),
                    topic["relevance_score"].cast("double").alias("relevance_score"),
                ),
            ).alias("topics"),
            F.transform(
                F.col("ticker_sentiment"),
                lambda ticker: F.struct(
                    F.upper(F.trim(ticker["ticker"])).alias("ticker"),
                    ticker["relevance_score"].cast("double").alias("relevance_score"),
                    ticker["ticker_sentiment_score"].cast("double").alias("ticker_sentiment_score"),
                    ticker["ticker_sentiment_label"].alias("ticker_sentiment_label"),
                ),
            ).alias("ticker_sentiment"),
            F.col("bronze_loaded_at").alias("bronze_loaded_at"),
            F.current_timestamp().alias("silver_loaded_at"),
        )
        .where(F.col("news_hash").isNotNull())
        .where(F.col("title").isNotNull() & (F.length(F.col("title")) > 0))
        .where(F.col("url").isNotNull() & (F.length(F.col("url")) > 0))
    )

    window = Window.partitionBy("news_hash").orderBy(F.col("bronze_loaded_at").desc_nulls_last())
    silver = (
        cleaned.withColumn("row_number", F.row_number().over(window))
        .where(F.col("row_number") == 1)
        .drop("row_number", "bronze_loaded_at")
        .withColumn("published_date", F.to_date(F.col("time_published")))
    )

    rows = silver.count()
    if rows == 0:
        raise RuntimeError(f"No valid silver news sentiment rows found at {input_path}")

    silver.write.mode("overwrite").partitionBy("published_date").parquet(output_path)
    print(f"Silver news sentiment OK: rows={rows} output={output_path}")
    spark.stop()


if __name__ == "__main__":
    main()
