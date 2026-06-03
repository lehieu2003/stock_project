from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from stock_project.spark_ops.minio import configure_minio_s3a, s3a_path


def main() -> None:
    input_path = os.environ.get(
        "BRONZE_NEWS_INPUT_PATH",
        s3a_path("raw", "alpha_vantage", "news_sentiment", "*", "*.json"),
    )
    output_path = os.environ.get(
        "BRONZE_NEWS_OUTPUT_PATH",
        s3a_path("bronze", "alpha_vantage", "news_sentiment"),
    )

    spark = configure_minio_s3a(SparkSession.builder.appName("stock-project-bronze-news")).getOrCreate()

    raw = spark.read.option("multiLine", "true").json(input_path)
    article = F.explode_outer(F.col("feed")).alias("article")
    bronze = (
        raw.select(article)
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
            F.current_timestamp().alias("bronze_loaded_at"),
        )
        .where(F.col("title").isNotNull())
        .where(F.col("url").isNotNull())
    )

    rows = bronze.count()
    if rows == 0:
        raise RuntimeError(f"No valid news sentiment rows found at {input_path}")

    bronze.write.mode("overwrite").parquet(output_path)
    print(f"Bronze news sentiment OK: rows={rows} output={output_path}")
    spark.stop()


if __name__ == "__main__":
    main()
