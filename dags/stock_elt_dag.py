from __future__ import annotations

from datetime import datetime

try:
    from airflow.decorators import dag, task
except ImportError:
    dag = None
    task = None


if dag is not None:

    @dag(
        dag_id="stock_elt_daily",
        start_date=datetime(2024, 1, 1),
        schedule="@daily",
        catchup=False,
        tags=["stock", "elt"],
    )
    def stock_elt_daily():
        @task
        def query_companies() -> str:
            return "TODO: call python -m stock_project.cli ingest-companies for NYSE/NASDAQ"

        @task
        def query_regions() -> str:
            return "TODO: call python -m stock_project.cli ingest-market-status"

        @task
        def process_source_data(_raw_sources: list[str]) -> str:
            return "TODO: normalize companies and regions/market status JSON"

        @task
        def load_postgres_source_db(_processed_source_data: str) -> str:
            return "TODO: upsert normalized source records into PostgreSQL 3NF tables"

        @task
        def extract_postgres_changes(_postgres_load_result: str) -> str:
            return "TODO: extract changed source rows from PostgreSQL"

        @task
        def convert_source_changes_to_parquet(_changes: str) -> str:
            return "TODO: convert PostgreSQL changes to Parquet"

        @task
        def ingest_ohlcv() -> str:
            return "TODO: call python -m stock_project.cli ingest-ohlcv"

        @task
        def ingest_news() -> str:
            return "TODO: call python -m stock_project.cli ingest-news"

        @task
        def transform_silver() -> str:
            return "TODO: load Parquet to HDFS, then run Spark transformations"

        @task
        def load_warehouse() -> str:
            return "TODO: load curated Parquet into DuckDB"

        source_changes = convert_source_changes_to_parquet(
            extract_postgres_changes(
                load_postgres_source_db(
                    process_source_data([query_companies(), query_regions()])
                )
            )
        )
        [source_changes, ingest_ohlcv(), ingest_news()] >> transform_silver() >> load_warehouse()

    stock_elt_daily()
