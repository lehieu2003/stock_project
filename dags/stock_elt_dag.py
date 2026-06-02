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
        def ingest_ohlcv() -> str:
            return "TODO: call python -m stock_project.cli ingest-ohlcv"

        @task
        def ingest_news() -> str:
            return "TODO: call python -m stock_project.cli ingest-news"

        @task
        def transform_silver() -> str:
            return "TODO: run Spark Bronze/Silver transform"

        @task
        def load_warehouse() -> str:
            return "TODO: load curated Parquet into DuckDB"

        [ingest_ohlcv(), ingest_news()] >> transform_silver() >> load_warehouse()

    stock_elt_daily()
