from __future__ import annotations

from pathlib import Path


def test_airflow_dag_orchestrates_minio_spark_and_duckdb_steps():
    dag = Path("dags/stock_elt_dag.py").read_text(encoding="utf-8")

    assert 'dag_id="stock_elt_daily"' in dag
    assert 'dag_id="stock_source_monthly"' in dag
    assert "AIRFLOW_COMMAND_TIMEOUT_SECONDS" in dag
    assert "AIRFLOW_ENABLE_LIVE_INGESTION" in dag
    assert "AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION" in dag
    assert "ingest-live" not in dag
    assert "ingest-ohlcv" in dag
    assert "ingest-news" in dag
    assert "ingest-market-status" in dag
    assert "ingest-companies" in dag
    assert "sync-raw-to-object-store" in dag
    assert 'scripts/spark_bronze_ohlcv.py' in dag
    assert 'scripts/spark_silver_ohlcv.py' in dag
    assert 'scripts/spark_bronze_news_sentiment.py' in dag
    assert 'scripts/spark_silver_news_sentiment.py' in dag
    assert "load-warehouse-ohlcv" in dag
    assert "load-warehouse-news" in dag
    assert "refresh-marts" in dag
    assert "validate-warehouse" in dag
    assert "docker.from_env()" in dag
    assert "raw_synced >> run_bronze_ohlcv() >> run_silver_ohlcv() >> ohlcv_loaded" in dag
    assert "raw_synced >> run_bronze_news_sentiment() >> run_silver_news_sentiment() >> news_loaded" in dag
    assert "[ohlcv_loaded, news_loaded] >> marts_refreshed >> validate_duckdb_warehouse()" in dag
    assert "ingest_companies_to_source() >> ingest_market_status_to_source()" in dag
