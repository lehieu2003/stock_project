from __future__ import annotations

from pathlib import Path


def test_airflow_dag_orchestrates_minio_spark_and_duckdb_steps():
    dag = Path("dags/stock_elt_dag.py").read_text(encoding="utf-8")

    assert 'dag_id="stock_elt_daily"' in dag
    assert "sync-raw-to-object-store" in dag
    assert 'scripts/spark_bronze_ohlcv.py' in dag
    assert 'scripts/spark_silver_ohlcv.py' in dag
    assert "load-warehouse-ohlcv" in dag
    assert "refresh-marts" in dag
    assert "docker.from_env()" in dag
    assert (
        "sync_raw_to_minio() >> run_bronze_ohlcv() >> run_silver_ohlcv() "
        ">> load_duckdb_warehouse() >> refresh_duckdb_marts()"
    ) in dag
