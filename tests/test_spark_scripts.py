from __future__ import annotations

from pathlib import Path


def test_bronze_ohlcv_script_uses_minio_paths_and_partitioned_parquet():
    script = Path("scripts/spark_bronze_ohlcv.py").read_text(encoding="utf-8")

    assert 's3a_path("raw", "polygon", "ohlcv", "*", "*.json")' in script
    assert 's3a_path("bronze", "polygon", "ohlcv")' in script
    assert "_first_existing_column(raw.columns, \"symbol\", \"ticker\")" in script
    assert '.partitionBy("trading_date").parquet(output_path)' in script


def test_silver_ohlcv_script_cleans_deduplicates_and_writes_partitioned_parquet():
    script = Path("scripts/spark_silver_ohlcv.py").read_text(encoding="utf-8")

    assert 's3a_path("bronze", "polygon", "ohlcv")' in script
    assert 's3a_path("silver", "polygon", "ohlcv")' in script
    assert 'Window.partitionBy("ticker", "trading_date")' in script
    assert 'F.col("high") >= F.col("low")' in script
    assert 'F.col("open").between(F.col("low"), F.col("high"))' in script
    assert '.partitionBy("trading_date").parquet(output_path)' in script
