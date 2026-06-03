from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import duckdb
import pandas as pd

from stock_project.warehouse_ops import duckdb as duckdb_ops
from stock_project.warehouse_ops.duckdb import load_silver_ohlcv, refresh_marts


class FakeS3Client:
    def __init__(self, source_parquet) -> None:
        self.source_parquet = source_parquet

    def list_objects_v2(self, Bucket: str, Prefix: str):
        return {
            "Contents": [
                {
                    "Key": f"{Prefix}trading_date=2025-06-03/part-00000.parquet",
                }
            ]
        }

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        target = Path(filename)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(self.source_parquet.read_bytes())


def test_load_silver_ohlcv_populates_duckdb_dimensions_and_fact(tmp_path, monkeypatch):
    source_parquet = tmp_path / "silver.parquet"
    pd.DataFrame(
        [
            {
                "ticker": "AAPL",
                "open": 201.35,
                "high": 203.77,
                "low": 200.955,
                "close": 203.27,
                "volume": 46381567,
                "silver_loaded_at": pd.Timestamp("2026-06-02T00:00:00"),
            }
        ]
    ).to_parquet(source_parquet, index=False)
    config = SimpleNamespace(
        duckdb_path=tmp_path / "warehouse.duckdb",
        minio_bucket="stock-lake",
    )

    monkeypatch.setattr(duckdb_ops, "_s3_client", lambda _: FakeS3Client(source_parquet))

    result = load_silver_ohlcv(config, schema_sql_path=Path("sql/warehouse_schema.sql"))  # type: ignore[arg-type]

    with duckdb.connect(str(config.duckdb_path)) as conn:
        candles = conn.execute("SELECT count(*) FROM fact_candles").fetchone()[0]
        ticker = conn.execute("SELECT ticker FROM dim_companies").fetchone()[0]
        date_value = conn.execute("SELECT date_value FROM dim_times").fetchone()[0]

    assert result.rows == 1
    assert candles == 1
    assert ticker == "AAPL"
    assert str(date_value) == "2025-06-03"


def test_refresh_marts_creates_gold_views_from_warehouse(tmp_path, monkeypatch):
    source_parquet = tmp_path / "silver.parquet"
    pd.DataFrame(
        [
            {
                "ticker": "AAPL",
                "open": 201.35,
                "high": 203.77,
                "low": 200.955,
                "close": 203.27,
                "volume": 46381567,
                "silver_loaded_at": pd.Timestamp("2026-06-02T00:00:00"),
            }
        ]
    ).to_parquet(source_parquet, index=False)
    config = SimpleNamespace(
        duckdb_path=tmp_path / "warehouse.duckdb",
        minio_bucket="stock-lake",
    )

    monkeypatch.setattr(duckdb_ops, "_s3_client", lambda _: FakeS3Client(source_parquet))
    load_silver_ohlcv(config, schema_sql_path=Path("sql/warehouse_schema.sql"))  # type: ignore[arg-type]

    result = refresh_marts(config.duckdb_path, Path("sql/marts.sql"))

    assert result.marts["mart_price_trends"] == 1
    assert result.marts["mart_sector_performance"] == 1
