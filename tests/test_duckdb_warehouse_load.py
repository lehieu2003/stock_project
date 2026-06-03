from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import duckdb
import pandas as pd
import json

from stock_project.warehouse_ops import duckdb as duckdb_ops
from stock_project.warehouse_ops.duckdb import (
    export_marts,
    load_silver_news,
    load_silver_ohlcv,
    refresh_marts,
    validate_warehouse,
)


class FakeS3Client:
    def __init__(self, source_parquet, key_suffix: str = "trading_date=2025-06-03/part-00000.parquet") -> None:
        self.source_parquet = source_parquet
        self.key_suffix = key_suffix

    def list_objects_v2(self, Bucket: str, Prefix: str):
        return {
            "Contents": [
                {
                    "Key": f"{Prefix}{self.key_suffix}",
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


def test_export_marts_writes_dashboard_json_files(tmp_path, monkeypatch):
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
    refresh_marts(config.duckdb_path, Path("sql/marts.sql"))

    result = export_marts(config.duckdb_path, tmp_path / "dashboard" / "data")
    price_trends = json.loads((tmp_path / "dashboard" / "data" / "price_trends.json").read_text())

    assert result.rows["mart_price_trends"] == 1
    assert result.files["mart_topic_sentiment"].name == "topic_sentiment.json"
    assert (tmp_path / "dashboard" / "data" / "ticker_sentiment.json").exists()
    assert price_trends[0]["ticker"] == "AAPL"
    assert price_trends[0]["daily_direction"] == "up"


def test_load_silver_news_populates_news_dimensions_facts_and_marts(tmp_path, monkeypatch):
    source_parquet = tmp_path / "silver_news.parquet"
    pd.DataFrame(
        [
            {
                "news_hash": "hash-1",
                "title": "Apple rally",
                "url": "https://example.com/apple-rally",
                "time_published": pd.Timestamp("2026-06-02T21:28:00"),
                "authors": "MarketBeat",
                "summary": "Apple shares moved higher.",
                "source": "MarketBeat",
                "source_domain": "marketbeat.com",
                "overall_sentiment_score": 0.2,
                "overall_sentiment_label": "Somewhat-Bullish",
                "topics": [{"topic_name": "technology", "relevance_score": 0.9}],
                "ticker_sentiment": [
                    {
                        "ticker": "AAPL",
                        "relevance_score": 1.0,
                        "ticker_sentiment_score": 0.5,
                        "ticker_sentiment_label": "Bullish",
                    }
                ],
                "silver_loaded_at": pd.Timestamp("2026-06-03T00:00:00"),
            }
        ]
    ).to_parquet(source_parquet, index=False)
    config = SimpleNamespace(
        duckdb_path=tmp_path / "warehouse.duckdb",
        minio_bucket="stock-lake",
    )

    monkeypatch.setattr(
        duckdb_ops,
        "_s3_client",
        lambda _: FakeS3Client(source_parquet, key_suffix="published_date=2026-06-02/part-00000.parquet"),
    )

    result = load_silver_news(config, schema_sql_path=Path("sql/warehouse_schema.sql"))  # type: ignore[arg-type]
    marts = refresh_marts(config.duckdb_path, Path("sql/marts.sql"))
    validation = validate_warehouse(
        config.duckdb_path,
        {
            "dim_news": 1,
            "fact_news_topics": 1,
            "fact_news_companies": 1,
            "mart_ticker_sentiment": 1,
            "mart_topic_sentiment": 1,
        },
    )

    with duckdb.connect(str(config.duckdb_path)) as conn:
        news = conn.execute("SELECT count(*) FROM dim_news").fetchone()[0]
        topics = conn.execute("SELECT count(*) FROM fact_news_topics").fetchone()[0]
        companies = conn.execute("SELECT count(*) FROM fact_news_companies").fetchone()[0]

    assert result.rows == 1
    assert news == 1
    assert topics == 1
    assert companies == 1
    assert marts.marts["mart_ticker_sentiment"] == 1
    assert marts.marts["mart_topic_sentiment"] == 1
    assert validation.ok
    assert validation.counts["dim_news"] == 1


def test_validate_warehouse_reports_missing_or_low_count_relations(tmp_path):
    warehouse = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(warehouse)) as conn:
        conn.execute("CREATE TABLE fact_candles (id INTEGER)")

    result = validate_warehouse(
        warehouse,
        {
            "fact_candles": 1,
            "dim_news": 1,
        },
    )

    assert not result.ok
    assert result.counts["fact_candles"] == 0
    assert result.counts["dim_news"] == 0
    assert "fact_candles has 0 rows, expected at least 1" in result.failures
    assert "dim_news is missing" in result.failures
