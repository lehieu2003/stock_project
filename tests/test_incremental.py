from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from stock_project.spark_ops.incremental import (
    news_raw_partition,
    ohlcv_raw_partition,
    partition_path,
    resolve_process_date,
    write_partitioned_parquet,
)
from stock_project.storage.object_store import select_raw_files
from stock_project.warehouse_ops.duckdb import SILVER_NEWS_PREFIX, SILVER_OHLCV_PREFIX, silver_partition_prefix


def test_resolve_process_date_prefers_cli_flag_over_env():
    assert resolve_process_date(["--date", "2025-06-03"], env={"PROCESS_DATE": "2024-01-01"}) == date(2025, 6, 3)


def test_resolve_process_date_falls_back_to_env_then_full_rebuild():
    assert resolve_process_date([], env={"PROCESS_DATE": "2024-01-02"}) == date(2024, 1, 2)
    assert resolve_process_date([], env={}) is None
    assert resolve_process_date([], env={"PROCESS_DATE": "  "}) is None


def test_resolve_process_date_rejects_malformed_dates():
    with pytest.raises(ValueError):
        resolve_process_date(["--date", "2025/06/03"], env={})


def test_partition_names_match_raw_ingestion_layout():
    d = date(2025, 6, 3)
    # raw_ingestion.ingest_ohlcv writes date=YYYY-MM-DD; ingest_news writes time_from=<first 8 chars of time_from>.
    assert ohlcv_raw_partition(d) == "date=2025-06-03"
    assert news_raw_partition(d) == f"time_from={'20250603T0600'[:8]}"
    assert partition_path("s3a://stock-lake/bronze/polygon/ohlcv/", "trading_date", d) == (
        "s3a://stock-lake/bronze/polygon/ohlcv/trading_date=2025-06-03"
    )


class _FakeConf:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def set(self, key: str, value: str) -> None:
        self.values[key] = value


class _FakeWriter:
    def __init__(self) -> None:
        self.calls: list[tuple[str, object]] = []

    def mode(self, value):
        self.calls.append(("mode", value))
        return self

    def partitionBy(self, value):
        self.calls.append(("partitionBy", value))
        return self

    def parquet(self, value):
        self.calls.append(("parquet", value))


class _FakeFrame:
    def __init__(self) -> None:
        self.sparkSession = type("Session", (), {"conf": _FakeConf()})()
        self.write = _FakeWriter()


@pytest.mark.parametrize(("incremental", "expected_mode"), [(True, "dynamic"), (False, "static")])
def test_write_partitioned_parquet_uses_dynamic_overwrite_only_when_incremental(incremental, expected_mode):
    frame = _FakeFrame()

    write_partitioned_parquet(frame, "s3a://stock-lake/silver/x", "trading_date", incremental)

    assert frame.sparkSession.conf.values["spark.sql.sources.partitionOverwriteMode"] == expected_mode
    assert frame.write.calls == [
        ("mode", "overwrite"),
        ("partitionBy", "trading_date"),
        ("parquet", "s3a://stock-lake/silver/x"),
    ]


def test_select_raw_files_keeps_only_partitions_for_the_process_date(tmp_path: Path):
    raw = tmp_path / "raw"
    wanted = [
        raw / "polygon/ohlcv/date=2025-06-03/ohlcv_aapl_20250604T060000Z.json",
        raw / "alpha_vantage/news_sentiment/time_from=20250603/news_sentiment_20250604T060000Z.json",
    ]
    skipped = [
        raw / "polygon/ohlcv/date=2025-06-02/ohlcv_aapl_20250603T060000Z.json",
        raw / "alpha_vantage/news_sentiment/time_from=20250602/news_sentiment_20250603T060000Z.json",
        raw / "sec_api/companies/exchange=NASDAQ/companies_nasdaq_20250601T000000Z.json",
    ]
    for path in wanted + skipped:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}", encoding="utf-8")

    assert select_raw_files(raw, date(2025, 6, 3)) == sorted(wanted)
    assert len(select_raw_files(raw, None)) == len(wanted + skipped)


def test_silver_partition_prefix_scopes_object_listing_to_one_date():
    assert silver_partition_prefix(SILVER_OHLCV_PREFIX, "trading_date", None) == "silver/polygon/ohlcv/"
    assert silver_partition_prefix(SILVER_OHLCV_PREFIX, "trading_date", date(2025, 6, 3)) == (
        "silver/polygon/ohlcv/trading_date=2025-06-03/"
    )
    assert silver_partition_prefix(SILVER_NEWS_PREFIX, "ingest_date", date(2025, 6, 3)) == (
        "silver/alpha_vantage/news_sentiment/ingest_date=2025-06-03/"
    )
