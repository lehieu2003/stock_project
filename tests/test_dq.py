from __future__ import annotations

from datetime import date
import json
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pandas as pd
import pytest

from stock_project.dq import runner
from stock_project.dq.runner import record_results, run_raw_contract_dq, run_silver_dq
from stock_project.warehouse_ops import duckdb as duckdb_ops
from test_duckdb_warehouse_load import PagedFakeS3Client

DAY = date(2025, 6, 3)


def _candles(**overrides) -> dict:
    row = {
        "ticker": "AAPL",
        "open": 100.0,
        "high": 110.0,
        "low": 90.0,
        "close": 105.0,
        "volume": 1000,
        "source_file": "s3a://stock-lake/raw/polygon/ohlcv/date=2025-06-03/ohlcv_aapl_1.json",
        "silver_loaded_at": pd.Timestamp("2025-06-04T06:00:00"),
    }
    row.update(overrides)
    return row


def _config(tmp_path: Path, monkeypatch, objects: dict[str, Path]) -> SimpleNamespace:
    monkeypatch.setattr(duckdb_ops, "_s3_client", lambda _: PagedFakeS3Client(objects, page_size=100))
    return SimpleNamespace(
        duckdb_path=tmp_path / "warehouse.duckdb",
        minio_bucket="stock-lake",
        local_data_lake_path=tmp_path / "lake",
    )


def _ohlcv_partition(tmp_path: Path, rows: list[dict], day: date = DAY, name: str = "part") -> dict[str, Path]:
    path = tmp_path / f"{name}.parquet"
    pd.DataFrame(rows).to_parquet(path, index=False)
    return {f"silver/polygon/ohlcv/trading_date={day.isoformat()}/part-0.parquet": path}


def _statuses(report) -> dict[str, str]:
    return {result.check_name: result.status for result in report.results}


def test_clean_ohlcv_partition_passes_and_is_recorded(tmp_path, monkeypatch):
    objects = _ohlcv_partition(tmp_path, [_candles(), _candles(ticker="MSFT")])
    config = _config(tmp_path, monkeypatch, objects)

    report = run_silver_dq(config, "ohlcv", DAY)

    assert report.ok, report.summary()
    assert set(_statuses(report).values()) == {"pass"}
    with duckdb.connect(str(config.duckdb_path)) as conn:
        recorded = conn.execute(
            "SELECT count(*), min(dataset), min(partition) FROM dq_results WHERE passed"
        ).fetchone()
    assert recorded == (len(report.results), "silver_ohlcv", "trading_date=2025-06-03")


def test_bad_ohlcv_partition_fails_the_right_checks(tmp_path, monkeypatch):
    rows = [
        _candles(),
        _candles(),  # duplicate ticker/date
        _candles(ticker="MSFT", high=80.0),  # high < low
        _candles(ticker=None),  # null key
        _candles(ticker="NVDA", open=10.0, close=20.0, low=5.0, high=25.0),  # +100% move -> warning
    ]
    config = _config(tmp_path, monkeypatch, _ohlcv_partition(tmp_path, rows))

    report = run_silver_dq(config, "ohlcv", DAY, record=False)
    statuses = _statuses(report)

    assert not report.ok
    assert statuses["duplicate_ticker_date"] == "fail"
    assert statuses["invalid_price_range"] == "fail"
    assert statuses["null_required_fields"] == "fail"
    assert statuses["extreme_intraday_moves"] == "warn"
    assert statuses["rows_outside_partition"] == "pass"
    assert "FAIL duplicate_ticker_date" in report.summary()


def test_schema_contract_flags_missing_changed_and_new_columns(tmp_path, monkeypatch):
    rows = [_candles(volume="1000", vendor_flag="x")]  # volume becomes VARCHAR, new column added
    for row in rows:
        row.pop("source_file")
    config = _config(tmp_path, monkeypatch, _ohlcv_partition(tmp_path, rows))

    report = run_silver_dq(config, "ohlcv", DAY, record=False)
    by_name = {result.check_name: result for result in report.results}

    assert by_name["schema_missing_columns"].status == "fail"
    assert by_name["schema_missing_columns"].details == "source_file"
    assert by_name["schema_type_changes"].status == "fail"
    assert "volume: VARCHAR" in by_name["schema_type_changes"].details
    assert by_name["schema_new_columns"].status == "warn"
    assert by_name["schema_new_columns"].details == "vendor_flag"


def test_missing_partition_is_an_error(tmp_path, monkeypatch):
    config = _config(tmp_path, monkeypatch, {})

    report = run_silver_dq(config, "ohlcv", DAY, record=False)

    assert not report.ok
    assert report.errors[0].check_name == "row_count"
    assert "trading_date=2025-06-03" in report.errors[0].details


def test_row_count_drop_against_history_is_a_warning(tmp_path, monkeypatch):
    config = _config(tmp_path, monkeypatch, _ohlcv_partition(tmp_path, [_candles()]))
    for day in (date(2025, 5, 29), date(2025, 5, 30), date(2025, 6, 2)):
        history = runner.DQReport(run_id="seed", dataset="silver_ohlcv", partition=f"trading_date={day}")
        history.results.append(
            runner.CheckResult("silver_ohlcv", history.partition, "row_count", "volume", "error", True, 100.0, 1, ">=")
        )
        record_results(config.duckdb_path, history)

    report = run_silver_dq(config, "ohlcv", DAY, record=False)
    drop = next(r for r in report.results if r.check_name == "row_count_vs_history")

    assert report.ok  # a warning does not stop the pipeline
    assert drop.status == "warn"
    assert drop.threshold == 50.0
    assert "100.0 rows over 3 partitions" in drop.details


def _news(**overrides) -> dict:
    row = {
        "news_hash": "h1",
        "title": "Apple rally",
        "url": "https://example.com/a",
        "time_published": pd.Timestamp("2025-06-03T21:28:00"),
        "published_date": date(2025, 6, 3),
        "authors": "A",
        "summary": "s",
        "source": "S",
        "source_domain": "example.com",
        "source_file": "s3a://stock-lake/raw/alpha_vantage/news_sentiment/time_from=20250603/n.json",
        "overall_sentiment_score": 0.2,
        "overall_sentiment_label": "Somewhat-Bullish",
        "topics": [{"topic_name": "technology", "relevance_score": 0.9}],
        "ticker_sentiment": [
            {"ticker": "AAPL", "relevance_score": 0.8, "ticker_sentiment_score": 0.4, "ticker_sentiment_label": "Bullish"}
        ],
        "silver_loaded_at": pd.Timestamp("2025-06-04T06:00:00"),
    }
    row.update(overrides)
    return row


def test_news_suite_checks_labels_and_nested_relevance(tmp_path, monkeypatch):
    path = tmp_path / "news.parquet"
    bad_ticker = [{"ticker": "MSFT", "relevance_score": 1.7, "ticker_sentiment_score": 0.1, "ticker_sentiment_label": "Neutral"}]
    pd.DataFrame(
        [_news(), _news(news_hash="h2", overall_sentiment_label="Very Bullish", ticker_sentiment=bad_ticker)]
    ).to_parquet(path, index=False)
    config = _config(
        tmp_path, monkeypatch, {"silver/alpha_vantage/news_sentiment/ingest_date=2025-06-03/part-0.parquet": path}
    )

    report = run_silver_dq(config, "news", DAY, record=False)
    statuses = _statuses(report)

    assert statuses["schema_missing_columns"] == "pass"
    assert statuses["schema_type_changes"] == "pass"
    assert statuses["schema_new_columns"] == "pass"
    assert statuses["duplicate_news_hash"] == "pass"
    assert statuses["unknown_sentiment_label"] == "fail"
    assert statuses["ticker_relevance_out_of_range"] == "fail"


def _write_raw(lake: Path, relative: str, payload) -> None:
    path = lake / "raw" / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_raw_contracts_catch_rate_limit_bodies_and_new_fields(tmp_path):
    lake = tmp_path / "lake"
    _write_raw(
        lake,
        "polygon/ohlcv/date=2025-06-03/ohlcv_aapl_1.json",
        {"status": "OK", "from": "2025-06-03", "symbol": "AAPL", "open": 1, "high": 2, "low": 1, "close": 2,
         "volume": 10, "preMarket": 1, "vwap": 1.5},
    )
    _write_raw(
        lake,
        "alpha_vantage/news_sentiment/time_from=20250603/news_1.json",
        {"Information": "API rate limit reached"},
    )
    config = SimpleNamespace(duckdb_path=tmp_path / "warehouse.duckdb", local_data_lake_path=lake)

    reports = {report.dataset: report for report in run_raw_contract_dq(config, DAY)}

    ohlcv = _statuses(reports["raw_ohlcv"])
    assert reports["raw_ohlcv"].ok
    assert ohlcv["raw_missing_required_fields"] == "pass"
    assert ohlcv["raw_new_fields"] == "warn"
    news = {r.check_name: r for r in reports["raw_news"].results}
    assert not reports["raw_news"].ok
    assert news["raw_missing_required_fields"].status == "fail"
    assert "feed (got: Information)" in news["raw_missing_required_fields"].details


@pytest.mark.parametrize("dataset", ["prices", ""])
def test_unknown_dataset_is_rejected(dataset):
    from stock_project.dq.suites import silver_suite

    with pytest.raises(ValueError):
        silver_suite(dataset, None)
