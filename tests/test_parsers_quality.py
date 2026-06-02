from __future__ import annotations

from stock_project.processing.parsers import parse_company, parse_polygon_daily_ohlcv, stable_news_id
from stock_project.processing.quality import validate_candle, validate_sentiment_score


def test_parse_company_normalizes_ticker():
    record = parse_company({"ticker": " aapl ", "name": "Apple Inc.", "isDelisted": False})

    assert record.ticker == "AAPL"
    assert record.name == "Apple Inc."


def test_parse_polygon_daily_ohlcv_and_quality_passes():
    record = parse_polygon_daily_ohlcv(
        {
            "symbol": "MSFT",
            "from": "2024-01-02",
            "open": 100,
            "high": 110,
            "low": 90,
            "close": 105,
            "volume": 12345,
        }
    )

    assert record.ticker == "MSFT"
    assert validate_candle(record) == []


def test_quality_rejects_bad_candle_range():
    record = parse_polygon_daily_ohlcv(
        {
            "symbol": "MSFT",
            "from": "2024-01-02",
            "open": 100,
            "high": 80,
            "low": 90,
            "close": 105,
            "volume": 12345,
        }
    )

    issues = validate_candle(record)

    assert any(issue.field == "high" for issue in issues)


def test_sentiment_range_validation():
    assert validate_sentiment_score(0.5) == []
    assert validate_sentiment_score(2.0)


def test_stable_news_id_is_deterministic():
    assert stable_news_id("https://example.com/a", "Title") == stable_news_id(
        " HTTPS://EXAMPLE.COM/A ",
        " title ",
    )
