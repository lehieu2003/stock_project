"""Check suites and schema contracts per dataset."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from stock_project.dq.checks import ERROR, WARN, MetricCheck

SENTIMENT_LABELS = ("Bearish", "Somewhat-Bearish", "Neutral", "Somewhat-Bullish", "Bullish")


@dataclass(frozen=True)
class SilverSuite:
    dataset: str
    silver_prefix: str
    partition_column: str
    contract: dict[str, str]
    checks: tuple[MetricCheck, ...]
    partition_checks: tuple[MetricCheck, ...] = ()  # only when validating a single date


def _ohlcv_suite(process_date: date | None) -> SilverSuite:
    day = process_date.isoformat() if process_date else None
    return SilverSuite(
        dataset="silver_ohlcv",
        silver_prefix="silver/polygon/ohlcv/",
        partition_column="trading_date",
        contract={
            "ticker": "VARCHAR",
            "trading_date": "DATE",
            "open": "DOUBLE",
            "high": "DOUBLE",
            "low": "DOUBLE",
            "close": "DOUBLE",
            "volume": "BIGINT",
            "source_file": "VARCHAR",
            "silver_loaded_at": "TIMESTAMP",
        },
        checks=(
            MetricCheck("row_count", "volume", "SELECT count(*) FROM batch", ">=", 1,
                        description="partition is empty"),
            MetricCheck("null_required_fields", "completeness",
                        "SELECT count(*) FROM batch WHERE ticker IS NULL OR trading_date IS NULL OR open IS NULL "
                        "OR high IS NULL OR low IS NULL OR close IS NULL OR volume IS NULL", "==", 0),
            MetricCheck("duplicate_ticker_date", "uniqueness",
                        "SELECT count(*) - count(DISTINCT (ticker, trading_date)) FROM batch", "==", 0),
            MetricCheck("invalid_price_range", "validity",
                        "SELECT count(*) FROM batch WHERE low < 0 OR high < low OR open NOT BETWEEN low AND high "
                        "OR close NOT BETWEEN low AND high OR volume < 0", "==", 0),
            MetricCheck("zero_volume_ratio", "validity",
                        "SELECT coalesce(avg(CASE WHEN volume = 0 THEN 1 ELSE 0 END), 0) FROM batch", "<=", 0.1,
                        severity=WARN, description="many tickers traded zero volume"),
            MetricCheck("extreme_intraday_moves", "validity",
                        "SELECT count(*) FROM batch WHERE open > 0 AND abs(close - open) / open > 0.5", "==", 0,
                        severity=WARN, description="close moved >50% from open; check for splits or bad ticks"),
        ),
        partition_checks=(
            MetricCheck("rows_outside_partition", "consistency",
                        f"SELECT count(*) FROM batch WHERE trading_date <> DATE '{day}'", "==", 0),
        ) if day else (),
    )


def _news_suite(process_date: date | None) -> SilverSuite:
    day = process_date.isoformat() if process_date else None
    labels = ", ".join(f"'{label}'" for label in SENTIMENT_LABELS)
    return SilverSuite(
        dataset="silver_news",
        silver_prefix="silver/alpha_vantage/news_sentiment/",
        partition_column="ingest_date",
        contract={
            "news_hash": "VARCHAR",
            "title": "VARCHAR",
            "url": "VARCHAR",
            "time_published": "TIMESTAMP",
            "published_date": "DATE",
            "authors": "VARCHAR",
            "summary": "VARCHAR",
            "source": "VARCHAR",
            "source_domain": "VARCHAR",
            "source_file": "VARCHAR",
            "overall_sentiment_score": "DOUBLE",
            "overall_sentiment_label": "VARCHAR",
            "topics": "STRUCT",
            "ticker_sentiment": "STRUCT",
            "ingest_date": "DATE",
            "silver_loaded_at": "TIMESTAMP",
        },
        checks=(
            MetricCheck("row_count", "volume", "SELECT count(*) FROM batch", ">=", 1,
                        description="partition is empty"),
            MetricCheck("null_required_fields", "completeness",
                        "SELECT count(*) FROM batch WHERE news_hash IS NULL OR title IS NULL OR url IS NULL", "==", 0),
            MetricCheck("duplicate_news_hash", "uniqueness",
                        "SELECT count(*) - count(DISTINCT news_hash) FROM batch", "==", 0),
            MetricCheck("sentiment_score_out_of_range", "validity",
                        "SELECT count(*) FROM batch WHERE overall_sentiment_score NOT BETWEEN -1 AND 1", "==", 0),
            MetricCheck("unknown_sentiment_label", "validity",
                        f"SELECT count(*) FROM batch WHERE overall_sentiment_label NOT IN ({labels})", "==", 0),
            MetricCheck("ticker_relevance_out_of_range", "validity",
                        "SELECT count(*) FROM (SELECT unnest(ticker_sentiment) AS t FROM batch) "
                        "WHERE t.relevance_score NOT BETWEEN 0 AND 1", "==", 0),
            MetricCheck("time_published_null_ratio", "completeness",
                        "SELECT coalesce(avg(CASE WHEN time_published IS NULL THEN 1 ELSE 0 END), 0) FROM batch",
                        "<=", 0.05, severity=WARN),
            MetricCheck("articles_without_tickers_ratio", "completeness",
                        "SELECT coalesce(avg(CASE WHEN len(ticker_sentiment) = 0 OR ticker_sentiment IS NULL "
                        "THEN 1 ELSE 0 END), 0) FROM batch", "<=", 0.5, severity=WARN),
        ),
        partition_checks=(
            MetricCheck("rows_outside_partition", "consistency",
                        f"SELECT count(*) FROM batch WHERE ingest_date <> DATE '{day}'", "==", 0),
        ) if day else (),
    )


def silver_suite(dataset: str, process_date: date | None) -> SilverSuite:
    builders = {"ohlcv": _ohlcv_suite, "news": _news_suite}
    if dataset not in builders:
        raise ValueError(f"Unknown DQ dataset {dataset!r}; expected one of {', '.join(builders)}")
    return builders[dataset](process_date)


# Raw API payload contracts. Required keys missing -> error (the parser would drop or
# break the data, or the provider returned an error/rate-limit body). Keys outside
# required+optional -> warning: the provider evolved its schema and we may want them.
@dataclass(frozen=True)
class RawContract:
    dataset: str
    required: frozenset[str]
    optional: frozenset[str]
    record_path: str | None = None  # key holding a list of records; None = the payload itself


RAW_CONTRACTS = {
    "polygon/ohlcv": RawContract(
        dataset="raw_ohlcv",
        required=frozenset({"status", "from", "symbol", "open", "high", "low", "close", "volume"}),
        optional=frozenset({"afterHours", "preMarket", "otc"}),
    ),
    "alpha_vantage/news_sentiment": RawContract(
        dataset="raw_news",
        required=frozenset({"title", "url", "time_published", "summary", "source",
                            "overall_sentiment_score", "overall_sentiment_label", "topics", "ticker_sentiment"}),
        optional=frozenset({"authors", "banner_image", "category_within_source", "source_domain"}),
        record_path="feed",
    ),
}
