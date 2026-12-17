"""Write deterministic sample raw payloads shaped like the Polygon and Alpha Vantage APIs.

Used by CI (scripts/ci_e2e.sh) to run the whole pipeline without API keys, and
handy for local demos. Files go through LocalRawStore, so the layout is exactly
what `ingest-ohlcv` / `ingest-news` produce.

    python scripts/generate_sample_raw.py --start 2025-06-02 --days 5 --tickers AAPL,MSFT,NVDA
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import random

from stock_project.spark_ops.incremental import news_raw_partition, ohlcv_raw_partition
from stock_project.storage.raw_store import LocalRawStore

TOPICS = ["Technology", "Earnings", "Financial Markets", "Economy - Monetary", "Manufacturing"]
SOURCES = [("Reuters", "reuters.com"), ("Bloomberg", "bloomberg.com"), ("Benzinga", "benzinga.com")]


def label(score: float) -> str:
    if score <= -0.35:
        return "Bearish"
    if score <= -0.15:
        return "Somewhat-Bearish"
    if score < 0.15:
        return "Neutral"
    if score < 0.35:
        return "Somewhat-Bullish"
    return "Bullish"


def trading_days(start: date, days: int) -> list[date]:
    result, current = [], start
    while len(result) < days:
        if current.weekday() < 5:
            result.append(current)
        current += timedelta(days=1)
    return result


def ohlcv_payload(rng: random.Random, ticker: str, day: date, previous_close: float, spike: bool) -> dict:
    open_ = round(previous_close * (1 + rng.uniform(-0.01, 0.01)), 2)
    close = round(open_ * (1 + rng.uniform(-0.03, 0.03)), 2)
    high = round(max(open_, close) * (1 + rng.uniform(0, 0.01)), 2)
    low = round(min(open_, close) * (1 - rng.uniform(0, 0.01)), 2)
    volume = rng.randint(40_000_000, 60_000_000) * (4 if spike else 1)
    return {
        "status": "OK", "from": day.isoformat(), "symbol": ticker, "open": open_, "high": high, "low": low,
        "close": close, "volume": volume, "afterHours": close, "preMarket": open_,
    }


def news_payload(rng: random.Random, day: date, tickers: list[str], articles: int) -> dict:
    feed = []
    for n in range(articles):
        mentioned = rng.sample(tickers, k=rng.randint(1, len(tickers)))
        overall = round(rng.uniform(-0.5, 0.6), 6)
        source, domain = SOURCES[n % len(SOURCES)]
        published = datetime(day.year, day.month, day.day, 8 + n, 15, tzinfo=timezone.utc)
        feed.append({
            "title": f"Sample market story {day.isoformat()} #{n + 1}",
            "url": f"https://example.com/news/{day:%Y%m%d}/{n + 1}",
            "time_published": published.strftime("%Y%m%dT%H%M%S"),
            "authors": [f"Reporter {n % 3 + 1}"],
            "summary": f"Synthetic article about {', '.join(mentioned)} for pipeline tests.",
            "banner_image": None,
            "source": source,
            "category_within_source": "Markets",
            "source_domain": domain,
            "topics": [{"topic": topic, "relevance_score": f"{rng.uniform(0.2, 1):.6f}"}
                       for topic in rng.sample(TOPICS, k=2)],
            "overall_sentiment_score": overall,
            "overall_sentiment_label": label(overall),
            "ticker_sentiment": [
                {"ticker": ticker, "relevance_score": f"{rng.uniform(0.1, 1):.6f}",
                 "ticker_sentiment_score": f"{(score := rng.uniform(-0.5, 0.6)):.6f}",
                 "ticker_sentiment_label": label(score)}
                for ticker in mentioned
            ],
        })
    return {"items": str(len(feed)), "sentiment_score_definition": "x <= -0.35: Bearish; ...",
            "relevance_score_definition": "0 < x <= 1", "feed": feed}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", default="data_lake")
    parser.add_argument("--start", default="2025-06-02")
    parser.add_argument("--days", type=int, default=5)
    parser.add_argument("--tickers", default="AAPL,MSFT,NVDA")
    parser.add_argument("--articles", type=int, default=4, help="News articles per day")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args(argv)

    rng = random.Random(args.seed)
    tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()]
    store = LocalRawStore(Path(args.lake))
    closes = {ticker: 100.0 + 50 * i for i, ticker in enumerate(tickers)}
    days = trading_days(date.fromisoformat(args.start), args.days)
    for index, day in enumerate(days):
        for ticker in tickers:
            # one volume spike on the last day gives mart_abnormal_volume a row
            payload = ohlcv_payload(rng, ticker, day, closes[ticker], spike=index == len(days) - 1 and ticker == tickers[0])
            closes[ticker] = payload["close"]
            store.write_json("polygon", "ohlcv", payload, ohlcv_raw_partition(day), f"ohlcv_{ticker.lower()}_sample")
        store.write_json("alpha_vantage", "news_sentiment", news_payload(rng, day, tickers, args.articles),
                         news_raw_partition(day), "news_sentiment_sample")
    print(" ".join(day.isoformat() for day in days))


if __name__ == "__main__":
    main()
