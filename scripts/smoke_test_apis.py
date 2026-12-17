from __future__ import annotations

from collections.abc import Callable
from datetime import date
import time
from typing import Any

from stock_project.config import AppConfig
from stock_project.external.api_clients import AlphaVantageClient, PolygonClient, SecApiClient


def main() -> int:
    config = AppConfig.from_env()
    sec = SecApiClient(config.sec_api_key)
    alpha = AlphaVantageClient(config.alpha_vantage_api_key)
    polygon = PolygonClient(config.polygon_api_key)

    checks: list[tuple[str, Callable[[], Any]]] = [
        ("sec_api_companies_nasdaq", lambda: sec.list_companies_by_exchange("NASDAQ")),
        ("alpha_market_status", alpha.market_status),
        (
            "alpha_news_sentiment_aapl",
            lambda: alpha.news_sentiment(
                time_from="20250603T0000",
                time_to="20250604T0000",
                tickers="AAPL",
            ),
        ),
        ("polygon_ohlcv_aapl_2025_06_03", lambda: polygon.daily_ohlcv("AAPL", date(2025, 6, 3))),
    ]

    failures = 0
    for index, (name, check) in enumerate(checks):
        if index:
            time.sleep(1.2)
        try:
            payload = check()
            status = _provider_status(payload)
            if status == "OK":
                print(f"{name}: OK; {_summarize(payload)}")
            else:
                failures += 1
                print(f"{name}: FAIL; {status}; {_summarize(payload)}")
        except Exception as exc:
            failures += 1
            print(f"{name}: FAIL; {exc}")
    return 1 if failures else 0


def _summarize(payload: Any) -> str:
    if isinstance(payload, list):
        return f"list_count={len(payload)}"
    if isinstance(payload, dict):
        keys = ",".join(list(payload.keys())[:6])
        if "feed" in payload:
            return f"feed_count={len(payload.get('feed', []))}; keys={keys}"
        if "markets" in payload:
            return f"markets_count={len(payload.get('markets', []))}; keys={keys}"
        if "Information" in payload:
            return f"provider_information={payload['Information'][:180]}"
        if "Error Message" in payload:
            return f"provider_error={payload['Error Message'][:180]}"
        status = payload.get("status", payload.get("Status", "n/a"))
        return f"keys={keys}; status={status}"
    return f"payload_type={type(payload).__name__}"


def _provider_status(payload: Any) -> str:
    if isinstance(payload, dict):
        if "Information" in payload:
            return "provider returned Information instead of data"
        if "Error Message" in payload:
            return "provider returned Error Message"
    return "OK"


if __name__ == "__main__":
    raise SystemExit(main())
