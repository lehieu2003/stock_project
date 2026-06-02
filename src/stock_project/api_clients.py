from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import time
from typing import Any

import requests


class ApiClientError(RuntimeError):
    """Raised when an external data provider request fails."""


@dataclass(frozen=True)
class RetryPolicy:
    attempts: int = 3
    backoff_seconds: float = 1.0


class BaseApiClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = 30.0,
        retry_policy: RetryPolicy | None = None,
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.retry_policy = retry_policy or RetryPolicy()
        self.session = session or requests.Session()

    def get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        url = f"{self.base_url}/{path.lstrip('/')}"
        last_error: Exception | None = None
        for attempt in range(1, self.retry_policy.attempts + 1):
            try:
                response = self.session.get(url, params=params, timeout=self.timeout_seconds)
                response.raise_for_status()
                return response.json()
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                if attempt == self.retry_policy.attempts:
                    break
                time.sleep(self.retry_policy.backoff_seconds * attempt)
        raise ApiClientError(f"GET {url} failed after {self.retry_policy.attempts} attempts") from last_error


class SecApiClient(BaseApiClient):
    def __init__(self, api_key: str, **kwargs: Any) -> None:
        super().__init__("https://api.sec-api.io", **kwargs)
        self.api_key = api_key

    def list_companies_by_exchange(self, exchange: str) -> Any:
        return self.get_json(
            "/mapping/exchange",
            params={"exchange": exchange.upper(), "token": self.api_key},
        )


class AlphaVantageClient(BaseApiClient):
    def __init__(self, api_key: str, **kwargs: Any) -> None:
        super().__init__("https://www.alphavantage.co", **kwargs)
        self.api_key = api_key

    def market_status(self) -> Any:
        return self.get_json("/query", params={"function": "MARKET_STATUS", "apikey": self.api_key})

    def news_sentiment(self, time_from: str, time_to: str | None = None, tickers: str | None = None) -> Any:
        params = {
            "function": "NEWS_SENTIMENT",
            "time_from": time_from,
            "apikey": self.api_key,
        }
        if time_to:
            params["time_to"] = time_to
        if tickers:
            params["tickers"] = tickers
        return self.get_json("/query", params=params)


class PolygonClient(BaseApiClient):
    def __init__(self, api_key: str, **kwargs: Any) -> None:
        super().__init__("https://api.polygon.io", **kwargs)
        self.api_key = api_key

    def daily_ohlcv(self, ticker: str, trading_date: date, adjusted: bool = True) -> Any:
        path = f"/v1/open-close/{ticker.upper()}/{trading_date.isoformat()}"
        return self.get_json(path, params={"adjusted": str(adjusted).lower(), "apiKey": self.api_key})
