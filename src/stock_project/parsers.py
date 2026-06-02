from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class CompanyRecord:
    name: str | None
    ticker: str
    exchange: str | None
    is_delisted: bool
    sector: str | None
    industry: str | None
    currency: str | None
    location: str | None


@dataclass(frozen=True)
class CandleRecord:
    ticker: str
    trading_date: str
    open: float
    high: float
    low: float
    close: float
    volume: int


def parse_company(payload: dict[str, Any]) -> CompanyRecord:
    ticker = str(payload.get("ticker") or "").strip().upper()
    if not ticker:
        raise ValueError("Company record is missing ticker")
    return CompanyRecord(
        name=_optional_str(payload.get("name")),
        ticker=ticker,
        exchange=_optional_str(payload.get("exchange")),
        is_delisted=bool(payload.get("isDelisted", False)),
        sector=_optional_str(payload.get("sector")),
        industry=_optional_str(payload.get("industry")),
        currency=_optional_str(payload.get("currency")),
        location=_optional_str(payload.get("location")),
    )


def parse_polygon_daily_ohlcv(payload: dict[str, Any]) -> CandleRecord:
    ticker = str(payload.get("symbol") or payload.get("ticker") or "").strip().upper()
    if not ticker:
        raise ValueError("OHLCV record is missing ticker/symbol")

    trading_date = _polygon_date(payload)
    return CandleRecord(
        ticker=ticker,
        trading_date=trading_date,
        open=float(payload["open"]),
        high=float(payload["high"]),
        low=float(payload["low"]),
        close=float(payload["close"]),
        volume=int(payload["volume"]),
    )


def stable_news_id(url: str, title: str) -> str:
    import hashlib

    basis = f"{url.strip().lower()}|{title.strip().lower()}"
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()


def _polygon_date(payload: dict[str, Any]) -> str:
    if "from" in payload:
        return str(payload["from"])
    if "date" in payload:
        return str(payload["date"])
    if "timestamp" in payload:
        return datetime.utcfromtimestamp(int(payload["timestamp"]) / 1000).date().isoformat()
    raise ValueError("OHLCV record is missing trading date")


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None
