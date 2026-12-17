from __future__ import annotations

from collections.abc import Callable
from datetime import date
from typing import Any

from stock_project.config import AppConfig
from stock_project.external.api_clients import AlphaVantageClient, PolygonClient, SecApiClient
from stock_project.storage.metadata import MetadataStore, RunMetadata, utc_now_iso
from stock_project.storage.raw_store import LocalRawStore, RawWriteResult, utc_run_id


def ingest_companies(config: AppConfig, exchange: str) -> RawWriteResult:
    client = SecApiClient(config.sec_api_key)
    return _run_ingest(
        config=config,
        source="sec_api",
        dataset="companies",
        partition=f"exchange={exchange.upper()}",
        run_prefix=f"companies_{exchange.lower()}",
        query_params={"exchange": exchange.upper()},
        fetch=lambda: client.list_companies_by_exchange(exchange),
    )


def ingest_market_status(config: AppConfig, snapshot_month: str) -> RawWriteResult:
    client = AlphaVantageClient(config.alpha_vantage_api_key)
    return _run_ingest(
        config=config,
        source="alpha_vantage",
        dataset="market_status",
        partition=f"snapshot_month={snapshot_month}",
        run_prefix="market_status",
        query_params={"snapshot_month": snapshot_month},
        fetch=client.market_status,
    )


def ingest_news(config: AppConfig, time_from: str, time_to: str | None = None, tickers: str | None = None) -> RawWriteResult:
    client = AlphaVantageClient(config.alpha_vantage_api_key)
    partition = f"time_from={time_from[:8]}"
    return _run_ingest(
        config=config,
        source="alpha_vantage",
        dataset="news_sentiment",
        partition=partition,
        run_prefix="news_sentiment",
        query_params={"time_from": time_from, "time_to": time_to, "tickers": tickers},
        fetch=lambda: client.news_sentiment(time_from=time_from, time_to=time_to, tickers=tickers),
    )


def ingest_ohlcv(config: AppConfig, ticker: str, trading_date: date) -> RawWriteResult:
    client = PolygonClient(config.polygon_api_key)
    return _run_ingest(
        config=config,
        source="polygon",
        dataset="ohlcv",
        partition=f"date={trading_date.isoformat()}",
        run_prefix=f"ohlcv_{ticker.lower()}",
        query_params={"ticker": ticker.upper(), "date": trading_date.isoformat()},
        fetch=lambda: client.daily_ohlcv(ticker=ticker, trading_date=trading_date),
    )


def _run_ingest(
    config: AppConfig,
    source: str,
    dataset: str,
    partition: str,
    run_prefix: str,
    query_params: dict[str, Any],
    fetch: Callable[[], Any],
) -> RawWriteResult:
    run_id = utc_run_id(run_prefix)
    started_at = utc_now_iso()
    metadata_store = MetadataStore(config.local_data_lake_path)
    try:
        payload = fetch()
        result = LocalRawStore(config.local_data_lake_path).write_json(
            source=source,
            dataset=dataset,
            payload=payload,
            partition=partition,
            run_id=run_id,
        )
        metadata_store.append(
            RunMetadata(
                run_id=run_id,
                source=source,
                dataset=dataset,
                status="success",
                started_at=started_at,
                completed_at=utc_now_iso(),
                records=result.records,
                output_path=str(result.path),
                query_params=query_params,
            )
        )
        return result
    except Exception as exc:
        metadata_store.append(
            RunMetadata(
                run_id=run_id,
                source=source,
                dataset=dataset,
                status="failed",
                started_at=started_at,
                completed_at=utc_now_iso(),
                records=0,
                error_message=str(exc),
                query_params=query_params,
            )
        )
        raise
