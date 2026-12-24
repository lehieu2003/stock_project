"""Which datasets each CLI command reads and writes, for OpenLineage.

Names follow the conventions the Spark listener and dbt-ol use (see lineage.py),
so Marquez shows one connected graph from the APIs to the dashboard files.
"""

from __future__ import annotations

from argparse import Namespace
from dataclasses import dataclass
import os
from pathlib import Path
from urllib.parse import urlsplit

from stock_project.config import AppConfig
from stock_project.observability.lineage import (
    DatasetRef,
    api_dataset,
    duckdb_dataset,
    local_dataset,
    s3_dataset,
)

RAW_DATASETS = {
    "ohlcv": ("polygon", "ohlcv"),
    "news": ("alpha_vantage", "news_sentiment"),
    "companies": ("sec_api", "companies"),
    "market_status": ("alpha_vantage", "market_status"),
}
SILVER_PREFIX = {
    "ohlcv": "silver/polygon/ohlcv",
    "news": "silver/alpha_vantage/news_sentiment",
    "companies": "silver/postgres/companies",
}
OHLCV_TABLES = ("dim_companies", "dim_times", "fact_candles")
NEWS_TABLES = ("dim_news", "dim_topics", "dim_companies", "fact_news_topics", "fact_news_companies")
MART_TABLES = (
    "mart_price_trends",
    "mart_ticker_sentiment",
    "mart_topic_sentiment",
    "mart_abnormal_volume",
    "mart_sector_performance",
)


@dataclass(frozen=True)
class CommandLineage:
    job_name: str
    inputs: tuple[DatasetRef, ...]
    outputs: tuple[DatasetRef, ...]


def raw_local(config: AppConfig, key: str) -> DatasetRef:
    source, dataset = RAW_DATASETS[key]
    return local_dataset(config.local_data_lake_path / "raw" / source / dataset)


def raw_s3(config: AppConfig, relative_root: str) -> DatasetRef:
    return s3_dataset(config.minio_bucket, relative_root)


def silver_s3(config: AppConfig, dataset: str) -> DatasetRef:
    return s3_dataset(config.minio_bucket, SILVER_PREFIX[dataset])


def table(config: AppConfig, name: str) -> DatasetRef:
    return duckdb_dataset(config.duckdb_path, name)


def postgres_table(config: AppConfig, name: str) -> DatasetRef:
    return DatasetRef(
        namespace=f"postgres://{config.postgres_host}:{config.postgres_port}",
        name=f"{config.postgres_db}.source.{name}",
    )


def rag_table(config: AppConfig, name: str) -> DatasetRef:
    return DatasetRef(
        namespace=f"postgres://{config.postgres_host}:{config.postgres_port}",
        name=f"{config.postgres_db}.rag.{name}",
    )


def opensearch_index() -> DatasetRef:
    url = urlsplit(os.environ.get("OPENSEARCH_URL") or "http://localhost:9200")
    return DatasetRef(namespace=f"opensearch://{url.hostname}:{url.port or 9200}",
                      name=os.environ.get("OPENSEARCH_INDEX") or "filing_chunks")


def filings_raw(config: AppConfig) -> DatasetRef:
    return local_dataset(config.local_data_lake_path / "raw" / "sec_edgar" / "filings")


def local_docs(config: AppConfig) -> DatasetRef:
    return local_dataset(Path(os.environ.get("RAG_DOCS_DIR") or config.local_data_lake_path / "docs"))


def command_lineage(args: Namespace, config: AppConfig, synced_roots: tuple[str, ...] = ()) -> CommandLineage | None:
    """Lineage for a parsed CLI command, or None for commands that move no data.

    refresh-marts/check-freshness are left to dbt-ol, which reports every model.
    """
    command = args.command
    job = "cli." + command.replace("-", "_")

    if command == "ingest-ohlcv":
        return CommandLineage(job, (api_dataset("https://api.polygon.io", "/v1/open-close"),), (raw_local(config, "ohlcv"),))
    if command == "ingest-news":
        return CommandLineage(
            job, (api_dataset("https://www.alphavantage.co", "NEWS_SENTIMENT"),), (raw_local(config, "news"),)
        )
    if command == "ingest-companies":
        return CommandLineage(
            job, (api_dataset("https://api.sec-api.io", "/mapping/exchange"),), (raw_local(config, "companies"),)
        )
    if command == "ingest-market-status":
        return CommandLineage(
            job, (api_dataset("https://www.alphavantage.co", "MARKET_STATUS"),), (raw_local(config, "market_status"),)
        )
    if command == "load-source-companies":
        return CommandLineage(
            job,
            (raw_local(config, "companies"),),
            tuple(postgres_table(config, t) for t in ("companies", "exchanges", "industries")),
        )
    if command == "load-source-market-status":
        return CommandLineage(
            job,
            (raw_local(config, "market_status"),),
            tuple(postgres_table(config, t) for t in ("market_statuses", "regions", "exchanges")),
        )
    if command == "sync-raw-to-object-store":
        lake = config.local_data_lake_path
        return CommandLineage(
            job,
            tuple(local_dataset(lake / root) for root in synced_roots),
            tuple(raw_s3(config, root) for root in synced_roots),
        )
    if command == "load-warehouse-ohlcv":
        return CommandLineage(job, (silver_s3(config, "ohlcv"),), tuple(table(config, t) for t in OHLCV_TABLES))
    if command == "load-warehouse-news":
        return CommandLineage(job, (silver_s3(config, "news"),), tuple(table(config, t) for t in NEWS_TABLES))
    if command == "export-source-companies":
        return CommandLineage(
            job,
            tuple(postgres_table(config, t) for t in ("companies", "exchanges", "regions", "industries")),
            (silver_s3(config, "companies"),),
        )
    if command == "load-warehouse-companies":
        return CommandLineage(job, (silver_s3(config, "companies"),), (table(config, "dim_companies"),))
    if command == "dq-silver":
        return CommandLineage(f"{job}_{args.dataset}", (silver_s3(config, args.dataset),), (table(config, "dq_results"),))
    if command == "dq-raw":
        return CommandLineage(
            job, (raw_local(config, "ohlcv"), raw_local(config, "news")), (table(config, "dq_results"),)
        )
    if command == "ingest-filings":
        return CommandLineage(job, (api_dataset("https://www.sec.gov", "/Archives/edgar"),), (filings_raw(config),))
    if command == "rag-index":
        inputs = []
        if not args.skip_filings:
            inputs.append(filings_raw(config))
        if not args.skip_local:
            inputs.append(local_docs(config))
        outputs = [rag_table(config, "documents"), rag_table(config, "chunks")]
        if not args.no_keyword:
            outputs.append(opensearch_index())
        return CommandLineage(job, tuple(inputs), tuple(outputs))
    if command == "rag-dq":
        inputs = (rag_table(config, "chunks"),) + (() if args.no_keyword else (opensearch_index(),))
        return CommandLineage(job, inputs, (table(config, "dq_results"),))
    if command == "rag-eval":
        return CommandLineage(
            job, (rag_table(config, "chunks"), opensearch_index()), (table(config, "rag_eval_results"),)
        )
    if command == "export-marts":
        output_dir = Path(args.output_dir)
        return CommandLineage(
            job,
            tuple(table(config, name) for name in MART_TABLES),
            tuple(local_dataset(output_dir / f"{name.removeprefix('mart_')}.json") for name in MART_TABLES),
        )
    return None
