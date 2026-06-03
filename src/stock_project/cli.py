from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path
import sys

from stock_project.config import AppConfig, ConfigError
from stock_project.pipelines.raw_ingestion import ingest_companies, ingest_market_status, ingest_news, ingest_ohlcv
from stock_project.storage.lake_paths import LakePathBuilder, S3LakePathBuilder
from stock_project.storage.object_store import check_object_store, sync_local_raw_to_object_store
from stock_project.storage.source_db import load_source_companies, load_source_market_status
from stock_project.warehouse_ops.duckdb import init_duckdb, load_silver_news, load_silver_ohlcv, refresh_marts


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="stock-project")
    subcommands = parser.add_subparsers(dest="command", required=True)

    check_config = subcommands.add_parser("check-config", help="Validate runtime configuration")
    check_config.add_argument(
        "--allow-missing-secrets",
        action="store_true",
        help="Validate non-secret config only; useful during local bootstrap.",
    )

    init_db = subcommands.add_parser("init-duckdb", help="Initialize DuckDB warehouse schema")
    init_db.add_argument("--schema", default="sql/warehouse_schema.sql")

    load_warehouse_ohlcv = subcommands.add_parser(
        "load-warehouse-ohlcv",
        help="Load Silver OHLCV parquet from MinIO into DuckDB fact_candles",
    )
    load_warehouse_ohlcv.add_argument("--schema", default="sql/warehouse_schema.sql")

    load_warehouse_news = subcommands.add_parser(
        "load-warehouse-news",
        help="Load Silver news sentiment parquet from MinIO into DuckDB news tables",
    )
    load_warehouse_news.add_argument("--schema", default="sql/warehouse_schema.sql")

    refresh_marts_parser = subcommands.add_parser(
        "refresh-marts",
        help="Create or replace DuckDB analytical mart views",
    )
    refresh_marts_parser.add_argument("--marts-sql", default="sql/marts.sql")

    show_path = subcommands.add_parser("show-lake-path", help="Print a deterministic data lake path")
    show_path.add_argument("--layer", required=True)
    show_path.add_argument("--source", required=True)
    show_path.add_argument("--dataset", required=True)
    show_path.add_argument("--date")
    show_path.add_argument("--snapshot-month")
    show_path.add_argument("--backend", choices=["local", "s3a"], default="local")

    subcommands.add_parser("check-object-store", help="Write/read one object through MinIO/S3")
    subcommands.add_parser("sync-raw-to-object-store", help="Upload local data_lake/raw JSON files to MinIO/S3")

    ingest_companies_parser = subcommands.add_parser("ingest-companies", help="Ingest company mapping from sec-api.io")
    ingest_companies_parser.add_argument("--exchange", required=True, choices=["NYSE", "NASDAQ", "nyse", "nasdaq"])

    ingest_market_parser = subcommands.add_parser("ingest-market-status", help="Ingest Alpha Vantage market status")
    ingest_market_parser.add_argument("--snapshot-month", required=True)

    ingest_news_parser = subcommands.add_parser("ingest-news", help="Ingest Alpha Vantage news sentiment")
    ingest_news_parser.add_argument("--time-from", required=True)
    ingest_news_parser.add_argument("--time-to")
    ingest_news_parser.add_argument("--tickers")

    ingest_ohlcv_parser = subcommands.add_parser("ingest-ohlcv", help="Ingest Polygon daily OHLCV")
    ingest_ohlcv_parser.add_argument("--ticker", required=True)
    ingest_ohlcv_parser.add_argument("--date", required=True)

    subcommands.add_parser("load-source-companies", help="Load raw sec-api company files into PostgreSQL source tables")
    subcommands.add_parser(
        "load-source-market-status",
        help="Load raw Alpha Vantage market status files into PostgreSQL source tables",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "check-config":
            AppConfig.from_env(require_secrets=not args.allow_missing_secrets)
            print("Config OK")
            return 0

        if args.command == "init-duckdb":
            config = AppConfig.from_env(require_secrets=False)
            init_duckdb(config.duckdb_path, Path(args.schema))
            print(f"DuckDB initialized at {config.duckdb_path}")
            return 0

        if args.command == "load-warehouse-ohlcv":
            config = AppConfig.from_env(require_secrets=True)
            result = load_silver_ohlcv(config, Path(args.schema))
            print(f"Loaded {result.rows} rows into {result.table}")
            return 0

        if args.command == "load-warehouse-news":
            config = AppConfig.from_env(require_secrets=True)
            result = load_silver_news(config, Path(args.schema))
            print(f"Loaded {result.rows} rows into {result.table}")
            return 0

        if args.command == "refresh-marts":
            config = AppConfig.from_env(require_secrets=False)
            result = refresh_marts(config.duckdb_path, Path(args.marts_sql))
            counts = ", ".join(f"{name}={rows}" for name, rows in result.marts.items())
            print(f"Refreshed marts: {counts}")
            return 0

        if args.command == "show-lake-path":
            config = AppConfig.from_env(require_secrets=False)
            partition_date = date.fromisoformat(args.date) if args.date else None
            builder = (
                S3LakePathBuilder(config.minio_bucket)
                if args.backend == "s3a"
                else LakePathBuilder(config.hdfs_base_path)
            )
            path = builder.dataset_path(
                layer=args.layer,
                source=args.source,
                dataset=args.dataset,
                partition_date=partition_date,
                snapshot_month=args.snapshot_month,
            )
            print(path)
            return 0

        if args.command == "check-object-store":
            config = AppConfig.from_env(require_secrets=True)
            result = check_object_store(config)
            print(f"Object store OK: s3://{result.bucket}/{result.key}")
            return 0

        if args.command == "sync-raw-to-object-store":
            config = AppConfig.from_env(require_secrets=True)
            result = sync_local_raw_to_object_store(config)
            print(f"Synced {result.files} files to s3://{result.bucket}/{result.prefix}")
            return 0

        if args.command == "ingest-companies":
            config = AppConfig.from_env(require_secrets=True)
            result = ingest_companies(config, args.exchange)
            print(f"Wrote {result.records} records to {result.path}")
            return 0

        if args.command == "ingest-market-status":
            config = AppConfig.from_env(require_secrets=True)
            result = ingest_market_status(config, args.snapshot_month)
            print(f"Wrote {result.records} records to {result.path}")
            return 0

        if args.command == "ingest-news":
            config = AppConfig.from_env(require_secrets=True)
            result = ingest_news(config, time_from=args.time_from, time_to=args.time_to, tickers=args.tickers)
            print(f"Wrote {result.records} records to {result.path}")
            return 0

        if args.command == "ingest-ohlcv":
            config = AppConfig.from_env(require_secrets=True)
            result = ingest_ohlcv(config, ticker=args.ticker, trading_date=date.fromisoformat(args.date))
            print(f"Wrote {result.records} records to {result.path}")
            return 0

        if args.command == "load-source-companies":
            config = AppConfig.from_env(require_secrets=True)
            result = load_source_companies(config)
            print(f"Loaded {result.records} {result.dataset} records from {result.files} files")
            return 0

        if args.command == "load-source-market-status":
            config = AppConfig.from_env(require_secrets=True)
            result = load_source_market_status(config)
            print(f"Loaded {result.records} {result.dataset} records from {result.files} files")
            return 0
    except (ConfigError, ValueError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    parser.error(f"Unhandled command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
