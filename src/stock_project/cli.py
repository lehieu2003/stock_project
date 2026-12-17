from __future__ import annotations

import argparse
from contextlib import nullcontext
from datetime import date
from pathlib import Path
import sys

from stock_project.config import AppConfig, ConfigError
from stock_project.dq.runner import run_raw_contract_dq, run_silver_dq
from stock_project.observability.lineage import LineageRun, dataset_root, lineage_enabled, lineage_run
from stock_project.observability.pipeline_lineage import command_lineage, local_dataset, silver_s3, table
from stock_project.pipelines.raw_ingestion import ingest_companies, ingest_market_status, ingest_news, ingest_ohlcv
from stock_project.storage.lake_paths import LakePathBuilder, S3LakePathBuilder
from stock_project.storage.object_store import check_object_store, select_raw_files, sync_local_raw_to_object_store
from stock_project.storage.source_db import load_source_companies, load_source_market_status
from stock_project.warehouse_ops.duckdb import (
    export_marts,
    init_duckdb,
    load_silver_news,
    load_silver_ohlcv,
    check_source_freshness,
    refresh_marts,
    validate_warehouse,
)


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
        help="Load Silver OHLCV parquet from the object store into DuckDB fact_candles",
    )
    load_warehouse_ohlcv.add_argument("--schema", default="sql/warehouse_schema.sql")
    load_warehouse_ohlcv.add_argument("--date", help="Load only this trading_date partition (YYYY-MM-DD)")

    load_warehouse_news = subcommands.add_parser(
        "load-warehouse-news",
        help="Load Silver news sentiment parquet from the object store into DuckDB news tables",
    )
    load_warehouse_news.add_argument("--schema", default="sql/warehouse_schema.sql")
    load_warehouse_news.add_argument("--date", help="Load only this ingest_date partition (YYYY-MM-DD)")

    refresh_marts_parser = subcommands.add_parser(
        "refresh-marts",
        help="dbt build: staging views, mart tables and data tests against the warehouse",
    )
    refresh_marts_parser.add_argument("--dbt-project", default="dbt")
    refresh_marts_parser.add_argument("--select", help="dbt selector, e.g. 'marts' or '+mart_price_trends'")

    freshness_parser = subcommands.add_parser(
        "check-freshness",
        help="dbt source freshness on warehouse load timestamps",
    )
    freshness_parser.add_argument("--dbt-project", default="dbt")

    export_marts_parser = subcommands.add_parser(
        "export-marts",
        help="Export DuckDB mart views to JSON files for the static dashboard",
    )
    export_marts_parser.add_argument("--output-dir", default="dashboard/data")
    export_marts_parser.add_argument("--refresh", action="store_true", help="Run dbt build before exporting")
    export_marts_parser.add_argument("--dbt-project", default="dbt")

    validate_warehouse_parser = subcommands.add_parser(
        "validate-warehouse",
        help="Validate that DuckDB warehouse tables and marts have expected row counts",
    )
    validate_warehouse_parser.add_argument("--min-candles", type=int, default=1)
    validate_warehouse_parser.add_argument("--min-news", type=int, default=1)
    validate_warehouse_parser.add_argument("--min-news-topics", type=int, default=1)
    validate_warehouse_parser.add_argument("--min-news-companies", type=int, default=1)
    validate_warehouse_parser.add_argument("--min-price-trends", type=int, default=1)
    validate_warehouse_parser.add_argument("--min-topic-sentiment", type=int, default=1)
    validate_warehouse_parser.add_argument("--min-ticker-sentiment", type=int, default=1)

    dq_silver_parser = subcommands.add_parser(
        "dq-silver",
        help="Data quality checks on a Silver dataset (one partition with --date); results go to dq_results",
    )
    dq_silver_parser.add_argument("--dataset", required=True, choices=["ohlcv", "news"])
    dq_silver_parser.add_argument("--date", help="Validate only this partition (YYYY-MM-DD)")
    dq_silver_parser.add_argument("--no-record", action="store_true", help="Do not write results to DuckDB")

    dq_raw_parser = subcommands.add_parser(
        "dq-raw",
        help="Check raw API payloads for one date against provider schema contracts",
    )
    dq_raw_parser.add_argument("--date", required=True)
    dq_raw_parser.add_argument("--no-record", action="store_true", help="Do not write results to DuckDB")

    show_path = subcommands.add_parser("show-lake-path", help="Print a deterministic data lake path")
    show_path.add_argument("--layer", required=True)
    show_path.add_argument("--source", required=True)
    show_path.add_argument("--dataset", required=True)
    show_path.add_argument("--date")
    show_path.add_argument("--snapshot-month")
    show_path.add_argument("--backend", choices=["local", "s3a"], default="local")

    subcommands.add_parser("check-object-store", help="Write/read one object through the S3 object store")
    sync_raw_parser = subcommands.add_parser(
        "sync-raw-to-object-store",
        help="Upload local data_lake/raw JSON files to the S3 object store",
    )
    sync_raw_parser.add_argument("--date", help="Upload only raw partitions for this date (YYYY-MM-DD)")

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
        spec = _lineage_spec(args)
        context = lineage_run(spec.job_name, spec.inputs, spec.outputs) if spec else nullcontext(None)
        with context as run:
            code = _run_command(args, run)
    except (ConfigError, ValueError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if code is None:
        parser.error(f"Unhandled command: {args.command}")
    return code


def _lineage_spec(args: argparse.Namespace):
    if not lineage_enabled():
        return None
    config = AppConfig.from_env(require_secrets=False)
    synced_roots: tuple[str, ...] = ()
    if args.command == "sync-raw-to-object-store":
        lake = config.local_data_lake_path
        raw_root = lake / "raw"
        files = select_raw_files(raw_root, _optional_date(args.date)) if raw_root.exists() else []
        synced_roots = tuple(sorted({dataset_root(path.relative_to(lake).as_posix()) for path in files}))
    return command_lineage(args, config, synced_roots)


def _run_command(args: argparse.Namespace, run: LineageRun | None) -> int | None:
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
        config = AppConfig.from_env(secrets=("AWS_SECRET_ACCESS_KEY",))
        result = load_silver_ohlcv(config, Path(args.schema), process_date=_optional_date(args.date))
        if run:
            run.output_row_count(table(config, result.table), result.rows)
        print(f"Loaded {result.rows} rows into {result.table}")
        return 0

    if args.command == "load-warehouse-news":
        config = AppConfig.from_env(secrets=("AWS_SECRET_ACCESS_KEY",))
        result = load_silver_news(config, Path(args.schema), process_date=_optional_date(args.date))
        if run:
            run.output_row_count(table(config, result.table), result.rows)
        print(f"Loaded {result.rows} rows into {result.table}")
        return 0

    if args.command == "refresh-marts":
        config = AppConfig.from_env(require_secrets=False)
        result = refresh_marts(config.duckdb_path, Path(args.dbt_project), select=args.select)
        counts = ", ".join(f"{name}={rows}" for name, rows in result.marts.items())
        print(f"Refreshed marts: {counts}")
        return 0

    if args.command == "check-freshness":
        config = AppConfig.from_env(require_secrets=False)
        print(check_source_freshness(config.duckdb_path, Path(args.dbt_project)))
        return 0

    if args.command == "export-marts":
        config = AppConfig.from_env(require_secrets=False)
        if args.refresh:
            refresh_marts(config.duckdb_path, Path(args.dbt_project))
        result = export_marts(config.duckdb_path, Path(args.output_dir))
        if run:
            for mart_name, path in result.files.items():
                run.output_row_count(local_dataset(path), result.rows[mart_name])
        counts = ", ".join(f"{name}={rows}" for name, rows in result.rows.items())
        print(f"Exported marts to {Path(args.output_dir)}: {counts}")
        return 0

    if args.command == "validate-warehouse":
        config = AppConfig.from_env(require_secrets=False)
        minimum_counts = {
            "fact_candles": args.min_candles,
            "dim_news": args.min_news,
            "fact_news_topics": args.min_news_topics,
            "fact_news_companies": args.min_news_companies,
            "mart_price_trends": args.min_price_trends,
            "mart_topic_sentiment": args.min_topic_sentiment,
            "mart_ticker_sentiment": args.min_ticker_sentiment,
        }
        result = validate_warehouse(config.duckdb_path, minimum_counts)
        counts = ", ".join(f"{name}={rows}" for name, rows in result.counts.items())
        if not result.ok:
            failures = "; ".join(result.failures)
            raise RuntimeError(f"Warehouse validation failed: {failures}; counts: {counts}")
        print(f"Warehouse validation OK: {counts}")
        return 0

    if args.command == "dq-silver":
        config = AppConfig.from_env(secrets=("AWS_SECRET_ACCESS_KEY",))
        report = run_silver_dq(config, args.dataset, _optional_date(args.date), record=not args.no_record)
        if run:
            run.input_assertions(
                silver_s3(config, args.dataset),
                [(result.check_name, result.passed or result.severity != "error", None) for result in report.results],
            )
        print(report.summary())
        if not report.ok:
            raise RuntimeError(f"Data quality failed for {report.dataset} [{report.partition}]")
        return 0

    if args.command == "dq-raw":
        config = AppConfig.from_env(require_secrets=False)
        reports = run_raw_contract_dq(config, date.fromisoformat(args.date), record=not args.no_record)
        for report in reports:
            print(report.summary())
        failed = [report.dataset for report in reports if not report.ok]
        if failed:
            raise RuntimeError(f"Raw contract checks failed for {', '.join(failed)}")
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
        config = AppConfig.from_env(secrets=("AWS_SECRET_ACCESS_KEY",))
        result = check_object_store(config)
        print(f"Object store OK: s3://{result.bucket}/{result.key}")
        return 0

    if args.command == "sync-raw-to-object-store":
        config = AppConfig.from_env(secrets=("AWS_SECRET_ACCESS_KEY",))
        result = sync_local_raw_to_object_store(config, process_date=_optional_date(args.date))
        print(f"Synced {result.files} files to s3://{result.bucket}/{result.prefix}")
        return 0

    if args.command == "ingest-companies":
        config = AppConfig.from_env(secrets=("SEC_API_KEY",))
        result = ingest_companies(config, args.exchange)
        print(f"Wrote {result.records} records to {result.path}")
        return 0

    if args.command == "ingest-market-status":
        config = AppConfig.from_env(secrets=("ALPHA_VANTAGE_API_KEY",))
        result = ingest_market_status(config, args.snapshot_month)
        print(f"Wrote {result.records} records to {result.path}")
        return 0

    if args.command == "ingest-news":
        config = AppConfig.from_env(secrets=("ALPHA_VANTAGE_API_KEY",))
        result = ingest_news(config, time_from=args.time_from, time_to=args.time_to, tickers=args.tickers)
        print(f"Wrote {result.records} records to {result.path}")
        return 0

    if args.command == "ingest-ohlcv":
        config = AppConfig.from_env(secrets=("POLYGON_API_KEY",))
        result = ingest_ohlcv(config, ticker=args.ticker, trading_date=date.fromisoformat(args.date))
        print(f"Wrote {result.records} records to {result.path}")
        return 0

    if args.command == "load-source-companies":
        config = AppConfig.from_env(secrets=("POSTGRES_PASSWORD",))
        result = load_source_companies(config)
        print(f"Loaded {result.records} {result.dataset} records from {result.files} files")
        return 0

    if args.command == "load-source-market-status":
        config = AppConfig.from_env(secrets=("POSTGRES_PASSWORD",))
        result = load_source_market_status(config)
        print(f"Loaded {result.records} {result.dataset} records from {result.files} files")
        return 0
    return None


def _optional_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


if __name__ == "__main__":
    raise SystemExit(main())
