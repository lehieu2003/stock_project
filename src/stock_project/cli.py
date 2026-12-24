from __future__ import annotations

import argparse
from contextlib import nullcontext
from datetime import date
from pathlib import Path
import sys

from stock_project.config import AppConfig, ConfigError
from stock_project.dq.runner import run_raw_contract_dq, run_silver_dq
from stock_project.observability.lineage import LineageRun, dataset_root, lineage_enabled, lineage_run
from stock_project.observability.pipeline_lineage import (
    command_lineage,
    local_dataset,
    rag_table,
    silver_s3,
    table,
)
from stock_project.pipelines.raw_ingestion import ingest_companies, ingest_market_status, ingest_news, ingest_ohlcv
from stock_project.storage.lake_paths import LakePathBuilder, S3LakePathBuilder
from stock_project.storage.object_store import check_object_store, select_raw_files, sync_local_raw_to_object_store
from stock_project.storage.source_db import load_source_companies, load_source_market_status
from stock_project.storage.source_export import export_source_companies
from stock_project.warehouse_ops.duckdb import (
    check_source_freshness,
    export_marts,
    init_duckdb,
    load_silver_companies,
    load_silver_news,
    load_silver_ohlcv,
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

    load_warehouse_companies = subcommands.add_parser(
        "load-warehouse-companies",
        help="Load the newest company snapshot from the object store into DuckDB dim_companies",
    )
    load_warehouse_companies.add_argument("--schema", default="sql/warehouse_schema.sql")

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

    subcommands.add_parser(
        "export-source-companies",
        help="Write PostgreSQL companies to the object store as a Parquet snapshot",
    )

    _add_rag_commands(subcommands)
    return parser


def _add_rag_commands(subcommands) -> None:
    filings = subcommands.add_parser(
        "ingest-filings",
        help="Download recent SEC filings from EDGAR into data_lake/raw/sec_edgar (needs SEC_EDGAR_USER_AGENT)",
    )
    filings.add_argument("--tickers", required=True, help="Comma-separated, e.g. AAPL,MSFT")
    filings.add_argument("--forms", default="10-K", help="Comma-separated forms, e.g. 10-K,10-Q")
    filings.add_argument("--limit", type=int, default=1, help="Most recent filings per ticker and form")

    index = subcommands.add_parser(
        "rag-index",
        help="Parse, chunk and embed filings and local docs into pgvector, and index them in OpenSearch",
    )
    index.add_argument("--tickers", help="Only index filings of these tickers")
    index.add_argument("--skip-filings", action="store_true")
    index.add_argument("--skip-local", action="store_true", help="Do not index RAG_DOCS_DIR")
    index.add_argument("--retire-missing-local", action="store_true",
                       help="Retire local documents that were deleted from RAG_DOCS_DIR")
    index.add_argument("--no-keyword", action="store_true", help="pgvector only; skip OpenSearch")
    index.add_argument("--reindex-keyword", action="store_true",
                       help="Rebuild the OpenSearch index from Postgres after indexing")
    index.add_argument("--max-words", type=int, default=220)
    index.add_argument("--overlap-words", type=int, default=40)

    for name, text_arg, help_text in (
        ("rag-search", "query", "Hybrid search over indexed documents"),
        ("rag-ask", "question", "Answer a question from indexed documents with citations (LLM_PROVIDER)"),
    ):
        command = subcommands.add_parser(name, help=help_text)
        command.add_argument(text_arg)
        command.add_argument("--ticker")
        command.add_argument("--form")
        command.add_argument("--section", dest="section_id")
        command.add_argument("--filed-after")
        command.add_argument("--top-k", type=int, default=5)
        command.add_argument("--mode", choices=["hybrid", "vector", "bm25"], default="hybrid")
        command.add_argument("--json", action="store_true", help="Print JSON")

    dq = subcommands.add_parser("rag-dq", help="Data quality checks on the document index; results go to dq_results")
    dq.add_argument("--no-record", action="store_true")
    dq.add_argument("--no-keyword", action="store_true", help="Skip the OpenSearch parity check")
    dq.add_argument("--min-words", type=int, default=12)

    evaluation = subcommands.add_parser("rag-eval", help="Retrieval eval (hit rate, MRR, recall@k) per search mode")
    evaluation.add_argument("--eval-set", default="config/rag/eval_filings.yaml")
    evaluation.add_argument("--k", type=int, default=5)
    evaluation.add_argument("--modes", default="vector,bm25,hybrid")
    evaluation.add_argument("--min-hit-rate", type=float, default=0.0,
                            help="Fail when the hybrid hit rate is below this (0 disables the gate)")
    evaluation.add_argument("--no-record", action="store_true")
    evaluation.add_argument("--json", action="store_true")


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

    if args.command == "load-warehouse-companies":
        config = AppConfig.from_env(secrets=("AWS_SECRET_ACCESS_KEY",))
        result = load_silver_companies(config, Path(args.schema))
        if result is None:
            print("No company snapshot in the object store; skipped (run export-source-companies to create one)")
            return 0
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

    if args.command.startswith("rag-") or args.command == "ingest-filings":
        return _run_rag_command(args, run)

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

    if args.command == "export-source-companies":
        config = AppConfig.from_env(secrets=("POSTGRES_PASSWORD", "AWS_SECRET_ACCESS_KEY"))
        result = export_source_companies(config)
        if run:
            run.output_row_count(silver_s3(config, "companies"), result.rows)
        print(f"Exported {result.rows} companies to s3://{config.minio_bucket}/{result.key}")
        return 0
    return None


def _run_rag_command(args: argparse.Namespace, run: LineageRun | None) -> int | None:
    """Document pipeline commands. Imports are local: the RAG dependencies
    (requirements-rag.txt) are not installed in the Airflow image."""
    import json

    from stock_project.rag.config import RagConfig

    rag = RagConfig.from_env()
    app_config = AppConfig.from_env(require_secrets=False)

    if args.command == "ingest-filings":
        from stock_project.external.edgar import EdgarClient
        from stock_project.rag.pipeline import fetch_filings

        if not rag.edgar_user_agent:
            raise ConfigError(
                "SEC_EDGAR_USER_AGENT is required by SEC fair-access rules: set it in .env to "
                "'<your name or company> <your contact email>'"
            )
        client = EdgarClient(rag.edgar_user_agent)
        result = fetch_filings(client, rag.raw_root, _csv(args.tickers), _csv(args.forms), args.limit)
        print(f"Downloaded {len(result.downloaded)} filings, {len(result.skipped)} already in raw")
        return 0

    if args.command == "rag-index":
        from itertools import chain

        from stock_project.rag.chunking import ChunkingConfig
        from stock_project.rag.pipeline import (
            index_documents,
            iter_filing_documents,
            iter_local_documents,
            reindex_keyword,
        )

        store, keyword_index = _rag_stores(rag, keyword=not args.no_keyword)
        try:
            sources = []
            if not args.skip_filings:
                sources.append(iter_filing_documents(rag.raw_root, _csv(args.tickers) if args.tickers else None))
            if not args.skip_local:
                sources.append(iter_local_documents(rag.docs_dir))
            summary = index_documents(
                chain(*sources),
                store,
                keyword_index,
                ChunkingConfig(max_words=args.max_words, overlap_words=args.overlap_words),
                retire_missing_local=args.retire_missing_local and not args.skip_local,
            )
            if args.reindex_keyword and keyword_index is not None:
                summary.keyword_indexed = reindex_keyword(store, keyword_index)
            current = int(store.scalar("SELECT count(*) FROM rag.chunks WHERE is_current"))
        finally:
            store.close()
        if run:
            run.output_row_count(rag_table(app_config, "chunks"), current)
        print(json.dumps({**summary.to_dict(), "current_chunks": current}, indent=2))
        if summary.errors:
            raise RuntimeError(f"{len(summary.errors)} documents failed to index")
        return 0

    if args.command in ("rag-search", "rag-ask"):
        from stock_project.rag.models import SearchFilters
        from stock_project.serving.service import RagService

        store, keyword_index = _rag_stores(rag, keyword=args.mode != "vector")
        service = RagService(rag, store=store, keyword_index=keyword_index)
        filters = SearchFilters(ticker=args.ticker, form=args.form, section_id=args.section_id,
                                filed_after=args.filed_after)
        try:
            if args.command == "rag-search":
                result = service.search(args.query, args.top_k, filters, args.mode)
                payload = {"degraded": result.degraded, "hits": [hit.to_dict() for hit in result.hits]}
            else:
                payload = service.ask(args.question, args.top_k, filters, args.mode)
        finally:
            service.close()
        print(json.dumps(payload, indent=2) if args.json else _format_rag(payload))
        return 0

    if args.command == "rag-dq":
        from stock_project.dq.runner import record_results
        from stock_project.rag.quality import run_rag_dq

        store, keyword_index = _rag_stores(rag, keyword=not args.no_keyword)
        try:
            report = run_rag_dq(
                store.scalar,
                store.embedder.model_name,
                store.embedder.dimension,
                args.min_words,
                keyword_count=keyword_index.count if keyword_index is not None else None,
            )
        finally:
            store.close()
        if not args.no_record:
            record_results(app_config.duckdb_path, report)
        if run:
            run.input_assertions(
                rag_table(app_config, "chunks"),
                [(r.check_name, r.passed or r.severity != "error", None) for r in report.results],
            )
        print(report.summary())
        if not report.ok:
            raise RuntimeError("Data quality failed for the document index")
        return 0

    if args.command == "rag-eval":
        from stock_project.rag.evaluation import (
            evaluate,
            format_report,
            load_eval_set,
            metrics_dict,
            record_eval,
            select_indexed_cases,
        )
        from stock_project.rag.search import HybridRetriever

        cases = load_eval_set(Path(args.eval_set))
        modes = _csv(args.modes, upper=False)
        store, keyword_index = _rag_stores(rag, keyword=modes != ["vector"])
        try:
            indexed = set(store.scalar(
                "SELECT coalesce(array_agg(DISTINCT metadata->>'ticker'), '{}') FROM rag.chunks WHERE is_current"
            ) or [])
            cases, skipped = select_indexed_cases(cases, indexed)
            if skipped:
                print(f"Skipping {len(skipped)} questions about tickers that are not indexed: {', '.join(skipped)}")
            if not cases:
                print("No eval questions match the indexed documents; nothing to evaluate")
                return 0
            report = evaluate(HybridRetriever(store, keyword_index), cases, k=args.k, modes=modes)
        finally:
            store.close()
        if not args.no_record and report["metrics"]:
            record_eval(app_config.duckdb_path, report, Path(args.eval_set).stem, rag.embedding_model)
        print(json.dumps(metrics_dict(report), indent=2) if args.json else format_report(report))
        hybrid = report["metrics"].get("hybrid")
        if args.min_hit_rate and (hybrid is None or hybrid.hit_rate < args.min_hit_rate):
            observed = "n/a" if hybrid is None else f"{hybrid.hit_rate:.3f}"
            raise RuntimeError(f"Hybrid hit rate {observed} is below {args.min_hit_rate}")
        return 0
    return None


def _rag_stores(rag, keyword: bool = True):
    from stock_project.rag.embeddings import build_embedder
    from stock_project.rag.keyword_index import OpenSearchKeywordIndex
    from stock_project.rag.store import PgVectorStore

    embedder = build_embedder(rag.embedding_provider, rag.embedding_model, rag.embedding_cache_dir)
    store = PgVectorStore(rag.postgres_dsn, embedder)
    keyword_index = OpenSearchKeywordIndex(rag.opensearch_url, rag.opensearch_index) if keyword else None
    return store, keyword_index


def _format_rag(payload: dict) -> str:
    lines = []
    if payload.get("answer") is not None:
        lines += [payload["answer"], ""]
    for warning in payload.get("warnings", []):
        lines.append(f"! {warning}")
    if payload.get("degraded"):
        lines.append(f"! degraded: {', '.join(payload['degraded'])} unavailable")
    for number, hit in enumerate(payload.get("sources") or payload.get("hits") or [], start=1):
        label = " | ".join(str(v) for v in (hit.get("ticker"), hit.get("form"), hit.get("filing_date")) if v)
        lines.append(f"[{number}] {label or hit['doc_id']} | {hit['section']}  score={hit['score']}")
        lines.append(f"    {hit['text'][:300].replace(chr(10), ' ')}")
        if hit.get("source_url"):
            lines.append(f"    {hit['source_url']}")
    return "\n".join(lines)


def _csv(value: str, upper: bool = True) -> list[str]:
    items = [item.strip() for item in value.split(",") if item.strip()]
    return [item.upper() for item in items] if upper else items


def _optional_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


if __name__ == "__main__":
    raise SystemExit(main())
