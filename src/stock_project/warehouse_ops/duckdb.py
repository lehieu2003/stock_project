from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import json
import os
from pathlib import Path
import tempfile

from stock_project.config import AppConfig
from stock_project.storage.object_store import _s3_client
from stock_project.storage.source_export import COMPANIES_PREFIX

SILVER_OHLCV_PREFIX = "silver/polygon/ohlcv/"
SILVER_NEWS_PREFIX = "silver/alpha_vantage/news_sentiment/"

MART_NAMES = [
    "mart_price_trends",
    "mart_ticker_sentiment",
    "mart_topic_sentiment",
    "mart_abnormal_volume",
    "mart_sector_performance",
]


def init_duckdb(duckdb_path: Path, schema_sql_path: Path) -> None:
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to initialize the warehouse") from exc

    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    sql = schema_sql_path.read_text(encoding="utf-8")
    with duckdb.connect(str(duckdb_path)) as conn:
        conn.execute(sql)


@dataclass(frozen=True)
class WarehouseLoadResult:
    table: str
    rows: int


@dataclass(frozen=True)
class MartRefreshResult:
    marts: dict[str, int]


@dataclass(frozen=True)
class MartExportResult:
    files: dict[str, Path]
    rows: dict[str, int]


@dataclass(frozen=True)
class WarehouseValidationResult:
    counts: dict[str, int]
    failures: list[str]

    @property
    def ok(self) -> bool:
        return not self.failures


def load_silver_ohlcv(
    config: AppConfig,
    schema_sql_path: Path,
    process_date: date | None = None,
) -> WarehouseLoadResult:
    """Load Silver OHLCV into DuckDB; only the `trading_date` partition when process_date is set."""
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to load the warehouse") from exc

    with tempfile.TemporaryDirectory(prefix="stock_project_silver_ohlcv_") as tmp_dir:
        parquet_dir = Path(tmp_dir)
        prefix = silver_partition_prefix(SILVER_OHLCV_PREFIX, "trading_date", process_date)
        files = _download_silver_parquet(config, prefix, parquet_dir)
        if not files:
            raise RuntimeError(f"No Silver OHLCV parquet files found in the object store under {prefix}")

        config.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        schema_sql = schema_sql_path.read_text(encoding="utf-8")
        with duckdb.connect(str(config.duckdb_path)) as conn:
            conn.execute(schema_sql)
            conn.execute(
                "CREATE OR REPLACE TEMP TABLE stage_ohlcv AS SELECT * FROM read_parquet(?, hive_partitioning = true)",
                [[str(p) for p in files]],
            )
            conn.execute(
                """
                INSERT INTO dim_companies (ticker)
                SELECT DISTINCT ticker
                FROM stage_ohlcv
                WHERE ticker IS NOT NULL
                ON CONFLICT (ticker) DO NOTHING
                """
            )
            conn.execute(
                """
                INSERT INTO dim_times (date_value, day_of_week, day, month, quarter, year)
                SELECT DISTINCT
                    trading_date,
                    CAST(strftime(trading_date, '%w') AS INTEGER),
                    CAST(strftime(trading_date, '%d') AS INTEGER),
                    CAST(strftime(trading_date, '%m') AS INTEGER),
                    CAST(ceil(CAST(strftime(trading_date, '%m') AS DOUBLE) / 3) AS INTEGER),
                    CAST(strftime(trading_date, '%Y') AS INTEGER)
                FROM stage_ohlcv
                WHERE trading_date IS NOT NULL
                ON CONFLICT (date_value) DO NOTHING
                """
            )
            conn.execute(
                """
                DELETE FROM fact_candles
                USING stage_ohlcv s
                JOIN dim_companies c ON c.ticker = s.ticker
                JOIN dim_times t ON t.date_value = s.trading_date
                WHERE fact_candles.company_id = c.company_id
                  AND fact_candles.time_id = t.time_id
                """
            )
            conn.execute(
                """
                INSERT INTO fact_candles (company_id, time_id, open, high, low, close, volume)
                SELECT
                    c.company_id,
                    t.time_id,
                    s.open,
                    s.high,
                    s.low,
                    s.close,
                    s.volume
                FROM stage_ohlcv s
                JOIN dim_companies c ON c.ticker = s.ticker
                JOIN dim_times t ON t.date_value = s.trading_date
                """
            )
            rows = conn.execute("SELECT count(*) FROM stage_ohlcv").fetchone()[0]
        return WarehouseLoadResult(table="fact_candles", rows=int(rows))


def load_silver_news(
    config: AppConfig,
    schema_sql_path: Path,
    process_date: date | None = None,
) -> WarehouseLoadResult:
    """Load Silver news into DuckDB; only the `ingest_date` partition when process_date is set."""
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to load the warehouse") from exc

    with tempfile.TemporaryDirectory(prefix="stock_project_silver_news_") as tmp_dir:
        parquet_dir = Path(tmp_dir)
        prefix = silver_partition_prefix(SILVER_NEWS_PREFIX, "ingest_date", process_date)
        files = _download_silver_parquet(config, prefix, parquet_dir)
        if not files:
            raise RuntimeError(f"No Silver news sentiment parquet files found in the object store under {prefix}")

        config.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        schema_sql = schema_sql_path.read_text(encoding="utf-8")
        with duckdb.connect(str(config.duckdb_path)) as conn:
            conn.execute(schema_sql)
            conn.execute(
                # One row per article: the same news_hash can sit in several ingest batches,
                # and ON CONFLICT DO UPDATE cannot touch the same key twice in one statement.
                """
                CREATE OR REPLACE TEMP TABLE stage_news AS
                SELECT *
                FROM read_parquet(?, hive_partitioning = true, union_by_name = true)
                QUALIFY row_number() OVER (PARTITION BY news_hash ORDER BY silver_loaded_at DESC NULLS LAST) = 1
                """,
                [[str(p) for p in files]],
            )
            conn.execute(
                """
                INSERT INTO dim_news (
                    news_hash, title, url, time_published, authors, summary,
                    source, source_domain, overall_sentiment_score,
                    overall_sentiment_label
                )
                SELECT DISTINCT
                    news_hash,
                    title,
                    url,
                    time_published,
                    authors,
                    summary,
                    source,
                    source_domain,
                    overall_sentiment_score,
                    overall_sentiment_label
                FROM stage_news
                WHERE news_hash IS NOT NULL
                  AND title IS NOT NULL
                  AND url IS NOT NULL
                ON CONFLICT (news_hash) DO UPDATE SET
                    title = EXCLUDED.title,
                    url = EXCLUDED.url,
                    time_published = EXCLUDED.time_published,
                    authors = EXCLUDED.authors,
                    summary = EXCLUDED.summary,
                    source = EXCLUDED.source,
                    source_domain = EXCLUDED.source_domain,
                    overall_sentiment_score = EXCLUDED.overall_sentiment_score,
                    overall_sentiment_label = EXCLUDED.overall_sentiment_label,
                    loaded_at = now()
                """
            )
            conn.execute(
                """
                INSERT INTO dim_topics (topic_name)
                SELECT DISTINCT topic.topic_name
                FROM stage_news s, unnest(s.topics) AS u(topic)
                WHERE topic.topic_name IS NOT NULL
                  AND length(topic.topic_name) > 0
                ON CONFLICT (topic_name) DO NOTHING
                """
            )
            conn.execute(
                """
                INSERT INTO dim_companies (ticker)
                SELECT DISTINCT sentiment.ticker
                FROM stage_news s, unnest(s.ticker_sentiment) AS u(sentiment)
                WHERE sentiment.ticker IS NOT NULL
                  AND length(sentiment.ticker) > 0
                ON CONFLICT (ticker) DO NOTHING
                """
            )
            conn.execute(
                """
                DELETE FROM fact_news_topics
                USING dim_news n
                JOIN stage_news s ON s.news_hash = n.news_hash
                WHERE fact_news_topics.news_id = n.news_id
                """
            )
            conn.execute(
                """
                DELETE FROM fact_news_companies
                USING dim_news n
                JOIN stage_news s ON s.news_hash = n.news_hash
                WHERE fact_news_companies.news_id = n.news_id
                """
            )
            conn.execute(
                """
                INSERT INTO fact_news_topics (news_id, topic_id, relevance_score)
                SELECT
                    n.news_id,
                    t.topic_id,
                    topic.relevance_score
                FROM stage_news s
                JOIN dim_news n ON n.news_hash = s.news_hash
                CROSS JOIN unnest(s.topics) AS u(topic)
                JOIN dim_topics t ON t.topic_name = topic.topic_name
                WHERE topic.topic_name IS NOT NULL
                ON CONFLICT (news_id, topic_id) DO UPDATE SET
                    relevance_score = EXCLUDED.relevance_score
                """
            )
            conn.execute(
                """
                INSERT INTO fact_news_companies (
                    news_id, company_id, relevance_score,
                    ticker_sentiment_score, ticker_sentiment_label
                )
                SELECT
                    n.news_id,
                    c.company_id,
                    sentiment.relevance_score,
                    sentiment.ticker_sentiment_score,
                    sentiment.ticker_sentiment_label
                FROM stage_news s
                JOIN dim_news n ON n.news_hash = s.news_hash
                CROSS JOIN unnest(s.ticker_sentiment) AS u(sentiment)
                JOIN dim_companies c ON c.ticker = sentiment.ticker
                WHERE sentiment.ticker IS NOT NULL
                ON CONFLICT (news_id, company_id) DO UPDATE SET
                    relevance_score = EXCLUDED.relevance_score,
                    ticker_sentiment_score = EXCLUDED.ticker_sentiment_score,
                    ticker_sentiment_label = EXCLUDED.ticker_sentiment_label
                """
            )
            rows = conn.execute("SELECT count(*) FROM stage_news").fetchone()[0]
        return WarehouseLoadResult(table="dim_news", rows=int(rows))


def load_silver_companies(config: AppConfig, schema_sql_path: Path) -> WarehouseLoadResult | None:
    """Upsert the newest company snapshot into dim_companies; None when no snapshot exists yet."""
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to load the warehouse") from exc

    client = _s3_client(config)
    keys = [key for key in _list_object_keys(client, config.minio_bucket, COMPANIES_PREFIX) if key.endswith(".parquet")]
    if not keys:
        return None
    latest_key = max(keys)  # snapshot_date=YYYY-MM-DD sorts by date

    with tempfile.TemporaryDirectory(prefix="stock_project_silver_companies_") as tmp_dir:
        snapshot = Path(tmp_dir) / "companies.parquet"
        client.download_file(config.minio_bucket, latest_key, str(snapshot))

        config.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(config.duckdb_path)) as conn:
            conn.execute(schema_sql_path.read_text(encoding="utf-8"))
            conn.execute("CREATE OR REPLACE TEMP TABLE stage_companies AS SELECT * FROM read_parquet(?)", [str(snapshot)])
            rows, valid_tickers = conn.execute(
                "SELECT count(*), count(DISTINCT nullif(trim(ticker), '')) FROM stage_companies"
            ).fetchone()
            if rows != valid_tickers:
                raise RuntimeError(
                    f"{latest_key} has {rows - valid_tickers} rows with missing or duplicate tickers; nothing loaded"
                )
            # company_id is not updated: the fact tables refer to it.
            conn.execute(
                """
                INSERT INTO dim_companies (
                    ticker, name, is_delisted, category, currency, location,
                    exchange, region, industry, sector, sic_industry, sic_sector
                )
                SELECT
                    ticker, name, is_delisted, category, currency, location,
                    exchange, region, industry, sector, sic_industry, sic_sector
                FROM stage_companies
                ON CONFLICT (ticker) DO UPDATE SET
                    name = EXCLUDED.name,
                    is_delisted = EXCLUDED.is_delisted,
                    category = EXCLUDED.category,
                    currency = EXCLUDED.currency,
                    location = EXCLUDED.location,
                    exchange = EXCLUDED.exchange,
                    region = EXCLUDED.region,
                    industry = EXCLUDED.industry,
                    sector = EXCLUDED.sector,
                    sic_industry = EXCLUDED.sic_industry,
                    sic_sector = EXCLUDED.sic_sector
                """
            )
    return WarehouseLoadResult(table="dim_companies", rows=int(rows))


def refresh_marts(duckdb_path: Path, project_dir: Path = Path("dbt"), select: str | None = None) -> MartRefreshResult:
    """Build the dbt project (staging views, mart tables, data tests) against the warehouse.

    Fails if any model or data test fails, so bad data never reaches the marts silently.
    """
    from stock_project.transform.dbt_runner import run_dbt

    if not duckdb_path.exists():
        raise RuntimeError(f"DuckDB warehouse does not exist: {duckdb_path}")

    env = dict(os.environ)
    env["DUCKDB_PATH"] = str(duckdb_path.resolve())
    args = ["build"] + (["--select", select] if select else [])
    result = run_dbt(args, project_dir=project_dir, env=env)
    if not result.ok:
        raise RuntimeError(f"dbt build failed (exit {result.returncode}):\n{_tail(result.output)}")

    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to count marts") from exc
    with duckdb.connect(str(duckdb_path), read_only=True) as conn:
        counts = {
            mart_name: int(conn.execute(f"SELECT count(*) FROM {mart_name}").fetchone()[0])
            for mart_name in MART_NAMES
        }
    return MartRefreshResult(marts=counts)


def check_source_freshness(duckdb_path: Path, project_dir: Path = Path("dbt")) -> str:
    """Run `dbt source freshness`; raises when a source is past its error_after threshold."""
    from stock_project.transform.dbt_runner import run_dbt

    env = dict(os.environ)
    env["DUCKDB_PATH"] = str(duckdb_path.resolve())
    result = run_dbt(["source", "freshness"], project_dir=project_dir, env=env)
    if not result.ok:
        raise RuntimeError(f"dbt source freshness failed (exit {result.returncode}):\n{_tail(result.output)}")
    return _tail(result.output, lines=10)


def _tail(text: str, lines: int = 40) -> str:
    return "\n".join(text.splitlines()[-lines:])


def export_marts(duckdb_path: Path, output_dir: Path) -> MartExportResult:
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to export marts") from exc

    if not duckdb_path.exists():
        raise RuntimeError(f"DuckDB warehouse does not exist: {duckdb_path}")

    output_dir.mkdir(parents=True, exist_ok=True)
    files: dict[str, Path] = {}
    rows: dict[str, int] = {}
    with duckdb.connect(str(duckdb_path), read_only=True) as conn:
        for mart_name in MART_NAMES:
            try:
                frame = conn.execute(f"SELECT * FROM {mart_name}").fetchdf()
            except duckdb.CatalogException as exc:
                raise RuntimeError(f"DuckDB mart does not exist: {mart_name}") from exc

            records = json.loads(frame.to_json(orient="records", date_format="iso"))
            output_path = output_dir / f"{mart_name.removeprefix('mart_')}.json"
            output_path.write_text(json.dumps(records, indent=2), encoding="utf-8")
            files[mart_name] = output_path
            rows[mart_name] = len(records)

    return MartExportResult(files=files, rows=rows)


def validate_warehouse(duckdb_path: Path, minimum_counts: dict[str, int]) -> WarehouseValidationResult:
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to validate the warehouse") from exc

    if not duckdb_path.exists():
        raise RuntimeError(f"DuckDB warehouse does not exist: {duckdb_path}")

    counts: dict[str, int] = {}
    failures: list[str] = []
    with duckdb.connect(str(duckdb_path), read_only=True) as conn:
        for relation_name, minimum_count in minimum_counts.items():
            try:
                count = int(conn.execute(f"SELECT count(*) FROM {relation_name}").fetchone()[0])
            except duckdb.CatalogException:
                counts[relation_name] = 0
                failures.append(f"{relation_name} is missing")
                continue

            counts[relation_name] = count
            if count < minimum_count:
                failures.append(f"{relation_name} has {count} rows, expected at least {minimum_count}")

    return WarehouseValidationResult(counts=counts, failures=failures)


def silver_partition_prefix(dataset_prefix: str, partition_column: str, process_date: date | None) -> str:
    """Object-store prefix for a whole Silver dataset, or for one date partition of it."""
    if process_date is None:
        return dataset_prefix
    return f"{dataset_prefix.rstrip('/')}/{partition_column}={process_date.isoformat()}/"


def _download_silver_parquet(config: AppConfig, prefix: str, output_dir: Path) -> list[Path]:
    client = _s3_client(config)
    files: list[Path] = []
    for key in _list_object_keys(client, config.minio_bucket, prefix):
        if not key.endswith(".parquet"):
            continue
        output_path = output_dir / key
        output_path.parent.mkdir(parents=True, exist_ok=True)
        client.download_file(config.minio_bucket, key, str(output_path))
        files.append(output_path)
    return files


def _list_object_keys(client, bucket: str, prefix: str) -> list[str]:
    """List every key under prefix; list_objects_v2 returns at most 1000 keys per page."""
    keys: list[str] = []
    request = {"Bucket": bucket, "Prefix": prefix}
    while True:
        response = client.list_objects_v2(**request)
        keys.extend(item["Key"] for item in response.get("Contents", []))
        if not response.get("IsTruncated"):
            return keys
        request["ContinuationToken"] = response["NextContinuationToken"]
