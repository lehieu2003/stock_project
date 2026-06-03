from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import tempfile

from stock_project.config import AppConfig
from stock_project.storage.object_store import _s3_client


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


def load_silver_ohlcv(config: AppConfig, schema_sql_path: Path) -> WarehouseLoadResult:
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to load the warehouse") from exc

    with tempfile.TemporaryDirectory(prefix="stock_project_silver_ohlcv_") as tmp_dir:
        parquet_dir = Path(tmp_dir)
        files = _download_silver_ohlcv_parquet(config, parquet_dir)
        if not files:
            raise RuntimeError("No Silver OHLCV parquet files found in MinIO")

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


def refresh_marts(duckdb_path: Path, marts_sql_path: Path) -> MartRefreshResult:
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to refresh marts") from exc

    if not duckdb_path.exists():
        raise RuntimeError(f"DuckDB warehouse does not exist: {duckdb_path}")

    sql = marts_sql_path.read_text(encoding="utf-8")
    mart_names = [
        "mart_price_trends",
        "mart_ticker_sentiment",
        "mart_topic_sentiment",
        "mart_abnormal_volume",
        "mart_sector_performance",
    ]
    with duckdb.connect(str(duckdb_path)) as conn:
        conn.execute(sql)
        counts = {
            mart_name: int(conn.execute(f"SELECT count(*) FROM {mart_name}").fetchone()[0])
            for mart_name in mart_names
        }
    return MartRefreshResult(marts=counts)


def _download_silver_ohlcv_parquet(config: AppConfig, output_dir: Path) -> list[Path]:
    client = _s3_client(config)
    prefix = "silver/polygon/ohlcv/"
    response = client.list_objects_v2(Bucket=config.minio_bucket, Prefix=prefix)
    files: list[Path] = []
    for item in response.get("Contents", []):
        key = item["Key"]
        if not key.endswith(".parquet"):
            continue
        output_path = output_dir / key
        output_path.parent.mkdir(parents=True, exist_ok=True)
        client.download_file(config.minio_bucket, key, str(output_path))
        files.append(output_path)
    return files
