from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
import subprocess

try:
    from airflow.decorators import dag, task
except ImportError:
    dag = None
    task = None


PROJECT_DIR = "/opt/stock_project"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.3.4"


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def _env_csv(name: str, default: str = "") -> list[str]:
    value = os.environ.get(name, default)
    return [item.strip() for item in value.split(",") if item.strip()]


def _env_or_default(name: str, default: str) -> str:
    value = os.environ.get(name)
    if value is None or not value.strip():
        return default
    return value.strip()


def _env_int(name: str, default: int) -> int:
    value = os.environ.get(name)
    if value is None or not value.strip():
        return default
    return int(value)


def _run_project_command(command: list[str]) -> str:
    timeout_seconds = _env_int("AIRFLOW_COMMAND_TIMEOUT_SECONDS", 600)
    try:
        result = subprocess.run(
            command,
            cwd=PROJECT_DIR,
            text=True,
            capture_output=True,
            timeout=timeout_seconds,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"Command timed out after {timeout_seconds}s: {' '.join(command)}") from exc
    if result.returncode != 0:
        raise RuntimeError(
            "\n".join(
                part
                for part in (
                    f"Command failed: {' '.join(command)}",
                    result.stdout.strip(),
                    result.stderr.strip(),
                )
                if part
            )
        )
    return result.stdout.strip()


def _run_spark_script(script_path: str) -> str:
    try:
        import docker
    except ImportError as exc:
        raise RuntimeError("docker Python package is required for Airflow Spark orchestration") from exc

    container_name = os.environ.get("SPARK_CONTAINER_NAME", "stock_project_spark")
    client = docker.from_env()
    container = client.containers.get(container_name)
    command = [
        "/opt/spark/bin/spark-submit",
        "--master",
        "local[*]",
        "--packages",
        HADOOP_AWS_PACKAGE,
        script_path,
    ]
    result = container.exec_run(
        command,
        workdir=PROJECT_DIR,
        environment={
            "PYTHONPATH": f"{PROJECT_DIR}/src",
            "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "stock_minio"),
            "AWS_SECRET_ACCESS_KEY": os.environ.get("AWS_SECRET_ACCESS_KEY", "stock_minio_password"),
            "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
            "MINIO_INTERNAL_ENDPOINT": os.environ.get("MINIO_INTERNAL_ENDPOINT", "http://minio:9000"),
            "MINIO_BUCKET": os.environ.get("MINIO_BUCKET", "stock-lake"),
        },
    )
    output = result.output.decode("utf-8", errors="replace").strip()
    if result.exit_code != 0:
        raise RuntimeError(output)
    return output


if dag is not None:

    @dag(
        dag_id="stock_elt_daily",
        start_date=datetime(2024, 1, 1),
        schedule="@daily",
        catchup=False,
        tags=["stock", "elt", "minio", "spark", "duckdb"],
    )
    def stock_elt_daily():
        @task
        def ingest_live_raw_data() -> str:
            if not _env_bool("AIRFLOW_ENABLE_LIVE_INGESTION", default=False):
                return "Live raw ingestion skipped; using existing local raw files"

            datasets = {item.lower() for item in _env_csv("AIRFLOW_LIVE_INGEST_DATASETS", "ohlcv")}
            datasets &= {"ohlcv", "news"}
            outputs: list[str] = []

            if "news" in datasets:
                command = [
                    "python",
                    "-m",
                    "stock_project.cli",
                    "ingest-news",
                    "--time-from",
                    _env_or_default("AIRFLOW_NEWS_TIME_FROM", "20240101T0000"),
                ]
                news_time_to = _env_or_default("AIRFLOW_NEWS_TIME_TO", "")
                news_tickers = _env_or_default("AIRFLOW_NEWS_TICKERS", "")
                if news_time_to:
                    command.extend(["--time-to", news_time_to])
                if news_tickers:
                    command.extend(["--tickers", news_tickers])
                outputs.append(_run_project_command(command))

            if "ohlcv" in datasets:
                default_trading_date = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
                trading_date = _env_or_default("AIRFLOW_OHLCV_DATE", default_trading_date)
                for ticker in _env_csv("AIRFLOW_OHLCV_TICKERS", "AAPL"):
                    outputs.append(
                        _run_project_command(
                            [
                                "python",
                                "-m",
                                "stock_project.cli",
                                "ingest-ohlcv",
                                "--ticker",
                                ticker,
                                "--date",
                                trading_date,
                            ]
                        )
                    )

            return "\n".join(outputs) if outputs else "No live raw ingestion datasets selected"

        @task
        def sync_raw_to_minio() -> str:
            return _run_project_command(["python", "-m", "stock_project.cli", "sync-raw-to-object-store"])

        @task
        def run_bronze_ohlcv() -> str:
            return _run_spark_script("scripts/spark_bronze_ohlcv.py")

        @task
        def run_silver_ohlcv() -> str:
            return _run_spark_script("scripts/spark_silver_ohlcv.py")

        @task
        def run_bronze_news_sentiment() -> str:
            return _run_spark_script("scripts/spark_bronze_news_sentiment.py")

        @task
        def run_silver_news_sentiment() -> str:
            return _run_spark_script("scripts/spark_silver_news_sentiment.py")

        @task
        def load_duckdb_warehouse() -> str:
            return _run_project_command(["python", "-m", "stock_project.cli", "load-warehouse-ohlcv"])

        @task
        def load_duckdb_news() -> str:
            return _run_project_command(["python", "-m", "stock_project.cli", "load-warehouse-news"])

        @task
        def refresh_duckdb_marts() -> str:
            return _run_project_command(["python", "-m", "stock_project.cli", "refresh-marts"])

        @task
        def validate_duckdb_warehouse() -> str:
            return _run_project_command(["python", "-m", "stock_project.cli", "validate-warehouse"])

        raw_synced = sync_raw_to_minio()
        ohlcv_loaded = load_duckdb_warehouse()
        news_loaded = load_duckdb_news()
        marts_refreshed = refresh_duckdb_marts()

        ingest_live_raw_data() >> raw_synced
        raw_synced >> run_bronze_ohlcv() >> run_silver_ohlcv() >> ohlcv_loaded
        raw_synced >> run_bronze_news_sentiment() >> run_silver_news_sentiment() >> news_loaded
        [ohlcv_loaded, news_loaded] >> marts_refreshed >> validate_duckdb_warehouse()

    stock_elt_daily()

    @dag(
        dag_id="stock_source_monthly",
        start_date=datetime(2024, 1, 1),
        schedule="@monthly",
        catchup=False,
        tags=["stock", "source", "postgres", "monthly"],
    )
    def stock_source_monthly():
        @task
        def ingest_companies_to_source() -> str:
            if not _env_bool("AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION", default=False):
                return "Monthly company ingestion skipped"

            outputs: list[str] = []
            for exchange in _env_csv("AIRFLOW_COMPANY_EXCHANGES", "NASDAQ"):
                outputs.append(
                    _run_project_command(
                        ["python", "-m", "stock_project.cli", "ingest-companies", "--exchange", exchange]
                    )
                )
            outputs.append(_run_project_command(["python", "-m", "stock_project.cli", "load-source-companies"]))
            return "\n".join(outputs)

        @task
        def ingest_market_status_to_source() -> str:
            if not _env_bool("AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION", default=False):
                return "Monthly market status ingestion skipped"

            snapshot_month = _env_or_default(
                "AIRFLOW_MARKET_STATUS_SNAPSHOT_MONTH",
                datetime.now(timezone.utc).strftime("%Y-%m"),
            )
            outputs = [
                _run_project_command(
                    [
                        "python",
                        "-m",
                        "stock_project.cli",
                        "ingest-market-status",
                        "--snapshot-month",
                        snapshot_month,
                    ]
                ),
                _run_project_command(["python", "-m", "stock_project.cli", "load-source-market-status"]),
            ]
            return "\n".join(outputs)

        ingest_companies_to_source() >> ingest_market_status_to_source()

    stock_source_monthly()
