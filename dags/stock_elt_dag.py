from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import subprocess
from typing import Any

try:
    from airflow.decorators import dag, task
except ImportError:
    dag = None
    task = None


PROJECT_DIR = "/opt/stock_project"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.3.4"
# Weekdays at 06:00 UTC. Each run's data interval starts on the trading day it processes:
# Tue 06:00 handles Monday, Mon 06:00 handles Friday (interval Fri 06:00 -> Mon 06:00).
DAILY_SCHEDULE = "0 6 * * 1-5"
FAILURE_LOG_RELATIVE_PATH = "logs/pipeline_failures.jsonl"

log = logging.getLogger(__name__)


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


def lineage_parent_env() -> dict[str, str]:
    """OPENLINEAGE_PARENT_ID for the running task, so child runs nest under it in Marquez.

    Empty when lineage is off or there is no Airflow task context (tests, local runs).
    """
    if not os.environ.get("OPENLINEAGE_URL", "").strip():
        return {}
    try:
        from airflow.operators.python import get_current_context
        from airflow.providers.openlineage.plugins.macros import lineage_parent_id

        return {"OPENLINEAGE_PARENT_ID": lineage_parent_id(get_current_context()["ti"])}
    except Exception:  # lineage must never break the pipeline
        log.warning("Could not resolve OpenLineage parent run id", exc_info=True)
        return {}


def _run_project_command(command: list[str]) -> str:
    timeout_seconds = _env_int("AIRFLOW_COMMAND_TIMEOUT_SECONDS", 600)
    try:
        result = subprocess.run(
            command,
            cwd=PROJECT_DIR,
            env={**os.environ, **lineage_parent_env()},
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


def _run_spark_script(script_path: str, script_args: list[str] | None = None) -> str:
    try:
        import docker
    except ImportError as exc:
        raise RuntimeError("docker Python package is required for Airflow Spark orchestration") from exc

    from stock_project.observability.lineage import spark_submit_lineage_args

    container_name = os.environ.get("SPARK_CONTAINER_NAME", "stock_project_spark")
    client = docker.from_env()
    container = client.containers.get(container_name)
    lineage_packages, lineage_conf = spark_submit_lineage_args({**os.environ, **lineage_parent_env()})
    command = [
        "/opt/spark/bin/spark-submit",
        "--master",
        "local[*]",
        "--packages",
        ",".join([HADOOP_AWS_PACKAGE, *lineage_packages]),
        *lineage_conf,
        script_path,
        *(script_args or []),
    ]
    result = container.exec_run(
        command,
        workdir=PROJECT_DIR,
        environment={
            "PYTHONPATH": f"{PROJECT_DIR}/src",
            "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "stock_minio"),
            "AWS_SECRET_ACCESS_KEY": os.environ.get("AWS_SECRET_ACCESS_KEY", "stock_minio_password"),
            "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
            "MINIO_INTERNAL_ENDPOINT": os.environ.get("MINIO_INTERNAL_ENDPOINT", "http://object-store:9000"),
            "MINIO_BUCKET": os.environ.get("MINIO_BUCKET", "stock-lake"),
        },
    )
    output = result.output.decode("utf-8", errors="replace").strip()
    if result.exit_code != 0:
        raise RuntimeError(output)
    return output


def rag_command(*args: str) -> list[str]:
    return ["python", "-m", "stock_project.cli", *args]


def _run_rag_command(command: list[str]) -> str:
    """Run a rag-* CLI command inside the rag-api container, which has the embedding model
    and RAG dependencies; the Airflow image stays free of onnxruntime/fastembed."""
    try:
        import docker
    except ImportError as exc:
        raise RuntimeError("docker Python package is required for Airflow RAG orchestration") from exc
    import docker.errors

    container_name = os.environ.get("RAG_CONTAINER_NAME", "stock_project_rag_api")
    try:
        container = docker.from_env().containers.get(container_name)
    except docker.errors.NotFound as exc:
        raise RuntimeError(
            f"Container {container_name} is not running: start it with 'docker compose --profile rag up -d --build'"
        ) from exc
    result = container.exec_run(command, workdir=PROJECT_DIR, environment=lineage_parent_env())
    output = result.output.decode("utf-8", errors="replace").strip()
    if result.exit_code != 0:
        raise RuntimeError(f"Command failed: {' '.join(command)}\n{output}")
    return output


def process_date_for_interval(data_interval_start: datetime) -> date:
    """The trading/ingestion date a run owns: the UTC date its data interval starts on."""
    return data_interval_start.astimezone(timezone.utc).date()


def news_window_for_interval(data_interval_start: datetime, data_interval_end: datetime) -> tuple[str, str]:
    """Alpha Vantage time_from/time_to (YYYYMMDDTHHMM) covering exactly the run's data interval."""
    fmt = "%Y%m%dT%H%M"
    return (
        data_interval_start.astimezone(timezone.utc).strftime(fmt),
        data_interval_end.astimezone(timezone.utc).strftime(fmt),
    )


def _cli(*args: str) -> list[str]:
    return ["python", "-m", "stock_project.cli", *args]


def record_task_failure(context: dict[str, Any]) -> None:
    """on_failure_callback: append one JSON line per failed task attempt for later monitoring."""
    task_instance = context.get("task_instance")
    dag_run = context.get("dag_run")
    interval_start = context.get("data_interval_start")
    event = {
        "event": "task_failed",
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        "dag_id": getattr(task_instance, "dag_id", None),
        "task_id": getattr(task_instance, "task_id", None),
        "run_id": getattr(dag_run, "run_id", None),
        "try_number": getattr(task_instance, "try_number", None),
        "data_interval_start": interval_start.isoformat() if interval_start else None,
        "exception": str(context.get("exception"))[:2000],
    }
    log.error("Pipeline task failed: %s", json.dumps(event))
    lake_root = Path(os.environ.get("LOCAL_DATA_LAKE_PATH", f"{PROJECT_DIR}/data_lake"))
    failure_log = lake_root / FAILURE_LOG_RELATIVE_PATH
    try:
        failure_log.parent.mkdir(parents=True, exist_ok=True)
        with failure_log.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event) + "\n")
    except OSError:
        log.exception("Could not write failure log %s", failure_log)


DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": _env_int("AIRFLOW_TASK_RETRIES", 2),
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": record_task_failure,
}


if dag is not None:

    @dag(
        dag_id="stock_elt_daily",
        start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
        schedule=DAILY_SCHEDULE,
        catchup=False,
        # One run at a time: DuckDB is a single-writer file and runs share object-store prefixes.
        max_active_runs=1,
        dagrun_timeout=timedelta(hours=3),
        default_args=DEFAULT_ARGS,
        tags=["stock", "elt", "minio", "spark", "duckdb", "incremental"],
    )
    def stock_elt_daily():
        @task
        def ingest_live_raw_data(data_interval_start=None, data_interval_end=None) -> str:
            if not _env_bool("AIRFLOW_ENABLE_LIVE_INGESTION", default=False):
                return "Live raw ingestion skipped; using existing local raw files"

            datasets = {item.lower() for item in _env_csv("AIRFLOW_LIVE_INGEST_DATASETS", "ohlcv")}
            datasets &= {"ohlcv", "news"}
            outputs: list[str] = []

            if "news" in datasets:
                time_from, time_to = news_window_for_interval(data_interval_start, data_interval_end)
                command = _cli("ingest-news", "--time-from", time_from, "--time-to", time_to)
                news_tickers = _env_or_default("AIRFLOW_NEWS_TICKERS", "")
                if news_tickers:
                    command.extend(["--tickers", news_tickers])
                outputs.append(_run_project_command(command))

            if "ohlcv" in datasets:
                trading_date = process_date_for_interval(data_interval_start).isoformat()
                for ticker in _env_csv("AIRFLOW_OHLCV_TICKERS", "AAPL"):
                    outputs.append(_run_project_command(_cli("ingest-ohlcv", "--ticker", ticker, "--date", trading_date)))

            return "\n".join(outputs) if outputs else "No live raw ingestion datasets selected"

        @task
        def sync_raw_to_minio(data_interval_start=None) -> str:
            process_date = process_date_for_interval(data_interval_start).isoformat()
            return _run_project_command(_cli("sync-raw-to-object-store", "--date", process_date))

        def _spark_task(task_id: str, script_path: str):
            @task(task_id=task_id)
            def run_spark(data_interval_start=None) -> str:
                process_date = process_date_for_interval(data_interval_start).isoformat()
                return _run_spark_script(script_path, ["--date", process_date])

            return run_spark

        run_bronze_ohlcv = _spark_task("run_bronze_ohlcv", "scripts/spark_bronze_ohlcv.py")
        run_silver_ohlcv = _spark_task("run_silver_ohlcv", "scripts/spark_silver_ohlcv.py")
        run_bronze_news_sentiment = _spark_task("run_bronze_news_sentiment", "scripts/spark_bronze_news_sentiment.py")
        run_silver_news_sentiment = _spark_task("run_silver_news_sentiment", "scripts/spark_silver_news_sentiment.py")

        @task
        def load_duckdb_warehouse(data_interval_start=None) -> str:
            process_date = process_date_for_interval(data_interval_start).isoformat()
            return _run_project_command(_cli("load-warehouse-ohlcv", "--date", process_date))

        @task
        def load_duckdb_news(data_interval_start=None) -> str:
            process_date = process_date_for_interval(data_interval_start).isoformat()
            return _run_project_command(_cli("load-warehouse-news", "--date", process_date))

        @task
        def load_duckdb_companies() -> str:
            # Loaded here, not in the monthly DAG: DuckDB allows one writer, and this DAG owns the file.
            return _run_project_command(_cli("load-warehouse-companies"))

        @task
        def dq_raw_contract(data_interval_start=None) -> str:
            process_date = process_date_for_interval(data_interval_start).isoformat()
            return _run_project_command(_cli("dq-raw", "--date", process_date))

        def _dq_silver_task(task_id: str, dataset: str):
            @task(task_id=task_id)
            def dq_silver(data_interval_start=None) -> str:
                process_date = process_date_for_interval(data_interval_start).isoformat()
                return _run_project_command(_cli("dq-silver", "--dataset", dataset, "--date", process_date))

            return dq_silver

        dq_silver_ohlcv = _dq_silver_task("dq_silver_ohlcv", "ohlcv")
        dq_silver_news = _dq_silver_task("dq_silver_news", "news")

        @task
        def dbt_build() -> str:
            # Staging views + mart tables + dbt data tests; fails the run if any test fails.
            return _run_project_command(_cli("refresh-marts"))

        @task
        def dbt_source_freshness() -> str:
            return _run_project_command(_cli("check-freshness"))

        @task
        def validate_duckdb_warehouse() -> str:
            return _run_project_command(_cli("validate-warehouse"))

        raw_synced = sync_raw_to_minio()
        ohlcv_loaded = load_duckdb_warehouse()
        news_loaded = load_duckdb_news()
        marts_built = dbt_build()

        ingest_live_raw_data() >> dq_raw_contract() >> raw_synced
        raw_synced >> run_bronze_ohlcv() >> run_silver_ohlcv() >> dq_silver_ohlcv() >> ohlcv_loaded
        raw_synced >> run_bronze_news_sentiment() >> run_silver_news_sentiment() >> dq_silver_news() >> news_loaded
        [ohlcv_loaded, news_loaded] >> load_duckdb_companies() >> marts_built
        marts_built >> dbt_source_freshness() >> validate_duckdb_warehouse()

    stock_elt_daily()

    @dag(
        dag_id="stock_source_monthly",
        start_date=datetime(2024, 1, 1),
        schedule="@monthly",
        catchup=False,
        max_active_runs=1,
        default_args=DEFAULT_ARGS,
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

        @task
        def export_companies_to_lake() -> str:
            if not _env_bool("AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION", default=False):
                return "Monthly company export skipped"
            return _run_project_command(_cli("export-source-companies"))

        ingest_companies_to_source() >> ingest_market_status_to_source() >> export_companies_to_lake()

    stock_source_monthly()

    # Weekly: filings change quarterly, and unchanged documents cost one query each.
    @dag(
        dag_id="stock_documents_rag",
        start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
        schedule="0 7 * * 1",
        catchup=False,
        max_active_runs=1,
        default_args={**DEFAULT_ARGS, "execution_timeout": timedelta(hours=2)},
        tags=["stock", "documents", "rag", "weekly"],
    )
    def stock_documents_rag():
        @task
        def ingest_filings() -> str:
            if not _env_bool("RAG_ENABLE_FILING_INGESTION", default=False):
                return "SEC filing ingestion disabled (RAG_ENABLE_FILING_INGESTION=false); indexing raw files only"
            return _run_rag_command(
                rag_command(
                    "ingest-filings",
                    "--tickers", ",".join(_env_csv("RAG_FILING_TICKERS", "AAPL")),
                    "--forms", ",".join(_env_csv("RAG_FILING_FORMS", "10-K,10-Q")),
                    "--limit", str(_env_int("RAG_FILING_LIMIT", 1)),
                )
            )

        @task
        def rag_index() -> str:
            return _run_rag_command(rag_command("rag-index", "--retire-missing-local"))

        @task
        def rag_dq() -> str:
            return _run_rag_command(rag_command("rag-dq"))

        @task
        def rag_eval() -> str:
            min_hit_rate = _env_or_default("RAG_EVAL_MIN_HIT_RATE", "0")
            return _run_rag_command(
                rag_command("rag-eval", "--eval-set", "config/rag/eval_filings.yaml", "--min-hit-rate", min_hit_rate)
            )

        ingest_filings() >> rag_index() >> rag_dq() >> rag_eval()

    stock_documents_rag()
