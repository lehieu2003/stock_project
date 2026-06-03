from __future__ import annotations

from datetime import datetime
import os
import subprocess

try:
    from airflow.decorators import dag, task
except ImportError:
    dag = None
    task = None


PROJECT_DIR = "/opt/stock_project"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.3.4"


def _run_project_command(command: list[str]) -> str:
    result = subprocess.run(
        command,
        cwd=PROJECT_DIR,
        text=True,
        capture_output=True,
    )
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
        def sync_raw_to_minio() -> str:
            return _run_project_command(["python", "-m", "stock_project.cli", "sync-raw-to-object-store"])

        @task
        def run_bronze_ohlcv() -> str:
            return _run_spark_script("scripts/spark_bronze_ohlcv.py")

        @task
        def run_silver_ohlcv() -> str:
            return _run_spark_script("scripts/spark_silver_ohlcv.py")

        @task
        def load_duckdb_warehouse() -> str:
            return _run_project_command(["python", "-m", "stock_project.cli", "load-warehouse-ohlcv"])

        @task
        def refresh_duckdb_marts() -> str:
            return _run_project_command(["python", "-m", "stock_project.cli", "refresh-marts"])

        sync_raw_to_minio() >> run_bronze_ohlcv() >> run_silver_ohlcv() >> load_duckdb_warehouse() >> refresh_duckdb_marts()

    stock_elt_daily()
