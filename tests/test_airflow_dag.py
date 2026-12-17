from __future__ import annotations

from datetime import date, datetime, timezone
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace


def _load_dag_module():
    spec = importlib.util.spec_from_file_location("stock_elt_dag_under_test", "dags/stock_elt_dag.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_airflow_dag_orchestrates_minio_spark_and_duckdb_steps():
    dag = Path("dags/stock_elt_dag.py").read_text(encoding="utf-8")

    assert 'dag_id="stock_elt_daily"' in dag
    assert 'dag_id="stock_source_monthly"' in dag
    assert "AIRFLOW_COMMAND_TIMEOUT_SECONDS" in dag
    assert "AIRFLOW_ENABLE_LIVE_INGESTION" in dag
    assert "AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION" in dag
    assert "ingest-live" not in dag
    assert "AIRFLOW_OHLCV_DATE" not in dag
    assert "AIRFLOW_NEWS_TIME_FROM" not in dag
    assert "max_active_runs=1" in dag
    assert "default_args=DEFAULT_ARGS" in dag
    assert '"--date", process_date' in dag
    assert "ingest-ohlcv" in dag
    assert "ingest-news" in dag
    assert "ingest-market-status" in dag
    assert "ingest-companies" in dag
    assert "sync-raw-to-object-store" in dag
    assert "_run_spark_script(script_path, [\"--date\", process_date])" in dag
    assert 'scripts/spark_bronze_ohlcv.py' in dag
    assert 'scripts/spark_silver_ohlcv.py' in dag
    assert 'scripts/spark_bronze_news_sentiment.py' in dag
    assert 'scripts/spark_silver_news_sentiment.py' in dag
    assert "load-warehouse-ohlcv" in dag
    assert "load-warehouse-news" in dag
    assert "refresh-marts" in dag
    assert "validate-warehouse" in dag
    assert "docker.from_env()" in dag
    assert "ingest_live_raw_data() >> dq_raw_contract() >> raw_synced" in dag
    assert "raw_synced >> run_bronze_ohlcv() >> run_silver_ohlcv() >> dq_silver_ohlcv() >> ohlcv_loaded" in dag
    assert (
        "raw_synced >> run_bronze_news_sentiment() >> run_silver_news_sentiment() >> dq_silver_news() >> news_loaded"
        in dag
    )
    assert "[ohlcv_loaded, news_loaded] >> marts_built >> dbt_source_freshness() >> validate_duckdb_warehouse()" in dag
    assert '"dq-silver", "--dataset", dataset, "--date", process_date' in dag
    assert '_cli("check-freshness")' in dag
    assert "ingest_companies_to_source() >> ingest_market_status_to_source()" in dag


def test_weekday_schedule_maps_each_run_to_the_trading_day_it_processes():
    module = _load_dag_module()

    assert module.DAILY_SCHEDULE == "0 6 * * 1-5"
    # Tuesday 06:00 run: interval Mon 06:00 -> Tue 06:00 processes Monday.
    monday = datetime(2025, 6, 2, 6, 0, tzinfo=timezone.utc)
    assert module.process_date_for_interval(monday) == date(2025, 6, 2)
    # Monday 06:00 run: interval Fri 06:00 -> Mon 06:00 processes Friday.
    friday = datetime(2025, 5, 30, 6, 0, tzinfo=timezone.utc)
    assert module.process_date_for_interval(friday) == date(2025, 5, 30)


def test_news_window_covers_the_data_interval_and_lands_in_the_process_date_partition():
    module = _load_dag_module()
    start = datetime(2025, 5, 30, 6, 0, tzinfo=timezone.utc)
    end = datetime(2025, 6, 2, 6, 0, tzinfo=timezone.utc)

    time_from, time_to = module.news_window_for_interval(start, end)

    assert (time_from, time_to) == ("20250530T0600", "20250602T0600")
    # raw_ingestion.ingest_news partitions by time_from[:8]; Spark reads time_from=YYYYMMDD for the date.
    assert f"time_from={time_from[:8]}" == f"time_from={module.process_date_for_interval(start):%Y%m%d}"


def test_default_args_retry_with_backoff_and_record_failures(tmp_path, monkeypatch):
    module = _load_dag_module()
    monkeypatch.setenv("LOCAL_DATA_LAKE_PATH", str(tmp_path))

    assert module.DEFAULT_ARGS["retries"] >= 1
    assert module.DEFAULT_ARGS["retry_exponential_backoff"] is True
    assert module.DEFAULT_ARGS["on_failure_callback"] is module.record_task_failure

    module.record_task_failure(
        {
            "task_instance": SimpleNamespace(dag_id="stock_elt_daily", task_id="run_silver_ohlcv", try_number=3),
            "dag_run": SimpleNamespace(run_id="scheduled__2025-06-02T06:00:00+00:00"),
            "data_interval_start": datetime(2025, 6, 2, 6, 0, tzinfo=timezone.utc),
            "exception": RuntimeError("spark exploded"),
        }
    )

    lines = (tmp_path / "logs" / "pipeline_failures.jsonl").read_text().splitlines()
    event = json.loads(lines[0])
    assert event["task_id"] == "run_silver_ohlcv"
    assert event["try_number"] == 3
    assert event["data_interval_start"] == "2025-06-02T06:00:00+00:00"
    assert event["exception"] == "spark exploded"


def test_lineage_parent_env_is_empty_without_openlineage_or_airflow(monkeypatch):
    module = _load_dag_module()

    monkeypatch.delenv("OPENLINEAGE_URL", raising=False)
    assert module.lineage_parent_env() == {}
    monkeypatch.setenv("OPENLINEAGE_URL", "http://marquez:5000")
    assert module.lineage_parent_env() == {}  # no Airflow task context outside a running task


def test_documents_rag_dag_runs_rag_commands_in_the_rag_container(monkeypatch):
    dag = Path("dags/stock_elt_dag.py").read_text(encoding="utf-8")
    assert 'dag_id="stock_documents_rag"' in dag
    assert "ingest_filings() >> rag_index() >> rag_dq() >> rag_eval()" in dag
    assert "RAG_ENABLE_FILING_INGESTION" in dag

    module = _load_dag_module()
    calls = []

    class Container:
        def exec_run(self, command, workdir, environment):
            calls.append((command, workdir, environment))
            return SimpleNamespace(exit_code=1 if "rag-dq" in command else 0, output=b"ok")

    class Containers:
        def get(self, name):
            calls.append(name)
            return Container()

    docker_module = SimpleNamespace(from_env=lambda: SimpleNamespace(containers=Containers()),
                                    errors=SimpleNamespace(NotFound=LookupError))
    monkeypatch.setitem(sys.modules, "docker", docker_module)
    monkeypatch.setitem(sys.modules, "docker.errors", docker_module.errors)
    monkeypatch.setenv("RAG_CONTAINER_NAME", "rag_test")
    monkeypatch.delenv("OPENLINEAGE_URL", raising=False)

    assert module._run_rag_command(module.rag_command("rag-index")) == "ok"
    assert calls[0] == "rag_test"
    assert calls[1][0] == ["python", "-m", "stock_project.cli", "rag-index"]
    try:
        module._run_rag_command(module.rag_command("rag-dq"))
    except RuntimeError as exc:
        assert "rag-dq" in str(exc)
    else:
        raise AssertionError("a failing rag command must fail the task")
