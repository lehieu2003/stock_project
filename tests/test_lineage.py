from __future__ import annotations

from argparse import Namespace
from pathlib import Path
from types import SimpleNamespace

import pytest

from stock_project.observability.lineage import (
    PARTITION_PATH_PATTERN,
    dataset_root,
    duckdb_dataset,
    lineage_run,
    parse_parent,
    s3_dataset,
    spark_submit_lineage_args,
)
from stock_project.observability.pipeline_lineage import command_lineage

PARENT = "stock_project/stock_elt_daily.run_silver_ohlcv/01938a5e-0000-7000-8000-000000000001"


class RecordingClient:
    def __init__(self) -> None:
        self.events = []

    def emit(self, event) -> None:
        self.events.append(event)


class BrokenClient:
    def emit(self, event) -> None:
        raise ConnectionError("marquez is down")


@pytest.mark.parametrize(
    ("path", "root"),
    [
        ("raw/polygon/ohlcv/date=2025-06-03/ohlcv_aapl_1.json", "raw/polygon/ohlcv"),
        ("/silver/polygon/ohlcv/trading_date=2025-06-03/", "silver/polygon/ohlcv"),
        ("bronze/alpha_vantage/news_sentiment", "bronze/alpha_vantage/news_sentiment"),
    ],
)
def test_dataset_root_drops_partitions_and_files(path, root):
    assert dataset_root(path) == root


def test_dataset_names_match_spark_and_dbt_conventions(tmp_path):
    # openlineage-spark reports s3a://stock-lake/... under the s3://stock-lake namespace.
    assert s3_dataset("stock-lake", "silver/polygon/ohlcv/trading_date=2025-06-03") == s3_dataset(
        "stock-lake", "silver/polygon/ohlcv"
    )
    assert s3_dataset("stock-lake", "silver/polygon/ohlcv").namespace == "s3://stock-lake"
    # dbt-ol: duckdb://<profile path> and <database>.<schema>.<table>, database = file stem.
    ref = duckdb_dataset(tmp_path / "stock_airflow.duckdb", "fact_candles")
    assert ref.namespace == f"duckdb://{(tmp_path / 'stock_airflow.duckdb').resolve()}"
    assert ref.name == "stock_airflow.main.fact_candles"


def test_parse_parent_accepts_dotted_job_names_only_in_three_parts():
    assert parse_parent(PARENT) == (
        "stock_project",
        "stock_elt_daily.run_silver_ohlcv",
        "01938a5e-0000-7000-8000-000000000001",
    )
    assert parse_parent("") is None
    assert parse_parent("only/two") is None


def test_lineage_run_emits_start_and_complete_with_parent_and_facets():
    client = RecordingClient()
    silver = s3_dataset("stock-lake", "silver/polygon/ohlcv")
    fact = duckdb_dataset(Path("warehouse/stock.duckdb"), "fact_candles")

    with lineage_run("cli.load_warehouse_ohlcv", [silver], [fact], env={"OPENLINEAGE_PARENT_ID": PARENT}, client=client) as run:
        run.output_row_count(fact, 42)
        run.input_assertions(silver, [("row_count", True, None), ("duplicate_ticker_date", False, "ticker")])

    start, complete = client.events
    assert [start.eventType.value, complete.eventType.value] == ["START", "COMPLETE"]
    assert start.run.runId == complete.run.runId
    assert complete.job.namespace == "stock_project"
    assert complete.run.facets["parent"].job.name == "stock_elt_daily.run_silver_ohlcv"
    assert complete.outputs[0].outputFacets["outputStatistics"].rowCount == 42
    assertions = complete.inputs[0].inputFacets["dataQualityAssertions"].assertions
    assert [(a.assertion, a.success, a.column) for a in assertions] == [
        ("row_count", True, None),
        ("duplicate_ticker_date", False, "ticker"),
    ]


def test_lineage_run_emits_fail_and_reraises():
    client = RecordingClient()

    with pytest.raises(RuntimeError, match="boom"):
        with lineage_run("cli.dq_silver_ohlcv", env={}, client=client):
            raise RuntimeError("boom")

    assert [event.eventType.value for event in client.events] == ["START", "FAIL"]
    assert client.events[1].run.facets["errorMessage"].message == "boom"


def test_lineage_never_breaks_the_job_when_the_backend_is_down():
    with lineage_run("cli.sync_raw_to_object_store", env={}, client=BrokenClient()) as run:
        result = "job ran"

    assert result == "job ran"
    assert run.run_id


def test_lineage_is_a_no_op_without_openlineage_url():
    with lineage_run("cli.export_marts", env={}) as run:
        pass
    assert run.output_facets == {}


def test_spark_submit_args_attach_listener_parent_and_partition_trimming():
    assert spark_submit_lineage_args({}) == ([], [])

    packages, conf = spark_submit_lineage_args(
        {"OPENLINEAGE_URL": "http://marquez:5000/", "OPENLINEAGE_PARENT_ID": PARENT}
    )
    settings = dict(value.split("=", 1) for value in conf[1::2])

    assert packages == ["io.openlineage:openlineage-spark_2.12:1.27.0"]
    assert set(conf[::2]) == {"--conf"}
    assert settings["spark.extraListeners"] == "io.openlineage.spark.agent.OpenLineageSparkListener"
    assert settings["spark.openlineage.transport.url"] == "http://marquez:5000"
    assert settings["spark.openlineage.parentJobName"] == "stock_elt_daily.run_silver_ohlcv"
    assert settings["spark.openlineage.dataset.removePath.pattern"] == PARTITION_PATH_PATTERN


def test_partition_pattern_cuts_from_the_first_partition_segment():
    import re

    python_pattern = PARTITION_PATH_PATTERN.replace("(?<remove>", "(?P<remove>")
    for name, expected in [
        ("bronze/polygon/ohlcv/trading_date=2025-06-03", "bronze/polygon/ohlcv"),
        ("raw/alpha_vantage/news_sentiment/time_from=20250603/news_1.json", "raw/alpha_vantage/news_sentiment"),
        ("silver/polygon/ohlcv", "silver/polygon/ohlcv"),
    ]:
        match = re.search(python_pattern, name)
        assert (name.replace(match.group("remove"), "") if match else name) == expected


def _config(tmp_path):
    return SimpleNamespace(
        minio_bucket="stock-lake",
        duckdb_path=tmp_path / "stock.duckdb",
        local_data_lake_path=tmp_path / "data_lake",
        postgres_host="postgres",
        postgres_port=5432,
        postgres_db="stock_source",
    )


def test_command_lineage_chains_sync_spark_and_warehouse_names(tmp_path):
    config = _config(tmp_path)

    ingest = command_lineage(Namespace(command="ingest-ohlcv"), config)
    sync = command_lineage(Namespace(command="sync-raw-to-object-store"), config, ("raw/polygon/ohlcv",))
    load = command_lineage(Namespace(command="load-warehouse-ohlcv"), config)
    dq = command_lineage(Namespace(command="dq-silver", dataset="news"), config)

    assert ingest.outputs == sync.inputs  # local raw written by ingest is what sync uploads
    assert sync.outputs == (s3_dataset("stock-lake", "raw/polygon/ohlcv"),)  # what bronze Spark reads
    assert load.inputs == (s3_dataset("stock-lake", "silver/polygon/ohlcv"),)  # what silver Spark writes
    assert [o.name for o in load.outputs] == ["stock.main.dim_companies", "stock.main.dim_times", "stock.main.fact_candles"]
    assert dq.job_name == "cli.dq_silver_news"
    assert command_lineage(Namespace(command="refresh-marts"), config) is None  # dbt-ol reports dbt
