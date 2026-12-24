"""OpenLineage events for the Python steps of the pipeline (ingest, sync, load, DQ).

Spark jobs (openlineage-spark listener), dbt (dbt-ol) and Airflow tasks (the
OpenLineage provider) emit their own events. This module covers the steps in
between, using the same dataset names so Marquez joins them into one graph:

    API -> raw files -> s3a raw -> bronze -> silver -> DuckDB tables -> dbt marts

Lineage is off unless OPENLINEAGE_URL is set, and emitting never fails the
pipeline: transport errors are logged and swallowed.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
import logging
import os
from pathlib import Path
from typing import Any
import uuid

log = logging.getLogger(__name__)

DEFAULT_NAMESPACE = "stock_project"
PRODUCER = "https://github.com/OpenLineage/OpenLineage/tree/main/client/python#stock_project"
PARENT_ENV = "OPENLINEAGE_PARENT_ID"  # "<namespace>/<job name>/<run id>", the format dbt-ol also reads


@dataclass(frozen=True)
class DatasetRef:
    namespace: str
    name: str


@dataclass
class LineageRun:
    """Handle yielded to the job body so it can attach facets learned while running."""

    run_id: str
    output_facets: dict[str, dict[str, Any]] = field(default_factory=dict)
    input_facets: dict[str, dict[str, Any]] = field(default_factory=dict)

    def output_row_count(self, dataset: DatasetRef, rows: int) -> None:
        from openlineage.client.facet_v2 import output_statistics_output_dataset

        self.output_facets.setdefault(_key(dataset), {})["outputStatistics"] = (
            output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(rowCount=int(rows))
        )

    def input_assertions(self, dataset: DatasetRef, assertions: Sequence[tuple[str, bool, str | None]]) -> None:
        """Data quality results as (assertion name, passed, column) on an input dataset."""
        from openlineage.client.facet_v2 import data_quality_assertions_dataset as dq

        facet = dq.DataQualityAssertionsDatasetFacet(
            assertions=[dq.Assertion(assertion=name, success=passed, column=column) for name, passed, column in assertions]
        )
        self.input_facets.setdefault(_key(dataset), {})["dataQualityAssertions"] = facet


def lineage_enabled(env: Mapping[str, str] | None = None) -> bool:
    environment = env if env is not None else os.environ
    return bool(environment.get("OPENLINEAGE_URL", "").strip())


def job_namespace(env: Mapping[str, str] | None = None) -> str:
    environment = env if env is not None else os.environ
    return environment.get("OPENLINEAGE_NAMESPACE", "").strip() or DEFAULT_NAMESPACE


# ---- dataset naming (must match what Spark and dbt emit) -------------------------

def s3_dataset(bucket: str, prefix: str) -> DatasetRef:
    """A lake dataset as the openlineage-spark listener names it.

    Spark normalises s3a:// to the s3://<bucket> namespace, and with
    PARTITION_PATH_PATTERN the name stops at the dataset root (no key=value parts).
    """
    return DatasetRef(namespace=f"s3://{bucket.strip('/')}", name=dataset_root(prefix))


def dataset_root(path: str) -> str:
    """Strip hive partition segments and file names: raw/x/date=2025-06-03/f.json -> raw/x."""
    parts = [part for part in path.strip("/").split("/") if part]
    root: list[str] = []
    for part in parts:
        if "=" in part:
            break
        root.append(part)
    return "/".join(root)


def duckdb_dataset(duckdb_path: Path, table: str, schema: str = "main") -> DatasetRef:
    """A DuckDB table as dbt-ol names it: namespace duckdb://<profile path>, name <db>.<schema>.<table>.

    dbt runs with DUCKDB_PATH set to the resolved absolute path, so resolve here too.
    """
    resolved = duckdb_path.resolve()
    return DatasetRef(namespace=f"duckdb://{resolved}", name=f"{resolved.stem}.{schema}.{table}")


def local_dataset(path: Path) -> DatasetRef:
    return DatasetRef(namespace="file", name=str(path.resolve()))


def api_dataset(base_url: str, path: str) -> DatasetRef:
    return DatasetRef(namespace=base_url.rstrip("/"), name=path)


def parse_parent(value: str | None) -> tuple[str, str, str] | None:
    """Split '<namespace>/<job name>/<run id>'. Job names may not contain '/', run ids are UUIDs."""
    if not value or value.count("/") < 2:
        return None
    namespace, rest = value.split("/", 1)
    job_name, run_id = rest.rsplit("/", 1)
    return namespace, job_name, run_id


# ---- emitting --------------------------------------------------------------------

@contextmanager
def lineage_run(
    job_name: str,
    inputs: Sequence[DatasetRef] = (),
    outputs: Sequence[DatasetRef] = (),
    env: Mapping[str, str] | None = None,
    client: Any = None,
) -> Iterator[LineageRun]:
    """Emit START, then COMPLETE or FAIL, for one execution of `job_name`."""
    environment = env if env is not None else os.environ
    handle = LineageRun(run_id=str(_new_run_id()))
    if client is None and not lineage_enabled(environment):
        yield handle
        return

    from openlineage.client.event_v2 import RunState

    if client is None:
        client = _client()
    namespace = job_namespace(environment)
    parent = parse_parent(environment.get(PARENT_ENV))
    _emit(client, _event(RunState.START, handle, namespace, job_name, inputs, outputs, parent))
    try:
        yield handle
    except BaseException as exc:
        _emit(client, _event(RunState.FAIL, handle, namespace, job_name, inputs, outputs, parent, error=exc))
        raise
    _emit(client, _event(RunState.COMPLETE, handle, namespace, job_name, inputs, outputs, parent))


def _event(state, handle, namespace, job_name, inputs, outputs, parent, error: BaseException | None = None):
    from datetime import datetime, timezone

    from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent
    from openlineage.client.facet_v2 import error_message_run, job_type_job, parent_run

    run_facets: dict[str, Any] = {}
    if parent is not None:
        parent_namespace, parent_job, parent_run_id = parent
        run_facets["parent"] = parent_run.ParentRunFacet(
            run=parent_run.Run(runId=parent_run_id),
            job=parent_run.Job(namespace=parent_namespace, name=parent_job),
        )
    if error is not None:
        run_facets["errorMessage"] = error_message_run.ErrorMessageRunFacet(
            message=str(error)[:4000], programmingLanguage="python"
        )
    job_facets = {"jobType": job_type_job.JobTypeJobFacet(processingType="BATCH", integration="STOCK_PROJECT", jobType="TASK")}
    return RunEvent(
        eventType=state,
        eventTime=datetime.now(timezone.utc).isoformat(),
        run=Run(runId=handle.run_id, facets=run_facets),
        job=Job(namespace=namespace, name=job_name, facets=job_facets),
        inputs=[
            InputDataset(namespace=d.namespace, name=d.name, inputFacets=handle.input_facets.get(_key(d), {}))
            for d in inputs
        ],
        outputs=[
            OutputDataset(namespace=d.namespace, name=d.name, outputFacets=handle.output_facets.get(_key(d), {}))
            for d in outputs
        ],
        producer=PRODUCER,
    )


def _emit(client: Any, event: Any) -> None:
    try:
        client.emit(event)
    except Exception:  # lineage is observability; it must never fail a data job
        log.warning("OpenLineage emit failed for %s", event.job.name, exc_info=True)


def _client() -> Any:
    from openlineage.client import OpenLineageClient

    return OpenLineageClient()  # reads OPENLINEAGE_URL / OPENLINEAGE_API_KEY from the environment


def _new_run_id() -> uuid.UUID:
    try:
        from openlineage.client.uuid import generate_new_uuid

        return generate_new_uuid()  # UUIDv7, time-ordered as the spec recommends
    except ImportError:
        return uuid.uuid4()


def _key(dataset: DatasetRef) -> str:
    return f"{dataset.namespace}|{dataset.name}"


# ---- Spark --------------------------------------------------------------------------

OPENLINEAGE_SPARK_PACKAGE = "io.openlineage:openlineage-spark_2.12:1.27.0"
# Java regex; the named group "remove" is cut from dataset names. Matches from the first
# hive partition segment (/key=value) to the end, which also drops file names below it.
PARTITION_PATH_PATTERN = "(?<remove>/[A-Za-z_]+=[^/]+.*)"


def spark_submit_lineage_args(env: Mapping[str, str] | None = None) -> tuple[list[str], list[str]]:
    """(extra --packages, extra --conf args) that attach the OpenLineage listener to spark-submit.

    Returns empty lists when lineage is disabled.
    """
    environment = env if env is not None else os.environ
    if not lineage_enabled(environment):
        return [], []
    url = environment["OPENLINEAGE_URL"].strip().rstrip("/")
    conf = {
        "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
        "spark.openlineage.transport.type": "http",
        "spark.openlineage.transport.url": url,
        "spark.openlineage.transport.endpoint": "/api/v1/lineage",
        "spark.openlineage.namespace": job_namespace(environment),
        # Name datasets by their root, not by the partition or file a run touched, so
        # one run's output (bronze/x) is the next run's input (bronze/x/trading_date=...).
        "spark.openlineage.dataset.removePath.pattern": PARTITION_PATH_PATTERN,
    }
    parent = parse_parent(environment.get(PARENT_ENV))
    if parent is not None:
        parent_namespace, parent_job, parent_run_id = parent
        conf.update(
            {
                "spark.openlineage.parentJobNamespace": parent_namespace,
                "spark.openlineage.parentJobName": parent_job,
                "spark.openlineage.parentRunId": parent_run_id,
            }
        )
    args: list[str] = []
    for key, value in conf.items():
        args.extend(["--conf", f"{key}={value}"])
    return [OPENLINEAGE_SPARK_PACKAGE], args
