# Project Structure

This project is organized by data engineering responsibility, not by generic
file type.

## Runtime Package

Main code lives under `src/stock_project`.

```text
stock_project/
  cli.py                  Command-line entrypoints for local runs.
  config.py               Environment loading and validation.

  external/               Clients for third-party APIs.
    api_clients.py        SEC API, Alpha Vantage, Polygon clients.

  pipelines/              Pipeline-level orchestration code.
    raw_ingestion.py      API -> raw JSON data lake ingestion.

  processing/             Data parsing and quality rules.
    parsers.py            Raw provider payload -> typed Python records.
    quality.py            Data quality validators.

  spark_ops/              Shared helpers for Docker Spark jobs.
    minio.py              Spark S3A configuration and S3A path helpers.

  storage/                Storage adapters and path conventions.
    lake_paths.py         Local and S3 data lake path builders.
    raw_store.py          Local raw JSON writer.
    metadata.py           JSONL run metadata writer.
    object_store.py       S3 object store sync and smoke checks.
    source_db.py          PostgreSQL source-table loaders and upserts.

  warehouse_ops/          Analytical warehouse setup/load helpers.
    duckdb.py             DuckDB schema initialization.

  observability/          Logging and operational signals.
    logging.py            Structured JSON logging setup.
```

## Import Paths

Use the domain paths directly:

```python
from stock_project.storage.lake_paths import LakePathBuilder
from stock_project.storage.source_db import load_source_companies
from stock_project.processing.parsers import parse_company
from stock_project.external.api_clients import AlphaVantageClient
```

## Data and SQL

```text
data_lake/        Local development mirror of raw/bronze/silver/gold/logs.
sql/              PostgreSQL source schema, DuckDB warehouse schema, marts.
dags/             Airflow DAG definitions.
config/hadoop/    Legacy Hadoop XML templates kept for post-v1 reference.
scripts/          Operational smoke tests and one-off local commands.
tests/            Unit and smoke tests.
docs/             Project plan, operations notes, and structure docs.
```

## Dependency Direction

The intended dependency flow is:

```text
cli
  -> pipelines
     -> external
     -> storage
     -> processing
  -> warehouse_ops
```

Lower-level modules should not import `cli.py`. Storage code should avoid
calling API clients. Processing code should stay pure where possible so it is
easy to test.
