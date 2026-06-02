# Stock Data Engineering Project

This project implements the stock market ELT design from `Project 1.6.pdf`.
The target architecture is GCP Compute Engine with Hadoop HDFS/YARN, Spark,
Airflow, PostgreSQL as a source database, and DuckDB as the analytical
warehouse.

## Current Status

Track implementation progress in `docs/IMPLEMENTATION_PLAN.md`.

## Local Development

1. Create and activate a Python virtual environment.
2. Install dependencies:

```powershell
pip install -r requirements.txt
pip install -e .
```

3. Copy `.env.example` to `.env` and fill API/database/GCP values.
4. Validate config:

```powershell
python -m stock_project.cli check-config
```

## Main Commands

```powershell
python -m stock_project.cli check-config
python -m stock_project.cli init-duckdb
python -m stock_project.cli show-lake-path --layer raw --source polygon --dataset ohlcv --date 2024-01-02
python -m stock_project.cli ingest-companies --exchange NYSE
python -m stock_project.cli ingest-market-status --snapshot-month 2024-06
python -m stock_project.cli ingest-news --time-from 20240101T0000 --time-to 20240102T0000
python -m stock_project.cli ingest-ohlcv --ticker AAPL --date 2024-01-02
```

## Architecture

- Raw API responses are persisted unchanged.
- Bronze/Silver/Gold data is stored as Parquet.
- PostgreSQL stores slow-changing source data from `sec-api.io` and Alpha
  Vantage market status.
- DuckDB exposes the analytical Galaxy Schema and marts.
- Airflow orchestrates ingestion, transformation, quality checks, and warehouse
  loads.

## Secrets

Do not commit `.env`, API responses, logs, DuckDB files, or generated data.
