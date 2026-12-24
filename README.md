# Stock Data Engineering Project

[![CI](https://github.com/lehieu2003/stock_project/actions/workflows/ci.yml/badge.svg)](https://github.com/lehieu2003/stock_project/actions/workflows/ci.yml)

This project implements the stock market ELT design from `Project 1.6.pdf`.
Version 1 targets local Docker Compose with PostgreSQL, an S3 object store
(SeaweedFS), Spark, Airflow,
and DuckDB. GCP Compute Engine and HDFS are deferred until after the local
pipeline is working end to end.

## Current Status

Track implementation progress in `docs/IMPLEMENTATION_PLAN.md`.
Project package layout is described in `docs/PROJECT_STRUCTURE.md`.
The v1 dashboard direction is documented in `docs/FRONTEND_DASHBOARD.md`.

## Local Development

1. Create and activate a Python virtual environment.
2. Install dependencies:

```powershell
pip install -r requirements.txt
pip install -r requirements-dbt.txt   # dbt + dbt-ol (ideally in a separate venv)
pip install -e .
```

3. Copy `.env.example` to `.env` and fill API/database values.
4. Lint and test (what CI runs first):

```powershell
pip install -r requirements-dev.txt
ruff check .
pytest
```

5. Validate config:

```powershell
python -m stock_project.cli check-config
```

## Local Docker Services

Docker Compose is the v1 runtime: PostgreSQL, an S3-compatible object store,
Spark and Airflow.

Start the stack:

```powershell
docker compose up -d postgres object-store object-store-init spark airflow
```

The container initializes the 5-table 3NF source schema from
`sql/postgres_source_schema.sql` on first startup.
The object store is SeaweedFS (S3 API on `http://localhost:9000`, file browser
on `http://localhost:8888/buckets/stock-lake/`). It replaced MinIO, whose
images are no longer published on Docker Hub. Settings keep their `MINIO_*`
names, so existing `.env` files still work; inside Docker the endpoint is now
`http://object-store:9000`.

Optional profiles: `--profile lineage` (Marquez) and `--profile rag`
(OpenSearch plus the `rag-api` container serving the HTTP API on
`http://localhost:8000/docs`):

```powershell
docker compose --profile rag up -d --build opensearch rag-api
```

Stop the stack:

```powershell
docker compose down
```

## Main Commands

```powershell
python -m stock_project.cli check-config
python -m stock_project.cli check-object-store
python -m stock_project.cli sync-raw-to-object-store
python -m stock_project.cli init-duckdb
python -m stock_project.cli show-lake-path --layer raw --source polygon --dataset ohlcv --date 2024-01-02
python -m stock_project.cli show-lake-path --backend s3a --layer raw --source polygon --dataset ohlcv --date 2024-01-02
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_minio_smoke.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_bronze_ohlcv.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_silver_ohlcv.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_bronze_news_sentiment.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_silver_news_sentiment.py
python -m stock_project.cli load-warehouse-ohlcv
python -m stock_project.cli load-warehouse-news
python -m stock_project.cli export-source-companies   # PostgreSQL companies -> Parquet snapshot
python -m stock_project.cli load-warehouse-companies  # newest snapshot -> dim_companies
python -m stock_project.cli dq-silver --dataset ohlcv --date 2025-06-03
python -m stock_project.cli refresh-marts          # dbt build (models + data tests)
python -m stock_project.cli check-freshness        # dbt source freshness
python -m stock_project.cli validate-warehouse
python -m stock_project.cli export-marts --refresh
python -m http.server 8088
python -m stock_project.cli ingest-companies --exchange NYSE
python -m stock_project.cli ingest-market-status --snapshot-month 2024-06
python -m stock_project.cli ingest-news --time-from 20240101T0000 --time-to 20240102T0000
python -m stock_project.cli ingest-ohlcv --ticker AAPL --date 2024-01-02

# Documents / RAG (pip install -r requirements-rag.txt, or run inside rag-api)
python -m stock_project.cli ingest-filings --tickers AAPL,MSFT --forms 10-K,10-Q
python -m stock_project.cli rag-index --retire-missing-local
python -m stock_project.cli rag-search "supply chain risks" --ticker AAPL
python -m stock_project.cli rag-ask "How did net sales change last year?" --ticker AAPL
python -m stock_project.cli rag-dq
python -m stock_project.cli rag-eval --eval-set config/rag/eval_filings.yaml
python -m stock_project.serving.mcp_server          # MCP server (stdio)
```

Airflow runs `stock_elt_daily` end to end for daily OHLCV/news market data,
on weekdays, one trading day per run. Every Spark job, the raw sync and the
DuckDB loads accept `--date YYYY-MM-DD` to process and overwrite only that
date's partition (idempotent reruns); without it they rebuild everything.
See "Incremental Processing" in `docs/OPERATIONS.md`.
By default it skips live API calls and uses existing local raw files. Set
`AIRFLOW_ENABLE_LIVE_INGESTION=true` and choose `AIRFLOW_LIVE_INGEST_DATASETS`
in `.env` when you want the DAG to pull fresh raw data before syncing to
the object store. Company and market-status source loads live in `stock_source_monthly`.

The static dashboard lives in `dashboard_report/`. After exporting marts, serve
the repo root and open `http://localhost:8088/dashboard_report/`.

## Project Images

![Project image 1](images/image_1.png)

![Project image 2](images/image_2.png)

![Project image 3](images/image_3.png)

## Architecture

- `sec-api.io` company data and Alpha Vantage market status/regions are queried
  by Python, normalized, and loaded into PostgreSQL 3NF source tables.
- PostgreSQL companies are exported to the data lake as a Parquet snapshot, then
  loaded into DuckDB `dim_companies`. The data is already normalized, so this path
  does not use Spark.
- Alpha Vantage news sentiment and Polygon OHLC data are queried as JSON and
  converted to Parquet for the data lake.
- Parquet data is stored in the S3 object store (SeaweedFS), then transformed with Spark using S3A paths.
- DuckDB holds the analytical Galaxy Schema; dbt (`dbt/`) builds staging views
  and mart tables on top of it and tests them.
- Data quality checks run on raw payloads and every Silver partition before it
  is loaded; results are kept in the `dq_results` table.
- OpenLineage (optional, Marquez UI) traces every dataset from the source APIs
  through Spark, DuckDB and dbt to the dashboard files.
- SEC 10-K/10-Q filings (EDGAR) and local PDF/DOCX/Markdown documents are
  parsed by section, chunked, embedded locally (fastembed, bge-small) and
  stored with versions in PostgreSQL/pgvector; OpenSearch holds a BM25 index.
  Hybrid search fuses both with Reciprocal Rank Fusion; `/ask` answers with
  numbered citations through Gemini. A FastAPI service and an MCP server
  expose search, answers and the price/sentiment marts to apps and AI agents.
- Airflow orchestrates ingestion, transformation, quality checks, and warehouse
  loads; `stock_documents_rag` refreshes the document index weekly.

See `docs/OPERATIONS.md` for dbt, data quality, lineage and RAG details.

## Secrets

Do not commit `.env`, API responses, logs, DuckDB files, or generated data.
`SEC_EDGAR_USER_AGENT` and `GEMINI_API_KEY` belong in `.env` only.
