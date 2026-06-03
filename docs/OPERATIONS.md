# Operations Guide

## Version 1 Runtime

Version 1 runs locally with Docker Compose. PostgreSQL, MinIO, and Spark are
available. MinIO replaces HDFS for the v1 data lake, and Spark reads/writes
Parquet through S3A paths such as `s3a://stock-lake/bronze/...`.

GCP Compute Engine and HDFS are deferred until after the Docker pipeline works
end to end.

Start the local platform pieces that exist today:

```powershell
docker compose up -d postgres minio minio-init spark airflow
python -m stock_project.cli check-object-store
python -m stock_project.cli sync-raw-to-object-store
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_minio_smoke.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_bronze_ohlcv.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_silver_ohlcv.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_bronze_news_sentiment.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_silver_news_sentiment.py
python -m stock_project.cli load-warehouse-ohlcv
python -m stock_project.cli load-warehouse-news
python -m stock_project.cli refresh-marts
python -m stock_project.cli validate-warehouse
```

MinIO endpoints:

- S3 API: `http://localhost:9000`
- Console: `http://localhost:9001`
- Bucket: `stock-lake`

Spark runs as a Docker Compose service for v1 smoke tests. Use `local[*]`
until the bronze/silver jobs need a standalone Spark master/worker topology.
The first bronze job normalizes Polygon daily OHLCV JSON from
`raw/polygon/ohlcv/...` into partitioned Parquet at `bronze/polygon/ohlcv`.
The first silver job validates OHLCV price ranges, removes duplicate
`ticker`/`trading_date` rows, and writes `silver/polygon/ohlcv`.
The news bronze/silver jobs normalize Alpha Vantage `feed` articles, preserve
topic and ticker sentiment arrays, deduplicate by stable article hash, and
write `silver/alpha_vantage/news_sentiment`.
The warehouse loader reads Silver OHLCV parquet from MinIO and loads DuckDB
`dim_companies`, `dim_times`, and `fact_candles`. The news loader populates
`dim_news`, `dim_topics`, `fact_news_topics`, and `fact_news_companies`.
Version 1 treats DuckDB mart views as the gold layer; `refresh-marts` creates
or replaces those analytical views. Run `validate-warehouse` after refreshing
marts to verify that the core warehouse tables and daily analytical marts are
present and non-empty.
The Airflow container writes its DuckDB runtime file to the mounted project
folder at `/opt/stock_project/warehouse/stock_airflow.duckdb`, which appears on
Windows as `warehouse/stock_airflow.duckdb`. Close any VS Code DuckDB connection
to that file before running the Airflow DAG, because DuckDB uses file locks.

Airflow UI:

- URL: `http://localhost:8080`
- Daily DAG: `stock_elt_daily`
- Monthly source DAG: `stock_source_monthly`
- Username/password: `admin` / `admin` by default.

The first daily Airflow task is live raw ingestion. It is disabled by default
so the local DAG can run from sample files without API keys. Daily ingestion is
intended for `ohlcv` and `news`; company and market-status loads are kept in
the monthly source DAG because they are larger, lower-frequency source
refreshes. To enable daily API calls, set these values in `.env` and recreate
the Airflow container:

```powershell
AIRFLOW_ENABLE_LIVE_INGESTION=true
AIRFLOW_LIVE_INGEST_DATASETS=ohlcv,news
AIRFLOW_OHLCV_TICKERS=AAPL,MSFT
AIRFLOW_OHLCV_DATE=2025-06-03
```

To enable the monthly PostgreSQL source refresh:

```powershell
AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION=true
AIRFLOW_COMPANY_EXCHANGES=NASDAQ,NYSE
AIRFLOW_MARKET_STATUS_SNAPSHOT_MONTH=2026-06
```

Leave `AIRFLOW_MARKET_STATUS_SNAPSHOT_MONTH` empty to use the current UTC
month. `AIRFLOW_COMMAND_TIMEOUT_SECONDS` controls the timeout for Python
commands launched by Airflow.

## Backfill

Use small windows first. Verify raw output and metadata before expanding a run.

```powershell
python -m stock_project.cli ingest-ohlcv --ticker AAPL --date 2024-01-02
python -m stock_project.cli ingest-news --time-from 20240101T0000 --time-to 20240102T0000 --tickers AAPL
```

## Debug Failed Ingestion

1. Check the command output.
2. Check `data_lake/logs/ingestion_runs.jsonl`.
3. Confirm API keys exist in `.env`.
4. Retry with a smaller date window or a single ticker.

## Add A New Source

1. Add a client method in the API client layer.
2. Add an ingestion wrapper that persists raw JSON and metadata.
3. Add parser and quality checks.
4. Add tests with a fake response/session.
5. Add Airflow orchestration only after the command works directly.
