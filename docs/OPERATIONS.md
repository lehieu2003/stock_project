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
python -m stock_project.cli export-marts --refresh
python -m http.server 8088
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
Run `export-marts` to write dashboard-ready JSON files under
`dashboard/data/`.
Serve the repository root and open `http://localhost:8088/dashboard_report/` to
view the static dashboard.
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
Backfill should move through the same layers as the daily DAG: raw JSON,
MinIO sync, Spark Bronze, Spark Silver, DuckDB load, mart refresh, and warehouse
validation.

```powershell
python -m stock_project.cli ingest-ohlcv --ticker AAPL --date 2024-01-02
python -m stock_project.cli ingest-news --time-from 20240101T0000 --time-to 20240102T0000 --tickers AAPL
python -m stock_project.cli sync-raw-to-object-store
docker compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_bronze_ohlcv.py
docker compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_silver_ohlcv.py
docker compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_bronze_news_sentiment.py
docker compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_silver_news_sentiment.py
python -m stock_project.cli load-warehouse-ohlcv
python -m stock_project.cli load-warehouse-news
python -m stock_project.cli refresh-marts
python -m stock_project.cli validate-warehouse
python -m stock_project.cli export-marts --refresh
```

For a larger OHLCV backfill, run one ticker/date at a time first, confirm the
raw file appears under `data_lake/raw/polygon/ohlcv/date=...`, then expand the
date list. For a larger news backfill, use narrow Alpha Vantage time windows
such as one day at a time to reduce API quota and retry impact.

If Airflow should do the backfill orchestration, set the relevant `.env` values
and trigger `stock_elt_daily` manually from the UI. Use explicit dates/windows
instead of relying on defaults:

```powershell
AIRFLOW_ENABLE_LIVE_INGESTION=true
AIRFLOW_LIVE_INGEST_DATASETS=ohlcv,news
AIRFLOW_OHLCV_TICKERS=AAPL
AIRFLOW_OHLCV_DATE=2024-01-02
AIRFLOW_NEWS_TIME_FROM=20240101T0000
AIRFLOW_NEWS_TIME_TO=20240102T0000
AIRFLOW_NEWS_TICKERS=AAPL
```

After changing `.env` values used by Airflow, recreate the Airflow container:

```powershell
docker compose up -d --force-recreate airflow
```

## Debug Failed Ingestion

1. Check the command output.
2. Check `data_lake/logs/ingestion_runs.jsonl`.
3. Confirm API keys exist in `.env`.
4. Retry with a smaller date window or a single ticker.

## Debug Pipeline Failures

Start with the failing layer. Do not rerun the whole pipeline until the failed
layer works directly.

### Airflow

Check task logs in `http://localhost:8080` first. The daily DAG is
`stock_elt_daily`; the monthly source DAG is `stock_source_monthly`.

Useful commands:

```powershell
docker compose ps
docker compose logs --tail=200 airflow
docker compose exec -T airflow airflow dags list
docker compose exec -T -e AIRFLOW_ENABLE_LIVE_INGESTION=false airflow airflow dags test stock_elt_daily 2026-06-03
```

If `.env` changed, recreate Airflow. Existing containers do not always pick up
changed environment variables:

```powershell
docker compose up -d --force-recreate airflow
```

### MinIO

Open `http://localhost:9001` and check bucket `stock-lake`. Expected prefixes
for the daily path are:

- `raw/polygon/ohlcv/`
- `raw/alpha_vantage/news_sentiment/`
- `bronze/polygon/ohlcv/`
- `bronze/alpha_vantage/news_sentiment/`
- `silver/polygon/ohlcv/`
- `silver/alpha_vantage/news_sentiment/`

If raw files exist locally but not in MinIO, rerun:

```powershell
python -m stock_project.cli sync-raw-to-object-store
python -m stock_project.cli check-object-store
```

### Spark

Run the failing Spark script directly in the long-running Spark container:

```powershell
docker compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_silver_ohlcv.py
```

Common Spark problems:

- `ClassNotFoundException` for S3A classes: keep `--packages org.apache.hadoop:hadoop-aws:3.3.4`.
- MinIO connection errors: verify `MINIO_INTERNAL_ENDPOINT=http://minio:9000` inside Docker.
- No input files: check the matching `raw/` or `bronze/` prefix in MinIO.

### DuckDB

Airflow writes the debug-friendly DuckDB file to:

```text
warehouse/stock_airflow.duckdb
```

Close VS Code DuckDB connections before running Airflow or warehouse load
commands. DuckDB uses file locks, so an open editor connection can block writes.

Verify warehouse data:

```powershell
python -m stock_project.cli validate-warehouse
python -m stock_project.cli export-marts --refresh
```

If a manual command runs from inside the Airflow container, use project-relative
or absolute paths from `/opt/stock_project`, for example:

```powershell
docker compose exec -T airflow bash -lc "cd /opt/stock_project && python -m stock_project.cli refresh-marts"
```

### API Keys And Quota

Live API calls require `.env` values for the selected dataset:

- `POLYGON_API_KEY` for OHLCV.
- `ALPHA_VANTAGE_API_KEY` for news and market status.
- `SEC_API_KEY` for company mapping.

For quota or rate-limit failures, reduce the request window and rerun one
ticker or one day at a time.

## Add A New Source

1. Add a client method in the API client layer.
2. Add an ingestion wrapper that persists raw JSON and metadata.
3. Add parser and quality checks.
4. Add tests with a fake response/session.
5. Add Airflow orchestration only after the command works directly.
