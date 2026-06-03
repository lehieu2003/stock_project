# Stock Data Engineering Implementation Plan

## Status Legend

- `Pending`: not started
- `In Progress`: currently being implemented
- `Done`: completed and verified
- `Blocked`: blocked by missing credentials, environment access, or external dependency

## Step Status

| Step | Status | Started | Completed | Evidence | Notes |
|---|---|---:|---:|---|---|
| 0. Project bootstrap and tracking docs | Done | 2026-06-02 | 2026-06-02 | `Get-ChildItem`; files created under docs/config/src/dags/sql/tests/data_lake | Repo scaffold, README, ignore rules, and tracker created. |
| 1. Secrets and config | Done | 2026-06-02 | 2026-06-02 | `.venv\Scripts\python.exe -m stock_project.cli check-config --allow-missing-secrets` -> Config OK | v1 local Docker/PostgreSQL/MinIO config is in `.env.example`; API keys are only required for live ingestion. GCP config is out of v1 required path. |
| 2. Docker Compose local platform | In Progress | 2026-06-02 |  | `docker compose ps` healthy for PostgreSQL, MinIO, and Spark | PostgreSQL, MinIO, and Spark are running locally. Airflow is pending. |
| 3. MinIO object-store data lake | Done | 2026-06-02 | 2026-06-02 | Python smoke wrote/read `s3://stock-lake/logs/smoke/...`; Spark smoke wrote/read `s3a://stock-lake/logs/spark_smoke/...` | MinIO service, bucket init, S3 config, Python smoke, and Spark S3A smoke are verified. |
| 4. Python dependencies and package layout | Done | 2026-06-02 | 2026-06-02 | `.venv\Scripts\python.exe -m pytest` -> 20 passed | `.venv` created, requirements installed, package installed editable. |
| 4a. Local Docker support | Done | 2026-06-02 | 2026-06-02 | `docker compose ps` healthy; PostgreSQL `55432->5432`, MinIO `9000/9001`; pytest includes Docker compose checks | PostgreSQL and MinIO are implemented as v1 Docker services; Spark/Airflow are next. |
| 5. PostgreSQL source database | Done | 2026-06-02 | 2026-06-02 | CLI loaded raw files; row counts: companies 15,521, exchanges 26, industries 1,494, market_statuses 16, regions 15 | `load-source-*` commands upsert raw sec-api and Alpha Vantage data into 5-table 3NF source schema. |
| 6. Data lake layout | Done | 2026-06-02 | 2026-06-02 | `show-lake-path --backend s3a` -> `s3a://stock-lake/raw/polygon/ohlcv/year=2025/month=06/day=03` | Local/HDFS-like paths and S3A/MinIO URI helpers are implemented. |
| 7. Real API ingestion | In Progress | 2026-06-03 |  | Airflow live ingestion task added behind env flags; daily `ohlcv,news` run verified with real API keys | Source monthly live calls remain optional because company loads are larger. |
| 8. Spark Bronze/Silver processing | In Progress | 2026-06-02 |  | Spark smoke wrote/read Parquet through `s3a://stock-lake/logs/spark_smoke/...`; OHLCV and news bronze/silver jobs added | Spark Docker runtime and S3A access are verified for the first two daily datasets. |
| 9. DuckDB Data Warehouse | Done | 2026-06-02 | 2026-06-03 | `load-warehouse-news` -> `dim_news=50`; DuckDB query counts: `fact_news_topics=147`, `fact_news_companies=165` | Galaxy Schema SQL is executable; price and sentiment facts have verified load paths. |
| 10. Analytical marts | Done | 2026-06-02 | 2026-06-03 | `refresh-marts` -> `mart_price_trends=1` after Silver OHLCV warehouse load | v1 gold layer is DuckDB mart views. |
| 11. Airflow DAGs | Done | 2026-06-02 | 2026-06-03 | `airflow dags test stock_elt_daily 2026-06-03` -> DagRun state `success` | Daily DAG handles optional OHLCV/news ingestion through marts; monthly source DAG handles companies and market status. |
| 12. Observability and failure handling | Done | 2026-06-02 | 2026-06-02 | `metadata.py`, `logging_utils.py`, ingestion failure metadata path | Structured metadata and JSON logging scaffold implemented. |
| 13. Test suite and validation | Done | 2026-06-02 | 2026-06-03 | `.venv\Scripts\python.exe -m pytest` -> 31 passed; Airflow validation task -> warehouse counts OK | Unit tests cover core modules; DAG validation checks warehouse and mart row counts after pipeline runs. |
| 14. Final documentation | Done | 2026-06-02 | 2026-06-03 | `docs/OPERATIONS.md` backfill/debug guide; `docs/FRONTEND_DASHBOARD.md` frontend decision | v1 operations docs now cover setup, backfill, debugging, and dashboard direction. |
| 15. Frontend dashboard | Done | 2026-06-03 | 2026-06-03 | `pytest` -> 34 passed; HTTP checks for `/dashboard_report/` and exported JSON returned 200 | v1 dashboard uses plain HTML/CSS/JS reading exported DuckDB mart JSON, not Power BI. |

## Implementation Checklist

### Step 0: Project bootstrap and tracking docs

  - [x] Create directories: `docs`, `config`, `src`, `dags`, `sql`, `tests`, `data_lake`
  - [x] Create implementation tracker
  - [x] Create `.gitignore`
  - [x] Create minimal README
  - [x] Verify expected files exist

### Step 1: Secrets and config

  - [x] Create `.env.example`
  - [x] Implement environment config loader
  - [x] Fail clearly when required secrets are missing
  - [x] Add config validation command
  - [x] Add MinIO/S3 config: endpoint, access key, secret key, bucket
  - [x] Remove GCP values from v1 required config path

### Step 2: Docker Compose local platform

- [x] Start local PostgreSQL
- [x] Add MinIO service and console
- [x] Add Spark master/worker or single Spark service
- [x] Add shared project volume for Spark jobs
- [x] Verify container-to-container networking for MinIO bucket init
- [ ] Document service ports and health checks

### Step 3: MinIO object-store data lake

- [x] Create `stock-lake` bucket
- [x] Define S3 prefixes: `raw/`, `bronze/`, `silver/`, `gold/`, `logs/`
- [x] Add Python/CLI smoke test to write and read one object
- [x] Add Spark smoke test for `s3a://stock-lake/...`
- [x] Keep local `data_lake/` as a debug mirror only

### Step 4: Python dependencies and package layout

  - [x] Create dependency manifest
  - [x] Create package layout
  - [x] Add CLI entrypoints
  - [x] Verify imports

### Step 4a: Local Docker support

  - [x] Add Docker Compose service for local PostgreSQL
  - [x] Mount 3NF source schema as first-start init script
  - [x] Document local Docker commands
  - [x] Verify Docker Compose configuration
  - [x] Verify `docker compose up -d postgres` and healthcheck
  - [x] Extend Docker Compose with MinIO
  - [x] Extend Docker Compose with Spark

### Step 5: PostgreSQL source database

  - [x] Create 5-table 3NF source schema for Companies and Regions/Market Status
  - [x] Add idempotent source schema and upsert loaders
  - [x] Implement company and market status upserts
  - [x] Verify real ingest row counts

### Step 6: Data lake layout

  - [x] Define raw/bronze/silver/gold paths
  - [x] Add partition helpers
  - [x] Support local mirror paths for debugging
  - [x] Verify deterministic local/HDFS-like paths
  - [x] Add S3/MinIO URI builder
  - [x] Verify deterministic `s3a://stock-lake/...` paths

### Step 7: Real API ingestion

  - [x] Implement API clients
  - [x] Add retry/backoff/timeouts
  - [x] Persist raw responses
- [x] Add optional Airflow live ingestion task
- [x] Verify daily OHLCV/news sample calls with real API keys
- [ ] Verify monthly source sample calls with real API keys

### Step 8: Spark Bronze/Silver processing

- [x] Add Docker Spark runtime
- [x] Configure Spark S3A access to MinIO
- [x] Parse raw Polygon OHLCV JSON from MinIO to normalized bronze Parquet
- [x] Clean and deduplicate Polygon OHLCV records into silver Parquet
- [x] Parse raw Alpha Vantage news sentiment JSON from MinIO to normalized bronze Parquet
- [x] Clean and deduplicate news sentiment into silver Parquet
- [x] Add OHLCV data quality checks
- [x] Verify Spark job with local Docker services

### Step 9: DuckDB Data Warehouse

  - [x] Create Galaxy Schema
- [x] Load curated Silver OHLCV data into DuckDB
- [x] Load curated Silver news sentiment data into DuckDB
- [x] Verify row counts and query samples

### Step 10: Analytical marts

  - [x] Price trend mart
  - [x] Market/topic sentiment mart
  - [x] Abnormal volume mart
  - [x] Sector/industry performance mart
  - [x] Add mart refresh CLI command
  - [x] Add mart refresh to Airflow DAG

### Step 11: Airflow DAGs

- [x] Monthly companies and market status DAG
  - [x] Daily OHLCV DAG
  - [x] News sentiment DAG
  - [x] Transform and warehouse load DAG
  - [x] Add Airflow Docker service
  - [x] Orchestrate local v1 OHLCV pipeline end to end
  - [x] Orchestrate local v1 news sentiment pipeline end to end

### Step 12: Observability and failure handling

  - [x] Structured logs
  - [x] Run metadata records
  - [x] Retry policy
  - [x] Clear blocked states for missing credentials/quota

### Step 13: Test suite and validation

  - [x] Unit tests
- [x] Integration smoke tests
- [x] Data quality tests

### Step 14: Final documentation

  - [x] Setup guide
  - [x] Operations guide
- [x] Backfill guide
- [x] Debugging guide

### Step 15: Frontend dashboard

- [x] Add mart export command for static dashboard JSON
- [x] Build plain HTML/CSS/JS dashboard
- [x] Add dashboard smoke test
- [x] Document dashboard local usage

## Update Log

- 2026-06-02: Started project bootstrap from PDF-derived implementation plan.
- 2026-06-02: Created `.venv`, installed requirements, installed package editable, verified CLI smoke checks, initialized DuckDB schema, and passed 12 unit tests.
- 2026-06-02: Initially marked GCP/Hadoop/API-key dependent steps as blocked until credentials and remote environment were available.
- 2026-06-02: Corrected initial setup to match `Project 1.6.pdf`: PostgreSQL source schema now uses 5 normalized tables and DAG placeholders follow Query Companies/Regions -> PostgreSQL -> Parquet -> lake storage -> Spark -> DuckDB.
- 2026-06-02: Added Docker Compose support for local PostgreSQL so Step 5 can be developed and verified before the rest of the local platform is ready.
- 2026-06-02: Implemented PostgreSQL source loaders for raw company and market status files; verified idempotent load into local PostgreSQL on port 55432.
- 2026-06-02: Re-scoped v1 to run locally with Docker Compose. GCP Compute Engine and HDFS are deferred; MinIO replaces HDFS as the v1 data lake storage layer.
- 2026-06-02: Added MinIO and bucket initialization to Docker Compose, configured S3/MinIO app settings, added S3A path building, and verified Python write/read smoke check against `stock-lake`.
- 2026-06-02: Added Spark Docker service and Spark MinIO smoke script for writing/reading Parquet through `s3a://stock-lake/...`.
- 2026-06-02: Added local raw-to-MinIO sync and the first Spark bronze job for Polygon daily OHLCV.
- 2026-06-02: Added the first Spark silver job for validated, deduplicated Polygon daily OHLCV Parquet.
- 2026-06-02: Added DuckDB warehouse loader for Silver OHLCV into `dim_companies`, `dim_times`, and `fact_candles`.
- 2026-06-02: Added Airflow Docker service and DAG orchestration for raw sync, Spark bronze, Spark silver, and DuckDB warehouse load.
- 2026-06-03: Added `refresh-marts` as the v1 gold layer step and appended it to the Airflow DAG.
- 2026-06-03: Added optional live raw API ingestion at the start of the Airflow DAG, controlled by `.env`.
- 2026-06-03: Split monthly source ingestion into `stock_source_monthly` and kept daily live ingestion focused on OHLCV/news.
- 2026-06-03: Added Spark bronze/silver processing and DuckDB warehouse loading for Alpha Vantage news sentiment.
- 2026-06-03: Verified Silver news sentiment warehouse load and sentiment mart counts in DuckDB.
- 2026-06-03: Verified `stock_elt_daily` Airflow DAG end to end against existing raw files with live ingestion disabled.
- 2026-06-03: Added `validate-warehouse` and appended it to the daily Airflow DAG to check table and mart row counts after refresh.
- 2026-06-03: Completed v1 backfill/debugging docs and recorded the decision to build a plain HTML/CSS/JS dashboard instead of Power BI.
- 2026-06-03: Added `export-marts` to write DuckDB mart views as dashboard-ready JSON.
- 2026-06-03: Added the first static HTML/CSS/JS dashboard under `dashboard_report/`.
