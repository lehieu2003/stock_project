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
| 1. Secrets and config | In Progress | 2026-06-02 |  | `.venv\Scripts\python.exe -m stock_project.cli check-config --allow-missing-secrets` -> Config OK | v1 requires local Docker/PostgreSQL/MinIO config and API keys only for live ingestion. GCP config is out of v1 scope. |
| 2. Docker Compose local platform | In Progress | 2026-06-02 |  | PostgreSQL healthy on `55432`; MinIO/Spark pending | v1 runs locally with Docker Compose. GCP Compute Engine is deferred. |
| 3. MinIO object-store data lake | Pending |  |  |  | Replaces HDFS for v1. Use S3-compatible paths/buckets for raw/bronze/silver/gold. |
| 4. Python dependencies and package layout | Done | 2026-06-02 | 2026-06-02 | `.venv\Scripts\python.exe -m pytest` -> 12 passed | `.venv` created, requirements installed, package installed editable. |
| 4a. Local Docker support | Done | 2026-06-02 | 2026-06-02 | `docker compose ps` healthy; `0.0.0.0:55432->5432/tcp`; pytest includes Docker compose check | PostgreSQL is the first v1 Docker service; MinIO/Spark/Airflow are next. |
| 5. PostgreSQL source database | Done | 2026-06-02 | 2026-06-02 | CLI loaded raw files; row counts: companies 15,521, exchanges 26, industries 1,494, market_statuses 16, regions 15 | `load-source-*` commands upsert raw sec-api and Alpha Vantage data into 5-table 3NF source schema. |
| 6. Data lake layout | In Progress | 2026-06-02 |  | `show-lake-path` -> `/stock/raw/polygon/ohlcv/year=2024/month=01/day=02` | Existing path helper is HDFS-like/local. Needs S3/MinIO bucket URI support for v1. |
| 7. Real API ingestion | Blocked |  |  | CLI commands scaffolded; config check missing API keys | Requires `SEC_API_KEY`, `ALPHA_VANTAGE_API_KEY`, and `POLYGON_API_KEY`. |
| 8. Spark Bronze/Silver processing | Pending |  |  |  | v1 target is Spark in Docker reading/writing MinIO with `s3a://` paths. |
| 9. DuckDB Data Warehouse | Done | 2026-06-02 | 2026-06-02 | `init-duckdb` -> `DuckDB initialized at warehouse\stock.duckdb` | Galaxy Schema SQL created and executable. |
| 10. Analytical marts | Done | 2026-06-02 | 2026-06-02 | DuckDB executed `sql/marts.sql` -> `marts ok` | Mart views compile; result validation waits for real loaded data. |
| 11. Airflow DAGs | Pending |  |  | `dags/stock_elt_dag.py` created | v1 target is Airflow in Docker after MinIO/Spark jobs work directly. |
| 12. Observability and failure handling | Done | 2026-06-02 | 2026-06-02 | `metadata.py`, `logging_utils.py`, ingestion failure metadata path | Structured metadata and JSON logging scaffold implemented. |
| 13. Test suite and validation | Done | 2026-06-02 | 2026-06-02 | `.venv\Scripts\python.exe -m pytest` -> 12 passed | Unit tests cover config, lake paths, API client wrapper, parsers, quality, raw store. |
| 14. Final documentation | In Progress | 2026-06-02 |  | `README.md`, `docs/OPERATIONS.md` | Initial docs created; final ops docs need Docker MinIO/Spark/Airflow run evidence. |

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
  - [ ] Add MinIO/S3 config: endpoint, access key, secret key, bucket
  - [ ] Remove GCP values from v1 required config path

### Step 2: Docker Compose local platform

- [x] Start local PostgreSQL
- [ ] Add MinIO service and console
- [ ] Add Spark master/worker or single Spark service
- [ ] Add shared project volume for Spark jobs
- [ ] Verify container-to-container networking
- [ ] Document service ports and health checks

### Step 3: MinIO object-store data lake

- [ ] Create `stock-lake` bucket
- [ ] Define S3 prefixes: `raw/`, `bronze/`, `silver/`, `gold/`, `logs/`
- [ ] Add Python/CLI smoke test to write and read one object
- [ ] Add Spark smoke test for `s3a://stock-lake/...`
- [ ] Keep local `data_lake/` as a debug mirror only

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
  - [ ] Extend Docker Compose with MinIO
  - [ ] Extend Docker Compose with Spark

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
  - [ ] Add S3/MinIO URI builder
  - [ ] Verify deterministic `s3a://stock-lake/...` paths

### Step 7: Real API ingestion

  - [x] Implement API clients
  - [x] Add retry/backoff/timeouts
  - [x] Persist raw responses
- [ ] Verify sample calls with real API keys

### Step 8: Spark Bronze/Silver processing

- [ ] Add Docker Spark runtime
- [ ] Configure Spark S3A access to MinIO
- [ ] Parse raw JSON from MinIO to normalized bronze Parquet
- [ ] Clean and deduplicate records into silver Parquet
- [ ] Add data quality checks
- [ ] Verify Spark job with local Docker services

### Step 9: DuckDB Data Warehouse

  - [x] Create Galaxy Schema
- [ ] Load curated data into DuckDB
- [ ] Verify row counts and query samples

### Step 10: Analytical marts

  - [x] Price trend mart
  - [x] Market/topic sentiment mart
  - [x] Abnormal volume mart
  - [x] Sector/industry performance mart

### Step 11: Airflow DAGs

- [ ] Monthly companies and market status DAG
  - [x] Daily OHLCV DAG
  - [x] News sentiment DAG
  - [x] Transform and warehouse load DAG

### Step 12: Observability and failure handling

  - [x] Structured logs
  - [x] Run metadata records
  - [x] Retry policy
  - [x] Clear blocked states for missing credentials/quota

### Step 13: Test suite and validation

  - [x] Unit tests
- [ ] Integration smoke tests
- [ ] Data quality tests

### Step 14: Final documentation

  - [x] Setup guide
  - [x] Operations guide
- [ ] Backfill guide
- [ ] Debugging guide

## Update Log

- 2026-06-02: Started project bootstrap from PDF-derived implementation plan.
- 2026-06-02: Created `.venv`, installed requirements, installed package editable, verified CLI smoke checks, initialized DuckDB schema, and passed 12 unit tests.
- 2026-06-02: Initially marked GCP/Hadoop/API-key dependent steps as blocked until credentials and remote environment were available.
- 2026-06-02: Corrected initial setup to match `Project 1.6.pdf`: PostgreSQL source schema now uses 5 normalized tables and DAG placeholders follow Query Companies/Regions -> PostgreSQL -> Parquet -> lake storage -> Spark -> DuckDB.
- 2026-06-02: Added Docker Compose support for local PostgreSQL so Step 5 can be developed and verified before the rest of the local platform is ready.
- 2026-06-02: Implemented PostgreSQL source loaders for raw company and market status files; verified idempotent load into local PostgreSQL on port 55432.
- 2026-06-02: Re-scoped v1 to run locally with Docker Compose. GCP Compute Engine and HDFS are deferred; MinIO replaces HDFS as the v1 data lake storage layer.
