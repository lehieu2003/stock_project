# Operations Guide

## Version 1 Runtime

Version 1 runs locally with Docker Compose. PostgreSQL, an S3-compatible object
store, and Spark are available. The object store replaces HDFS for the v1 data
lake, and Spark reads/writes
Parquet through S3A paths such as `s3a://stock-lake/bronze/...`.

GCP Compute Engine and HDFS are deferred until after the Docker pipeline works
end to end.

Start the local platform pieces that exist today:

```powershell
docker compose up -d postgres object-store object-store-init spark airflow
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
python -m stock_project.cli check-freshness
python -m stock_project.cli validate-warehouse
python -m stock_project.cli export-marts --refresh
python -m http.server 8088
```

Object store (SeaweedFS, service `object-store`):

- S3 API: `http://localhost:9000` from the host, `http://object-store:9000`
  inside Docker
- File browser: `http://localhost:8888/buckets/stock-lake/`
- Bucket: `stock-lake`, created by `object-store-init`
- Credentials: `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`, which must match
  `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`

SeaweedFS replaced MinIO because the `minio/minio` and `minio/mc` images are no
longer published on Docker Hub. The `MINIO_*` setting names and the
`spark_ops/minio.py` module keep their names for compatibility; they refer to
whichever S3 endpoint is configured. Data from an old MinIO volume is not
migrated: re-run `sync-raw-to-object-store` and a full rebuild.

Spark runs as a Docker Compose service for v1 smoke tests. Use `local[*]`
until the bronze/silver jobs need a standalone Spark master/worker topology.
The first bronze job normalizes Polygon daily OHLCV JSON from
`raw/polygon/ohlcv/...` into partitioned Parquet at `bronze/polygon/ohlcv`.
The first silver job validates OHLCV price ranges, removes duplicate
`ticker`/`trading_date` rows, and writes `silver/polygon/ohlcv`.
The news bronze/silver jobs normalize Alpha Vantage `feed` articles, preserve
topic and ticker sentiment arrays, deduplicate by stable article hash, and
write `silver/alpha_vantage/news_sentiment`.
The warehouse loader reads Silver OHLCV parquet from the object store and loads DuckDB
`dim_companies`, `dim_times`, and `fact_candles`. The news loader populates
`dim_news`, `dim_topics`, `fact_news_topics`, and `fact_news_companies`.
The gold layer is the dbt project in `dbt/` (see "dbt Transformations").
`refresh-marts` runs `dbt build`: staging views, mart tables and every dbt
data test. Run `validate-warehouse` afterwards to verify that the core
warehouse tables and marts are present and non-empty.
Run `export-marts` to write dashboard-ready JSON files under
`dashboard/data/`.
Serve the repository root and open `http://localhost:8088/dashboard_report/` to
view the static dashboard.
The Airflow container writes its DuckDB runtime file to the mounted project
folder at `/opt/stock_project/warehouse/stock_airflow.duckdb`, which appears on
Windows as `warehouse/stock_airflow.duckdb`. Close any VS Code DuckDB connection
to that file before running the Airflow DAG, because DuckDB uses file locks.

## Incremental Processing

Every lake job runs in one of two modes:

- **Incremental** (`--date YYYY-MM-DD`, or `PROCESS_DATE`): reads only that
  date's partition and replaces only that partition in the output, using Spark
  dynamic partition overwrite. Rerunning the same date is idempotent; other
  dates are untouched.
- **Full rebuild** (no date): reads everything and rewrites the whole dataset.
  Use it after a schema or logic change.

| Layer | Partition key | Incremental input |
|---|---|---|
| raw OHLCV | `date=YYYY-MM-DD` | written by `ingest-ohlcv` |
| raw news | `time_from=YYYYMMDD` (window start) | written by `ingest-news` |
| bronze/silver OHLCV | `trading_date` | `raw/.../date=<d>/`, `bronze/.../trading_date=<d>/` |
| bronze/silver news | `ingest_date` (= raw `time_from` date) | `raw/.../time_from=<d>/`, `bronze/.../ingest_date=<d>/` |
| DuckDB load | n/a | `silver/.../trading_date=<d>/`, `silver/.../ingest_date=<d>/` |

Deduplication rules:

- OHLCV: one row per `ticker` + `trading_date`. When several raw files exist
  for the same day (a rerun), the newest raw file wins; raw file names carry a
  UTC run timestamp and bronze keeps `source_file`.
- News: deduplicated by `news_hash` inside each ingest batch. The same article
  can appear in more than one `ingest_date` partition; the DuckDB upsert on
  `news_hash` keeps one row, from the most recently loaded batch.
- DuckDB facts use delete-then-insert per key and dimensions use
  `ON CONFLICT`, so reloading a date does not duplicate rows.

Silver news used to be partitioned by `published_date`. After upgrading, run
one full rebuild of the news bronze and silver jobs (no `--date`) so the lake
uses the `ingest_date` layout everywhere.

Run one date by hand:

```powershell
python -m stock_project.cli sync-raw-to-object-store --date 2025-06-03
docker compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_bronze_ohlcv.py --date 2025-06-03
docker compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.4 scripts/spark_silver_ohlcv.py --date 2025-06-03
python -m stock_project.cli load-warehouse-ohlcv --date 2025-06-03
```

## Company Data

`dim_companies` gets its names, exchanges, sectors and industries from
PostgreSQL. Without them, `mart_sector_performance` has a blank sector.

```powershell
python -m stock_project.cli load-source-companies      # raw sec-api files -> PostgreSQL
python -m stock_project.cli export-source-companies    # PostgreSQL -> Parquet snapshot in the lake
python -m stock_project.cli load-warehouse-companies   # newest snapshot -> dim_companies
python -m stock_project.cli refresh-marts
```

Snapshots live in `silver/postgres/companies/snapshot_date=YYYY-MM-DD/`.
`stock_source_monthly` exports them when
`AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION=true`. `stock_elt_daily` loads the
newest one before dbt, because DuckDB allows one writer, and skips the load
when there is none. The load fails, changing nothing, if a ticker is missing or
duplicated. Tickers that are not in PostgreSQL keep a blank sector.

## dbt Transformations

`dbt/` is a dbt-duckdb project over the same DuckDB file the loaders write.

- `models/staging/sources.yml`: the warehouse tables as sources, with
  `unique`, `not_null`, `relationships` and range tests, and source
  freshness on `loaded_at` (warn after 4 days, error after 7).
- `models/staging/`: views that join facts to their dimensions.
- `models/marts/`: the five marts the dashboard reads, materialized as tables,
  with the same names and columns as the old `sql/marts.sql` views.
- `tests/`: custom generic tests (`value_between`, `unique_combination`) and
  a singular OHLC consistency test.

```powershell
pip install -r requirements-dbt.txt
python -m stock_project.cli refresh-marts                    # dbt build
python -m stock_project.cli refresh-marts --select +mart_price_trends
python -m stock_project.cli check-freshness                  # dbt source freshness
cd dbt; dbt docs generate --profiles-dir .; dbt docs serve --profiles-dir .
```

A failing source test makes dbt skip every model downstream of it, so bad
data stops before the marts. In Airflow, dbt runs from its own virtualenv
(`/opt/airflow/dbt_venv`, created on container start and rebuilt when
`requirements-dbt.txt` changes) so its dependencies never clash with
Airflow's.

## Data Quality

`stock_project.dq` checks data before it moves to the next layer and appends
every result to the `dq_results` table in DuckDB. Failing an `error` check
fails the command (and the Airflow task); `warn` checks are only recorded.

| Command | Where in the DAG | Checks |
|---|---|---|
| `dq-raw --date D` | after ingestion | raw payloads vs provider contracts: unreadable files, missing required fields (also catches Alpha Vantage rate-limit bodies), new fields (warn) |
| `dq-silver --dataset ohlcv --date D` | before `load-warehouse-ohlcv` | schema contract (missing/retyped columns, new columns warn), row count, nulls, duplicate `ticker`+`trading_date`, OHLC ranges, rows outside the partition, zero-volume ratio and >50% moves (warn), row count vs recent history (warn) |
| `dq-silver --dataset news --date D` | before `load-warehouse-news` | schema contract, row count, nulls, duplicate `news_hash`, sentiment score range and labels, nested ticker relevance range, null `time_published` and articles without tickers (warn) |
| dbt tests | `dbt_build` | integrity and ranges on warehouse tables, staging and marts |
| dbt source freshness | `dbt_source_freshness` | time since the last warehouse load |

Inspect results:

```sql
SELECT checked_at, dataset, partition, check_name, status, observed_value, threshold, details
FROM dq_results
WHERE status <> 'pass'
ORDER BY checked_at DESC;
```

Thresholds and contracts live in `src/stock_project/dq/suites.py`. When a
provider adds a field on purpose, add it to the contract there.

## Lineage

Lineage uses OpenLineage with Marquez as the backend. It is optional and off
by default.

```powershell
docker compose --profile lineage up -d marquez-db marquez marquez-web
# in .env:
OPENLINEAGE_URL=http://marquez:5000
AIRFLOW_OPENLINEAGE_DISABLED=false
docker compose up -d --force-recreate airflow
```

Marquez UI: `http://localhost:3000`; API: `http://localhost:5002`.

Who emits what:

| Step | Emitter | Datasets |
|---|---|---|
| Airflow tasks | Airflow OpenLineage provider | job runs `stock_elt_daily.<task>` |
| `ingest-*`, `sync-raw-to-object-store`, `load-warehouse-*`, `dq-*`, `export-marts` | `stock_project.observability.lineage` | API -> `file:` raw -> `s3://stock-lake` raw; `s3://stock-lake` silver -> DuckDB tables; DQ results as `dataQualityAssertions` facets; marts -> dashboard JSON |
| Spark bronze/silver | openlineage-spark listener (added to `spark-submit` by the DAG) | `s3://stock-lake` raw -> bronze -> silver, plus column lineage |
| dbt | `dbt-ol` | every source, model and test |

Every child run (CLI command, Spark app, dbt) carries the Airflow task as its
parent run, so Marquez nests it under the task. Dataset names are
shared across emitters so the graph is connected from the APIs to the
dashboard files:

- S3: namespace `s3://stock-lake`, name = dataset root such as
  `silver/polygon/ohlcv`. The Spark listener is configured to cut
  `key=value` partition segments and file names
  (`spark.openlineage.dataset.removePath.pattern`).
- DuckDB: namespace `duckdb://<absolute DuckDB path>`, name
  `<file stem>.main.<table>`, which is what dbt-ol emits.

Spark also emits small `map_partitions_parallel_collection` jobs for its
partition discovery; they sit beside the main graph and can be ignored.
Lineage emission never fails a pipeline step: if Marquez is down, the
event is logged and dropped.

## Documents And RAG

The document pipeline turns SEC filings and internal documents into a
searchable, versioned index, and serves search and cited answers over HTTP and
MCP. It runs in the `rag-api` container (`docker/rag.Dockerfile`), so the
Airflow image never installs the embedding runtime.

```powershell
# in .env: SEC_EDGAR_USER_AGENT="Your Name you@example.com"  (SEC fair-access rule)
docker compose --profile rag up -d --build opensearch rag-api
docker exec stock_project_rag_api python -m stock_project.cli ingest-filings --tickers AAPL --forms 10-K
docker exec stock_project_rag_api python -m stock_project.cli rag-index
curl -X POST localhost:8000/search -H "content-type: application/json" -d '{"query": "supply chain risk", "filters": {"ticker": "AAPL"}}'
```

Flow:

| Step | What happens |
|---|---|
| `ingest-filings` | EDGAR submissions API -> `data_lake/raw/sec_edgar/filings/ticker=T/form=F/<accession>.html` + `.json` metadata. Filings are immutable per accession number, so existing ones are skipped. Throttled to 5 req/s with retries. |
| parse | HTML -> text (hidden inline-XBRL dropped, table rows kept as `a \| b`), split into Items (`item_1A` risk factors, `item_7` MD&A...). The table of contents repeats every heading, so for each Item the longest segment wins. 10-Q items are keyed by part (`partII_item_1A`). PDF, DOCX, Markdown and text files in `RAG_DOCS_DIR` are split on headings. |
| chunk | Up to 220 words, 40 words of overlap, never across sections, so every citation points at one section. The embedded text carries a header (`AAPL \| 10-K \| 2025-09-27 \| Item 1A. Risk Factors`). |
| embed + store | `rag.documents` keeps one row per version (version = hash of the extracted text; old versions are kept for audit). `rag.embeddings` caches vectors by hash of model + text, so a re-filed or edited document only embeds the chunks that changed. Unchanged documents cost one query. HNSW cosine index per embedding model. |
| keyword index | OpenSearch index `filing_chunks` (English stemming), derived from Postgres; rebuild it at any time with `rag-index --reindex-keyword`. |
| retire | `rag-index --retire-missing-local` retires documents deleted from `RAG_DOCS_DIR` in both stores. |

Search modes: `vector`, `bm25` and `hybrid` (default; Reciprocal Rank
Fusion, k=60). Filters: `ticker`, `form`, `section_id`, `doc_id`,
`filed_after`. If OpenSearch is down, hybrid search falls back to vector
search and reports `"degraded": ["bm25"]`.

Answers: `LLM_PROVIDER=gemini` with `GEMINI_API_KEY` generates answers that
must cite sources as `[n]`. The response lists which sources were cited, and
warns when an answer cites nothing or cites a source that does not exist.
With `LLM_PROVIDER=none`, `/ask` returns the sources only.

Serving (`http://localhost:8000/docs`):

| Endpoint | |
|---|---|
| `GET /health` | Postgres, OpenSearch, warehouse and LLM status (`ok`, `degraded`, `down`) |
| `POST /search` | `{query, top_k, mode, filters}` |
| `POST /ask` | `{question, top_k, mode, filters}` -> answer, cited source numbers, sources |
| `GET /companies/{ticker}/prices` | `mart_price_trends` with a period summary |
| `GET /companies/{ticker}/sentiment` | `mart_ticker_sentiment` summary and recent articles |
| `GET /companies/{ticker}/abnormal-volume` | `mart_abnormal_volume` |

MCP server (tools `search_filings`, `ask_filings`, `get_price_trend`,
`get_ticker_sentiment`, `get_abnormal_volume`):

```powershell
python -m stock_project.serving.mcp_server                                  # stdio, e.g. Claude Desktop
docker exec -it stock_project_rag_api python -m stock_project.serving.mcp_server --transport streamable-http --host 0.0.0.0 --port 8001
```

Quality and evaluation:

- `rag-dq` checks the index and writes to `dq_results` (dataset
  `rag_chunks`). It checks for: empty or short chunks, duplicate chunks in
  one document, filing chunks missing ticker/form/date/URL, documents without
  chunks or with a wrong chunk count, current chunks of superseded versions,
  wrong embedding model or dimension, 10-Ks missing Items 1/1A/7 (parser
  failure), and the OpenSearch count against the current Postgres chunks.
- `rag-eval` runs a labelled question set (`config/rag/eval_filings.yaml`)
  through each mode. It reports hit rate@k, MRR and recall@k at section
  level, and appends them to `rag_eval_results` in DuckDB. Questions about
  tickers that are not indexed are skipped. `--min-hit-rate` turns it into a
  gate.

```sql
SELECT evaluated_at, mode, k, questions, hit_rate, mrr, recall
FROM rag_eval_results ORDER BY evaluated_at DESC, mode;
```

Airflow DAG `stock_documents_rag` (Mondays 07:00 UTC) runs
`ingest_filings -> rag_index -> rag_dq -> rag_eval` by `docker exec` in
`stock_project_rag_api`. Filing download is off until
`RAG_ENABLE_FILING_INGESTION=true`. Before that, it indexes whatever is
already in raw and in `RAG_DOCS_DIR`. The `rag_dq` task fails while
the index is empty. Lineage links EDGAR -> raw filings ->
`postgres://.../rag.chunks` and `opensearch://.../filing_chunks` -> DQ and
eval results.

Changing `EMBEDDING_MODEL` re-embeds every document on the next
`rag-index` (vectors are cached per model), and `rag-dq` flags chunks still
on the old model until then.

## Continuous Integration

`.github/workflows/ci.yml` runs on every pull request and on pushes to `main`.
None of the jobs need API keys or secrets.

| Job | What it proves |
|---|---|
| Lint | `ruff check` (pyflakes, pycodestyle, isort, bugbear, pyupgrade; config in `pyproject.toml`), shell scripts parse, `docker compose config` is valid for every profile |
| Unit tests, core py3.10 | the pipeline on Airflow's Python with `requirements.txt` only; RAG tests skip, so the core never depends on the RAG stack |
| Unit tests, full py3.12 | every test, including RAG, API and MCP |
| Airflow DAG import | Airflow 2.10.5's own `DagBag` parses `dags/` with no import errors, and the expected DAGs and task counts are present (`scripts/ci_check_dags.py`) |
| Pipeline E2E | `scripts/ci_e2e.sh`: generated sample raw data (`scripts/generate_sample_raw.py`) -> `dq-raw` -> SeaweedFS -> the 4 Spark jobs -> `dq-silver` -> DuckDB -> `dbt build` -> source freshness -> `validate-warehouse` -> export, then an incremental `--date` rerun that must not duplicate rows. The warehouse and exported marts are uploaded as artifacts. |
| RAG E2E | `scripts/ci_rag_e2e.sh` against pgvector and OpenSearch service containers with the real embedding model: index the fixture filings, rerun (must be `unchanged`, 0 embeddings), `rag-dq`, `rag-eval` with a hit-rate gate (0.85), and a smoke test of the HTTP API |
| rag-api image | `docker/rag.Dockerfile` builds and imports the API and MCP server as the runtime user |

Run the end-to-end jobs locally. Use a scratch bucket and database so real data is not touched:

```powershell
MINIO_BUCKET=stock-lake-ci docker compose up -d object-store object-store-init spark
MINIO_BUCKET=stock-lake-ci LOCAL_DATA_LAKE_PATH=/tmp/ci_lake DUCKDB_PATH=/tmp/ci.duckdb scripts/ci_e2e.sh

docker compose --profile rag up -d postgres opensearch
docker exec stock_project_postgres psql -U stock_user -d stock_source -c "CREATE DATABASE rag_ci"
RAG_POSTGRES_DSN=postgresql://stock_user:stock_password@localhost:55432/rag_ci scripts/ci_rag_e2e.sh
```

Dependabot (`.github/dependabot.yml`) opens monthly update PRs for actions and pip packages; CI decides if they are safe.

## Airflow Scheduling

`stock_elt_daily` runs on weekdays at 06:00 UTC (`0 6 * * 1-5`). Each run
owns the trading day its data interval starts on, and every task receives
that date from Airflow, not from `.env`:

| Run starts | Data interval | Date processed |
|---|---|---|
| Tue 06:00 | Mon 06:00 -> Tue 06:00 | Monday |
| Mon 06:00 | Fri 06:00 -> Mon 06:00 | Friday |

News is ingested for the exact data interval (`time_from`/`time_to`), so the
Monday run also collects weekend news under Friday's partition.

Reliability settings (in `DEFAULT_ARGS`):

- `retries` (default 2, `AIRFLOW_TASK_RETRIES`) with exponential backoff
  from 2 to 20 minutes; `execution_timeout` 30 minutes per task;
  `dagrun_timeout` 3 hours.
- `max_active_runs=1`, because DuckDB allows one writer and runs share object-store
  prefixes.
- `on_failure_callback` appends one JSON line per failed attempt to
  `data_lake/logs/pipeline_failures.jsonl` and logs it.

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
AIRFLOW_NEWS_TICKERS=AAPL
```

The trading date and news window come from the run's data interval.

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
object-store sync, Spark Bronze, Spark Silver, DuckDB load, mart refresh, and warehouse
validation.

Preferred: let Airflow backfill, one run per trading day. `-s` is the first
trading day; `-e` is the day after the last one (runs start at 06:00 UTC, so
a run on the `-e` date is not included):

```powershell
docker compose exec -T airflow airflow dags backfill stock_elt_daily -s 2025-05-30 -e 2025-06-04
```

This creates runs for Fri 2025-05-30, Mon 2025-06-02 and Tue 2025-06-03.
With `AIRFLOW_ENABLE_LIVE_INGESTION=true` each run calls the APIs for its own
day; otherwise raw files for those dates must already exist under
`data_lake/raw/`. A manual "Trigger DAG" with a logical date processes the
last complete interval before that date, so use backfill to target specific
days.

Manual full rebuild of every layer (no `--date`):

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

After changing `.env` values used by Airflow, recreate the Airflow container:

```powershell
docker compose up -d --force-recreate airflow
```

## Debug Failed Ingestion

1. Check the command output.
2. Check `data_lake/logs/ingestion_runs.jsonl` and, for Airflow runs,
   `data_lake/logs/pipeline_failures.jsonl`.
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

### Object Store

Open `http://localhost:8888/buckets/stock-lake/` and check the bucket. Expected prefixes
for the daily path are:

- `raw/polygon/ohlcv/`
- `raw/alpha_vantage/news_sentiment/`
- `bronze/polygon/ohlcv/`
- `bronze/alpha_vantage/news_sentiment/`
- `silver/polygon/ohlcv/`
- `silver/alpha_vantage/news_sentiment/`

If raw files exist locally but not in the object store, rerun:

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
- Object store connection errors: verify `MINIO_INTERNAL_ENDPOINT=http://object-store:9000` inside Docker.
- No input files: check the matching `raw/` or `bronze/` prefix in the object store.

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
