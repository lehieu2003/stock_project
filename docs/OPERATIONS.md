# Operations Guide

## Version 1 Runtime

Version 1 runs locally with Docker Compose. PostgreSQL and MinIO are available.
MinIO replaces HDFS for the v1 data lake, and Spark should read/write Parquet
through S3A paths such as `s3a://stock-lake/bronze/...`.

GCP Compute Engine and HDFS are deferred until after the Docker pipeline works
end to end.

Start the local platform pieces that exist today:

```powershell
docker compose up -d postgres minio minio-init
python -m stock_project.cli check-object-store
```

MinIO endpoints:

- S3 API: `http://localhost:9000`
- Console: `http://localhost:9001`
- Bucket: `stock-lake`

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
