#!/usr/bin/env bash
# End-to-end pipeline run on generated sample data, no API keys needed:
#   raw JSON -> dq-raw -> object store -> Spark bronze/silver -> dq-silver
#   -> DuckDB -> dbt build -> source freshness -> validate -> export
# then an incremental rerun of one date to prove it is idempotent.
#
# Needs: the compose services object-store, object-store-init and spark running,
# and requirements.txt + requirements-dbt.txt installed in the current Python.
# Locally, use a scratch bucket and lake so real data is untouched, e.g.
#   MINIO_BUCKET=stock-lake-ci docker compose up -d object-store object-store-init spark
#   MINIO_BUCKET=stock-lake-ci LOCAL_DATA_LAKE_PATH=/tmp/ci_lake scripts/ci_e2e.sh
set -euo pipefail

export MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://localhost:9000}"
export MINIO_BUCKET="${MINIO_BUCKET:-stock-lake}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-stock_minio}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-stock_minio_password}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export LOCAL_DATA_LAKE_PATH="${LOCAL_DATA_LAKE_PATH:-data_lake}"
export DUCKDB_PATH="${DUCKDB_PATH:-warehouse/ci.duckdb}"
export PYTHONPATH="${PYTHONPATH:-src}"
TICKERS="${CI_TICKERS:-AAPL,MSFT,NVDA}"
DAYS="${CI_DAYS:-5}"
PY="${PYTHON:-python}"

cli() { echo "+ stock-project $*"; "$PY" -m stock_project.cli "$@"; }
spark() {
  echo "+ spark-submit $*"
  local log; log=$(mktemp)
  if ! docker compose exec -T -e MINIO_BUCKET="$MINIO_BUCKET" spark /opt/spark/bin/spark-submit \
      --master 'local[*]' --packages org.apache.hadoop:hadoop-aws:3.3.4 --conf spark.ui.enabled=false \
      "$@" >"$log" 2>&1; then
    cat "$log"; return 1
  fi
  grep -vE "INFO|WARN|^\s*(::|found |downloading|\[SUCCESSFUL|confs:|artifacts|---|\||$)" "$log" | tail -3 || true
}
count() { "$PY" -c "import duckdb,sys; print(duckdb.connect('$DUCKDB_PATH', read_only=True).execute(sys.argv[1]).fetchone()[0])" "$1"; }

rm -f "$DUCKDB_PATH"
dates=$("$PY" scripts/generate_sample_raw.py --lake "$LOCAL_DATA_LAKE_PATH" --days "$DAYS" --tickers "$TICKERS")
last_date="${dates##* }"
echo "Sample trading dates: $dates"

for d in $dates; do cli dq-raw --date "$d"; done
cli check-object-store
cli sync-raw-to-object-store

# Full build of every layer.
spark scripts/spark_bronze_ohlcv.py
spark scripts/spark_silver_ohlcv.py
spark scripts/spark_bronze_news_sentiment.py
spark scripts/spark_silver_news_sentiment.py
cli dq-silver --dataset ohlcv
cli dq-silver --dataset news
cli load-warehouse-ohlcv
cli load-warehouse-news

candles_before=$(count "SELECT count(*) FROM fact_candles")
news_before=$(count "SELECT count(*) FROM dim_news")
expected_candles=$(( DAYS * $(echo "$TICKERS" | tr ',' '\n' | wc -l) ))
[ "$candles_before" -eq "$expected_candles" ] || { echo "expected $expected_candles candles, got $candles_before"; exit 1; }

# Incremental rerun of the last date, exactly as the daily DAG does it: must not duplicate rows.
cli sync-raw-to-object-store --date "$last_date"
spark scripts/spark_bronze_ohlcv.py --date "$last_date"
spark scripts/spark_silver_ohlcv.py --date "$last_date"
spark scripts/spark_bronze_news_sentiment.py --date "$last_date"
spark scripts/spark_silver_news_sentiment.py --date "$last_date"
cli dq-silver --dataset ohlcv --date "$last_date"
cli dq-silver --dataset news --date "$last_date"
cli load-warehouse-ohlcv --date "$last_date"
cli load-warehouse-news --date "$last_date"
[ "$(count "SELECT count(*) FROM fact_candles")" -eq "$candles_before" ] || { echo "incremental rerun duplicated candles"; exit 1; }
[ "$(count "SELECT count(*) FROM dim_news")" -eq "$news_before" ] || { echo "incremental rerun duplicated news"; exit 1; }

cli refresh-marts
cli check-freshness
cli validate-warehouse --min-candles "$expected_candles"
cli export-marts --output-dir "${CI_EXPORT_DIR:-$LOCAL_DATA_LAKE_PATH/ci_export}"
echo "dq_results: $(count "SELECT count(*) FILTER (WHERE status = 'fail') || ' failed / ' || count(*) FROM dq_results")"
echo "E2E OK: $candles_before candles, $news_before articles, incremental rerun idempotent"
