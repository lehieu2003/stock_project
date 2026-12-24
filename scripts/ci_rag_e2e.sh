#!/usr/bin/env bash
# End-to-end document pipeline on the synthetic fixtures (tests/fixtures/rag):
#   raw filings + local doc -> rag-index (pgvector + OpenSearch) -> idempotent rerun
#   -> rag-dq -> rag-eval gate -> HTTP API smoke test.
# Needs Postgres with pgvector and OpenSearch reachable, requirements-rag.txt installed.
# It writes to RAG_POSTGRES_DSN / OPENSEARCH_INDEX: point them at scratch targets locally.
set -euo pipefail

export RAG_POSTGRES_DSN="${RAG_POSTGRES_DSN:-postgresql://stock_user:stock_password@localhost:55432/stock_source}"
export OPENSEARCH_URL="${OPENSEARCH_URL:-http://localhost:9200}"
export OPENSEARCH_INDEX="${OPENSEARCH_INDEX:-ci_chunks}"
export LOCAL_DATA_LAKE_PATH="${LOCAL_DATA_LAKE_PATH:-$(mktemp -d)}"
export RAG_DOCS_DIR="$LOCAL_DATA_LAKE_PATH/docs"
export DUCKDB_PATH="${DUCKDB_PATH:-$LOCAL_DATA_LAKE_PATH/rag_ci.duckdb}"
export LLM_PROVIDER=none
export PYTHONPATH="${PYTHONPATH:-src}"
PY="${PYTHON:-python}"
MIN_HIT_RATE="${CI_RAG_MIN_HIT_RATE:-0.85}"
FIXTURES=tests/fixtures/rag

cli() { echo "+ stock-project $*" >&2; "$PY" -m stock_project.cli "$@"; }
json_field() { "$PY" -c "import json,sys; print(json.load(sys.stdin)$1)"; }

# Lay the fixtures out exactly as ingest-filings writes them.
for name in ACME_10-K_2025 GLBX_10-K_2025; do
  ticker="${name%%_*}"
  accession=$("$PY" -c "import json; print(json.load(open('$FIXTURES/$name.json'))['accession_number'])")
  target="$LOCAL_DATA_LAKE_PATH/raw/sec_edgar/filings/ticker=$ticker/form=10-K"
  mkdir -p "$target"
  cp "$FIXTURES/$name.html" "$target/$accession.html"
  cp "$FIXTURES/$name.json" "$target/$accession.json"
done
mkdir -p "$RAG_DOCS_DIR"
cp "$FIXTURES/docs/"*.md "$RAG_DOCS_DIR/"

first=$(cli rag-index --retire-missing-local)
echo "$first"
[ "$(echo "$first" | json_field '["new"]')" -eq 3 ] || { echo "expected 3 new documents"; exit 1; }

second=$(cli rag-index --retire-missing-local)
[ "$(echo "$second" | json_field '["unchanged"]')" -eq 3 ] || { echo "rerun was not idempotent: $second"; exit 1; }
[ "$(echo "$second" | json_field '["embedded"]')" -eq 0 ] || { echo "rerun re-embedded chunks: $second"; exit 1; }

cli rag-dq
cli rag-eval --eval-set "$FIXTURES/eval.yaml" --k 3 --min-hit-rate "$MIN_HIT_RATE"
cli rag-search "lidar battery supplier disruption" --ticker ACME --top-k 1

# API smoke test against the same stores.
"$PY" -m uvicorn stock_project.serving.api:app --port 8765 --log-level warning &
api_pid=$!
trap 'kill $api_pid 2>/dev/null || true' EXIT
for _ in $(seq 1 60); do curl -fs localhost:8765/health >/dev/null 2>&1 && break; sleep 1; done
status=$(curl -fs localhost:8765/health | json_field '["status"]')
[ "$status" = ok ] || { echo "API health is $status"; exit 1; }
section=$(curl -fs -X POST localhost:8765/search -H 'content-type: application/json' \
  -d '{"query": "Nimbus Automation patent lawsuit", "top_k": 1}' | json_field '["hits"][0]["section_id"]')
[ "$section" = "item_3" ] || { echo "API search returned $section, expected item_3"; exit 1; }
echo "RAG E2E OK"
