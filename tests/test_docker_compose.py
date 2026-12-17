from __future__ import annotations

from pathlib import Path


def test_docker_compose_defines_local_postgres_service():
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "postgres:" in compose
    assert "image: pgvector/pgvector:pg16" in compose
    assert "POSTGRES_DB: ${POSTGRES_DB:-stock_source}" in compose
    assert "./sql/postgres_source_schema.sql:/docker-entrypoint-initdb.d/001_source_schema.sql:ro" in compose
    assert "pg_isready" in compose


def test_docker_compose_defines_s3_object_store_services():
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "object-store:" in compose
    assert "image: chrislusf/seaweedfs:" in compose
    assert "minio/minio" not in compose  # no longer published on Docker Hub
    assert "-s3 -s3.port=9000 -s3.config=/tmp/s3.json" in compose
    assert '"accessKey": "$${MINIO_ROOT_USER}"' in compose
    assert "object-store-init:" in compose
    assert "MINIO_BUCKET: ${MINIO_BUCKET:-stock-lake}" in compose
    assert "s3.bucket.create -name $${MINIO_BUCKET}" in compose


def test_docker_compose_defines_spark_service():
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "spark:" in compose
    assert "image: apache/spark:" in compose
    assert "MINIO_INTERNAL_ENDPOINT: ${MINIO_INTERNAL_ENDPOINT:-http://object-store:9000}" in compose
    assert ".:/opt/stock_project" in compose
    assert "PYTHONPATH: /opt/stock_project/src" in compose


def test_docker_compose_defines_airflow_service():
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "airflow:" in compose
    assert "image: apache/airflow:" in compose
    assert "airflow users create" in compose
    assert "AIRFLOW_ADMIN_USERNAME: ${AIRFLOW_ADMIN_USERNAME:-admin}" in compose
    assert "AIRFLOW_ADMIN_PASSWORD: ${AIRFLOW_ADMIN_PASSWORD:-admin}" in compose
    assert "AIRFLOW_COMMAND_TIMEOUT_SECONDS: ${AIRFLOW_COMMAND_TIMEOUT_SECONDS:-600}" in compose
    assert "AIRFLOW_ENABLE_LIVE_INGESTION: ${AIRFLOW_ENABLE_LIVE_INGESTION:-false}" in compose
    assert "AIRFLOW_LIVE_INGEST_DATASETS: ${AIRFLOW_LIVE_INGEST_DATASETS:-ohlcv,news}" in compose
    assert "AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION: ${AIRFLOW_ENABLE_MONTHLY_SOURCE_INGESTION:-false}" in compose
    assert "POLYGON_API_KEY: ${POLYGON_API_KEY:-}" in compose
    assert "AIRFLOW__CORE__DAGS_FOLDER: /opt/stock_project/dags" in compose
    assert "DUCKDB_PATH: /opt/stock_project/warehouse/stock_airflow.duckdb" in compose
    assert "docker>=7,<8" in compose
    assert "/var/run/docker.sock:/var/run/docker.sock" in compose
    assert "SPARK_CONTAINER_NAME: stock_project_spark" in compose


def test_docker_compose_defines_rag_services_behind_a_profile():
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "image: opensearchproject/opensearch:" in compose
    assert 'DISABLE_SECURITY_PLUGIN: "true"' in compose
    assert "dockerfile: docker/rag.Dockerfile" in compose
    assert "container_name: stock_project_rag_api" in compose
    assert 'profiles: ["rag"]' in compose
    assert "SEC_EDGAR_USER_AGENT: ${SEC_EDGAR_USER_AGENT:-}" in compose
    assert "GEMINI_API_KEY: ${GEMINI_API_KEY:-}" in compose
    assert "RAG_CONTAINER_NAME: stock_project_rag_api" in compose
    assert "rag_models:/models" in compose
