from __future__ import annotations

from pathlib import Path


def test_docker_compose_defines_local_postgres_service():
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "postgres:" in compose
    assert "image: postgres:16" in compose
    assert "POSTGRES_DB: ${POSTGRES_DB:-stock_source}" in compose
    assert "./sql/postgres_source_schema.sql:/docker-entrypoint-initdb.d/001_source_schema.sql:ro" in compose
    assert "pg_isready" in compose


def test_docker_compose_defines_minio_services():
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "minio:" in compose
    assert "image: minio/minio:" in compose
    assert "minio-init:" in compose
    assert "MINIO_BUCKET: ${MINIO_BUCKET:-stock-lake}" in compose
    assert 'mc mb --ignore-existing "local/$${MINIO_BUCKET}"' in compose
