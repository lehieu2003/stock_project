from __future__ import annotations

import pytest

from stock_project.config import AppConfig, ConfigError


def test_config_allows_bootstrap_without_secrets(monkeypatch):
    monkeypatch.delenv("SEC_API_KEY", raising=False)
    monkeypatch.setenv("POSTGRES_PORT", "5432")

    config = AppConfig.from_env(require_secrets=False)

    assert config.postgres_port == 5432
    assert config.hdfs_base_path == "/stock"
    assert config.minio_bucket == "stock-lake"
    assert config.minio_endpoint == "http://localhost:9000"


def test_config_requires_secrets(monkeypatch):
    for key in (
        "GCP_PROJECT_ID",
        "SEC_API_KEY",
        "ALPHA_VANTAGE_API_KEY",
        "POLYGON_API_KEY",
        "POSTGRES_PASSWORD",
        "AWS_SECRET_ACCESS_KEY",
    ):
        monkeypatch.setenv(key, "")

    with pytest.raises(ConfigError) as excinfo:
        AppConfig.from_env(require_secrets=True)

    assert "Missing required environment variables" in str(excinfo.value)


def test_config_rejects_invalid_postgres_port(monkeypatch):
    monkeypatch.setenv("POSTGRES_PORT", "not-a-port")

    with pytest.raises(ConfigError):
        AppConfig.from_env(require_secrets=False)


def test_config_requires_only_the_named_secrets(monkeypatch):
    for key in ("GCP_PROJECT_ID", "SEC_API_KEY", "ALPHA_VANTAGE_API_KEY", "POLYGON_API_KEY"):
        monkeypatch.setenv(key, "")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s3-secret")

    config = AppConfig.from_env(secrets=("AWS_SECRET_ACCESS_KEY",))
    assert config.aws_secret_access_key == "s3-secret"

    with pytest.raises(ConfigError, match="POLYGON_API_KEY"):
        AppConfig.from_env(secrets=("POLYGON_API_KEY",))
    with pytest.raises(ConfigError, match="Unknown secret names: NOT_A_SECRET"):
        AppConfig.from_env(secrets=("NOT_A_SECRET",))
