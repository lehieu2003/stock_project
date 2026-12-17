from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
import os
from pathlib import Path


class ConfigError(RuntimeError):
    """Raised when required runtime configuration is missing or invalid."""


def _load_dotenv_if_available() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv()


def _getenv(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    return "" if value is None else value.strip()


@dataclass(frozen=True)
class AppConfig:
    gcp_project_id: str
    gcp_zone: str
    gcp_instance_name: str
    sec_api_key: str
    alpha_vantage_api_key: str
    polygon_api_key: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    minio_endpoint: str
    minio_internal_endpoint: str
    minio_bucket: str
    aws_access_key_id: str
    aws_secret_access_key: str
    aws_region: str
    duckdb_path: Path
    hdfs_base_path: str
    local_data_lake_path: Path
    log_level: str

    @classmethod
    def from_env(cls, require_secrets: bool = True, secrets: Iterable[str] | None = None) -> AppConfig:
        """Load config from the environment.

        `secrets` names only the secrets a command needs (e.g. AWS_SECRET_ACCESS_KEY to
        touch the object store); when given it replaces the all-or-nothing
        `require_secrets` check, so steps that call no API run without API keys.
        """
        _load_dotenv_if_available()

        raw_port = _getenv("POSTGRES_PORT", "55432")
        try:
            postgres_port = int(raw_port)
        except ValueError as exc:
            raise ConfigError("POSTGRES_PORT must be an integer") from exc

        config = cls(
            gcp_project_id=_getenv("GCP_PROJECT_ID"),
            gcp_zone=_getenv("GCP_ZONE", "asia-southeast1-b"),
            gcp_instance_name=_getenv("GCP_INSTANCE_NAME", "stock-de-vm"),
            sec_api_key=_getenv("SEC_API_KEY"),
            alpha_vantage_api_key=_getenv("ALPHA_VANTAGE_API_KEY"),
            polygon_api_key=_getenv("POLYGON_API_KEY"),
            postgres_host=_getenv("POSTGRES_HOST", "localhost"),
            postgres_port=postgres_port,
            postgres_db=_getenv("POSTGRES_DB", "stock_source"),
            postgres_user=_getenv("POSTGRES_USER", "stock_user"),
            postgres_password=_getenv("POSTGRES_PASSWORD"),
            minio_endpoint=_getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            minio_internal_endpoint=_getenv("MINIO_INTERNAL_ENDPOINT", "http://object-store:9000"),
            minio_bucket=_getenv("MINIO_BUCKET", "stock-lake"),
            aws_access_key_id=_getenv("AWS_ACCESS_KEY_ID", "stock_minio"),
            aws_secret_access_key=_getenv("AWS_SECRET_ACCESS_KEY"),
            aws_region=_getenv("AWS_REGION", "us-east-1"),
            duckdb_path=Path(_getenv("DUCKDB_PATH", "warehouse/stock.duckdb")),
            hdfs_base_path=_normalize_hdfs_path(_getenv("HDFS_BASE_PATH", "/stock")),
            local_data_lake_path=Path(_getenv("LOCAL_DATA_LAKE_PATH", "data_lake")),
            log_level=_getenv("LOG_LEVEL", "INFO").upper(),
        )
        config.validate(require_secrets=require_secrets, secrets=secrets)
        return config

    def secret_values(self) -> dict[str, str]:
        return {
            "GCP_PROJECT_ID": self.gcp_project_id,
            "SEC_API_KEY": self.sec_api_key,
            "ALPHA_VANTAGE_API_KEY": self.alpha_vantage_api_key,
            "POLYGON_API_KEY": self.polygon_api_key,
            "POSTGRES_PASSWORD": self.postgres_password,
            "AWS_SECRET_ACCESS_KEY": self.aws_secret_access_key,
        }

    def validate(self, require_secrets: bool = True, secrets: Iterable[str] | None = None) -> None:
        required = {
            "POSTGRES_HOST": self.postgres_host,
            "POSTGRES_DB": self.postgres_db,
            "POSTGRES_USER": self.postgres_user,
            "MINIO_ENDPOINT": self.minio_endpoint,
            "MINIO_INTERNAL_ENDPOINT": self.minio_internal_endpoint,
            "MINIO_BUCKET": self.minio_bucket,
            "AWS_ACCESS_KEY_ID": self.aws_access_key_id,
            "AWS_REGION": self.aws_region,
            "DUCKDB_PATH": str(self.duckdb_path),
            "HDFS_BASE_PATH": self.hdfs_base_path,
            "LOCAL_DATA_LAKE_PATH": str(self.local_data_lake_path),
        }
        all_secrets = self.secret_values()
        if secrets is not None:
            unknown = sorted(set(secrets) - set(all_secrets))
            if unknown:
                raise ConfigError(f"Unknown secret names: {', '.join(unknown)}")
            required.update({name: all_secrets[name] for name in secrets})
        elif require_secrets:
            required.update(all_secrets)

        missing = [name for name, value in required.items() if not value]
        if missing:
            names = ", ".join(sorted(missing))
            raise ConfigError(f"Missing required environment variables: {names}")

        if self.postgres_port <= 0 or self.postgres_port > 65535:
            raise ConfigError("POSTGRES_PORT must be between 1 and 65535")

        if not self.hdfs_base_path.startswith("/"):
            raise ConfigError("HDFS_BASE_PATH must be an absolute HDFS path")

        if not self.minio_bucket:
            raise ConfigError("MINIO_BUCKET must not be empty")


def required_api_keys() -> Iterable[str]:
    return ("SEC_API_KEY", "ALPHA_VANTAGE_API_KEY", "POLYGON_API_KEY")


def _normalize_hdfs_path(value: str) -> str:
    if not value:
        return "/stock"
    normalized = "/" + value.strip().strip("/")
    return normalized if normalized != "/" else "/stock"
