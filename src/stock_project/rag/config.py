"""Settings for the RAG pipeline and serving, read from the environment."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import os
from pathlib import Path


@dataclass(frozen=True)
class RagConfig:
    postgres_dsn: str
    opensearch_url: str
    opensearch_index: str
    embedding_provider: str
    embedding_model: str
    embedding_cache_dir: str | None
    llm_provider: str
    gemini_api_key: str
    gemini_model: str
    edgar_user_agent: str
    raw_root: Path
    docs_dir: Path
    duckdb_path: Path

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> RagConfig:
        e = env if env is not None else os.environ

        def get(name: str, default: str = "") -> str:
            return (e.get(name) or default).strip()

        dsn = get("RAG_POSTGRES_DSN") or (
            f"postgresql://{get('POSTGRES_USER', 'stock_user')}:{get('POSTGRES_PASSWORD', 'stock_password')}"
            f"@{get('POSTGRES_HOST', 'localhost')}:{get('POSTGRES_PORT', '55432')}/{get('POSTGRES_DB', 'stock_source')}"
        )
        lake = Path(get("LOCAL_DATA_LAKE_PATH", "data_lake"))
        return cls(
            postgres_dsn=dsn,
            opensearch_url=get("OPENSEARCH_URL", "http://localhost:9200"),
            opensearch_index=get("OPENSEARCH_INDEX", "filing_chunks"),
            embedding_provider=get("EMBEDDING_PROVIDER", "fastembed").lower(),
            embedding_model=get("EMBEDDING_MODEL", "BAAI/bge-small-en-v1.5"),
            embedding_cache_dir=get("EMBEDDING_CACHE_DIR") or None,
            llm_provider=get("LLM_PROVIDER", "none").lower(),
            gemini_api_key=get("GEMINI_API_KEY"),
            gemini_model=get("GEMINI_MODEL", "gemini-2.5-flash"),
            edgar_user_agent=get("SEC_EDGAR_USER_AGENT"),
            raw_root=lake / "raw",
            docs_dir=Path(get("RAG_DOCS_DIR", str(lake / "docs"))),
            duckdb_path=Path(get("DUCKDB_PATH", "warehouse/stock.duckdb")),
        )
