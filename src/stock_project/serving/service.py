"""One object the API and the MCP server share: retrieval, answers, market data."""

from __future__ import annotations

from datetime import date
import logging
import threading
from typing import Any

from stock_project.rag.config import RagConfig
from stock_project.rag.llm import LLMProvider, answer_question, build_provider
from stock_project.rag.models import SearchFilters
from stock_project.rag.search import HybridRetriever, SearchResult
from stock_project.serving import market_data

log = logging.getLogger(__name__)
MAX_TOP_K = 20
_UNSET: Any = object()


class RagService:
    """Builds the stores lazily, so the process starts (and /health answers) even
    when Postgres or OpenSearch is still coming up."""

    def __init__(
        self,
        config: RagConfig,
        store: Any = None,
        keyword_index: Any = None,
        provider: LLMProvider | None = _UNSET,  # None means generation disabled; unset reads LLM_PROVIDER
    ):
        self.config = config
        self._store = store
        self._keyword_index = keyword_index
        self._provider = None if provider is _UNSET else provider
        self._provider_ready = provider is not _UNSET
        # PgVectorStore holds one psycopg connection; serialize its use across request threads.
        self._lock = threading.Lock()

    # -- components ---------------------------------------------------------------------

    @property
    def store(self) -> Any:
        if self._store is None:
            from stock_project.rag.embeddings import build_embedder
            from stock_project.rag.store import PgVectorStore

            embedder = build_embedder(
                self.config.embedding_provider, self.config.embedding_model, self.config.embedding_cache_dir
            )
            self._store = PgVectorStore(self.config.postgres_dsn, embedder)
        return self._store

    @property
    def keyword_index(self) -> Any:
        if self._keyword_index is None:
            from stock_project.rag.keyword_index import OpenSearchKeywordIndex

            self._keyword_index = OpenSearchKeywordIndex(self.config.opensearch_url, self.config.opensearch_index)
        return self._keyword_index

    @property
    def provider(self) -> LLMProvider | None:
        if not self._provider_ready:
            self._provider = build_provider(
                self.config.llm_provider, self.config.gemini_api_key, self.config.gemini_model
            )
            self._provider_ready = True
        return self._provider

    def close(self) -> None:
        if self._store is not None and hasattr(self._store, "close"):
            self._store.close()

    # -- documents ----------------------------------------------------------------------

    def search(self, query: str, top_k: int = 5, filters: SearchFilters | None = None, mode: str = "hybrid") -> SearchResult:
        top_k = _bounded(top_k)
        with self._lock:
            retriever = HybridRetriever(self.store, self.keyword_index)
            return retriever.search(query, top_k=top_k, filters=filters, mode=mode)

    def ask(self, question: str, top_k: int = 5, filters: SearchFilters | None = None, mode: str = "hybrid") -> dict[str, Any]:
        result = self.search(question, top_k=top_k, filters=filters, mode=mode)
        answer = answer_question(question, result.hits, self.provider)
        payload = answer.to_dict()
        payload["mode"] = mode
        payload["degraded"] = result.degraded
        return payload

    # -- market marts -------------------------------------------------------------------

    def price_trend(self, ticker: str, start: date | None = None, end: date | None = None, limit: int = 60) -> dict[str, Any]:
        return market_data.price_trend(self.config.duckdb_path, ticker, start, end, _bounded(limit, 500))

    def ticker_sentiment(self, ticker: str, since: date | None = None, limit: int = 20) -> dict[str, Any]:
        return market_data.ticker_sentiment(self.config.duckdb_path, ticker, since, _bounded(limit, 200))

    def abnormal_volume(self, ticker: str | None = None, limit: int = 20) -> dict[str, Any]:
        return market_data.abnormal_volume(self.config.duckdb_path, ticker, _bounded(limit, 200))

    # -- health -------------------------------------------------------------------------

    def health(self) -> dict[str, Any]:
        checks: dict[str, Any] = {}
        try:
            with self._lock:
                checks["postgres"] = {"ok": True, "current_chunks": int(
                    self.store.scalar("SELECT count(*) FROM rag.chunks WHERE is_current"))}
        except Exception as exc:
            checks["postgres"] = {"ok": False, "error": str(exc)}
        try:
            checks["opensearch"] = {"ok": True, "chunks": self.keyword_index.count()}
        except Exception as exc:
            checks["opensearch"] = {"ok": False, "error": str(exc)}
        checks["warehouse"] = {"ok": self.config.duckdb_path.exists()}
        checks["llm"] = {"provider": self.config.llm_provider, "model": self.config.gemini_model
                         if self.config.llm_provider == "gemini" else None}
        # Postgres is required; BM25 down only degrades search to vector-only.
        status = "ok" if checks["postgres"]["ok"] and checks["opensearch"]["ok"] else (
            "degraded" if checks["postgres"]["ok"] else "down")
        return {"status": status, "checks": checks, "embedding_model": self.config.embedding_model}


def _bounded(value: int, maximum: int = MAX_TOP_K) -> int:
    if value < 1:
        raise ValueError("must request at least one result")
    return min(value, maximum)
