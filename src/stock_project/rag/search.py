"""Hybrid retrieval: pgvector (semantic) + OpenSearch BM25 (lexical), fused with RRF.

Reciprocal Rank Fusion scores a chunk by sum(1 / (k + rank)) over the
retrievers that returned it. It needs no score calibration between cosine
similarity and BM25, and k=60 is the value from the original paper.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import logging
from typing import Protocol

from stock_project.rag.models import Hit, SearchFilters

log = logging.getLogger(__name__)
MODES = ("hybrid", "vector", "bm25")


class Retriever(Protocol):
    def vector_search(self, query: str, top_k: int, filters: SearchFilters | None) -> list[Hit]: ...


class KeywordRetriever(Protocol):
    def search(self, query: str, top_k: int, filters: SearchFilters | None) -> list[Hit]: ...


@dataclass
class SearchResult:
    query: str
    mode: str
    hits: list[Hit]
    degraded: list[str] = field(default_factory=list)  # retrievers that failed and were skipped


class HybridRetriever:
    def __init__(
        self,
        vector_store: Retriever,
        keyword_index: KeywordRetriever | None,
        rrf_k: int = 60,
        candidates: int = 30,
    ):
        self.vector_store = vector_store
        self.keyword_index = keyword_index
        self.rrf_k = rrf_k
        self.candidates = candidates

    def search(self, query: str, top_k: int = 5, filters: SearchFilters | None = None, mode: str = "hybrid") -> SearchResult:
        if mode not in MODES:
            raise ValueError(f"mode must be one of {', '.join(MODES)}")
        if not query.strip():
            raise ValueError("query must not be empty")
        ranked: dict[str, list[Hit]] = {}
        degraded: list[str] = []
        pool = max(top_k, self.candidates) if mode == "hybrid" else top_k

        if mode in ("hybrid", "vector"):
            ranked["vector"] = self.vector_store.vector_search(query, pool, filters)
        if mode in ("hybrid", "bm25"):
            if self.keyword_index is None:
                degraded.append("bm25")
            else:
                try:
                    ranked["bm25"] = self.keyword_index.search(query, pool, filters)
                except Exception as exc:  # serve semantic results rather than fail the request
                    log.warning("BM25 retrieval failed, falling back to vector only: %s", exc)
                    degraded.append("bm25")
            if mode == "bm25" and "bm25" not in ranked:
                raise RuntimeError("BM25 retrieval is unavailable")

        return SearchResult(query=query, mode=mode, hits=reciprocal_rank_fusion(ranked, self.rrf_k)[:top_k], degraded=degraded)


def reciprocal_rank_fusion(ranked_lists: dict[str, list[Hit]], k: int = 60) -> list[Hit]:
    fused: dict[str, Hit] = {}
    for source, hits in ranked_lists.items():
        for rank, hit in enumerate(hits, start=1):
            entry = fused.get(hit.chunk_id)
            if entry is None:
                entry = Hit(
                    chunk_id=hit.chunk_id,
                    doc_id=hit.doc_id,
                    section_id=hit.section_id,
                    section_title=hit.section_title,
                    text=hit.text,
                    metadata=dict(hit.metadata),
                )
                fused[hit.chunk_id] = entry
            entry.ranks[source] = rank
            entry.score += 1.0 / (k + rank)
    return sorted(fused.values(), key=lambda hit: (-hit.score, min(hit.ranks.values())))
