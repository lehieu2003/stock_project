"""OpenSearch BM25 index of the current chunks.

Postgres is the system of record; this index is derived from it and can be
rebuilt at any time (`rag-index --reindex-keyword`). Document ids are chunk ids,
so re-indexing is idempotent, and chunks of superseded versions are deleted.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from stock_project.rag.models import Hit, SearchFilters

INDEX_BODY = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "analysis": {
            "analyzer": {
                # English stemming + stop words for prose; keeps tickers and numbers.
                "filing_english": {
                    "type": "custom",
                    "tokenizer": "standard",
                    "filter": ["lowercase", "english_possessive", "english_stop", "english_stemmer"],
                },
            },
            "filter": {
                "english_possessive": {"type": "stemmer", "language": "possessive_english"},
                "english_stop": {"type": "stop", "stopwords": "_english_"},
                "english_stemmer": {"type": "stemmer", "language": "english"},
            },
        },
    },
    "mappings": {
        "properties": {
            "chunk_id": {"type": "keyword"},
            "doc_id": {"type": "keyword"},
            "doc_version": {"type": "keyword"},
            "section_id": {"type": "keyword"},
            "section_title": {"type": "text", "analyzer": "filing_english"},
            "text": {"type": "text", "analyzer": "filing_english"},
            "title": {"type": "text", "analyzer": "filing_english"},
            "ticker": {"type": "keyword"},
            "form": {"type": "keyword"},
            "filing_date": {"type": "date", "format": "yyyy-MM-dd||strict_date_optional_time", "ignore_malformed": True},
            "source_url": {"type": "keyword", "index": False},
            "metadata": {"type": "object", "enabled": False},
        }
    },
}


class OpenSearchKeywordIndex:
    def __init__(self, url: str, index: str, client: Any = None):
        if client is None:
            from opensearchpy import OpenSearch

            client = OpenSearch(hosts=[url], timeout=30, max_retries=2, retry_on_timeout=True)
        self.client = client
        self.index = index

    def ensure_index(self) -> None:
        if not self.client.indices.exists(index=self.index):
            self.client.indices.create(index=self.index, body=INDEX_BODY)

    def upsert_document_chunks(self, doc_id: str, version: str, chunks: Sequence[dict[str, Any]]) -> int:
        """Index the current chunks of one document and drop its older versions."""
        from opensearchpy.helpers import bulk

        self.ensure_index()
        actions = [
            {"_op_type": "index", "_index": self.index, "_id": chunk["chunk_id"], "_source": _source(chunk)}
            for chunk in chunks
        ]
        indexed, _ = bulk(self.client, actions, refresh=False) if actions else (0, [])
        self.client.delete_by_query(
            index=self.index,
            body={"query": {"bool": {"filter": [{"term": {"doc_id": doc_id}}],
                                     "must_not": [{"term": {"doc_version": version}}]}}},
            refresh=True,
            conflicts="proceed",
        )
        return int(indexed)

    def delete_documents_not_in(self, doc_ids: Iterable[str]) -> int:
        keep = list(doc_ids)
        query = {"bool": {"must_not": [{"terms": {"doc_id": keep}}]}} if keep else {"match_all": {}}
        response = self.client.delete_by_query(index=self.index, body={"query": query}, refresh=True, conflicts="proceed")
        return int(response.get("deleted", 0))

    def delete_doc_ids(self, doc_ids: Iterable[str]) -> int:
        response = self.client.delete_by_query(
            index=self.index, body={"query": {"terms": {"doc_id": list(doc_ids)}}}, refresh=True, conflicts="proceed"
        )
        return int(response.get("deleted", 0))

    def count_doc(self, doc_id: str, version: str) -> int:
        if not self.client.indices.exists(index=self.index):
            return 0
        query = {"bool": {"filter": [{"term": {"doc_id": doc_id}}, {"term": {"doc_version": version}}]}}
        return int(self.client.count(index=self.index, body={"query": query})["count"])

    def count(self) -> int:
        if not self.client.indices.exists(index=self.index):
            return 0
        self.client.indices.refresh(index=self.index)
        return int(self.client.count(index=self.index)["count"])

    def search(self, query: str, top_k: int = 10, filters: SearchFilters | None = None) -> list[Hit]:
        filters = filters or SearchFilters()
        body = {
            "size": top_k,
            "query": {
                "bool": {
                    "must": [{
                        "multi_match": {
                            "query": query,
                            "fields": ["text", "section_title^2", "title"],
                            "type": "best_fields",
                        }
                    }],
                    "filter": _filters(filters),
                }
            },
        }
        try:
            response = self.client.search(index=self.index, body=body)
        except Exception as exc:
            if getattr(exc, "status_code", None) == 404:  # nothing indexed yet: empty, not an outage
                return []
            raise
        hits = []
        for hit in response["hits"]["hits"]:
            source = hit["_source"]
            hits.append(
                Hit(
                    chunk_id=source["chunk_id"],
                    doc_id=source["doc_id"],
                    section_id=source["section_id"],
                    section_title=source.get("section_title") or "",
                    text=source["text"],
                    metadata=source.get("metadata") or {},
                    score=float(hit["_score"]),
                )
            )
        return hits


def _source(chunk: dict[str, Any]) -> dict[str, Any]:
    metadata = chunk.get("metadata") or {}
    return {
        "chunk_id": chunk["chunk_id"],
        "doc_id": chunk["doc_id"],
        "doc_version": chunk["doc_version"],
        "section_id": chunk["section_id"],
        "section_title": chunk.get("section_title"),
        "text": chunk["text"],
        "title": metadata.get("title"),
        "ticker": metadata.get("ticker"),
        "form": metadata.get("form"),
        "filing_date": metadata.get("filing_date") or None,
        "source_url": metadata.get("source_url") or metadata.get("path"),
        "metadata": metadata,
    }


def _filters(filters: SearchFilters) -> list[dict[str, Any]]:
    clauses: list[dict[str, Any]] = []
    if filters.ticker:
        clauses.append({"term": {"ticker": filters.ticker.upper()}})
    if filters.form:
        clauses.append({"term": {"form": filters.form.upper()}})
    if filters.section_id:
        clauses.append({"term": {"section_id": filters.section_id}})
    if filters.doc_id:
        clauses.append({"term": {"doc_id": filters.doc_id}})
    if filters.filed_after:
        clauses.append({"range": {"filing_date": {"gte": filters.filed_after}}})
    return clauses
