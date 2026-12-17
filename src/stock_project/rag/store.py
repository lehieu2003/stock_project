"""pgvector document/chunk store with versioning and an embedding cache."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from typing import Any

from stock_project.rag.chunking import Chunk
from stock_project.rag.documents import ParsedDocument
from stock_project.rag.embeddings import Embedder
from stock_project.rag.models import Hit, SearchFilters

SCHEMA_SQL = Path(__file__).with_name("schema.sql")
_SAFE_MODEL = re.compile(r"^[A-Za-z0-9_.\-/]+$")


@dataclass(frozen=True)
class IndexResult:
    doc_id: str
    version: str
    status: str  # new | updated | unchanged
    chunks: int
    embedded: int  # vectors computed in this run
    reused: int  # vectors taken from the cache

    @property
    def changed(self) -> bool:
        return self.status != "unchanged"


class PgVectorStore:
    def __init__(self, dsn: str, embedder: Embedder):
        import psycopg

        if not _SAFE_MODEL.match(embedder.model_name):
            raise ValueError(f"Unsafe embedding model name: {embedder.model_name!r}")
        self.embedder = embedder
        self.conn = psycopg.connect(dsn, autocommit=False)
        self._ensure_schema()

    def close(self) -> None:
        self.conn.close()

    # -- schema -------------------------------------------------------------------------

    def _ensure_schema(self) -> None:
        from pgvector.psycopg import register_vector

        with self.conn.cursor() as cur:
            cur.execute(SCHEMA_SQL.read_text(encoding="utf-8"))
            # HNSW needs a fixed dimension: one partial expression index per model.
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS {self._index_name()} ON rag.chunks "
                f"USING hnsw ((embedding::vector({self.embedder.dimension})) vector_cosine_ops) "
                f"WHERE embedding_model = '{self.embedder.model_name}' AND is_current"
            )
        self.conn.commit()
        register_vector(self.conn)

    def _index_name(self) -> str:
        slug = hashlib.sha1(self.embedder.model_name.encode()).hexdigest()[:10]
        return f"rag_chunks_hnsw_{slug}"

    # -- writes -------------------------------------------------------------------------

    def index_document(self, document: ParsedDocument, chunks: Sequence[Chunk]) -> IndexResult:
        """Make `document` (as `chunks`) the current version. Idempotent per version."""
        version = document.content_hash
        model = self.embedder.model_name
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(
                "SELECT version, chunk_count FROM rag.documents WHERE doc_id = %s AND is_current", (document.doc_id,)
            )
            current = cur.fetchone()
            if current and current[0] == version:
                cur.execute(
                    "SELECT count(*) FROM rag.chunks WHERE doc_id = %s AND doc_version = %s AND is_current "
                    "AND embedding_model = %s",
                    (document.doc_id, version, model),
                )
                if cur.fetchone()[0] == len(chunks) == current[1]:
                    return IndexResult(document.doc_id, version, "unchanged", len(chunks), 0, 0)

            status = "updated" if current else "new"
            # Retire whatever is current (another version, or this one under another model).
            cur.execute(
                "UPDATE rag.chunks SET is_current = FALSE WHERE doc_id = %s AND is_current", (document.doc_id,)
            )
            cur.execute(
                "UPDATE rag.documents SET is_current = FALSE, superseded_at = now() WHERE doc_id = %s AND is_current",
                (document.doc_id,),
            )
            cur.execute(
                """
                INSERT INTO rag.documents (doc_id, version, title, source, metadata, section_count, chunk_count, is_current)
                VALUES (%s, %s, %s, %s, %s, %s, %s, TRUE)
                ON CONFLICT (doc_id, version) DO UPDATE SET
                    is_current = TRUE, superseded_at = NULL, chunk_count = EXCLUDED.chunk_count,
                    metadata = EXCLUDED.metadata, title = EXCLUDED.title, ingested_at = now()
                """,
                (
                    document.doc_id,
                    version,
                    document.title,
                    document.metadata.get("source"),
                    json.dumps(document.metadata),
                    len(document.sections),
                    len(chunks),
                ),
            )

            embed_hashes = [_embed_hash(chunk, model) for chunk in chunks]
            vectors, embedded = self._vectors_for(cur, chunks, embed_hashes)
            for chunk, embed_hash in zip(chunks, embed_hashes, strict=True):
                metadata = {**chunk.metadata, "title": document.title}
                cur.execute(
                    """
                    INSERT INTO rag.chunks (chunk_id, doc_id, doc_version, section_id, section_title, chunk_index,
                                            text, content_hash, embed_hash, word_count, metadata,
                                            embedding_model, embedding, is_current)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, TRUE)
                    ON CONFLICT (chunk_id) DO UPDATE SET
                        is_current = TRUE, embedding_model = EXCLUDED.embedding_model,
                        embedding = EXCLUDED.embedding, embed_hash = EXCLUDED.embed_hash,
                        metadata = EXCLUDED.metadata
                    """,
                    (
                        chunk.chunk_id,
                        chunk.doc_id,
                        version,
                        chunk.section_id,
                        chunk.section_title,
                        chunk.chunk_index,
                        chunk.text,
                        chunk.content_hash,
                        embed_hash,
                        chunk.word_count,
                        json.dumps(metadata),
                        model,
                        vectors[embed_hash],
                    ),
                )
        return IndexResult(document.doc_id, version, status, len(chunks), embedded, len(chunks) - embedded)

    def _vectors_for(self, cur: Any, chunks: Sequence[Chunk], embed_hashes: Sequence[str]) -> tuple[dict[str, Any], int]:
        import numpy as np

        model = self.embedder.model_name
        unique = list(dict.fromkeys(embed_hashes))
        cur.execute(
            "SELECT embed_hash, embedding FROM rag.embeddings WHERE model = %s AND embed_hash = ANY(%s)",
            (model, unique),
        )
        vectors = {row[0]: row[1] for row in cur.fetchall()}
        missing = [h for h in unique if h not in vectors]
        if missing:
            text_by_hash = {h: chunk.embed_text for chunk, h in zip(chunks, embed_hashes, strict=True)}
            new_vectors = self.embedder.embed_documents([text_by_hash[h] for h in missing])
            for embed_hash, vector in zip(missing, new_vectors, strict=True):
                array = np.asarray(vector, dtype=np.float32)
                vectors[embed_hash] = array
                cur.execute(
                    "INSERT INTO rag.embeddings (embed_hash, model, dimension, embedding) VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT DO NOTHING",
                    (embed_hash, model, len(array), array),
                )
        # count per chunk, not per unique text, so embedded + reused == chunks
        computed = set(missing)
        return vectors, sum(1 for h in embed_hashes if h in computed)

    def retire_missing(self, source: str, keep: Iterable[str]) -> list[str]:
        """Retire current documents of `source` whose id is not in `keep` (e.g. deleted files)."""
        keep_ids = list(keep)
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(
                "UPDATE rag.documents SET is_current = FALSE, superseded_at = now() "
                "WHERE is_current AND source = %s AND NOT (doc_id = ANY(%s)) RETURNING doc_id",
                (source, keep_ids),
            )
            retired = [row[0] for row in cur.fetchall()]
            if retired:
                cur.execute("UPDATE rag.chunks SET is_current = FALSE WHERE is_current AND doc_id = ANY(%s)", (retired,))
        return retired

    # -- reads --------------------------------------------------------------------------

    def vector_search(self, query: str, top_k: int = 10, filters: SearchFilters | None = None) -> list[Hit]:
        import numpy as np

        filters = filters or SearchFilters()
        dim = self.embedder.dimension
        query_vector = np.asarray(self.embedder.embed_query(query), dtype=np.float32)
        where, params = _filter_sql(filters)
        sql = f"""
            SELECT chunk_id, doc_id, section_id, section_title, text, metadata,
                   1 - (embedding::vector({dim}) <=> %s::vector({dim})) AS similarity
            FROM rag.chunks
            WHERE is_current AND embedding_model = '{self.embedder.model_name}' {where}
            ORDER BY embedding::vector({dim}) <=> %s::vector({dim})
            LIMIT %s
        """
        with self.conn.cursor() as cur:
            if not filters.is_empty():
                # Filtered HNSW scans can return too few rows; keep scanning (pgvector >= 0.8).
                try:
                    cur.execute("SET LOCAL hnsw.iterative_scan = relaxed_order")
                except Exception:
                    self.conn.rollback()
            cur.execute(sql, (query_vector, *params, query_vector, top_k))
            rows = cur.fetchall()
        self.conn.rollback()  # read-only; end the implicit transaction
        return [
            Hit(chunk_id=r[0], doc_id=r[1], section_id=r[2], section_title=r[3] or "", text=r[4], metadata=r[5], score=float(r[6]))
            for r in rows
        ]

    def current_chunks(self, doc_ids: Iterable[str] | None = None) -> list[dict[str, Any]]:
        sql = (
            "SELECT chunk_id, doc_id, doc_version, section_id, section_title, chunk_index, text, metadata "
            "FROM rag.chunks WHERE is_current"
        )
        params: list[Any] = []
        if doc_ids is not None:
            sql += " AND doc_id = ANY(%s)"
            params.append(list(doc_ids))
        with self.conn.cursor() as cur:
            cur.execute(sql + " ORDER BY doc_id, chunk_index", params)
            columns = [c.name for c in cur.description]
            rows = [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]
        self.conn.rollback()
        return rows

    def scalar(self, sql: str, params: Sequence[Any] = ()) -> Any:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            value = cur.fetchone()[0]
        self.conn.rollback()
        return value


def _embed_hash(chunk: Chunk, model: str) -> str:
    return hashlib.sha256(f"{model}\n{chunk.embed_text}".encode()).hexdigest()


def _filter_sql(filters: SearchFilters) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if filters.ticker:
        clauses.append("metadata ->> 'ticker' = %s")
        params.append(filters.ticker.upper())
    if filters.form:
        clauses.append("metadata ->> 'form' = %s")
        params.append(filters.form.upper())
    if filters.section_id:
        clauses.append("section_id = %s")
        params.append(filters.section_id)
    if filters.doc_id:
        clauses.append("doc_id = %s")
        params.append(filters.doc_id)
    if filters.filed_after:
        clauses.append("metadata ->> 'filing_date' >= %s")
        params.append(filters.filed_after)
    return ("AND " + " AND ".join(clauses)) if clauses else "", params
