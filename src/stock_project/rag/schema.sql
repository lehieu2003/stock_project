-- RAG document store (PostgreSQL + pgvector). Applied on connect by stock_project.rag.store.PgVectorStore.
CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS rag;

-- One row per document version. A version is the hash of the extracted text, so a
-- re-parsed or edited document gets a new version and the old one is kept for audit.
CREATE TABLE IF NOT EXISTS rag.documents (
    doc_id TEXT NOT NULL,
    version TEXT NOT NULL,
    title TEXT,
    source TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    section_count INTEGER NOT NULL DEFAULT 0,
    chunk_count INTEGER NOT NULL DEFAULT 0,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    superseded_at TIMESTAMPTZ,
    PRIMARY KEY (doc_id, version)
);
CREATE UNIQUE INDEX IF NOT EXISTS rag_documents_one_current
    ON rag.documents (doc_id) WHERE is_current;

-- Embedding cache keyed by what was embedded and by which model: unchanged chunks
-- of a new document version reuse their vectors instead of being embedded again.
CREATE TABLE IF NOT EXISTS rag.embeddings (
    embed_hash TEXT NOT NULL,
    model TEXT NOT NULL,
    dimension INTEGER NOT NULL,
    embedding vector NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (embed_hash, model)
);

CREATE TABLE IF NOT EXISTS rag.chunks (
    chunk_id TEXT PRIMARY KEY,
    doc_id TEXT NOT NULL,
    doc_version TEXT NOT NULL,
    section_id TEXT NOT NULL,
    section_title TEXT,
    chunk_index INTEGER NOT NULL,
    text TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    embed_hash TEXT NOT NULL,
    word_count INTEGER NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    embedding_model TEXT NOT NULL,
    embedding vector NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (doc_id, doc_version) REFERENCES rag.documents (doc_id, version)
);
CREATE INDEX IF NOT EXISTS rag_chunks_doc ON rag.chunks (doc_id, doc_version);
CREATE INDEX IF NOT EXISTS rag_chunks_current_ticker ON rag.chunks ((metadata ->> 'ticker')) WHERE is_current;
