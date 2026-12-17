"""Document pipeline: EDGAR/local files -> raw -> parse -> chunk -> embed -> pgvector + OpenSearch."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
import json
import logging
from pathlib import Path
from typing import Any

from stock_project.rag.chunking import ChunkingConfig, chunk_document
from stock_project.rag.documents import SUPPORTED_SUFFIXES, ParsedDocument, parse_local_file, parse_sec_filing

log = logging.getLogger(__name__)
FILINGS_DIR = Path("sec_edgar") / "filings"


@dataclass(frozen=True)
class FetchResult:
    downloaded: list[str]
    skipped: list[str]  # already in raw; filings are immutable per accession number


@dataclass
class IndexRunSummary:
    documents: int = 0
    new: int = 0
    updated: int = 0
    unchanged: int = 0
    retired: int = 0
    chunks: int = 0
    embedded: int = 0
    reused: int = 0
    keyword_indexed: int = 0
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


# ---- fetch -------------------------------------------------------------------------

def fetch_filings(client: Any, raw_root: Path, tickers: Sequence[str], forms: Sequence[str], limit: int) -> FetchResult:
    downloaded: list[str] = []
    skipped: list[str] = []
    for ticker in tickers:
        for filing in client.recent_filings(ticker, tuple(forms), limit):
            folder = raw_root / FILINGS_DIR / f"ticker={filing.ticker}" / f"form={filing.form.replace('/', '_')}"
            html_path = folder / f"{filing.accession_number}.html"
            meta_path = folder / f"{filing.accession_number}.json"
            if html_path.exists() and meta_path.exists():
                skipped.append(filing.accession_number)
                continue
            folder.mkdir(parents=True, exist_ok=True)
            html_path.write_text(client.download(filing), encoding="utf-8")
            meta_path.write_text(json.dumps(filing.to_metadata(), indent=2), encoding="utf-8")
            downloaded.append(filing.accession_number)
    return FetchResult(downloaded, skipped)


# ---- load --------------------------------------------------------------------------

def iter_filing_documents(raw_root: Path, tickers: Iterable[str] | None = None) -> Iterable[ParsedDocument]:
    base = raw_root / FILINGS_DIR
    wanted = {t.upper() for t in tickers} if tickers else None
    for meta_path in sorted(base.glob("ticker=*/form=*/*.json")):
        metadata = json.loads(meta_path.read_text(encoding="utf-8"))
        if wanted and metadata.get("ticker", "").upper() not in wanted:
            continue
        html_path = meta_path.with_suffix(".html")
        if not html_path.exists():
            log.warning("Filing metadata without document: %s", meta_path)
            continue
        yield parse_sec_filing(html_path.read_text(encoding="utf-8", errors="replace"), metadata)


def iter_local_documents(docs_dir: Path) -> Iterable[ParsedDocument]:
    if not docs_dir.exists():
        return
    for path in sorted(docs_dir.rglob("*")):
        if path.is_file() and path.suffix.lower() in SUPPORTED_SUFFIXES and not path.name.startswith("."):
            yield parse_local_file(path, docs_dir)


# ---- index -------------------------------------------------------------------------

def index_documents(
    documents: Iterable[ParsedDocument],
    store: Any,
    keyword_index: Any | None,
    chunking: ChunkingConfig | None = None,
    retire_missing_local: bool = False,
) -> IndexRunSummary:
    """Index every document. Unchanged documents cost one query and no embedding calls.

    With retire_missing_local, local documents that are current in the store but no
    longer on disk are retired from both stores (a deleted manual stops being served).
    """
    summary = IndexRunSummary()
    seen_local: set[str] = set()
    keyword_doc_ids: set[str] = set()
    for document in documents:
        summary.documents += 1
        if document.metadata.get("source") == "local":
            seen_local.add(document.doc_id)
        try:
            chunks = chunk_document(document, chunking)
            if not chunks:
                summary.errors.append(f"{document.doc_id}: no chunks extracted")
                continue
            result = store.index_document(document, chunks)
        except Exception as exc:  # one bad document must not stop the batch
            log.exception("Indexing failed for %s", document.doc_id)
            summary.errors.append(f"{document.doc_id}: {exc}")
            continue
        setattr(summary, result.status, getattr(summary, result.status) + 1)
        summary.chunks += result.chunks
        summary.embedded += result.embedded
        summary.reused += result.reused
        if keyword_index is not None and (result.changed or not _in_keyword_index(keyword_index, document.doc_id, result)):
            keyword_doc_ids.add(document.doc_id)
            summary.keyword_indexed += keyword_index.upsert_document_chunks(
                document.doc_id, result.version, store.current_chunks([document.doc_id])
            )

    if retire_missing_local:
        retired = store.retire_missing(source="local", keep=seen_local)
        summary.retired = len(retired)
        if keyword_index is not None and retired:
            keyword_index.delete_doc_ids(retired)
    return summary


def _in_keyword_index(keyword_index: Any, doc_id: str, result: Any) -> bool:
    try:
        return keyword_index.count_doc(doc_id, result.version) == result.chunks
    except Exception:
        return False


def reindex_keyword(store: Any, keyword_index: Any) -> int:
    """Rebuild the BM25 index from Postgres (the system of record)."""
    chunks = store.current_chunks()
    by_doc: dict[str, list[dict[str, Any]]] = {}
    for chunk in chunks:
        by_doc.setdefault(chunk["doc_id"], []).append(chunk)
    total = 0
    for doc_id, doc_chunks in by_doc.items():
        total += keyword_index.upsert_document_chunks(doc_id, doc_chunks[0]["doc_version"], doc_chunks)
    keyword_index.delete_documents_not_in(by_doc)
    return total
