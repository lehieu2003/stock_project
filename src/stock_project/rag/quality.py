"""Data quality checks for the document index (pgvector + OpenSearch).

Results use the same DQReport/CheckResult types as the tabular checks and are
recorded to the DuckDB `dq_results` table, so one query shows every check.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from typing import Any

from stock_project.dq.checks import ERROR, WARN, CheckResult, DQReport, MetricCheck

DATASET = "rag_chunks"
# Sections every annual report must have; a 10-K missing them was mis-parsed.
TEN_K_CORE_SECTIONS = ("item_1", "item_1A", "item_7")

Scalar = Callable[[str, Sequence[Any]], Any]


def rag_checks(model: str, dimension: int, min_words: int) -> list[tuple[MetricCheck, tuple[Any, ...]]]:
    """(check, SQL params). Each query returns one number over the current index in Postgres."""
    current = "FROM rag.chunks WHERE is_current"
    core = list(TEN_K_CORE_SECTIONS)
    return [
        (MetricCheck("current_documents", "volume", "SELECT count(*) FROM rag.documents WHERE is_current", ">=", 1,
                     ERROR, "no current documents: nothing is searchable"), ()),
        (MetricCheck("empty_chunks", "completeness", f"SELECT count(*) {current} AND length(btrim(text)) = 0", "==", 0,
                     ERROR, "chunks with empty text"), ()),
        (MetricCheck("short_chunks", "validity", f"SELECT count(*) {current} AND word_count < %s", "==", 0,
                     WARN, f"chunks under {min_words} words carry little meaning"), (min_words,)),
        (MetricCheck("duplicate_chunks_in_document", "uniqueness",
                     f"SELECT count(*) FROM (SELECT doc_id, content_hash {current} "
                     "GROUP BY doc_id, content_hash HAVING count(*) > 1) d",
                     "==", 0, WARN, "the same text indexed twice in one document (repeated boilerplate?)"), ()),
        (MetricCheck("filing_metadata_missing", "completeness",
                     f"SELECT count(*) {current} AND doc_id LIKE 'sec:%%' AND ("
                     "coalesce(metadata->>'ticker', '') = '' OR coalesce(metadata->>'form', '') = '' "
                     "OR coalesce(metadata->>'filing_date', '') = '' OR coalesce(metadata->>'source_url', '') = '')",
                     "==", 0, ERROR, "filing chunks without ticker/form/filing_date/source_url cannot be filtered or cited"),
         ()),
        (MetricCheck("documents_without_chunks", "consistency",
                     "SELECT count(*) FROM rag.documents d WHERE d.is_current AND NOT EXISTS ("
                     "SELECT 1 FROM rag.chunks c WHERE c.doc_id = d.doc_id AND c.doc_version = d.version AND c.is_current)",
                     "==", 0, ERROR, "current documents with no current chunks"), ()),
        (MetricCheck("chunk_count_mismatch", "consistency",
                     "SELECT count(*) FROM rag.documents d WHERE d.is_current AND d.chunk_count <> ("
                     "SELECT count(*) FROM rag.chunks c WHERE c.doc_id = d.doc_id AND c.doc_version = d.version "
                     "AND c.is_current)",
                     "==", 0, ERROR, "documents whose recorded chunk_count differs from their current chunks"), ()),
        (MetricCheck("stale_version_chunks", "consistency",
                     "SELECT count(*) FROM rag.chunks c JOIN rag.documents d "
                     "ON d.doc_id = c.doc_id AND d.version = c.doc_version WHERE c.is_current AND NOT d.is_current",
                     "==", 0, ERROR, "current chunks that belong to a superseded document version"), ()),
        (MetricCheck("embedding_model_mismatch", "consistency", f"SELECT count(*) {current} AND embedding_model <> %s",
                     "==", 0, ERROR, f"current chunks not embedded with {model}: vector search skips them"), (model,)),
        (MetricCheck("embedding_dimension_mismatch", "validity",
                     f"SELECT count(*) {current} AND vector_dims(embedding) <> %s",
                     "==", 0, ERROR, f"embeddings whose dimension is not {dimension}"), (dimension,)),
        (MetricCheck("ten_k_missing_core_sections", "completeness",
                     "SELECT count(*) FROM rag.documents d WHERE d.is_current AND d.metadata->>'form' = '10-K' "
                     "AND (SELECT count(DISTINCT c.section_id) FROM rag.chunks c WHERE c.doc_id = d.doc_id "
                     "AND c.doc_version = d.version AND c.section_id = ANY(%s)) < %s",
                     "==", 0, WARN, f"10-K filings missing one of {', '.join(core)}: the item splitter likely failed"),
         (core, len(core))),
    ]


def run_rag_dq(
    scalar: Scalar,
    model: str,
    dimension: int,
    min_words: int,
    keyword_count: Callable[[], int] | None = None,
) -> DQReport:
    """Evaluate every check. `scalar(sql, params)` runs one query against Postgres;
    `keyword_count()` returns the OpenSearch document count (None skips that check)."""
    report = DQReport(run_id=f"dq_{DATASET}_{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}", dataset=DATASET,
                      partition=model)
    for check, params in rag_checks(model, dimension, min_words):
        report.results.append(_evaluate(scalar, check, params, model))

    if keyword_count is not None:
        report.results.append(_keyword_parity(scalar, keyword_count, model))
    return report


def _evaluate(scalar: Scalar, check: MetricCheck, params: Sequence[Any], partition: str) -> CheckResult:
    try:
        raw = scalar(check.sql, params)
    except Exception as exc:  # a broken check is a failure, not a crash
        return CheckResult(DATASET, partition, check.name, check.dimension, check.severity, False, None,
                           check.threshold, check.op, f"check query failed: {exc}")
    observed = float(raw or 0)
    passed = {"==": observed == check.threshold, ">=": observed >= check.threshold}[check.op]
    return CheckResult(DATASET, partition, check.name, check.dimension, check.severity, passed, observed,
                       check.threshold, check.op, "" if passed else check.description)


def _keyword_parity(scalar: Scalar, keyword_count: Callable[[], int], partition: str) -> CheckResult:
    """BM25 and vector retrieval must see the same chunks, or hybrid results silently skew."""
    name = "keyword_index_parity"
    try:
        expected = int(scalar("SELECT count(*) FROM rag.chunks WHERE is_current", ()))
        actual = int(keyword_count())
    except Exception as exc:
        return CheckResult(DATASET, partition, name, "consistency", ERROR, False, None, 0, "==",
                           f"could not compare indexes: {exc}")
    difference = abs(actual - expected)
    passed = difference == 0
    details = "" if passed else f"OpenSearch has {actual} chunks, Postgres has {expected} current: run rag-index --reindex-keyword"
    return CheckResult(DATASET, partition, name, "consistency", ERROR, passed, float(difference), 0, "==", details)
