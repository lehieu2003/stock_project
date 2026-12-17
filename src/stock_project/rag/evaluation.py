"""Offline retrieval evaluation.

An eval set is a YAML list of questions with the sections that answer them.
Relevance is judged at section level (ticker + form + section_id), which keeps
the labels valid when a newer filing replaces the old one. For each retrieval
mode we report hit rate@k (share of questions with a relevant chunk in the top
k), MRR (mean of 1/rank of the first relevant chunk) and recall@k (share of the
labelled sections found).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from stock_project.rag.models import Hit, SearchFilters
from stock_project.rag.search import MODES

EVAL_RESULTS_DDL = """
CREATE TABLE IF NOT EXISTS rag_eval_results (
    run_id VARCHAR,
    evaluated_at TIMESTAMPTZ,
    eval_set VARCHAR,
    mode VARCHAR,
    k INTEGER,
    questions INTEGER,
    hit_rate DOUBLE,
    mrr DOUBLE,
    recall DOUBLE,
    embedding_model VARCHAR
)
"""


@dataclass(frozen=True)
class RelevantSection:
    section_id: str
    ticker: str | None = None
    form: str | None = None

    def matches(self, hit: Hit) -> bool:
        if hit.section_id != self.section_id:
            return False
        if self.ticker and str(hit.metadata.get("ticker", "")).upper() != self.ticker.upper():
            return False
        if self.form and str(hit.metadata.get("form", "")).upper() != self.form.upper():
            return False
        return True


@dataclass(frozen=True)
class EvalCase:
    case_id: str
    query: str
    relevant: tuple[RelevantSection, ...]
    filters: SearchFilters = SearchFilters()


@dataclass
class CaseResult:
    case_id: str
    mode: str
    first_relevant_rank: int | None
    found_sections: int
    relevant_sections: int
    top_sections: list[str] = field(default_factory=list)


@dataclass
class ModeMetrics:
    mode: str
    k: int
    questions: int
    hit_rate: float
    mrr: float
    recall: float
    misses: list[str] = field(default_factory=list)


def load_eval_set(path: Path) -> list[EvalCase]:
    import yaml

    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    cases = []
    for raw in data.get("questions", []):
        filters = SearchFilters(**(raw.get("filters") or {}))
        relevant = tuple(
            RelevantSection(
                section_id=item["section_id"],
                ticker=item.get("ticker", filters.ticker),
                form=item.get("form", filters.form),
            )
            for item in raw["relevant"]
        )
        if not relevant:
            raise ValueError(f"eval case {raw.get('id')!r} has no relevant sections")
        cases.append(EvalCase(case_id=str(raw["id"]), query=raw["query"], relevant=relevant, filters=filters))
    if not cases:
        raise ValueError(f"no questions in {path}")
    return cases


def select_indexed_cases(cases: Sequence[EvalCase], indexed_tickers: set[str]) -> tuple[list[EvalCase], list[str]]:
    """Keep questions whose companies are indexed: a question about a filing that was never
    ingested measures ingestion scope, not retrieval quality."""
    indexed = {t.upper() for t in indexed_tickers if t}
    kept, skipped = [], []
    for case in cases:
        tickers = {r.ticker.upper() for r in case.relevant if r.ticker}
        if case.filters.ticker:
            tickers.add(case.filters.ticker.upper())
        (kept if tickers <= indexed else skipped).append(case)
    return kept, [case.case_id for case in skipped]


def score_case(case: EvalCase, hits: Sequence[Hit], mode: str) -> CaseResult:
    first: int | None = None
    found: set[int] = set()
    for rank, hit in enumerate(hits, start=1):
        for index, relevant in enumerate(case.relevant):
            if relevant.matches(hit):
                found.add(index)
                if first is None:
                    first = rank
    return CaseResult(
        case_id=case.case_id,
        mode=mode,
        first_relevant_rank=first,
        found_sections=len(found),
        relevant_sections=len(case.relevant),
        top_sections=[f"{hit.metadata.get('ticker') or hit.doc_id}:{hit.section_id}" for hit in hits],
    )


def aggregate(results: Sequence[CaseResult], mode: str, k: int) -> ModeMetrics:
    count = len(results)
    if count == 0:
        return ModeMetrics(mode, k, 0, 0.0, 0.0, 0.0)
    hits = [r for r in results if r.first_relevant_rank is not None]
    return ModeMetrics(
        mode=mode,
        k=k,
        questions=count,
        hit_rate=len(hits) / count,
        mrr=sum(1.0 / r.first_relevant_rank for r in hits) / count,
        recall=sum(r.found_sections / r.relevant_sections for r in results) / count,
        misses=[r.case_id for r in results if r.first_relevant_rank is None],
    )


def evaluate(retriever: Any, cases: Sequence[EvalCase], k: int = 5, modes: Sequence[str] = MODES) -> dict[str, Any]:
    """Run every case through every mode. A mode whose retriever is down is reported, not fatal."""
    metrics: dict[str, ModeMetrics] = {}
    details: dict[str, list[CaseResult]] = {}
    errors: dict[str, str] = {}
    for mode in modes:
        results = []
        try:
            for case in cases:
                result = retriever.search(case.query, top_k=k, filters=case.filters, mode=mode)
                if mode != "vector" and "bm25" in result.degraded:
                    raise RuntimeError("BM25 unavailable")
                results.append(score_case(case, result.hits, mode))
        except Exception as exc:
            errors[mode] = str(exc)
            continue
        details[mode] = results
        metrics[mode] = aggregate(results, mode, k)
    return {"metrics": metrics, "details": details, "errors": errors}


def format_report(report: dict[str, Any]) -> str:
    lines = [f"{'mode':<8} {'k':>3} {'n':>4} {'hit_rate':>9} {'mrr':>7} {'recall':>7}  misses"]
    for metrics in report["metrics"].values():
        lines.append(
            f"{metrics.mode:<8} {metrics.k:>3} {metrics.questions:>4} {metrics.hit_rate:>9.3f} {metrics.mrr:>7.3f} "
            f"{metrics.recall:>7.3f}  {', '.join(metrics.misses) or '-'}"
        )
    for mode, error in report["errors"].items():
        lines.append(f"{mode:<8} ERROR {error}")
    return "\n".join(lines)


def record_eval(duckdb_path: Path, report: dict[str, Any], eval_set: str, embedding_model: str) -> str:
    import duckdb

    run_id = f"rag_eval_{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}"
    now = datetime.now(timezone.utc)
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(duckdb_path)) as conn:
        conn.execute(EVAL_RESULTS_DDL)
        for m in report["metrics"].values():
            conn.execute(
                "INSERT INTO rag_eval_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [run_id, now, eval_set, m.mode, m.k, m.questions, m.hit_rate, m.mrr, m.recall, embedding_model],
            )
    return run_id


def metrics_dict(report: dict[str, Any]) -> dict[str, Any]:
    return {
        "metrics": {mode: asdict(m) for mode, m in report["metrics"].items()},
        "errors": report["errors"],
    }
