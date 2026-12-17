"""Types shared by the stores, the retriever and the serving layer."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class SearchFilters:
    ticker: str | None = None
    form: str | None = None
    section_id: str | None = None
    doc_id: str | None = None
    filed_after: str | None = None  # YYYY-MM-DD, inclusive

    def is_empty(self) -> bool:
        return not any(asdict(self).values())


@dataclass
class Hit:
    chunk_id: str
    doc_id: str
    section_id: str
    section_title: str
    text: str
    metadata: dict[str, Any]
    score: float = 0.0
    # rank in each retriever that returned it, e.g. {"vector": 1, "bm25": 4}
    ranks: dict[str, int] = field(default_factory=dict)

    def citation(self) -> dict[str, Any]:
        return {
            "chunk_id": self.chunk_id,
            "doc_id": self.doc_id,
            "title": self.metadata.get("title"),
            "ticker": self.metadata.get("ticker"),
            "form": self.metadata.get("form"),
            "filing_date": self.metadata.get("filing_date"),
            "section": self.section_title,
            "source_url": self.metadata.get("source_url") or self.metadata.get("path"),
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.citation(),
            "section_id": self.section_id,
            "text": self.text,
            "score": round(self.score, 6),
            "ranks": self.ranks,
        }
