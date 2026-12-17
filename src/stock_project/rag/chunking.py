"""Section-aware chunking.

Chunks never cross a section boundary, so a citation always points at one
section. Paragraphs are packed up to `max_words`; a paragraph longer than that
is split on sentences, then on words. Consecutive chunks share `overlap_words`
so a fact split across a boundary is still retrievable.

`max_words=220` keeps chunks under the 512-token limit of small BERT-style
embedding models such as bge-small with room for the contextual header.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import re
from typing import Any

from stock_project.rag.documents import ParsedDocument, Section

_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(])")


@dataclass(frozen=True)
class ChunkingConfig:
    max_words: int = 220
    overlap_words: int = 40
    min_words: int = 12  # shorter chunks (page numbers, stray headings) are dropped

    def __post_init__(self) -> None:
        if not 0 <= self.overlap_words < self.max_words:
            raise ValueError("overlap_words must be in [0, max_words)")


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    doc_id: str
    doc_version: str
    section_id: str
    section_title: str
    chunk_index: int
    text: str
    content_hash: str
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def word_count(self) -> int:
        return len(self.text.split())

    @property
    def embed_text(self) -> str:
        """What gets embedded: a short header gives the model the document and section context."""
        header = " | ".join(
            str(part)
            for part in (
                self.metadata.get("ticker"),
                self.metadata.get("form"),
                self.metadata.get("report_date") or self.metadata.get("filing_date"),
                self.section_title,
            )
            if part
        )
        return f"{header}\n{self.text}" if header else self.text


def chunk_document(document: ParsedDocument, config: ChunkingConfig | None = None) -> list[Chunk]:
    config = config or ChunkingConfig()
    version = document.content_hash
    chunks: list[Chunk] = []
    for section in document.sections:
        for piece in _chunk_section(section, config):
            index = len(chunks)
            content_hash = hashlib.sha256(piece.encode("utf-8")).hexdigest()
            chunk_id = hashlib.sha256(f"{document.doc_id}|{version}|{section.section_id}|{index}".encode()).hexdigest()[:32]
            chunks.append(
                Chunk(
                    chunk_id=chunk_id,
                    doc_id=document.doc_id,
                    doc_version=version,
                    section_id=section.section_id,
                    section_title=section.title,
                    chunk_index=index,
                    text=piece,
                    content_hash=content_hash,
                    metadata=dict(document.metadata),
                )
            )
    return chunks


def _chunk_section(section: Section, config: ChunkingConfig) -> list[str]:
    units: list[str] = []
    for paragraph in re.split(r"\n\s*\n|\n", section.text):
        paragraph = paragraph.strip()
        if not paragraph:
            continue
        if len(paragraph.split()) <= config.max_words:
            units.append(paragraph)
        else:
            # leave room for the overlap, or consecutive pieces could not share any words
            units.extend(_split_long(paragraph, config.max_words - config.overlap_words))

    chunks: list[str] = []
    current: list[str] = []
    for unit in units:
        candidate = current + [unit]
        if current and _words(candidate) > config.max_words:
            chunks.append("\n".join(current))
            current = _overlap_tail(current, config.overlap_words) + [unit]
            if _words(current) > config.max_words:  # overlap + unit too big: drop the overlap
                current = [unit]
        else:
            current = candidate
    if current:
        chunks.append("\n".join(current))
    return [chunk for chunk in chunks if len(chunk.split()) >= config.min_words]


def _split_long(paragraph: str, max_words: int) -> list[str]:
    pieces: list[str] = []
    buffer: list[str] = []
    for sentence in _SENTENCE_END.split(paragraph):
        words = sentence.split()
        if len(words) > max_words:  # one enormous "sentence" (tables flattened to text)
            if buffer:
                pieces.append(" ".join(buffer))
                buffer = []
            pieces.extend(" ".join(words[i : i + max_words]) for i in range(0, len(words), max_words))
            continue
        if len(buffer) + len(words) > max_words and buffer:
            pieces.append(" ".join(buffer))
            buffer = []
        buffer.extend(words)
    if buffer:
        pieces.append(" ".join(buffer))
    return pieces


def _overlap_tail(units: list[str], overlap_words: int) -> list[str]:
    if overlap_words == 0:
        return []
    words = " ".join(units).split()[-overlap_words:]
    return [" ".join(words)] if words else []


def _words(units: list[str]) -> int:
    return sum(len(unit.split()) for unit in units)
