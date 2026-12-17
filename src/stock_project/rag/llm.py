"""Grounded answer generation over retrieved chunks.

Providers are pluggable (LLM_PROVIDER): `gemini` uses the google-genai SDK with
GEMINI_API_KEY; `none` disables generation so /ask returns sources only.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
import re
from typing import Any, Protocol

from stock_project.rag.models import Hit

SYSTEM_PROMPT = """You answer questions about companies using only the numbered sources provided.
Rules:
- Every factual sentence must cite the sources it relies on, like [1] or [2][3].
- If the sources do not contain the answer, say so plainly; never fill gaps from memory.
- Quote figures exactly as written in the sources, with their period and units.
- Be concise: a short paragraph or a few bullets."""

MAX_SOURCE_CHARS = 2400  # per chunk, keeps the prompt bounded


class LLMProvider(Protocol):
    name: str
    model: str

    def generate(self, system: str, prompt: str) -> str: ...


class GeminiProvider:
    name = "gemini"

    def __init__(self, api_key: str, model: str = "gemini-2.5-flash", temperature: float = 0.1, client: Any = None):
        if client is None:
            if not api_key:
                raise ValueError("GEMINI_API_KEY is required when LLM_PROVIDER=gemini")
            from google import genai

            client = genai.Client(api_key=api_key)
        self._client = client
        self.model = model
        self.temperature = temperature

    def generate(self, system: str, prompt: str) -> str:
        from google.genai import types

        response = self._client.models.generate_content(
            model=self.model,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=system,
                temperature=self.temperature,
                max_output_tokens=1024,
            ),
        )
        return (response.text or "").strip()


@dataclass
class Answer:
    question: str
    answer: str | None
    sources: list[dict[str, Any]]
    cited: list[int] = field(default_factory=list)  # 1-based source numbers the answer cites
    provider: str = "none"
    model: str | None = None
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "question": self.question,
            "answer": self.answer,
            "cited_sources": self.cited,
            "sources": self.sources,
            "provider": self.provider,
            "model": self.model,
            "warnings": self.warnings,
        }


def build_prompt(question: str, hits: Sequence[Hit]) -> str:
    blocks = []
    for number, hit in enumerate(hits, start=1):
        meta = hit.metadata
        label = " | ".join(
            str(part)
            for part in (meta.get("ticker"), meta.get("form"), meta.get("report_date") or meta.get("filing_date"), hit.section_title)
            if part
        )
        blocks.append(f"[{number}] {label}\n{hit.text[:MAX_SOURCE_CHARS]}")
    return f"Question: {question}\n\nSources:\n\n" + "\n\n".join(blocks)


def cited_sources(answer: str, source_count: int) -> tuple[list[int], list[int]]:
    """(valid citations in order of first use, citations pointing at no source)."""
    numbers = [int(n) for n in re.findall(r"\[(\d+)\]", answer)]
    valid = [n for n in dict.fromkeys(numbers) if 1 <= n <= source_count]
    invalid = sorted({n for n in numbers if not 1 <= n <= source_count})
    return valid, invalid


def answer_question(question: str, hits: Sequence[Hit], provider: LLMProvider | None) -> Answer:
    sources = [{"number": i, **hit.to_dict()} for i, hit in enumerate(hits, start=1)]
    if provider is None:
        return Answer(question, None, sources, warnings=["LLM_PROVIDER=none: returning sources only"])
    if not hits:
        return Answer(question, "I could not find anything relevant in the indexed documents.", [], provider=provider.name,
                      model=provider.model, warnings=["no sources retrieved"])
    text = provider.generate(SYSTEM_PROMPT, build_prompt(question, hits))
    cited, invalid = cited_sources(text, len(hits))
    warnings = []
    if not cited:
        warnings.append("answer cites no sources; treat it as ungrounded")
    if invalid:
        warnings.append(f"answer cites sources that do not exist: {invalid}")
    return Answer(question, text, sources, cited, provider.name, provider.model, warnings)


def build_provider(name: str, gemini_api_key: str = "", gemini_model: str = "gemini-2.5-flash") -> LLMProvider | None:
    if name in ("", "none"):
        return None
    if name == "gemini":
        return GeminiProvider(gemini_api_key, gemini_model)
    raise ValueError(f"Unknown LLM_PROVIDER {name!r}; expected gemini or none")
