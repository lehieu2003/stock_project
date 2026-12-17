"""Embedding providers.

- fastembed: local ONNX models (default BAAI/bge-small-en-v1.5, 384 dims), no API key.
  bge models expect an instruction prefix on queries, which fastembed's
  query_embed adds; passages are embedded as-is.
- hashing: deterministic feature hashing of word unigrams and bigrams. No
  model download; used by tests and for smoke runs. Not a semantic model.
"""

from __future__ import annotations

from collections.abc import Sequence
import hashlib
import math
import re
from typing import Protocol


class Embedder(Protocol):
    model_name: str
    dimension: int

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]: ...

    def embed_query(self, text: str) -> list[float]: ...


class FastEmbedEmbedder:
    DIMENSIONS = {
        "BAAI/bge-small-en-v1.5": 384,
        "BAAI/bge-base-en-v1.5": 768,
        "sentence-transformers/all-MiniLM-L6-v2": 384,
    }

    def __init__(self, model_name: str = "BAAI/bge-small-en-v1.5", cache_dir: str | None = None, batch_size: int = 32):
        from fastembed import TextEmbedding

        self.model_name = model_name
        self._model = TextEmbedding(model_name=model_name, cache_dir=cache_dir)
        self.batch_size = batch_size
        self.dimension = self.DIMENSIONS.get(model_name) or len(self.embed_query("dimension probe"))

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        return [vector.tolist() for vector in self._model.passage_embed(list(texts), batch_size=self.batch_size)]

    def embed_query(self, text: str) -> list[float]:
        return next(iter(self._model.query_embed(text))).tolist()


class HashingEmbedder:
    def __init__(self, dimension: int = 384):
        self.model_name = f"hashing-{dimension}"
        self.dimension = dimension

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._embed(text) for text in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._embed(text)

    def _embed(self, text: str) -> list[float]:
        tokens = re.findall(r"[a-z0-9]+", text.lower())
        features = tokens + [f"{a}_{b}" for a, b in zip(tokens, tokens[1:], strict=False)]
        vector = [0.0] * self.dimension
        for feature in features:
            digest = hashlib.blake2b(feature.encode(), digest_size=8).digest()
            index = int.from_bytes(digest[:4], "little") % self.dimension
            vector[index] += 1.0 if digest[4] & 1 else -1.0
        norm = math.sqrt(sum(value * value for value in vector)) or 1.0
        return [value / norm for value in vector]


def build_embedder(provider: str, model_name: str, cache_dir: str | None = None) -> Embedder:
    if provider == "fastembed":
        return FastEmbedEmbedder(model_name, cache_dir=cache_dir)
    if provider == "hashing":
        return HashingEmbedder()
    raise ValueError(f"Unknown EMBEDDING_PROVIDER {provider!r}; expected fastembed or hashing")
