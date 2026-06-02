from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class RunMetadata:
    run_id: str
    source: str
    dataset: str
    status: str
    started_at: str
    completed_at: str
    records: int
    output_path: str | None = None
    error_message: str | None = None
    query_params: dict[str, Any] | None = None


class MetadataStore:
    def __init__(self, base_path: Path) -> None:
        self.path = base_path / "logs" / "ingestion_runs.jsonl"

    def append(self, metadata: RunMetadata) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(asdict(metadata), ensure_ascii=True) + "\n")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
