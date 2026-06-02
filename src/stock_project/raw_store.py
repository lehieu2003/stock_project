from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class RawWriteResult:
    path: Path
    records: int


class LocalRawStore:
    def __init__(self, base_path: Path) -> None:
        self.base_path = base_path

    def write_json(
        self,
        source: str,
        dataset: str,
        payload: Any,
        partition: str,
        run_id: str,
    ) -> RawWriteResult:
        output_dir = self.base_path / "raw" / source / dataset / partition
        output_dir.mkdir(parents=True, exist_ok=True)
        output_path = output_dir / f"{run_id}.json"
        output_path.write_text(json.dumps(payload, ensure_ascii=True, indent=2), encoding="utf-8")
        return RawWriteResult(path=output_path, records=_record_count(payload))


def utc_run_id(prefix: str) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}_{stamp}"


def _record_count(payload: Any) -> int:
    if isinstance(payload, list):
        return len(payload)
    if isinstance(payload, dict):
        for key in ("feed", "markets", "results", "data"):
            value = payload.get(key)
            if isinstance(value, list):
                return len(value)
        return 1
    return 1
