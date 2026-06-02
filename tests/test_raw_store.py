from __future__ import annotations

import json

from stock_project.storage.raw_store import LocalRawStore


def test_raw_store_writes_json_and_counts_list(tmp_path):
    result = LocalRawStore(tmp_path).write_json(
        source="polygon",
        dataset="ohlcv",
        payload=[{"ticker": "AAPL"}, {"ticker": "MSFT"}],
        partition="date=2024-01-02",
        run_id="test_run",
    )

    assert result.records == 2
    assert result.path.exists()
    assert json.loads(result.path.read_text(encoding="utf-8"))[0]["ticker"] == "AAPL"
