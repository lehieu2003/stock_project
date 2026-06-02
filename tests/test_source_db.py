from __future__ import annotations

import json

from stock_project.processing.parsers import parse_company
from stock_project.storage.source_db import _partition_value, _raw_files, _split_primary_exchanges


def test_parse_company_keeps_3nf_industry_fields():
    record = parse_company(
        {
            "ticker": " aaab ",
            "cik": "1066808",
            "cusip": "007231103",
            "exchange": "NASDAQ",
            "category": "Domestic Common Stock",
            "sector": "Financial Services",
            "industry": "Banks - Regional",
            "sic": "6022",
            "sicSector": "Finance Insurance And Real Estate",
            "sicIndustry": "State Commercial Banks",
            "famaIndustry": "Banking",
        }
    )

    assert record.ticker == "AAAB"
    assert record.cik == "1066808"
    assert record.cusip == "007231103"
    assert record.category == "Domestic Common Stock"
    assert record.sic_sector == "Finance Insurance And Real Estate"
    assert record.fama_industry == "Banking"


def test_raw_files_and_partition_value_use_data_lake_layout(tmp_path):
    raw_file = tmp_path / "raw" / "alpha_vantage" / "market_status" / "snapshot_month=2026-06" / "run.json"
    raw_file.parent.mkdir(parents=True)
    raw_file.write_text(json.dumps({"markets": []}), encoding="utf-8")

    assert _raw_files(tmp_path, "alpha_vantage", "market_status") == [raw_file]
    assert _partition_value(raw_file, "snapshot_month") == "2026-06"


def test_split_primary_exchanges_trims_market_status_values():
    assert _split_primary_exchanges("NASDAQ, NYSE, AMEX, BATS") == ["NASDAQ", "NYSE", "AMEX", "BATS"]
    assert _split_primary_exchanges(None) == []
