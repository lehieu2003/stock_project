from __future__ import annotations

from pathlib import Path


def test_postgres_source_schema_matches_pdf_3nf_tables():
    sql = Path("sql/postgres_source_schema.sql").read_text(encoding="utf-8")

    for table in (
        "source.regions",
        "source.exchanges",
        "source.industries",
        "source.companies",
        "source.market_statuses",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql

    assert "exchange_id BIGINT REFERENCES source.exchanges(exchange_id)" in sql
    assert "industry_id BIGINT REFERENCES source.industries(industry_id)" in sql
    assert "region_id BIGINT NOT NULL REFERENCES source.regions(region_id)" in sql
