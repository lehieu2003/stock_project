from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import io
from typing import Any

from stock_project.config import AppConfig
from stock_project.storage.object_store import _s3_client
from stock_project.storage.source_db import _connect

COMPANIES_PREFIX = "silver/postgres/companies/"

COMPANIES_SQL = """
    SELECT
        c.ticker,
        c.name,
        c.is_delisted,
        c.category,
        c.currency,
        c.location,
        e.exchange_code AS exchange,
        r.region_name AS region,
        i.industry,
        i.sector,
        i.sic_industry,
        i.sic_sector
    FROM source.companies c
    LEFT JOIN source.exchanges e USING (exchange_id)
    LEFT JOIN source.regions r USING (region_id)
    LEFT JOIN source.industries i USING (industry_id)
    ORDER BY c.ticker
"""


@dataclass(frozen=True)
class SourceExportResult:
    key: str
    rows: int


def fetch_source_companies(config: AppConfig) -> list[dict[str, Any]]:
    with _connect(config) as conn:
        return conn.execute(COMPANIES_SQL).fetchall()


def export_source_companies(config: AppConfig, snapshot_date: date | None = None) -> SourceExportResult:
    """Write every PostgreSQL company to the lake as one Parquet snapshot; a rerun replaces that day's."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = fetch_source_companies(config)
    if not rows:
        raise RuntimeError("source.companies is empty; run load-source-companies first")

    # Explicit types: a column that is null in every row would otherwise lose its text type.
    text_columns = ("category", "currency", "location", "exchange", "region",
                    "industry", "sector", "sic_industry", "sic_sector")
    schema = pa.schema(
        [("ticker", pa.string()), ("name", pa.string()), ("is_delisted", pa.bool_())]
        + [(column, pa.string()) for column in text_columns]
    )
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), buffer)

    day = snapshot_date or datetime.now(timezone.utc).date()
    key = f"{COMPANIES_PREFIX}snapshot_date={day.isoformat()}/companies.parquet"
    _s3_client(config).put_object(Bucket=config.minio_bucket, Key=key, Body=buffer.getvalue())
    return SourceExportResult(key=key, rows=len(rows))
