from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from psycopg import Connection, connect
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from stock_project.config import AppConfig
from stock_project.processing.parsers import CompanyRecord, parse_company


@dataclass(frozen=True)
class SourceLoadResult:
    dataset: str
    files: int
    records: int


def load_source_companies(config: AppConfig) -> SourceLoadResult:
    files = _raw_files(config.local_data_lake_path, "sec_api", "companies")
    records = 0
    with _connect(config) as conn:
        with conn.cursor() as cur:
            for path in files:
                payload = _read_json(path)
                if not isinstance(payload, list):
                    raise ValueError(f"Expected company raw file to contain a list: {path}")
                for raw_company in payload:
                    if not isinstance(raw_company, dict):
                        continue
                    company = parse_company(raw_company)
                    _upsert_company(cur, company, raw_company)
                    records += 1
        conn.commit()
    return SourceLoadResult(dataset="companies", files=len(files), records=records)


def load_source_market_status(config: AppConfig) -> SourceLoadResult:
    files = _raw_files(config.local_data_lake_path, "alpha_vantage", "market_status")
    records = 0
    with _connect(config) as conn:
        with conn.cursor() as cur:
            for path in files:
                payload = _read_json(path)
                markets = payload.get("markets") if isinstance(payload, dict) else None
                if not isinstance(markets, list):
                    raise ValueError(f"Expected market status raw file to contain markets list: {path}")
                snapshot_month = _partition_value(path, "snapshot_month")
                for market in markets:
                    if not isinstance(market, dict):
                        continue
                    _upsert_market_status(cur, market, snapshot_month)
                    records += 1
        conn.commit()
    return SourceLoadResult(dataset="market_status", files=len(files), records=records)


def _connect(config: AppConfig) -> Connection[Any]:
    return connect(
        host=config.postgres_host,
        port=config.postgres_port,
        dbname=config.postgres_db,
        user=config.postgres_user,
        password=config.postgres_password,
        row_factory=dict_row,
    )


def _upsert_company(cur: Any, company: CompanyRecord, raw_payload: dict[str, Any]) -> None:
    exchange_id = _upsert_exchange(cur, company.exchange) if company.exchange else None
    industry_id = _find_or_create_industry(cur, company)
    cur.execute(
        """
        INSERT INTO source.companies (
            ticker, name, cik, cusip, exchange_id, industry_id, is_delisted,
            category, currency, location, raw_payload, source_updated_at, updated_at
        )
        VALUES (
            %(ticker)s, %(name)s, %(cik)s, %(cusip)s, %(exchange_id)s, %(industry_id)s,
            %(is_delisted)s, %(category)s, %(currency)s, %(location)s, %(raw_payload)s,
            %(source_updated_at)s, now()
        )
        ON CONFLICT (ticker) DO UPDATE SET
            name = EXCLUDED.name,
            cik = EXCLUDED.cik,
            cusip = EXCLUDED.cusip,
            exchange_id = EXCLUDED.exchange_id,
            industry_id = EXCLUDED.industry_id,
            is_delisted = EXCLUDED.is_delisted,
            category = EXCLUDED.category,
            currency = EXCLUDED.currency,
            location = EXCLUDED.location,
            raw_payload = EXCLUDED.raw_payload,
            source_updated_at = EXCLUDED.source_updated_at,
            updated_at = now()
        """,
        {
            "ticker": company.ticker,
            "name": company.name,
            "cik": company.cik,
            "cusip": company.cusip,
            "exchange_id": exchange_id,
            "industry_id": industry_id,
            "is_delisted": company.is_delisted,
            "category": company.category,
            "currency": company.currency,
            "location": company.location,
            "raw_payload": Jsonb(raw_payload),
            "source_updated_at": company.source_updated_at,
        },
    )


def _upsert_market_status(cur: Any, market: dict[str, Any], snapshot_month: str) -> None:
    region_name = _optional_str(market.get("region"))
    market_type = _optional_str(market.get("market_type"))
    if not region_name or not market_type:
        raise ValueError("Market status record is missing region or market_type")

    region_id = _upsert_region(cur, region_name)
    _upsert_market_exchanges(cur, market, region_id, market_type)
    cur.execute(
        """
        INSERT INTO source.market_statuses (
            region_id, market_type, primary_exchanges, current_status,
            raw_payload, snapshot_month
        )
        VALUES (
            %(region_id)s, %(market_type)s, %(primary_exchanges)s,
            %(current_status)s, %(raw_payload)s, %(snapshot_month)s
        )
        ON CONFLICT (region_id, market_type, snapshot_month) DO UPDATE SET
            primary_exchanges = EXCLUDED.primary_exchanges,
            current_status = EXCLUDED.current_status,
            raw_payload = EXCLUDED.raw_payload
        """,
        {
            "region_id": region_id,
            "market_type": market_type,
            "primary_exchanges": _optional_str(market.get("primary_exchanges")),
            "current_status": _optional_str(market.get("current_status")),
            "raw_payload": Jsonb(market),
            "snapshot_month": snapshot_month,
        },
    )


def _upsert_region(cur: Any, region_name: str) -> int:
    cur.execute(
        """
        INSERT INTO source.regions (region_name, updated_at)
        VALUES (%s, now())
        ON CONFLICT (region_name) DO UPDATE SET updated_at = now()
        RETURNING region_id
        """,
        (region_name,),
    )
    return int(cur.fetchone()["region_id"])


def _upsert_exchange(cur: Any, exchange_code: str) -> int:
    cur.execute(
        """
        INSERT INTO source.exchanges (exchange_code, updated_at)
        VALUES (%s, now())
        ON CONFLICT (exchange_code) DO UPDATE SET updated_at = now()
        RETURNING exchange_id
        """,
        (exchange_code.upper(),),
    )
    return int(cur.fetchone()["exchange_id"])


def _upsert_market_exchanges(cur: Any, market: dict[str, Any], region_id: int, market_type: str) -> None:
    for exchange_code in _split_primary_exchanges(market.get("primary_exchanges")):
        cur.execute(
            """
            INSERT INTO source.exchanges (
                exchange_code, region_id, market_type, local_open, local_close, updated_at
            )
            VALUES (
                %(exchange_code)s, %(region_id)s, %(market_type)s,
                %(local_open)s, %(local_close)s, now()
            )
            ON CONFLICT (exchange_code) DO UPDATE SET
                region_id = EXCLUDED.region_id,
                market_type = EXCLUDED.market_type,
                local_open = EXCLUDED.local_open,
                local_close = EXCLUDED.local_close,
                updated_at = now()
            """,
            {
                "exchange_code": exchange_code,
                "region_id": region_id,
                "market_type": market_type,
                "local_open": _optional_str(market.get("local_open")),
                "local_close": _optional_str(market.get("local_close")),
            },
        )


def _find_or_create_industry(cur: Any, company: CompanyRecord) -> int | None:
    values = {
        "sector": company.sector,
        "industry": company.industry,
        "sic": company.sic,
        "sic_sector": company.sic_sector,
        "sic_industry": company.sic_industry,
        "fama_sector": company.fama_sector,
        "fama_industry": company.fama_industry,
    }
    if all(value is None for value in values.values()):
        return None

    cur.execute(
        """
        SELECT industry_id
        FROM source.industries
        WHERE sector IS NOT DISTINCT FROM %(sector)s
          AND industry IS NOT DISTINCT FROM %(industry)s
          AND sic IS NOT DISTINCT FROM %(sic)s
          AND sic_sector IS NOT DISTINCT FROM %(sic_sector)s
          AND sic_industry IS NOT DISTINCT FROM %(sic_industry)s
          AND fama_sector IS NOT DISTINCT FROM %(fama_sector)s
          AND fama_industry IS NOT DISTINCT FROM %(fama_industry)s
        """,
        values,
    )
    row = cur.fetchone()
    if row:
        return int(row["industry_id"])

    cur.execute(
        """
        INSERT INTO source.industries (
            sector, industry, sic, sic_sector, sic_industry, fama_sector, fama_industry
        )
        VALUES (
            %(sector)s, %(industry)s, %(sic)s, %(sic_sector)s,
            %(sic_industry)s, %(fama_sector)s, %(fama_industry)s
        )
        RETURNING industry_id
        """,
        values,
    )
    return int(cur.fetchone()["industry_id"])


def _raw_files(base_path: Path, source: str, dataset: str) -> list[Path]:
    root = base_path / "raw" / source / dataset
    if not root.exists():
        return []
    return sorted(path for path in root.rglob("*.json") if path.is_file())


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _partition_value(path: Path, key: str) -> str:
    prefix = f"{key}="
    for parent in path.parents:
        if parent.name.startswith(prefix):
            value = parent.name.removeprefix(prefix).strip()
            if value:
                return value
    raise ValueError(f"Could not find {key}= partition in {path}")


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _split_primary_exchanges(value: Any) -> list[str]:
    text = _optional_str(value)
    if not text:
        return []
    return [part.strip() for part in text.split(",") if part.strip()]
