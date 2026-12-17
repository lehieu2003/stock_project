"""Read-only queries over the DuckDB marts built by dbt.

Each call opens a short read-only connection: DuckDB allows one writer process
or many readers, so the API must not hold the file open while the daily DAG
loads it. A locked file surfaces as WarehouseUnavailable (HTTP 503).
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
import re
from typing import Any

_TICKER = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


class WarehouseUnavailable(RuntimeError):
    pass


def normalize_ticker(ticker: str) -> str:
    value = ticker.strip().upper()
    if not _TICKER.match(value):
        raise ValueError(f"invalid ticker: {ticker!r}")
    return value


def _query(duckdb_path: Path, sql: str, params: list[Any]) -> list[dict[str, Any]]:
    import duckdb

    if not duckdb_path.exists():
        raise WarehouseUnavailable(f"warehouse not found at {duckdb_path}")
    try:
        with duckdb.connect(str(duckdb_path), read_only=True) as conn:
            cursor = conn.execute(sql, params)
            columns = [c[0] for c in cursor.description]
            rows = cursor.fetchall()
    except duckdb.IOException as exc:  # locked by a writer
        raise WarehouseUnavailable(str(exc)) from exc
    except duckdb.CatalogException as exc:  # marts not built yet
        raise WarehouseUnavailable(f"marts are not built: {exc}") from exc
    return [{name: _json_value(value) for name, value in zip(columns, row, strict=True)} for row in rows]


def _json_value(value: Any) -> Any:
    if isinstance(value, date):
        return value.isoformat()
    if hasattr(value, "is_finite"):  # Decimal
        return float(value)
    return value


def price_trend(duckdb_path: Path, ticker: str, start: date | None = None, end: date | None = None,
                limit: int = 60) -> dict[str, Any]:
    ticker = normalize_ticker(ticker)
    clauses, params = ["ticker = ?"], [ticker]
    if start:
        clauses.append("date_value >= ?")
        params.append(start)
    if end:
        clauses.append("date_value <= ?")
        params.append(end)
    rows = _query(
        duckdb_path,
        f"SELECT date_value, open, high, low, close, volume, intraday_change, daily_direction "
        f"FROM mart_price_trends WHERE {' AND '.join(clauses)} ORDER BY date_value DESC LIMIT ?",
        [*params, limit],
    )
    rows.reverse()
    summary: dict[str, Any] = {"days": len(rows)}
    if rows:
        first, last = rows[0]["close"], rows[-1]["close"]
        summary.update({
            "start_date": rows[0]["date_value"],
            "end_date": rows[-1]["date_value"],
            "start_close": first,
            "end_close": last,
            "change_pct": round((last - first) / first * 100, 2) if first else None,
            "up_days": sum(1 for r in rows if r["daily_direction"] == "up"),
            "down_days": sum(1 for r in rows if r["daily_direction"] == "down"),
        })
    return {"ticker": ticker, "summary": summary, "prices": rows}


def ticker_sentiment(duckdb_path: Path, ticker: str, since: date | None = None, limit: int = 50) -> dict[str, Any]:
    ticker = normalize_ticker(ticker)
    clauses, params = ["ticker = ?"], [ticker]
    if since:
        clauses.append("CAST(time_published AS DATE) >= ?")
        params.append(since)
    where = " AND ".join(clauses)
    summary = _query(
        duckdb_path,
        f"SELECT count(*) AS articles, avg(ticker_sentiment_score) AS avg_score, "
        f"avg(relevance_score) AS avg_relevance, min(time_published) AS first_published, "
        f"max(time_published) AS last_published FROM mart_ticker_sentiment WHERE {where}",
        params,
    )[0]
    labels = _query(
        duckdb_path,
        f"SELECT ticker_sentiment_label AS label, count(*) AS articles FROM mart_ticker_sentiment "
        f"WHERE {where} GROUP BY 1 ORDER BY 2 DESC",
        params,
    )
    recent = _query(
        duckdb_path,
        f"SELECT time_published, source, ticker_sentiment_score, ticker_sentiment_label, relevance_score "
        f"FROM mart_ticker_sentiment WHERE {where} ORDER BY time_published DESC LIMIT ?",
        [*params, limit],
    )
    return {"ticker": ticker, "summary": summary, "labels": labels, "recent": recent}


def abnormal_volume(duckdb_path: Path, ticker: str | None = None, limit: int = 20) -> dict[str, Any]:
    params: list[Any] = []
    where = ""
    if ticker:
        where = "WHERE ticker = ?"
        params.append(normalize_ticker(ticker))
    rows = _query(
        duckdb_path,
        f"SELECT ticker, date_value, volume, avg_volume, volume_ratio FROM mart_abnormal_volume {where} "
        f"ORDER BY date_value DESC, volume_ratio DESC LIMIT ?",
        [*params, limit],
    )
    return {"ticker": ticker.upper() if ticker else None, "days": rows}
