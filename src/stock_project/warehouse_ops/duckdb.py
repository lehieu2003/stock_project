from __future__ import annotations

from pathlib import Path


def init_duckdb(duckdb_path: Path, schema_sql_path: Path) -> None:
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("duckdb package is required to initialize the warehouse") from exc

    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    sql = schema_sql_path.read_text(encoding="utf-8")
    with duckdb.connect(str(duckdb_path)) as conn:
        conn.execute(sql)
