from __future__ import annotations

from argparse import Namespace
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pyarrow.parquet as pq
import pytest

from stock_project import cli
from stock_project.observability.pipeline_lineage import command_lineage
from stock_project.storage import source_export
from stock_project.storage.source_export import export_source_companies
from stock_project.warehouse_ops import duckdb as duckdb_ops
from stock_project.warehouse_ops.duckdb import load_silver_companies

SCHEMA = Path("sql/warehouse_schema.sql")


class FakeS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_object(self, Bucket: str, Key: str, Body: bytes) -> None:
        self.objects[Key] = Body

    def list_objects_v2(self, Bucket: str, Prefix: str):
        return {"Contents": [{"Key": key} for key in self.objects if key.startswith(Prefix)]}

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        Path(filename).write_bytes(self.objects[key])


def company(ticker: str | None = "AAPL", **overrides):
    return {
        "ticker": ticker,
        "name": "Apple Inc",
        "is_delisted": False,
        "category": "Domestic Common Stock",
        "currency": "USD",
        "location": "California; U.S.A",
        "exchange": "NASDAQ",
        "region": "United States",
        "industry": "Consumer Electronics",
        "sector": "Technology",
        "sic_industry": "Electronic Computers",
        "sic_sector": "Manufacturing",
        **overrides,
    }


@pytest.fixture
def env(tmp_path, monkeypatch):
    s3 = FakeS3()
    monkeypatch.setattr(source_export, "_s3_client", lambda _: s3)
    monkeypatch.setattr(duckdb_ops, "_s3_client", lambda _: s3)
    config = SimpleNamespace(duckdb_path=tmp_path / "warehouse.duckdb", minio_bucket="stock-lake")

    def export(rows, day=date(2025, 6, 1)):
        monkeypatch.setattr(source_export, "fetch_source_companies", lambda _: rows)
        return export_source_companies(config, snapshot_date=day)

    return SimpleNamespace(s3=s3, config=config, export=export, tmp_path=tmp_path)


def query(config, sql):
    with duckdb.connect(str(config.duckdb_path)) as conn:
        return conn.execute(sql).fetchall()


def test_export_writes_one_typed_snapshot(env):
    result = env.export([company(region=None)])

    assert result.rows == 1
    assert result.key == "silver/postgres/companies/snapshot_date=2025-06-01/companies.parquet"
    path = env.tmp_path / "snapshot.parquet"
    path.write_bytes(env.s3.objects[result.key])
    # An all-null column must stay text, or its type would change between snapshots.
    assert str(pq.read_schema(path).field("region").type) == "string"


def test_export_refuses_an_empty_source(env):
    with pytest.raises(RuntimeError, match="source.companies is empty"):
        env.export([])
    assert env.s3.objects == {}


def test_load_enriches_existing_companies_and_keeps_their_ids(env):
    with duckdb.connect(str(env.config.duckdb_path)) as conn:
        conn.execute(SCHEMA.read_text(encoding="utf-8"))
        conn.execute("INSERT INTO dim_companies (ticker) VALUES ('CRYPTO:BTC'), ('AAPL')")
    before = query(env.config, "SELECT ticker, company_id FROM dim_companies ORDER BY ticker")
    env.export([company(), company("MSFT", name="Microsoft")])

    first = load_silver_companies(env.config, SCHEMA)
    load_silver_companies(env.config, SCHEMA)

    assert first.rows == 2
    after = query(env.config, "SELECT ticker, company_id FROM dim_companies ORDER BY ticker")
    assert [row for row in after if row[0] != "MSFT"] == before
    assert query(env.config, "SELECT ticker, name, exchange, sector FROM dim_companies ORDER BY ticker") == [
        ("AAPL", "Apple Inc", "NASDAQ", "Technology"),
        ("CRYPTO:BTC", None, None, None),
        ("MSFT", "Microsoft", "NASDAQ", "Technology"),
    ]


def test_load_uses_the_newest_snapshot(env):
    env.export([company(sector="New")], date(2025, 7, 1))
    env.export([company(sector="Old")], date(2025, 6, 1))

    load_silver_companies(env.config, SCHEMA)

    assert query(env.config, "SELECT sector FROM dim_companies") == [("New",)]


def test_load_without_a_snapshot_does_nothing(env):
    assert load_silver_companies(env.config, SCHEMA) is None
    assert not env.config.duckdb_path.exists()


@pytest.mark.parametrize("rows", [[company(), company()], [company(None)], [company(" ")]])
def test_load_rejects_bad_tickers_without_changing_the_dimension(env, rows):
    env.export([company()], date(2025, 6, 1))
    load_silver_companies(env.config, SCHEMA)
    env.export(rows, date(2025, 7, 1))

    with pytest.raises(RuntimeError, match="missing or duplicate"):
        load_silver_companies(env.config, SCHEMA)

    assert query(env.config, "SELECT ticker, sector FROM dim_companies") == [("AAPL", "Technology")]


def test_cli_reports_a_missing_snapshot_as_a_skip(monkeypatch, capsys):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setattr(cli, "load_silver_companies", lambda *_: None)

    assert cli.main(["load-warehouse-companies"]) == 0
    assert "skipped" in capsys.readouterr().out


def test_lineage_connects_postgres_to_dim_companies(tmp_path):
    config = SimpleNamespace(
        postgres_host="postgres", postgres_port=5432, postgres_db="stock_source",
        minio_bucket="stock-lake", duckdb_path=tmp_path / "wh.duckdb",
    )
    export = command_lineage(Namespace(command="export-source-companies"), config)
    load = command_lineage(Namespace(command="load-warehouse-companies"), config)

    assert "stock_source.source.companies" in [ref.name for ref in export.inputs]
    assert export.outputs == load.inputs
    assert [ref.name for ref in load.outputs] == ["wh.main.dim_companies"]


def test_dags_export_monthly_and_load_daily_before_dbt():
    dag = Path("dags/stock_elt_dag.py").read_text(encoding="utf-8")

    assert "ingest_market_status_to_source() >> export_companies_to_lake()" in dag
    assert "[ohlcv_loaded, news_loaded] >> load_duckdb_companies() >> marts_built" in dag
