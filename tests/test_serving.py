from __future__ import annotations

import asyncio
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("fastapi", reason="serving dependencies (requirements-rag.txt) are not installed")
pytest.importorskip("mcp")

import duckdb
from fastapi.testclient import TestClient

from stock_project.cli import build_parser
from stock_project.config import AppConfig
from stock_project.observability.pipeline_lineage import command_lineage
from stock_project.rag.config import RagConfig
from stock_project.rag.models import Hit
from stock_project.serving import market_data
from stock_project.serving.api import create_app
from stock_project.serving.mcp_server import build_server
from stock_project.serving.service import RagService


def make_warehouse(path: Path) -> Path:
    with duckdb.connect(str(path)) as conn:
        conn.execute("""
            CREATE TABLE mart_price_trends AS SELECT * FROM (VALUES
              ('ACME', DATE '2026-01-05', 10.0, 11.0, 9.5, 10.5, 1000, 0.5, 'up'),
              ('ACME', DATE '2026-01-06', 10.5, 10.6, 9.8, 10.0, 5000, -0.5, 'down'),
              ('ACME', DATE '2026-01-07', 10.0, 12.2, 10.0, 12.0, 1500, 2.0, 'up'),
              ('GLBX', DATE '2026-01-07', 5.0, 5.0, 5.0, 5.0, 10, 0.0, 'flat'))
            t(ticker, date_value, open, high, low, close, volume, intraday_change, daily_direction)
        """)
        conn.execute("""
            CREATE TABLE mart_ticker_sentiment AS SELECT * FROM (VALUES
              ('ACME', TIMESTAMP '2026-01-06 10:00:00', 'Reuters', 'Neutral', 0.8, 0.30, 'Somewhat-Bullish'),
              ('ACME', TIMESTAMP '2026-01-07 09:00:00', 'Bloomberg', 'Bearish', 0.6, -0.10, 'Neutral'))
            t(ticker, time_published, source, overall_sentiment_label, relevance_score, ticker_sentiment_score,
              ticker_sentiment_label)
        """)
        conn.execute("""
            CREATE TABLE mart_abnormal_volume AS SELECT * FROM (VALUES
              ('ACME', DATE '2026-01-06', 5000, 2500.0, 2.0)) t(ticker, date_value, volume, avg_volume, volume_ratio)
        """)
    return path


class FakeStore:
    def __init__(self, hits):
        self.hits = hits

    def vector_search(self, query, top_k, filters):
        self.last_filters = filters
        return self.hits[:top_k]

    def scalar(self, sql, params=()):
        return len(self.hits)


class FakeKeyword:
    def __init__(self, hits, up=True):
        self.hits, self.up = hits, up

    def search(self, query, top_k, filters):
        if not self.up:
            raise ConnectionError("opensearch down")
        return self.hits[:top_k]

    def count(self):
        if not self.up:
            raise ConnectionError("opensearch down")
        return len(self.hits)


class FakeProvider:
    name, model = "fake", "fake-1"

    def generate(self, system, prompt):
        return "Net sales grew 21% [1]."


HITS = [
    Hit("c1", "sec:ACME:10-K:1", "item_7", "Item 7. MD&A", "Net sales were $2.84 billion, up 21%.",
        {"ticker": "ACME", "form": "10-K", "filing_date": "2026-02-20", "source_url": "https://example.invalid/a"}),
    Hit("c2", "sec:ACME:10-K:1", "item_1A", "Item 1A. Risk Factors", "Supplier risk.", {"ticker": "ACME"}),
]


@pytest.fixture
def service(tmp_path):
    config = RagConfig.from_env({"DUCKDB_PATH": str(make_warehouse(tmp_path / "w.duckdb"))})
    return RagService(config, store=FakeStore(HITS), keyword_index=FakeKeyword(HITS), provider=FakeProvider())


@pytest.fixture
def client(service):
    with TestClient(create_app(service)) as test_client:
        yield test_client


# ---- HTTP API --------------------------------------------------------------------------------

def test_health_reports_components(client):
    body = client.get("/health").json()
    assert body["status"] == "ok"
    assert body["checks"]["postgres"] == {"ok": True, "current_chunks": 2}


def test_health_is_degraded_when_opensearch_is_down(tmp_path):
    config = RagConfig.from_env({"DUCKDB_PATH": str(tmp_path / "none.duckdb")})
    svc = RagService(config, store=FakeStore(HITS), keyword_index=FakeKeyword(HITS, up=False), provider=None)
    with TestClient(create_app(svc)) as test_client:
        response = test_client.get("/health")
    assert response.status_code == 200 and response.json()["status"] == "degraded"


def test_search_returns_fused_hits_with_citations(client):
    response = client.post("/search", json={"query": "net sales growth", "top_k": 2,
                                            "filters": {"ticker": "acme", "filed_after": "2025-01-01"}})
    assert response.status_code == 200
    body = response.json()
    assert [h["chunk_id"] for h in body["hits"]] == ["c1", "c2"]
    assert body["hits"][0]["ranks"] == {"vector": 1, "bm25": 1}
    assert body["hits"][0]["source_url"] == "https://example.invalid/a"


def test_search_validates_input(client):
    assert client.post("/search", json={"query": "x"}).status_code == 422
    assert client.post("/search", json={"query": "risk", "top_k": 99}).status_code == 422
    assert client.post("/search", json={"query": "risk", "mode": "magic"}).status_code == 422


def test_bm25_mode_is_503_when_opensearch_is_down(tmp_path):
    config = RagConfig.from_env({"DUCKDB_PATH": str(tmp_path / "none.duckdb")})
    svc = RagService(config, store=FakeStore(HITS), keyword_index=FakeKeyword(HITS, up=False), provider=None)
    with TestClient(create_app(svc)) as test_client:
        assert test_client.post("/search", json={"query": "risk", "mode": "bm25"}).status_code == 503
        hybrid = test_client.post("/search", json={"query": "risk"}).json()
    assert hybrid["degraded"] == ["bm25"] and hybrid["hits"]


def test_ask_returns_answer_with_cited_sources(client):
    body = client.post("/ask", json={"question": "How did ACME net sales change?"}).json()
    assert body["answer"] == "Net sales grew 21% [1]."
    assert body["cited_sources"] == [1]
    assert body["sources"][0]["number"] == 1 and body["provider"] == "fake"


def test_ask_maps_llm_failures_to_502(tmp_path):
    class Broken:
        name, model = "gemini", "m"

        def generate(self, system, prompt):
            raise ConnectionError("quota exceeded")

    config = RagConfig.from_env({"DUCKDB_PATH": str(tmp_path / "none.duckdb")})
    svc = RagService(config, store=FakeStore(HITS), keyword_index=FakeKeyword(HITS), provider=Broken())
    with TestClient(create_app(svc)) as test_client:
        response = test_client.post("/ask", json={"question": "anything"})
    assert response.status_code == 502 and "ConnectionError" in response.json()["detail"]


def test_price_endpoint_summarizes_the_period(client):
    body = client.get("/companies/acme/prices", params={"start": "2026-01-01"}).json()
    assert [p["date_value"] for p in body["prices"]] == ["2026-01-05", "2026-01-06", "2026-01-07"]
    assert body["summary"]["change_pct"] == pytest.approx(14.29)
    assert body["summary"]["up_days"] == 2


def test_sentiment_and_abnormal_volume_endpoints(client):
    sentiment = client.get("/companies/ACME/sentiment").json()
    assert sentiment["summary"]["articles"] == 2
    assert sentiment["recent"][0]["source"] == "Bloomberg"
    volume = client.get("/companies/ACME/abnormal-volume").json()
    assert volume["days"][0]["volume_ratio"] == 2.0


def test_market_endpoints_reject_bad_tickers_and_missing_warehouse(client, tmp_path):
    assert client.get("/companies/DROP%20TABLE/prices").status_code == 400
    config = RagConfig.from_env({"DUCKDB_PATH": str(tmp_path / "missing.duckdb")})
    svc = RagService(config, store=FakeStore([]), keyword_index=FakeKeyword([]), provider=None)
    with TestClient(create_app(svc)) as test_client:
        assert test_client.get("/companies/ACME/prices").status_code == 503


def test_market_data_date_filters(tmp_path):
    path = make_warehouse(tmp_path / "w.duckdb")
    result = market_data.price_trend(path, "ACME", start=date(2026, 1, 6), end=date(2026, 1, 6))
    assert [p["close"] for p in result["prices"]] == [10.0]
    assert market_data.ticker_sentiment(path, "ACME", since=date(2026, 1, 7))["summary"]["articles"] == 1


# ---- MCP -------------------------------------------------------------------------------------

def test_mcp_server_exposes_tools(service):
    server = build_server(service)
    tools = {tool.name: tool for tool in asyncio.run(server.list_tools())}

    assert set(tools) == {"search_filings", "ask_filings", "get_price_trend", "get_ticker_sentiment",
                          "get_abnormal_volume"}
    assert "ticker" in tools["search_filings"].inputSchema["properties"]


def test_mcp_tools_call_the_service(service):
    server = build_server(service)

    def call(name, arguments):
        _, structured = asyncio.run(server.call_tool(name, arguments))
        return structured

    search = call("search_filings", {"query": "net sales", "ticker": "ACME", "top_k": 1})
    assert [h["chunk_id"] for h in search["hits"]] == ["c1"]
    answer = call("ask_filings", {"question": "net sales?"})
    assert answer["cited_sources"] == [1]
    prices = call("get_price_trend", {"ticker": "ACME", "start": "2026-01-07"})
    assert prices["summary"]["days"] == 1


# ---- CLI + lineage ---------------------------------------------------------------------------

def test_rag_cli_commands_parse():
    parser = build_parser()
    args = parser.parse_args(["rag-index", "--tickers", "AAPL", "--retire-missing-local", "--no-keyword"])
    assert args.retire_missing_local and args.no_keyword and not args.skip_filings
    args = parser.parse_args(["rag-ask", "What are the risks?", "--ticker", "AAPL", "--mode", "vector"])
    assert args.question == "What are the risks?" and args.mode == "vector"
    args = parser.parse_args(["rag-eval", "--min-hit-rate", "0.6"])
    assert args.eval_set == "config/rag/eval_filings.yaml"


def test_ingest_filings_requires_user_agent(monkeypatch, capsys):
    from stock_project.cli import main

    monkeypatch.delenv("SEC_EDGAR_USER_AGENT", raising=False)
    monkeypatch.delenv("OPENLINEAGE_URL", raising=False)
    assert main(["ingest-filings", "--tickers", "AAPL"]) == 2
    assert "SEC_EDGAR_USER_AGENT" in capsys.readouterr().err


def test_rag_lineage_links_raw_filings_postgres_and_opensearch(monkeypatch):
    monkeypatch.setenv("OPENSEARCH_URL", "http://opensearch:9200")
    config = AppConfig.from_env(require_secrets=False)
    parser = build_parser()

    index = command_lineage(parser.parse_args(["rag-index"]), config)
    ingest = command_lineage(parser.parse_args(["ingest-filings", "--tickers", "AAPL"]), config)
    dq = command_lineage(parser.parse_args(["rag-dq"]), config)

    assert ingest.outputs[0] == index.inputs[0]
    assert index.outputs[1].name.endswith(".rag.chunks")
    assert index.outputs[2].namespace == "opensearch://opensearch:9200"
    assert dq.inputs == (index.outputs[1], index.outputs[2])
    assert command_lineage(parser.parse_args(["rag-index", "--no-keyword", "--skip-local"]), config).outputs[-1].name.endswith(".rag.chunks")
