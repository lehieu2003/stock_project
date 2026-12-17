"""MCP server: lets an AI agent search filings and read the market marts as tools.

stdio (Claude Desktop / Claude Code):  python -m stock_project.serving.mcp_server
HTTP:   python -m stock_project.serving.mcp_server --transport streamable-http --port 8001
"""

from __future__ import annotations

import argparse
from datetime import date
from typing import Any

from mcp.server.fastmcp import FastMCP

from stock_project.rag.config import RagConfig
from stock_project.rag.models import SearchFilters
from stock_project.serving.service import RagService

INSTRUCTIONS = """Tools over a stock-market data platform.
- search_filings / ask_filings read SEC 10-K and 10-Q filings and internal documents. Pass ticker to stay on one
  company. Useful sections: item_1 (business), item_1A (risk factors), item_7 (MD&A, results), item_7A (market risk).
- get_price_trend, get_ticker_sentiment and get_abnormal_volume read daily marts built by the ELT pipeline.
Always cite the filing and section a statement comes from."""


def build_server(service: RagService | None = None, host: str = "127.0.0.1", port: int = 8001) -> FastMCP:
    state: dict[str, RagService] = {}

    def svc() -> RagService:
        if "service" not in state:
            state["service"] = service or RagService(RagConfig.from_env())
        return state["service"]

    mcp = FastMCP("stock-project", instructions=INSTRUCTIONS, host=host, port=port)

    @mcp.tool()
    def search_filings(
        query: str,
        ticker: str | None = None,
        form: str | None = None,
        section_id: str | None = None,
        filed_after: str | None = None,
        top_k: int = 5,
    ) -> dict[str, Any]:
        """Hybrid (semantic + keyword) search over indexed SEC filings and documents.

        Returns passages with their company, form, filing date, section and source URL.
        filed_after is YYYY-MM-DD.
        """
        filters = SearchFilters(ticker=ticker, form=form, section_id=section_id, filed_after=filed_after)
        result = svc().search(query, top_k=top_k, filters=filters)
        return {"degraded": result.degraded, "hits": [hit.to_dict() for hit in result.hits]}

    @mcp.tool()
    def ask_filings(question: str, ticker: str | None = None, form: str | None = None, top_k: int = 6) -> dict[str, Any]:
        """Answer a question from the filings with numbered citations [n] that map to the returned sources.

        When no LLM is configured the answer is null and only the sources are returned.
        """
        return svc().ask(question, top_k=top_k, filters=SearchFilters(ticker=ticker, form=form))

    @mcp.tool()
    def get_price_trend(ticker: str, start: str | None = None, end: str | None = None, limit: int = 60) -> dict[str, Any]:
        """Daily OHLCV for a ticker with a summary (period change %, up/down days). Dates are YYYY-MM-DD."""
        return svc().price_trend(ticker, _date(start), _date(end), limit)

    @mcp.tool()
    def get_ticker_sentiment(ticker: str, since: str | None = None, limit: int = 20) -> dict[str, Any]:
        """News sentiment for a ticker: average score, label counts and the most recent articles."""
        return svc().ticker_sentiment(ticker, _date(since), limit)

    @mcp.tool()
    def get_abnormal_volume(ticker: str | None = None, limit: int = 20) -> dict[str, Any]:
        """Days where volume was at least twice the ticker's average, newest first. Omit ticker for all."""
        return svc().abnormal_volume(ticker, limit)

    return mcp


def _date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="stock-project-mcp")
    parser.add_argument("--transport", choices=["stdio", "streamable-http"], default="stdio")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    args = parser.parse_args(argv)
    build_server(host=args.host, port=args.port).run(transport=args.transport)


if __name__ == "__main__":
    main()
