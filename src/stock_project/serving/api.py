"""HTTP API: document search, grounded Q&A over filings, and market marts.

Run: uvicorn stock_project.serving.api:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import date
import logging
import time
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from stock_project.rag.config import RagConfig
from stock_project.rag.models import SearchFilters
from stock_project.serving.market_data import WarehouseUnavailable
from stock_project.serving.service import MAX_TOP_K, RagService

log = logging.getLogger("stock_project.api")


class Filters(BaseModel):
    ticker: str | None = Field(None, examples=["AAPL"])
    form: str | None = Field(None, examples=["10-K"])
    section_id: str | None = Field(None, examples=["item_1A"], description="e.g. item_1A (risk factors), item_7 (MD&A)")
    doc_id: str | None = None
    filed_after: date | None = None

    def to_filters(self) -> SearchFilters:
        return SearchFilters(
            ticker=self.ticker,
            form=self.form,
            section_id=self.section_id,
            doc_id=self.doc_id,
            filed_after=self.filed_after.isoformat() if self.filed_after else None,
        )


class SearchRequest(BaseModel):
    query: str = Field(..., min_length=2, max_length=1000)
    top_k: int = Field(5, ge=1, le=MAX_TOP_K)
    mode: Literal["hybrid", "vector", "bm25"] = "hybrid"
    filters: Filters = Field(default_factory=Filters)


class AskRequest(BaseModel):
    question: str = Field(..., min_length=2, max_length=1000)
    top_k: int = Field(6, ge=1, le=MAX_TOP_K)
    mode: Literal["hybrid", "vector", "bm25"] = "hybrid"
    filters: Filters = Field(default_factory=Filters)


def create_app(service: RagService | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.service = service or RagService(RagConfig.from_env())
        yield
        app.state.service.close()

    app = FastAPI(
        title="Stock Project API",
        version="1.0.0",
        description="Hybrid search and cited answers over SEC filings, plus price and sentiment marts.",
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def access_log(request: Request, call_next):
        started = time.perf_counter()
        response = await call_next(request)
        log.info("%s %s %s %.0fms", request.method, request.url.path, response.status_code,
                 (time.perf_counter() - started) * 1000)
        return response

    @app.exception_handler(ValueError)
    async def bad_request(_: Request, exc: ValueError):
        return JSONResponse(status_code=400, content={"detail": str(exc)})

    @app.exception_handler(WarehouseUnavailable)
    async def warehouse_down(_: Request, exc: WarehouseUnavailable):
        return JSONResponse(status_code=503, content={"detail": f"warehouse unavailable: {exc}"})

    def svc(request: Request) -> RagService:
        return request.app.state.service

    @app.get("/health")
    def health(request: Request) -> JSONResponse:
        report = svc(request).health()
        return JSONResponse(status_code=200 if report["status"] != "down" else 503, content=report)

    @app.post("/search")
    def search(body: SearchRequest, request: Request) -> dict[str, Any]:
        try:
            result = svc(request).search(body.query, body.top_k, body.filters.to_filters(), body.mode)
        except RuntimeError as exc:  # the requested retriever is down
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return {
            "query": result.query,
            "mode": result.mode,
            "degraded": result.degraded,
            "hits": [hit.to_dict() for hit in result.hits],
        }

    @app.post("/ask")
    def ask(body: AskRequest, request: Request) -> dict[str, Any]:
        try:
            return svc(request).ask(body.question, body.top_k, body.filters.to_filters(), body.mode)
        except (ValueError, WarehouseUnavailable):
            raise
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except Exception as exc:  # LLM provider errors (quota, network) must not look like our 500s
            log.exception("answer generation failed")
            raise HTTPException(status_code=502, detail=f"answer generation failed: {type(exc).__name__}") from exc

    @app.get("/companies/{ticker}/prices")
    def prices(ticker: str, request: Request, start: date | None = None, end: date | None = None,
               limit: int = 60) -> dict[str, Any]:
        return svc(request).price_trend(ticker, start, end, limit)

    @app.get("/companies/{ticker}/sentiment")
    def sentiment(ticker: str, request: Request, since: date | None = None, limit: int = 20) -> dict[str, Any]:
        return svc(request).ticker_sentiment(ticker, since, limit)

    @app.get("/companies/{ticker}/abnormal-volume")
    def abnormal_volume(ticker: str, request: Request, limit: int = 20) -> dict[str, Any]:
        return svc(request).abnormal_volume(ticker, limit)

    return app


app = create_app()
