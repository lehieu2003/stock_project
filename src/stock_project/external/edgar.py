"""SEC EDGAR client: ticker -> CIK, recent filings, filing documents.

SEC requires a User-Agent naming the requester with a contact email
(https://www.sec.gov/os/accessing-edgar-data) and allows at most 10 requests per
second. The User-Agent comes from SEC_EDGAR_USER_AGENT; this module never
invents one.
"""

from __future__ import annotations

from dataclasses import dataclass
import threading
import time
from typing import Any

import requests

from stock_project.external.api_clients import ApiClientError, RetryPolicy

TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
ARCHIVE_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{accession_nodash}/{document}"


@dataclass(frozen=True)
class Filing:
    ticker: str
    cik: int
    company_name: str
    form: str
    accession_number: str
    filing_date: str
    report_date: str
    primary_document: str

    @property
    def url(self) -> str:
        return ARCHIVE_URL.format(
            cik=self.cik,
            accession_nodash=self.accession_number.replace("-", ""),
            document=self.primary_document,
        )

    def to_metadata(self) -> dict[str, Any]:
        return {
            "source": "sec_edgar",
            "ticker": self.ticker,
            "cik": self.cik,
            "company_name": self.company_name,
            "form": self.form,
            "accession_number": self.accession_number,
            "filing_date": self.filing_date,
            "report_date": self.report_date,
            "primary_document": self.primary_document,
            "source_url": self.url,
        }


class EdgarClient:
    def __init__(
        self,
        user_agent: str,
        session: requests.Session | None = None,
        retry_policy: RetryPolicy | None = None,
        min_interval_seconds: float = 0.2,  # 5 req/s, half of SEC's limit
        timeout_seconds: float = 30.0,
    ) -> None:
        if not user_agent or "@" not in user_agent:
            raise ValueError(
                "SEC_EDGAR_USER_AGENT must name you and include a contact email, "
                "e.g. 'Jane Doe jane@example.com' (SEC fair-access policy)"
            )
        self.session = session or requests.Session()
        self.session.headers.update({"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"})
        self.retry_policy = retry_policy or RetryPolicy()
        self.min_interval_seconds = min_interval_seconds
        self.timeout_seconds = timeout_seconds
        self._lock = threading.Lock()
        self._last_request = 0.0
        self._ticker_map: dict[str, tuple[int, str]] | None = None

    def cik_for_ticker(self, ticker: str) -> tuple[int, str]:
        if self._ticker_map is None:
            payload = self._get(TICKERS_URL).json()
            self._ticker_map = {
                str(row["ticker"]).upper(): (int(row["cik_str"]), str(row["title"])) for row in payload.values()
            }
        try:
            return self._ticker_map[ticker.upper()]
        except KeyError as exc:
            raise ApiClientError(f"Ticker {ticker!r} not found in SEC company_tickers.json") from exc

    def recent_filings(self, ticker: str, forms: tuple[str, ...] = ("10-K",), limit: int = 1) -> list[Filing]:
        cik, title = self.cik_for_ticker(ticker)
        payload = self._get(SUBMISSIONS_URL.format(cik=cik)).json()
        recent = payload.get("filings", {}).get("recent", {})
        wanted = {form.upper() for form in forms}
        filings: list[Filing] = []
        for i, form in enumerate(recent.get("form", [])):
            if form.upper() not in wanted:
                continue
            filings.append(
                Filing(
                    ticker=ticker.upper(),
                    cik=cik,
                    company_name=payload.get("name") or title,
                    form=form,
                    accession_number=recent["accessionNumber"][i],
                    filing_date=recent["filingDate"][i],
                    report_date=recent.get("reportDate", [""] * (i + 1))[i] or "",
                    primary_document=recent["primaryDocument"][i],
                )
            )
            if len(filings) >= limit:
                break
        return filings  # EDGAR lists recent filings newest first

    def download(self, filing: Filing) -> str:
        return self._get(filing.url).text

    def _get(self, url: str) -> requests.Response:
        last_error: Exception | None = None
        for attempt in range(1, self.retry_policy.attempts + 1):
            self._throttle()
            try:
                response = self.session.get(url, timeout=self.timeout_seconds)
                if response.status_code == 429 or response.status_code >= 500:
                    raise ApiClientError(f"GET {url} returned HTTP {response.status_code}")
                if response.status_code >= 400:
                    # 403 usually means a missing/invalid User-Agent; retrying will not help.
                    raise ApiClientError(f"GET {url} returned HTTP {response.status_code}") from None
                return response
            except requests.RequestException as exc:
                last_error = exc
            except ApiClientError as exc:
                if "HTTP 4" in str(exc) and "HTTP 429" not in str(exc):
                    raise
                last_error = exc
            if attempt < self.retry_policy.attempts:
                time.sleep(self.retry_policy.backoff_seconds * attempt)
        raise ApiClientError(f"{last_error}; attempts={self.retry_policy.attempts}")

    def _throttle(self) -> None:
        with self._lock:
            wait = self.min_interval_seconds - (time.monotonic() - self._last_request)
            if wait > 0:
                time.sleep(wait)
            self._last_request = time.monotonic()
