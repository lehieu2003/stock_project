from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("bs4", reason="RAG dependencies (requirements-rag.txt) are not installed")

from stock_project.dq.checks import ERROR
from stock_project.external.edgar import EdgarClient, Filing
from stock_project.rag.chunking import ChunkingConfig, chunk_document
from stock_project.rag.config import RagConfig
from stock_project.rag.documents import (
    ParsedDocument,
    Section,
    html_to_text,
    parse_local_file,
    parse_sec_filing,
    split_sec_items,
)
from stock_project.rag.embeddings import HashingEmbedder
from stock_project.rag.evaluation import (
    EvalCase,
    RelevantSection,
    aggregate,
    evaluate,
    load_eval_set,
    score_case,
    select_indexed_cases,
)
from stock_project.rag.keyword_index import OpenSearchKeywordIndex, _filters
from stock_project.rag.llm import GeminiProvider, answer_question, build_prompt, build_provider, cited_sources
from stock_project.rag.models import Hit, SearchFilters
from stock_project.rag.pipeline import fetch_filings, index_documents, iter_filing_documents, iter_local_documents
from stock_project.rag.quality import run_rag_dq
from stock_project.rag.search import HybridRetriever, reciprocal_rank_fusion
from stock_project.rag.store import IndexResult, _filter_sql

FIXTURES = Path(__file__).parent / "fixtures" / "rag"


def load_filing(name: str) -> ParsedDocument:
    metadata = json.loads((FIXTURES / f"{name}.json").read_text())
    return parse_sec_filing((FIXTURES / f"{name}.html").read_text(), metadata)


def hit(chunk_id: str, section_id: str = "item_1A", ticker: str = "ACME", text: str = "text") -> Hit:
    return Hit(chunk_id, f"sec:{ticker}:10-K:1", section_id, section_id, text, {"ticker": ticker, "form": "10-K"})


# ---- parsing ---------------------------------------------------------------------------------

def test_sec_filing_is_split_into_item_sections_skipping_the_table_of_contents():
    document = load_filing("ACME_10-K_2025")

    ids = [section.section_id for section in document.sections]
    assert ids == ["cover", "item_1", "item_1A", "item_1C", "item_2", "item_3", "item_7", "item_7A", "item_8"]
    risk = next(s for s in document.sections if s.section_id == "item_1A")
    assert risk.title == "Item 1A. Risk Factors"
    assert "lidar sensors" in risk.text  # the body, not the one-line TOC row
    assert document.doc_id == "sec:ACME:10-K:0009999901-26-000004"
    assert document.title == "Acme Robotics Inc. 10-K (2025-12-27)"


def test_html_to_text_drops_hidden_xbrl_and_flattens_tables():
    text = html_to_text(
        '<div style="display:none"><ix:header>dei:Secret 123</ix:header></div>'
        "<p>Revenue grew.</p><table><tr><td>Net sales</td><td>2,840</td></tr></table>"
    )
    assert "Secret" not in text
    assert "Net sales | 2,840" in text
    assert "Revenue grew." in text


def test_ten_q_items_are_keyed_by_part():
    text = "\n".join([
        "PART I", "Item 1. Financial Statements", "balance sheet " * 20,
        "PART II", "Item 1. Legal Proceedings", "lawsuit " * 20,
    ])
    sections = split_sec_items(text, "10-Q")
    assert [s.section_id for s in sections] == ["cover", "partI_item_1", "partII_item_1"]


def test_document_without_item_headings_is_one_body_section():
    assert [s.section_id for s in split_sec_items("plain text only", "8-K")] == ["body"]


def test_local_markdown_document_keeps_headings_as_sections(tmp_path):
    docs = tmp_path / "docs"
    (docs / "ops").mkdir(parents=True)
    (docs / "ops" / "guide.md").write_text("# Guide\n\nIntro text.\n\n## Restart\n\nClear the task.\n")
    (docs / "ignored.bin").write_bytes(b"\x00")

    documents = list(iter_local_documents(docs))

    assert len(documents) == 1
    document = documents[0]
    assert document.doc_id == "file:ops/guide.md"
    assert document.metadata["source"] == "local"
    assert [s.title for s in document.sections] == ["Guide", "Restart"]


def test_unsupported_local_file_is_rejected(tmp_path):
    path = tmp_path / "x.xlsx"
    path.write_bytes(b"")
    with pytest.raises(ValueError):
        parse_local_file(path, tmp_path)


def test_content_hash_changes_with_text_only():
    a = ParsedDocument("d", "t", [Section("s", "S", "one")], {"x": 1})
    b = ParsedDocument("d", "other title", [Section("s", "S", "one")], {"x": 2})
    c = ParsedDocument("d", "t", [Section("s", "S", "two")], {"x": 1})
    assert a.content_hash == b.content_hash != c.content_hash


# ---- chunking --------------------------------------------------------------------------------

def test_chunks_stay_within_sections_and_carry_a_context_header():
    document = load_filing("ACME_10-K_2025")
    chunks = chunk_document(document)

    assert {c.section_id for c in chunks} <= {s.section_id for s in document.sections}
    assert len({c.chunk_id for c in chunks}) == len(chunks)
    assert all(c.doc_version == document.content_hash for c in chunks)
    assert chunks[1].embed_text.startswith("ACME | 10-K | 2025-12-27 | Item 1. Business\n")


def test_long_sections_are_split_with_overlap():
    sentences = " ".join(f"Sentence number {i} talks about supply risk." for i in range(120))
    document = ParsedDocument("d", "t", [Section("item_1A", "Risk", sentences)], {})
    config = ChunkingConfig(max_words=100, overlap_words=20, min_words=5)

    chunks = chunk_document(document, config)

    assert len(chunks) > 3
    assert all(c.word_count <= 100 for c in chunks)
    tail = chunks[0].text.split()[-20:]
    assert chunks[1].text.split()[:20] == tail


def test_tiny_fragments_are_dropped():
    document = ParsedDocument("d", "t", [Section("s", "S", "Page 7")], {})
    assert chunk_document(document) == []


def test_chunk_ids_are_stable_across_runs():
    first = [c.chunk_id for c in chunk_document(load_filing("GLBX_10-K_2025"))]
    second = [c.chunk_id for c in chunk_document(load_filing("GLBX_10-K_2025"))]
    assert first == second


def test_invalid_overlap_is_rejected():
    with pytest.raises(ValueError):
        ChunkingConfig(max_words=10, overlap_words=10)


# ---- embeddings ------------------------------------------------------------------------------

def test_hashing_embedder_is_deterministic_and_normalized():
    embedder = HashingEmbedder(64)
    a, b = embedder.embed_documents(["supply chain risk", "supply chain risk"])
    assert a == b
    assert abs(sum(x * x for x in a) - 1.0) < 1e-6
    assert len(embedder.embed_query("risk")) == 64


# ---- retrieval -------------------------------------------------------------------------------

def test_rrf_rewards_chunks_found_by_both_retrievers():
    fused = reciprocal_rank_fusion({"vector": [hit("a"), hit("b")], "bm25": [hit("b"), hit("c")]}, k=60)

    assert [h.chunk_id for h in fused] == ["b", "a", "c"]
    assert fused[0].ranks == {"vector": 2, "bm25": 1}
    assert fused[0].score == pytest.approx(1 / 62 + 1 / 61)


class FakeVector:
    def __init__(self, hits):
        self.hits = hits
        self.calls = []

    def vector_search(self, query, top_k, filters):
        self.calls.append((query, top_k, filters))
        return self.hits[:top_k]


class FakeKeyword:
    def __init__(self, hits=None, error=None):
        self.hits, self.error = hits or [], error

    def search(self, query, top_k, filters):
        if self.error:
            raise self.error
        return self.hits[:top_k]


def test_hybrid_search_fuses_and_truncates():
    retriever = HybridRetriever(FakeVector([hit("a"), hit("b")]), FakeKeyword([hit("b")]), candidates=10)
    result = retriever.search("risk", top_k=1)
    assert [h.chunk_id for h in result.hits] == ["b"]
    assert result.degraded == []


def test_hybrid_search_falls_back_to_vector_when_bm25_fails():
    retriever = HybridRetriever(FakeVector([hit("a")]), FakeKeyword(error=ConnectionError("down")))
    result = retriever.search("risk", top_k=3)
    assert [h.chunk_id for h in result.hits] == ["a"]
    assert result.degraded == ["bm25"]


def test_bm25_only_mode_fails_loudly_when_bm25_is_down():
    retriever = HybridRetriever(FakeVector([hit("a")]), FakeKeyword(error=ConnectionError("down")))
    with pytest.raises(RuntimeError):
        retriever.search("risk", mode="bm25")


def test_search_rejects_empty_query_and_unknown_mode():
    retriever = HybridRetriever(FakeVector([]), None)
    with pytest.raises(ValueError):
        retriever.search("  ")
    with pytest.raises(ValueError):
        retriever.search("risk", mode="magic")


def test_filters_translate_to_sql_and_opensearch():
    filters = SearchFilters(ticker="acme", form="10-k", section_id="item_1A", filed_after="2025-01-01")
    where, params = _filter_sql(filters)
    assert where.startswith("AND ") and params == ["ACME", "10-K", "item_1A", "2025-01-01"]
    assert {"term": {"ticker": "ACME"}} in _filters(filters)
    assert {"range": {"filing_date": {"gte": "2025-01-01"}}} in _filters(filters)
    assert _filter_sql(SearchFilters()) == ("", [])


class FakeOpenSearch:
    def __init__(self, response):
        self.response = response
        self.bodies = []

    def search(self, index, body):
        self.bodies.append(body)
        return self.response


def test_keyword_index_maps_opensearch_hits():
    source = {"chunk_id": "c1", "doc_id": "d", "section_id": "item_7", "section_title": "MD&A", "text": "sales",
              "metadata": {"ticker": "ACME"}}
    client = FakeOpenSearch({"hits": {"hits": [{"_source": source, "_score": 3.5}]}})
    index = OpenSearchKeywordIndex("http://unused", "idx", client=client)

    hits = index.search("sales", top_k=3, filters=SearchFilters(ticker="ACME"))

    assert hits[0].chunk_id == "c1" and hits[0].score == 3.5 and hits[0].metadata == {"ticker": "ACME"}
    assert client.bodies[0]["size"] == 3
    assert client.bodies[0]["query"]["bool"]["filter"] == [{"term": {"ticker": "ACME"}}]


# ---- answers ---------------------------------------------------------------------------------

class FakeProvider:
    name = "fake"
    model = "fake-1"

    def __init__(self, reply: str):
        self.reply = reply
        self.prompts = []

    def generate(self, system, prompt):
        self.prompts.append((system, prompt))
        return self.reply


def test_answer_parses_citations_and_flags_invalid_ones():
    provider = FakeProvider("Sales grew 21% [2]. Suppliers are a risk [1][2]. See also [7].")
    answer = answer_question("q", [hit("a", text="supplier"), hit("b", section_id="item_7", text="sales")], provider)

    assert answer.cited == [2, 1]
    assert any("[7]" in w for w in answer.warnings)
    assert [s["number"] for s in answer.sources] == [1, 2]
    assert "[1] ACME | 10-K | item_1A\nsupplier" in provider.prompts[0][1]


def test_answer_without_citations_is_flagged_ungrounded():
    answer = answer_question("q", [hit("a")], FakeProvider("Probably fine."))
    assert answer.cited == []
    assert any("ungrounded" in w for w in answer.warnings)


def test_answer_without_provider_returns_sources_only():
    answer = answer_question("q", [hit("a")], None)
    assert answer.answer is None and len(answer.sources) == 1


def test_answer_with_no_hits_does_not_call_the_llm():
    provider = FakeProvider("should not be used")
    answer = answer_question("q", [], provider)
    assert provider.prompts == []
    assert answer.sources == []


def test_cited_sources_deduplicates_in_order():
    assert cited_sources("[2] x [1] y [2] [0]", 2) == ([2, 1], [0])


def test_prompt_truncates_long_sources():
    prompt = build_prompt("q", [hit("a", text="x" * 10_000)])
    assert len(prompt) < 3_000


def test_gemini_provider_uses_system_instruction_and_model():
    calls = []

    class Models:
        def generate_content(self, model, contents, config):
            calls.append((model, contents, config))
            return SimpleNamespace(text=" Answer [1] ")

    provider = GeminiProvider(api_key="", model="gemini-test", client=SimpleNamespace(models=Models()))
    assert provider.generate("system rules", "prompt") == "Answer [1]"
    model, contents, config = calls[0]
    assert model == "gemini-test" and contents == "prompt"
    assert config.system_instruction == "system rules"


def test_build_provider_requires_a_key_for_gemini():
    assert build_provider("none") is None
    with pytest.raises(ValueError, match="GEMINI_API_KEY"):
        build_provider("gemini", "")
    with pytest.raises(ValueError):
        build_provider("other")


# ---- pipeline --------------------------------------------------------------------------------

class FakeStore:
    """Mimics PgVectorStore versioning in memory."""

    def __init__(self):
        self.current: dict[str, tuple[str, list]] = {}
        self.embedded_hashes: set[str] = set()
        self.retired: list[str] = []

    def index_document(self, document, chunks):
        version = document.content_hash
        current = self.current.get(document.doc_id)
        if current and current[0] == version:
            return IndexResult(document.doc_id, version, "unchanged", len(chunks), 0, 0)
        new = [c for c in chunks if c.content_hash not in self.embedded_hashes]
        self.embedded_hashes.update(c.content_hash for c in chunks)
        self.current[document.doc_id] = (version, chunks)
        return IndexResult(document.doc_id, version, "updated" if current else "new", len(chunks), len(new),
                           len(chunks) - len(new))

    def current_chunks(self, doc_ids=None):
        rows = []
        for doc_id, (version, chunks) in self.current.items():
            if doc_ids is None or doc_id in doc_ids:
                rows += [{"chunk_id": c.chunk_id, "doc_id": doc_id, "doc_version": version, "section_id": c.section_id,
                          "section_title": c.section_title, "text": c.text, "metadata": c.metadata} for c in chunks]
        return rows

    def retire_missing(self, source, keep):
        retired = [d for d in self.current if d.startswith("file:") and d not in set(keep)]
        for doc_id in retired:
            del self.current[doc_id]
        return retired


class FakeKeywordIndex:
    def __init__(self):
        self.docs: dict[str, tuple[str, int]] = {}
        self.deleted: list[str] = []

    def upsert_document_chunks(self, doc_id, version, chunks):
        self.docs[doc_id] = (version, len(chunks))
        return len(chunks)

    def count_doc(self, doc_id, version):
        stored = self.docs.get(doc_id)
        return stored[1] if stored and stored[0] == version else 0

    def delete_doc_ids(self, doc_ids):
        self.deleted += list(doc_ids)


def test_index_is_incremental_and_reuses_embeddings_across_versions():
    store, keyword = FakeStore(), FakeKeywordIndex()
    document = load_filing("ACME_10-K_2025")

    first = index_documents([document], store, keyword)
    second = index_documents([document], store, keyword)
    edited = ParsedDocument(document.doc_id, document.title,
                            document.sections + [Section("item_9A", "Item 9A", "Controls were effective " * 5)],
                            document.metadata)
    third = index_documents([edited], store, keyword)

    assert (first.new, first.embedded, first.keyword_indexed) == (1, first.chunks, first.chunks)
    assert (second.unchanged, second.embedded, second.keyword_indexed) == (1, 0, 0)
    assert third.updated == 1 and third.embedded == 1 and third.reused == first.chunks


def test_index_repairs_keyword_index_for_unchanged_documents():
    store, keyword = FakeStore(), FakeKeywordIndex()
    document = load_filing("GLBX_10-K_2025")
    index_documents([document], store, keyword)
    keyword.docs.clear()  # e.g. OpenSearch volume lost

    summary = index_documents([document], store, keyword)

    assert summary.unchanged == 1 and summary.keyword_indexed > 0


def test_one_bad_document_does_not_stop_the_batch():
    class Exploding(FakeStore):
        def index_document(self, document, chunks):
            if "ACME" in document.doc_id:
                raise RuntimeError("db hiccup")
            return super().index_document(document, chunks)

    summary = index_documents([load_filing("ACME_10-K_2025"), load_filing("GLBX_10-K_2025")], Exploding(), None)
    assert summary.new == 1 and len(summary.errors) == 1 and "db hiccup" in summary.errors[0]


def test_deleted_local_documents_are_retired_from_both_stores(tmp_path):
    store, keyword = FakeStore(), FakeKeywordIndex()
    docs = tmp_path / "docs"
    docs.mkdir()
    (docs / "a.md").write_text("# A\n\n" + "alpha words here " * 10)
    (docs / "b.md").write_text("# B\n\n" + "beta words here " * 10)
    index_documents(iter_local_documents(docs), store, keyword, retire_missing_local=True)
    (docs / "b.md").unlink()

    summary = index_documents(iter_local_documents(docs), store, keyword, retire_missing_local=True)

    assert summary.retired == 1
    assert keyword.deleted == ["file:b.md"]
    assert set(store.current) == {"file:a.md"}


def test_fetch_filings_writes_raw_once(tmp_path):
    filing = Filing("ACME", 9999901, "Acme Robotics Inc.", "10-K", "0009999901-26-000004", "2026-02-20",
                    "2025-12-27", "acme-20251227.htm")
    downloads = []

    class Client:
        def recent_filings(self, ticker, forms, limit):
            return [filing]

        def download(self, f):
            downloads.append(f.accession_number)
            return "<html>filing</html>"

    first = fetch_filings(Client(), tmp_path, ["ACME"], ["10-K"], 1)
    second = fetch_filings(Client(), tmp_path, ["ACME"], ["10-K"], 1)

    assert first.downloaded == ["0009999901-26-000004"] and second.skipped == ["0009999901-26-000004"]
    assert downloads == ["0009999901-26-000004"]
    meta = json.loads((tmp_path / "sec_edgar/filings/ticker=ACME/form=10-K/0009999901-26-000004.json").read_text())
    assert meta["source_url"].endswith("/9999901/000999990126000004/acme-20251227.htm")
    assert [d.doc_id for d in iter_filing_documents(tmp_path)] == ["sec:ACME:10-K:0009999901-26-000004"]


def test_edgar_client_requires_a_contact_user_agent():
    with pytest.raises(ValueError, match="SEC_EDGAR_USER_AGENT"):
        EdgarClient("")
    with pytest.raises(ValueError):
        EdgarClient("no contact")


def test_edgar_client_reads_recent_filings_newest_first():
    responses = {
        "https://www.sec.gov/files/company_tickers.json": {"0": {"cik_str": 320193, "ticker": "AAPL", "title": "Apple Inc."}},
        "https://data.sec.gov/submissions/CIK0000320193.json": {
            "name": "Apple Inc.",
            "filings": {"recent": {
                "form": ["8-K", "10-K", "10-Q", "10-K"],
                "accessionNumber": ["a0", "a1", "a2", "a3"],
                "filingDate": ["2025-11-01", "2025-10-31", "2025-08-01", "2024-11-01"],
                "reportDate": ["", "2025-09-27", "2025-06-28", "2024-09-28"],
                "primaryDocument": ["x.htm", "aapl-2025.htm", "q.htm", "aapl-2024.htm"],
            }},
        },
    }
    seen_headers = []

    class Session:
        headers: dict = {}

        def get(self, url, timeout):
            seen_headers.append(dict(self.headers))
            return SimpleNamespace(status_code=200, json=lambda: responses[url])

    client = EdgarClient("Test Runner test@example.com", session=Session(), min_interval_seconds=0)
    filings = client.recent_filings("aapl", ("10-K",), limit=1)

    assert [(f.accession_number, f.report_date) for f in filings] == [("a1", "2025-09-27")]
    assert seen_headers[0]["User-Agent"] == "Test Runner test@example.com"


def test_rag_config_reads_env_without_secrets_in_defaults():
    config = RagConfig.from_env({"LLM_PROVIDER": "Gemini", "GEMINI_API_KEY": "k", "LOCAL_DATA_LAKE_PATH": "/lake"})
    assert config.llm_provider == "gemini"
    assert config.raw_root == Path("/lake/raw") and config.docs_dir == Path("/lake/docs")
    assert config.edgar_user_agent == ""
    assert config.postgres_dsn.endswith("@localhost:55432/stock_source")


# ---- data quality ----------------------------------------------------------------------------

def test_rag_dq_passes_on_clean_index_and_checks_parity():
    totals = {"SELECT count(*) FROM rag.documents WHERE is_current": 5,
              "SELECT count(*) FROM rag.chunks WHERE is_current": 120}

    def scalar(sql, params):
        return totals.get(sql, 0)  # every other check counts problems

    report = run_rag_dq(scalar, "BAAI/bge-small-en-v1.5", 384, 12, keyword_count=lambda: 120)

    assert report.ok, report.summary()
    assert {r.check_name for r in report.results} >= {"empty_chunks", "embedding_dimension_mismatch",
                                                      "keyword_index_parity", "ten_k_missing_core_sections"}


def test_rag_dq_fails_on_parity_gap_and_broken_queries():
    def scalar(sql, params):
        if "vector_dims" in sql:
            raise RuntimeError("function vector_dims does not exist")
        if sql == "SELECT count(*) FROM rag.chunks WHERE is_current":
            return 100
        return 1 if "FROM rag.documents WHERE is_current" in sql else 0

    report = run_rag_dq(scalar, "m", 384, 12, keyword_count=lambda: 90)
    failed = {r.check_name: r for r in report.errors}

    assert failed["keyword_index_parity"].observed_value == 10
    assert "check query failed" in failed["embedding_dimension_mismatch"].details
    assert all(r.severity == ERROR for r in report.errors)


# ---- evaluation ------------------------------------------------------------------------------

def test_eval_scores_section_level_relevance():
    case = EvalCase("c", "q", (RelevantSection("item_1A", ticker="ACME"), RelevantSection("item_7", ticker="ACME")))
    hits = [hit("x", "item_1A", ticker="GLBX"), hit("y", "item_7"), hit("z", "item_1A")]

    result = score_case(case, hits, "hybrid")

    assert result.first_relevant_rank == 2 and result.found_sections == 2
    metrics = aggregate([result, score_case(case, [], "hybrid")], "hybrid", 3)
    assert metrics.hit_rate == 0.5 and metrics.mrr == pytest.approx(0.25) and metrics.misses == ["c"]


def test_eval_reports_a_down_retriever_instead_of_crashing():
    retriever = HybridRetriever(FakeVector([hit("a")]), FakeKeyword(error=ConnectionError("down")))
    cases = [EvalCase("c", "q", (RelevantSection("item_1A"),))]

    report = evaluate(retriever, cases, k=3)

    assert set(report["metrics"]) == {"vector"}
    assert set(report["errors"]) == {"hybrid", "bm25"}
    assert report["metrics"]["vector"].hit_rate == 1.0


def test_eval_sets_load(tmp_path):
    for path in (FIXTURES / "eval.yaml", Path(__file__).parents[1] / "config" / "rag" / "eval_filings.yaml"):
        cases = load_eval_set(path)
        assert cases and all(case.relevant for case in cases)
    fixture = {c.case_id: c for c in load_eval_set(FIXTURES / "eval.yaml")}
    assert fixture["acme_supplier_risk"].relevant[0].ticker == "ACME"  # inherited from filters
    empty = tmp_path / "empty.yaml"
    empty.write_text("questions: []\n")
    with pytest.raises(ValueError):
        load_eval_set(empty)


def test_eval_skips_questions_about_companies_not_indexed():
    cases = load_eval_set(FIXTURES / "eval.yaml")
    kept, skipped = select_indexed_cases(cases, {"ACME"})
    assert "glbx_capacity" in skipped and "glbx_interest_rates" in skipped
    assert {c.case_id for c in kept} >= {"acme_supplier_risk", "runbook_restart"}


def test_keyword_search_on_missing_index_is_empty_not_an_error():
    class Missing(Exception):
        status_code = 404

    class Client:
        def search(self, index, body):
            raise Missing("index_not_found_exception")

    assert OpenSearchKeywordIndex("http://unused", "idx", client=Client()).search("q") == []
