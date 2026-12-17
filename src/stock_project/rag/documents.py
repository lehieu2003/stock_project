"""Turn source files (SEC HTML filings, PDF, DOCX, Markdown, text) into sectioned documents."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
from pathlib import Path
import re
from typing import Any

SUPPORTED_SUFFIXES = {".htm", ".html", ".pdf", ".docx", ".md", ".markdown", ".txt"}

# Canonical 10-K item titles; filings word them inconsistently.
TEN_K_ITEMS = {
    "1": "Business",
    "1A": "Risk Factors",
    "1B": "Unresolved Staff Comments",
    "1C": "Cybersecurity",
    "2": "Properties",
    "3": "Legal Proceedings",
    "4": "Mine Safety Disclosures",
    "5": "Market for Registrant's Common Equity, Related Stockholder Matters and Issuer Purchases of Equity Securities",
    "6": "[Reserved]",
    "7": "Management's Discussion and Analysis of Financial Condition and Results of Operations",
    "7A": "Quantitative and Qualitative Disclosures About Market Risk",
    "8": "Financial Statements and Supplementary Data",
    "9": "Changes in and Disagreements with Accountants on Accounting and Financial Disclosure",
    "9A": "Controls and Procedures",
    "9B": "Other Information",
    "9C": "Disclosure Regarding Foreign Jurisdictions that Prevent Inspections",
    "10": "Directors, Executive Officers and Corporate Governance",
    "11": "Executive Compensation",
    "12": "Security Ownership of Certain Beneficial Owners and Management and Related Stockholder Matters",
    "13": "Certain Relationships and Related Transactions, and Director Independence",
    "14": "Principal Accountant Fees and Services",
    "15": "Exhibits and Financial Statement Schedules",
    "16": "Form 10-K Summary",
}

_ITEM_HEADING = re.compile(r"^\s*item\s+(\d{1,2}[a-c]?)\s*[\.\:\-—–]?\s*(.{0,160})$", re.IGNORECASE)
_PART_HEADING = re.compile(r"^\s*part\s+(i{1,3}|iv)\b", re.IGNORECASE)
_MD_HEADING = re.compile(r"^(#{1,3})\s+(.+?)\s*#*\s*$")
_BLOCK_TAGS = ("p", "div", "br", "tr", "li", "h1", "h2", "h3", "h4", "h5", "h6", "table", "section")


@dataclass(frozen=True)
class Section:
    section_id: str
    title: str
    text: str


@dataclass
class ParsedDocument:
    doc_id: str
    title: str
    sections: list[Section]
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return "\n\n".join(section.text for section in self.sections)

    @property
    def content_hash(self) -> str:
        """Version key: changes when the extracted text changes (new filing text or a parser change)."""
        return hashlib.sha256(self.text.encode("utf-8")).hexdigest()


# ---- extraction -----------------------------------------------------------------

def html_to_text(html: str) -> str:
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "lxml")
    for tag in soup(["script", "style", "head", "noscript"]):
        tag.decompose()
    # Inline XBRL keeps machine-readable facts in a hidden header; it is not prose.
    for tag in soup.find_all(["ix:header"]):
        tag.decompose()
    for tag in soup.find_all(style=re.compile(r"display\s*:\s*none", re.IGNORECASE)):
        tag.decompose()
    for row in soup.find_all("tr"):
        cells = [cell.get_text(" ", strip=True) for cell in row.find_all(["td", "th"])]
        row.replace_with(soup.new_string(" | ".join(cell for cell in cells if cell) + "\n"))
    for tag in soup.find_all(_BLOCK_TAGS):
        tag.insert_before("\n")
        tag.insert_after("\n")
    return normalize_text(soup.get_text())


def pdf_to_text(path: Path) -> str:
    from pypdf import PdfReader

    reader = PdfReader(str(path))
    return normalize_text("\n\n".join(page.extract_text() or "" for page in reader.pages))


def docx_to_text(path: Path) -> str:
    """DOCX paragraphs; Word heading styles become Markdown headings so sections survive."""
    import docx

    lines: list[str] = []
    for paragraph in docx.Document(str(path)).paragraphs:
        text = paragraph.text.strip()
        if not text:
            continue
        style = (paragraph.style.name or "").lower() if paragraph.style is not None else ""
        level = re.match(r"heading (\d)", style)
        lines.append(f"{'#' * min(int(level.group(1)), 3)} {text}" if level else text)
    return normalize_text("\n\n".join(lines))


def normalize_text(text: str) -> str:
    text = text.replace("\xa0", " ").replace("​", "")
    lines = [re.sub(r"[ \t\f\v]+", " ", line).strip() for line in text.splitlines()]
    out: list[str] = []
    for line in lines:
        if line or (out and out[-1]):
            out.append(line)
    return "\n".join(out).strip()


# ---- sectioning -----------------------------------------------------------------

def split_sec_items(text: str, form: str = "10-K") -> list[Section]:
    """Split a 10-K/10-Q into Item sections.

    The table of contents repeats every heading, so for each item the longest
    segment wins: that is the body, not the one-line TOC entry. 10-Q items are
    keyed by part because Part I and Part II both have an Item 1.
    """
    lines = text.splitlines()
    headings: list[tuple[int, str, str]] = []  # (line index, key, heading text)
    part = ""
    quarterly = form.upper().startswith("10-Q")
    for index, line in enumerate(lines):
        part_match = _PART_HEADING.match(line)
        if part_match and len(line) < 120:
            part = part_match.group(1).upper()
        match = _ITEM_HEADING.match(line)
        if not match:
            continue
        item = match.group(1).upper()
        key = f"part{part}_item_{item}" if quarterly and part else f"item_{item}"
        headings.append((index, key, line.strip()))

    if not headings:
        return [Section("body", "Body", text)] if text.strip() else []

    best: dict[str, tuple[int, Section]] = {}
    preamble = "\n".join(lines[: headings[0][0]]).strip()
    for position, (start, key, heading) in enumerate(headings):
        end = headings[position + 1][0] if position + 1 < len(headings) else len(lines)
        body = "\n".join(lines[start:end]).strip()
        item = key.rsplit("_", 1)[-1]
        title = f"Item {item}. {TEN_K_ITEMS[item]}" if not quarterly and item in TEN_K_ITEMS else heading
        if key not in best or len(body) > len(best[key][1].text):
            best[key] = (start, Section(key, title, body))

    sections = [section for _, section in sorted(best.values(), key=lambda pair: pair[0])]
    if preamble:
        sections.insert(0, Section("cover", "Cover page", preamble))
    return [section for section in sections if section.text]


def split_markdown(text: str) -> list[Section]:
    sections: list[Section] = []
    title, buffer, counter = "Introduction", [], 0
    for line in text.splitlines():
        match = _MD_HEADING.match(line)
        if match:
            if "\n".join(buffer).strip():
                sections.append(Section(_slug(title, counter), title, "\n".join(buffer).strip()))
                counter += 1
            title, buffer = match.group(2).strip(), [line]
        else:
            buffer.append(line)
    if "\n".join(buffer).strip():
        sections.append(Section(_slug(title, counter), title, "\n".join(buffer).strip()))
    return sections


def _slug(title: str, counter: int) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", title.lower()).strip("_")[:60] or "section"
    return f"{counter:02d}_{slug}"


# ---- entry points ---------------------------------------------------------------

def parse_sec_filing(html: str, metadata: dict[str, Any]) -> ParsedDocument:
    form = str(metadata.get("form", "10-K"))
    text = html_to_text(html)
    doc_id = f"sec:{metadata['ticker']}:{form}:{metadata['accession_number']}"
    title = f"{metadata.get('company_name', metadata['ticker'])} {form} ({metadata.get('report_date') or metadata.get('filing_date')})"
    return ParsedDocument(doc_id=doc_id, title=title, sections=split_sec_items(text, form), metadata=dict(metadata))


def parse_local_file(path: Path, root: Path, extra_metadata: dict[str, Any] | None = None) -> ParsedDocument:
    """A manual, policy or report on disk. doc_id is the path relative to `root`, so moving
    the root keeps ids stable and editing the file creates a new version of the same doc."""
    suffix = path.suffix.lower()
    if suffix not in SUPPORTED_SUFFIXES:
        raise ValueError(f"Unsupported document type: {path.name}")
    if suffix in {".htm", ".html"}:
        text = html_to_text(path.read_text(encoding="utf-8", errors="replace"))
        sections = split_markdown(text)
    elif suffix == ".pdf":
        sections = split_markdown(pdf_to_text(path))
    elif suffix == ".docx":
        sections = split_markdown(docx_to_text(path))
    else:
        sections = split_markdown(normalize_text(path.read_text(encoding="utf-8", errors="replace")))
    relative = path.resolve().relative_to(root.resolve()).as_posix()
    metadata = {"source": "local", "path": relative, "file_type": suffix.lstrip("."), **(extra_metadata or {})}
    return ParsedDocument(doc_id=f"file:{relative}", title=path.stem.replace("_", " "), sections=sections, metadata=metadata)
