"""Visual PDF page index, LLM page routing, and atomic statement slicing."""

import re
from pathlib import Path
from typing import Any, Literal

import pymupdf

from src.config.settings import ResolvedExtractProfile
from src.core.curated_models import normalize_ticker, write_json_atomic
from src.core.report_extraction_models import PageSelection, SliceManifest
from src.etl.llm_client import request_json, sha256_file

ReportKind = Literal["annual_report", "multi_year_summary"]
ROUTER_PROMPT = """Select consolidated statement pages and true multi-year total tables.
Return original 1-based PDF pages for income statement, balance sheet, cash flow,
diluted-share note and summary. Skip TOCs, MD&A, indexes, non-GAAP reconciliations,
standalone accounts, OCI and equity. Summary pages must contain consolidated totals,
not supplementary breakdowns. Include 1-2 diluted-share notes only when needed."""


def build_page_index(document: Any) -> str:
    """Expose visual headings rather than relying on PDF stream order."""
    lines = [f"outline p.{entry[2]}: {entry[1]}" for entry in document.get_toc(simple=True)]
    for number, page in enumerate(document, 1):
        blocks = sorted(page.get_text("blocks"), key=lambda block: (block[1], block[0]))
        texts: list[str] = []
        for block in blocks:
            text = " ".join(str(block[4]).split())
            if not text:
                continue
            if block[1] < 50 and block[0] < 100 and "table of contents" in text.lower():
                continue
            texts.append(text)
        full_text = page.get_text("text")
        cue = (
            ", diluted_shares_cue"
            if "diluted" in full_text.lower() and "share" in full_text.lower()
            else ""
        )
        nums = len(re.findall(r"\d+(?:[.,]\d+)*", full_text))
        lines.append(f"p.{number} [nums={nums}{cue}]: {' | '.join(texts)[:250]}")
    return "\n".join(lines)


def parse_pages(ranges: str) -> list[int]:
    pages: set[int] = set()
    for part in ranges.split(","):
        bounds = part.strip().split("-", 1)
        start, end = int(bounds[0]), int(bounds[-1])
        if start < 1 or end < start:
            raise ValueError(f"Invalid page range: {part!r}")
        pages.update(range(start, end + 1))
    return sorted(pages)


def report_metadata(path: Path, ticker: str | None = None) -> tuple[str, int, ReportKind]:
    normalized = normalize_ticker(ticker or path.parent.name)
    match = re.search(r"(?:19|20)\d{2}", path.stem)
    short = re.fullmatch(r"fb(\d{2})e", path.stem, re.IGNORECASE)
    if match:
        fy = int(match.group())
    elif short:
        year = int(short.group(1))
        fy = year + (1900 if year >= 90 else 2000)
    else:
        raise ValueError(f"Cannot infer fiscal year from {path.name}")
    kind: ReportKind = (
        "multi_year_summary"
        if re.search(r"summary|5y|10y|highlights", path.stem, re.IGNORECASE)
        else "annual_report"
    )
    return normalized, fy, kind


def _base_path(output_dir: Path, ticker: str, fy: int, kind: str) -> Path:
    return output_dir / ticker / f"{fy}_{kind}"


def slice_is_current(base: Path, source_sha256: str) -> bool:
    manifest_path = base.with_suffix(".slice.json")
    pdf_path = base.with_suffix(".pdf")
    if not manifest_path.exists() or not pdf_path.exists():
        return False
    try:
        manifest = SliceManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    except ValueError:
        return False
    return manifest.source_sha256 == source_sha256 and manifest.slice_sha256 == sha256_file(
        pdf_path
    )


def slice_report(
    pdf_path: Path,
    output_dir: Path,
    *,
    ticker: str | None = None,
    pages: str | None = None,
    profile: ResolvedExtractProfile | None = None,
) -> tuple[Path, SliceManifest]:
    ticker, fy, kind = report_metadata(pdf_path, ticker)
    base = _base_path(output_dir, ticker, fy, kind)
    pdf_output = base.with_suffix(".pdf")
    source_sha256 = sha256_file(pdf_path)
    try:
        with pymupdf.open(str(pdf_path)) as source:  # type: ignore[no-untyped-call]
            source_name: Literal["llm", "manual"] = "manual" if pages else "llm"
            if pages:
                selected_pages = parse_pages(pages)
                selection = PageSelection(**dict.fromkeys(PageSelection.model_fields, []))
            else:
                if profile is None:
                    raise ValueError("An extract profile is required for automatic page routing")
                selection = request_json(
                    profile, ROUTER_PROMPT, build_page_index(source), PageSelection
                )
                selected_pages = sorted(
                    {page for role in selection.model_dump().values() for page in role}
                )
                if kind == "annual_report" and not all(
                    getattr(selection, role)
                    for role in ("income_statement", "balance_sheet", "cash_flow")
                ):
                    raise ValueError("Router omitted a required consolidated statement")
            if (
                not selected_pages
                or len(selected_pages) > 12
                or any(page < 1 or page > source.page_count for page in selected_pages)
            ):
                raise ValueError("Selected pages must be valid, non-empty, and at most 12")
            base.parent.mkdir(parents=True, exist_ok=True)
            temporary = pdf_output.with_suffix(".pdf.tmp")
            with pymupdf.open() as output:  # type: ignore[no-untyped-call]
                for page in selected_pages:
                    output.insert_pdf(source, from_page=page - 1, to_page=page - 1)
                output.save(str(temporary), garbage=4, deflate=True, no_new_id=True)
            temporary.replace(pdf_output)
        manifest = SliceManifest(
            ticker=ticker,
            fy=fy,
            kind=kind,
            selection_source=source_name,
            source_pdf=str(pdf_path.resolve()),
            source_sha256=source_sha256,
            slice_sha256=sha256_file(pdf_output),
            page_roles=selection,
            page_map={str(index): page for index, page in enumerate(selected_pages, 1)},
        )
        write_json_atomic(base.with_suffix(".slice.json"), manifest.model_dump(mode="json"))
        base.with_suffix(".slice_failed.json").unlink(missing_ok=True)
        return pdf_output, manifest
    except Exception as error:
        write_json_atomic(
            base.with_suffix(".slice_failed.json"),
            {"error": str(error), "raw_response": getattr(error, "raw_response", None)},
        )
        raise
