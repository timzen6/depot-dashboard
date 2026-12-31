"""Visual PDF page index, LLM page routing, and atomic statement slicing."""

import re
from datetime import date
from pathlib import Path
from typing import Any, Literal

import pymupdf

from src.config.settings import ResolvedExtractProfile
from src.core.curated_models import normalize_ticker, write_json_atomic
from src.core.report_extraction_models import PageSelection, SliceManifest
from src.etl.llm_client import request_json, sha256_file

ReportKind = Literal["annual_report", "multi_year_summary"]
CUE_A = r"consolidated|balance sheet|financial position|income|operations"
CUE_B = r"profit or loss|cash flow|earnings per share|summary|highlights"
ROUTER_CUE = re.compile(f"{CUE_A}|{CUE_B}", re.IGNORECASE)
TITLE = r"(?i)balance sheet|position|statement|profit or loss|earnings per|summary|highlights"
ROUTER_PROMPT = """Select consolidated statement pages and true multi-year total tables.
Return original 1-based pages for income, balance sheet, cash flow, diluted shares and summary.
Select <= 12 unique pages total; prefer 1-2 per core statement and 1-2 share notes.
Skip TOCs, MD&A, indexes, non-GAAP, standalone accounts, OCI/equity and supplementary summaries."""


def build_page_index(document: Any) -> str:
    """Expose visual headings rather than relying on PDF stream order."""
    toc = document.get_toc(simple=True)
    bookmarks = {entry[2] for entry in toc}
    lines = [f"outline p.{entry[2]}: {entry[1]}" for entry in toc]
    for number, page in enumerate(document, 1):
        blocks: list[tuple[Any, str]] = []
        for block in sorted(page.get_text("blocks"), key=lambda b: (b[1], b[0])):
            text = " ".join(str(block[4]).split())
            if block[6] != 0 or not text:
                continue
            if block[1] < 50 and block[0] < 100 and "table of contents" in text.lower():
                continue
            blocks.append((block, text))
        full_text = "\n".join(text for _, text in blocks)
        nums = len(re.findall(r"\d+(?:[.,]\d+)*", full_text))
        if nums < 6 and number not in bookmarks and not ROUTER_CUE.search(full_text):
            continue
        lower = full_text.lower()
        cue = ", diluted_shares_cue" if "diluted" in lower and "share" in lower else ""
        titles = [
            text
            for block, text in blocks
            if block[1] > 100
            and 1 < len(text.split()) <= 12
            and len(re.findall(r"\d+(?:[.,]\d+)*", text)) <= 2
            and "accompanying notes" not in text.lower()
            and (text.isupper() or re.search(TITLE, text))
        ]
        excerpt = [" | ".join(text for _, text in blocks)[:200], *titles]
        lines.append(f"p.{number} [nums={nums}{cue}]: {' | '.join(excerpt)[:320]}")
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
    matches = [
        year
        for year in re.findall(r"(?<!\d)(?:19|20)\d{2}(?!\d)", path.stem)
        if 1990 <= int(year) <= date.today().year + 1
    ]
    short = re.fullmatch(r"fb(\d{2})e", path.stem, re.IGNORECASE)
    if matches:
        fy = int(matches[-1])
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
    source_sha256: str | None = None,
) -> tuple[Path, SliceManifest]:
    ticker, fy, kind = report_metadata(pdf_path, ticker)
    base = _base_path(output_dir, ticker, fy, kind)
    pdf_output = base.with_suffix(".pdf")
    source_sha256 = source_sha256 or sha256_file(pdf_path)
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
                s = selection
                core = s.income_statement + s.balance_sheet + s.cash_flow + s.diluted_shares_note
                summary = s.multi_year_summary
                kept = set(list(dict.fromkeys(core + summary))[:12])
                summary = [page for page in summary if page in kept]
                selection = s.model_copy(update={"multi_year_summary": summary})
                selected_pages = sorted(
                    {page for role in selection.model_dump().values() for page in role}
                )
                if kind == "annual_report":
                    missing = [
                        role
                        for role in ("income_statement", "balance_sheet", "cash_flow")
                        if not getattr(selection, role)
                    ]
                    if missing:
                        raise ValueError(
                            f"Router found no {', '.join(missing)} "
                            "(excerpt PDF? Use full financial report or --pages)"
                        )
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
                output.save(str(temporary), garbage=1, deflate=True, no_new_id=True)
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
