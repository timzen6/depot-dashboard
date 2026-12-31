"""Find raw reports and save reviewable statement slices.

The page index keeps the LLM input small; manual selections bypass routing.
"""

from __future__ import annotations

import re
from datetime import date
from itertools import count
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any

from loguru import logger

from src.core.curated_models import normalize_ticker
from src.core.file_manager import write_json_atomic
from src.etl.extraction_models import PageSelection, ReportKind, SliceManifest
from src.etl.llm_client import run_parallel_requests, sha256_file

if TYPE_CHECKING:
    from collections.abc import Iterator
    from concurrent.futures import Future

    from src.config.settings import AppSettings

CUE_A = r"consolidated|balance sheet|financial position|income|operations"
CUE_B = r"profit or loss|cash flow|earnings per share|summary|highlights"
ROUTER_CUE = re.compile(f"{CUE_A}|{CUE_B}", re.IGNORECASE)
TITLE = r"(?i)balance sheet|position|statement|profit or loss|earnings per|summary|highlights"
ROUTER_PROMPT = (
    "Select consolidated statement pages and true multi-year total tables.\n"
    "Return original 1-based pages for income, balance sheet, cash flow, diluted shares and "
    "summary.\n"
    "Select <= 12 unique pages total; prefer 1-2 per core statement and 1-2 share notes.\n"
    "Skip TOCs, MD&A, indexes, non-GAAP, standalone accounts, standalone OCI (keep combined "
    "Statement of Comprehensive Income when no separate Income Statement exists) and Changes in "
    "Equity and supplementary summaries."
)


SliceJob = tuple[tuple[str, int, ReportKind], Path, Path, str]  # target, source, base, sha256


def build_page_index(document: Any) -> str:
    """Recover headings from SEC/Workiva 10-Ks with inverted PDF stream order."""
    toc = document.get_toc(simple=True)
    bookmarks = {entry[2] for entry in toc}
    lines = [f"outline p.{entry[2]}: {entry[1]}" for entry in toc]
    for number, page in enumerate(document, 1):
        blocks: list[tuple[Any, str]] = []
        for block in sorted(page.get_text("blocks"), key=lambda b: (b[1], b[0])):
            text = " ".join(str(block[4]).split())
            if block[6] != 0 or not text:
                continue
            # Workiva's running top-left TOC link is not a statement heading.
            if block[1] < 50 and block[0] < 100 and "table of contents" in text.lower():
                continue
            blocks.append((block, text))
        full_text = "\n".join(text for _, text in blocks)
        nums = len(re.findall(r"\d+(?:[.,]\d+)*", full_text))
        lower = full_text.lower()
        diluted_shares = "diluted" in lower and "share" in lower
        # Density removes roughly 70% of narrative in long European URDs. Keep
        # outline/keyword hits and surface diluted shares so short IFRS EPS notes survive.
        if (
            nums < 6
            and number not in bookmarks
            and not (diluted_shares or ROUTER_CUE.search(full_text))
        ):
            continue
        cue = ", diluted_shares_cue" if diluted_shares else ""
        # A real title may sit below navigation or other top-of-page furniture.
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
    """Prefer the last plausible standalone year over German YYMMDD prefixes.

    Roche Finance Reports use the short filename convention ``fbYYe``.
    """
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


def _write_failure(base: Path, ticker: str, fy: int, error: Exception) -> None:
    write_json_atomic(
        base.with_suffix(".slice_failed.json"),
        {"error": str(error), "raw_response": getattr(error, "raw_response", None)},
    )
    logger.warning("[{} {}] REVIEW: {}", ticker, fy, error)


def _routed_pages(selection: PageSelection, kind: ReportKind) -> tuple[PageSelection, list[int]]:
    # Spend the 12-page budget on statements and EPS notes first.
    core = (
        selection.income_statement
        + selection.balance_sheet
        + selection.cash_flow
        + selection.diluted_shares_note
    )
    summary = selection.multi_year_summary
    kept = set(list(dict.fromkeys(core + summary))[:12])
    selection = selection.model_copy(
        update={"multi_year_summary": [page for page in summary if page in kept]}
    )
    if kind == "annual_report":
        # Name any missing roles so reviewers can spot excerpts or supply --pages.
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
    return selection, sorted(set(core) | kept)


def _write_slice(
    pdf_path: Path,
    base: Path,
    target: tuple[str, int, ReportKind],
    source_sha256: str,
    pages: str | None,
    routed: PageSelection | None,
) -> None:
    import pymupdf

    ticker, fy, kind = target
    if routed is None:
        selection = PageSelection(**dict.fromkeys(PageSelection.model_fields, []))
        selected_pages = parse_pages(pages or "")
    else:
        selection, selected_pages = _routed_pages(routed, kind)
    pdf_output = base.with_suffix(".pdf")
    with pymupdf.open(str(pdf_path)) as source:  # type: ignore[no-untyped-call]
        if (
            not selected_pages
            or len(selected_pages) > 12
            or any(page < 1 or page > source.page_count for page in selected_pages)
        ):
            raise ValueError("Selected pages must be valid, non-empty, and at most 12")
        base.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=base.parent, suffix=".pdf.tmp", delete=False) as stream:
            temporary = Path(stream.name)
        try:
            with pymupdf.open() as output:  # type: ignore[no-untyped-call]
                for page in selected_pages:
                    output.insert_pdf(source, from_page=page - 1, to_page=page - 1)
                output.save(str(temporary), garbage=1, deflate=True, no_new_id=True)
            slice_sha256 = sha256_file(temporary)
            temporary.replace(pdf_output)
        finally:
            temporary.unlink(missing_ok=True)
    manifest = SliceManifest(
        ticker=ticker,
        fy=fy,
        kind=kind,
        selection_source="manual" if routed is None else "llm",
        source_pdf=str(pdf_path.resolve()),
        source_sha256=source_sha256,
        slice_sha256=slice_sha256,
        page_roles=selection,
        page_map={str(index): page for index, page in enumerate(selected_pages, 1)},
    )
    write_json_atomic(base.with_suffix(".slice.json"), manifest.model_dump(mode="json"))
    base.with_suffix(".slice_failed.json").unlink(missing_ok=True)
    logger.info("{} {}: {} pages -> {}", ticker, fy, len(selected_pages), pdf_output)


def _find_reports(
    raw_dir: Path, selected: str | None, fy: int | None, pdf: Path | None
) -> tuple[dict[tuple[str, int, ReportKind], Path], bool]:
    paths = [pdf] if pdf else sorted(raw_dir.glob("*/*.pdf"))
    jobs: dict[tuple[str, int, ReportKind], Path] = {}
    failed = False
    for path in paths:
        if selected and pdf is None and path.parent.name.upper() != selected:
            continue
        try:
            target = report_metadata(path, selected)
        except ValueError as error:
            logger.error("REVIEW: {}", error)
            failed = True
            continue
        if fy is not None and target[1] != fy:
            continue
        if target in jobs:
            logger.warning("REVIEW: duplicate raw PDFs for {} {} ({})", *target)
            continue  # Duplicate targets have ambiguous source content.
        jobs[target] = path
    return jobs, failed


def _finish_slice(job: SliceJob, pages: str | None, response: Future[PageSelection] | None) -> bool:
    target, path, base, digest = job
    try:
        routed = response.result() if response else None
        _write_slice(path, base, target, digest, pages, routed)
    except Exception as error:
        _write_failure(base, target[0], target[1], error)
        return False
    return True


def slice_reports(
    settings: AppSettings,
    *,
    ticker: str | None = None,
    fy: int | None = None,
    pdf: Path | None = None,
    pages: str | None = None,
    model: str | None = None,
    workers: int = 4,
    overwrite: bool = False,
) -> bool:
    """Slice reports with serial PDF work and concurrent LLM routing."""
    if workers < 1:
        raise ValueError("workers must be positive")
    selected = normalize_ticker(ticker) if ticker else None
    jobs, failed = _find_reports(settings.raw_reports_dir, selected, fy, pdf)
    if pages and len(jobs) != 1:
        raise ValueError("--pages requires exactly one matching report")
    if not jobs and not failed:
        if selected or fy is not None or pdf:
            raise FileNotFoundError("No matching raw PDF reports")
        logger.info("No raw PDF reports found in {}", settings.raw_reports_dir)

    pending: list[SliceJob] = []
    for target, path in jobs.items():
        digest = sha256_file(path)
        base = _base_path(settings.report_slices_dir, *target)
        if not pages and not overwrite and slice_is_current(base, digest):
            logger.info("{} {}: SKIP unchanged", target[0], target[1])
        else:
            pending.append((target, path, base, digest))
    if not pending:
        return not failed

    progress = count(1)

    def finish(job: SliceJob, response: Future[PageSelection] | None) -> None:
        nonlocal failed
        failed |= not _finish_slice(job, pages, response)
        ticker, year, _ = job[0]
        logger.info("[{}/{}] [{} {}] Finished", next(progress), len(pending), ticker, year)

    if pages:
        finish(pending[0], None)
        return not failed

    extract = settings.extract.model_copy(update={"model": model or settings.extract.model})
    extract.require_api_key()

    def page_indexes() -> Iterator[tuple[SliceJob, str]]:
        nonlocal failed
        import pymupdf

        for job in pending:
            try:
                with pymupdf.open(str(job[1])) as source:  # type: ignore[no-untyped-call]
                    index = build_page_index(source)
            except Exception as error:
                failed = True
                _write_failure(job[2], job[0][0], job[0][1], error)
                next(progress)
                continue
            yield job, index

    for job, future in run_parallel_requests(
        extract, ROUTER_PROMPT, PageSelection, page_indexes(), workers
    ):
        finish(job, future)
    return not failed
