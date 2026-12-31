"""Text-first, concurrent Bronze evidence extraction from persisted slices."""

import base64
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Literal

import polars as pl
import pymupdf
from loguru import logger

from src.config.settings import AppSettings
from src.core.curated_models import normalize_ticker
from src.core.file_manager import write_json_atomic
from src.etl.extraction_models import (
    SLICE_LINK_FIELDS,
    EvidenceFile,
    ExtractionBatch,
    SliceManifest,
    normalize_currency,
)
from src.etl.llm_client import run_parallel_requests, sha256_file

ExtractionMode = Literal["text", "vision", "hybrid"]
ExtractJob = tuple[Path, SliceManifest, str, ExtractionMode]  # manifest path, manifest, currency


def infer_currency(settings: AppSettings, ticker: str, override: str | None = None) -> str:
    if override is not None:
        return normalize_currency(override)
    annual = settings.fundamentals_dir / "annual" / f"fundamentals_{ticker}.parquet"
    metadata = settings.metadata_dir / "asset_metadata.parquet"
    for path in (annual, metadata):
        if not path.exists():
            continue
        schema = pl.read_parquet_schema(path)
        if "currency" not in schema:
            continue
        columns: list[str] = [name for name in ("ticker", "currency") if name in schema]
        frame = pl.read_parquet(path, columns=columns)
        if "ticker" in frame.columns:
            frame = frame.filter(pl.col("ticker") == ticker)
        values = {
            normalize_currency(str(value)) for value in frame["currency"].drop_nulls().unique()
        }
        if len(values) == 1:
            return values.pop()
        if values:
            raise ValueError(f"Ambiguous currencies for {ticker}: {sorted(values)}")
    raise ValueError(f"Cannot infer statement currency for {ticker}; pass --currency")


def _base_path(manifest_path: Path) -> Path:
    return manifest_path.with_name(manifest_path.name.removesuffix(".slice.json"))


def _is_current(
    manifest: SliceManifest,
    pdf: Path,
    evidence: Path,
    force_vision: bool,
    expected_currency: str,
    model: str,
) -> bool:
    if not pdf.exists() or not evidence.exists() or sha256_file(pdf) != manifest.slice_sha256:
        return False
    try:
        existing = EvidenceFile.model_validate_json(evidence.read_text(encoding="utf-8"))
    except ValueError as error:
        logger.warning(
            "[{} {}] Re-extracting invalid/outdated evidence: {}",
            manifest.ticker,
            manifest.fy,
            error,
        )
        return False
    if any(getattr(existing, name) != getattr(manifest, name) for name in SLICE_LINK_FIELDS):
        return False
    if (existing.expected_currency, existing.model) != (expected_currency, model):
        return False
    if force_vision:
        return existing.mode == "vision"
    if existing.mode in {"text", "hybrid"}:
        return True
    return page_inputs(pdf, manifest, False, render_images=False)[1] == "vision"


def page_inputs(
    pdf: Path, manifest: SliceManifest, force_vision: bool, render_images: bool = True
) -> tuple[list[dict[str, Any]], ExtractionMode]:
    inputs: list[dict[str, Any]] = []
    modes: set[Literal["text", "vision"]] = set()
    with pymupdf.open(str(pdf)) as document:  # type: ignore[no-untyped-call]
        keys = sorted(int(key) for key in manifest.page_map)
        if keys != list(range(1, document.page_count + 1)):
            raise ValueError(f"Invalid page map for {pdf}")
        for key in keys:
            original = manifest.page_map[str(key)]
            page = document[key - 1]
            text = page.get_text("text", sort=True)
            numeric_tokens = len(re.findall(r"\d+(?:[.,]\d+)*", text))
            label = f"Slice page {key} = Original page {original}"
            if not force_vision and len("".join(text.split())) >= 250 and numeric_tokens >= 5:
                modes.add("text")
                inputs.append({"type": "text", "text": f"{label}\n{text}"})
                continue
            modes.add("vision")
            if render_images:
                encoded = base64.b64encode(page.get_pixmap(dpi=150).tobytes("png")).decode()
                url = f"data:image/png;base64,{encoded}"
                inputs.extend(
                    [
                        {"type": "text", "text": label},
                        {"type": "image_url", "image_url": {"url": url}},
                    ]
                )
    return inputs, next(iter(modes)) if len(modes) == 1 else "hybrid"


PROMPT = """Extract visible annual fiscal years from consolidated statements.
Return at most one ReportExtraction per fiscal year, with report_date in strict YYYY-MM-DD format
and no text suffixes. When both as-published/previous-GAAP and restated/IFRS columns exist for the
same fiscal year (e.g. 2004 vs 2004 IFRS or 2015 as published vs 2015 restated), extract only the
restated/IFRS column.
Return unsigned reported_number plus table_sign; never calculate totals.
Use header unit_multiplier and per-cell overrides. Identify column currency and report date.
Use consolidated accounting-standard figures and parent net income.
Exclude non-GAAP, standalone/parent-only, NCI, and convenience-FX columns.
total_debt and capital_expenditure are lists of 1-3 printed component rows.
Use diluted weighted-average shares across economic share classes. If and only if the issuer has
zero dilutive securities (for example J-GAAP filings stating diluted EPS is omitted because no
dilutive shares exist), use the weighted-average basic share count for the period. Never use
period-end balance-sheet share counts.
For diluted_average_shares, use column_currency=SHARES and any thousand/million share override.
For total_assets, total_current_liabilities, total_debt, cash_and_equivalents, and
diluted_average_shares, always use table_sign=1, even if a net-assets balance sheet prints
liabilities in parentheses; those parentheses still represent positive liability magnitudes.
Capex includes only PP&E/intangible purchases, never acquisitions.
For capital_expenditure, cash_dividends_paid, and repurchase_of_capital_stock cash outflows,
always use table_sign=-1, even when printed unsigned in multi-year summary tables.
If a combined treasury-share line (e.g. Sale/(purchase) of own shares or Transactions on treasury
shares) shows a net cash inflow from selling own shares, set repurchase_of_capital_stock to null.
Debt components are gross borrowings with table_sign=1, never net debt or negative borrowings."""


def _write_failure(
    manifest_path: Path,
    manifest: SliceManifest,
    error: Exception,
    extraction: ExtractionBatch | None = None,
) -> Path:
    failed_path = _base_path(manifest_path).with_suffix(".failed.json")
    write_json_atomic(
        failed_path,
        {
            "ticker": manifest.ticker,
            "fy": manifest.fy,
            "kind": manifest.kind,
            "slice_sha256": manifest.slice_sha256,
            "error": str(error),
            "raw_response": extraction.model_dump_json()
            if extraction is not None
            else getattr(error, "raw_response", None),
        },
    )
    logger.error("[{} {}] FAILED: {}", manifest.ticker, manifest.fy, error)
    return failed_path


def _matching_slices(
    slices_dir: Path, ticker: str | None, fy: int | None
) -> list[tuple[Path, SliceManifest]]:
    matched: list[tuple[Path, SliceManifest]] = []
    for path in sorted(slices_dir.glob("*/*.slice.json")):
        manifest = SliceManifest.model_validate_json(path.read_text(encoding="utf-8"))
        if (ticker and manifest.ticker != ticker) or (fy is not None and manifest.fy != fy):
            continue
        matched.append((path, manifest))
    return matched


def extract_reports(
    settings: AppSettings,
    *,
    ticker: str | None = None,
    fy: int | None = None,
    currency: str | None = None,
    model: str | None = None,
    workers: int = 4,
    force_vision: bool = False,
    overwrite: bool = False,
) -> list[Path]:
    """Extract stale slices with serial PDF work and concurrent LLM requests."""
    if workers < 1:
        raise ValueError("workers must be positive")
    selected = normalize_ticker(ticker) if ticker else None
    matched = _matching_slices(settings.report_slices_dir, selected, fy)
    if not matched:
        if selected or fy is not None:
            raise FileNotFoundError("No matching slices; run slice-report first")
        return []

    extract = settings.extract.model_copy(update={"model": model or settings.extract.model})
    pending: list[tuple[Path, SliceManifest, str]] = []
    currencies: dict[str, str] = {}
    for path, manifest in matched:
        if manifest.ticker not in currencies:
            currencies[manifest.ticker] = infer_currency(settings, manifest.ticker, currency)
        expected = currencies[manifest.ticker]
        base = _base_path(path)
        if not overwrite and _is_current(
            manifest,
            base.with_suffix(".pdf"),
            base.with_suffix(".evidence.json"),
            force_vision,
            expected,
            extract.model,
        ):
            logger.info("[{} {}] SKIP: current evidence", manifest.ticker, manifest.fy)
            continue
        pending.append((path, manifest, expected))
    if not pending:
        return []
    extract.require_api_key()

    results: list[Path] = []

    def finish(manifest: SliceManifest, result: Path) -> None:
        results.append(result)
        logger.info(
            "[{}/{}] [{} {}] Finished: {}",
            len(results),
            len(pending),
            manifest.ticker,
            manifest.fy,
            result,
        )

    def payloads() -> Iterator[tuple[ExtractJob, list[dict[str, Any]]]]:
        for path, manifest, expected in pending:
            try:
                pdf = _base_path(path).with_suffix(".pdf")
                if sha256_file(pdf) != manifest.slice_sha256:
                    raise ValueError(
                        f"Slice PDF does not match its manifest: {pdf}; rerun slice-report"
                    )
                content, mode = page_inputs(pdf, manifest, force_vision)
            except Exception as error:
                finish(manifest, _write_failure(path, manifest, error))
                continue
            logger.info(
                "[{} {}] Starting extraction ({} pages)...",
                manifest.ticker,
                manifest.fy,
                len(manifest.page_map),
            )
            yield (path, manifest, expected, mode), content

    for (path, manifest, expected, mode), future in run_parallel_requests(
        extract, PROMPT, ExtractionBatch, payloads(), workers
    ):
        extraction: ExtractionBatch | None = None
        try:
            extraction = future.result()
            evidence = EvidenceFile(
                **manifest.model_dump(include=set(SLICE_LINK_FIELDS)),
                model=extract.model,
                mode=mode,
                expected_currency=expected,
                extraction=extraction,
            )
            result = _base_path(path).with_suffix(".evidence.json")
            write_json_atomic(result, evidence.model_dump(mode="json"))
            _base_path(path).with_suffix(".failed.json").unlink(missing_ok=True)
        except Exception as error:
            result = _write_failure(path, manifest, error, extraction)
        finish(manifest, result)
    return results
