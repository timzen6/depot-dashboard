"""Text-first, concurrent Bronze evidence extraction from persisted slices."""

import base64
import concurrent.futures
import re
from pathlib import Path
from typing import Any, Literal

import polars as pl
import pymupdf
from loguru import logger
from pydantic import BaseModel, ConfigDict

from src.config.settings import AppSettings, ResolvedExtractProfile
from src.core.curated_models import normalize_ticker
from src.core.file_manager import write_json_atomic
from src.etl.extraction_models import (
    EvidenceFile,
    ExtractionBatch,
    SliceLink,
    SliceManifest,
    normalize_currency,
)
from src.etl.llm_client import request_json, resolve_extract_profile, sha256_file


class ExtractOptions(BaseModel):
    """Validate CLI options while ignoring argparse's command and callback."""

    model_config = ConfigDict(extra="ignore")

    ticker: str | None = None
    fy: int | None = None
    currency: str | None = None
    profile: str | None = None
    model: str | None = None
    workers: int = 4
    force_vision: bool = False
    overwrite: bool = False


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


def _is_current(manifest: SliceManifest, pdf: Path, evidence: Path, force_vision: bool) -> bool:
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
    fields = set(SliceLink.model_fields)
    if existing.model_dump(include=fields) != manifest.model_dump(include=fields):
        return False
    if force_vision:
        return existing.mode == "vision"
    if existing.mode in {"text", "hybrid"}:
        return True
    return page_inputs(pdf, manifest, False, render_images=False)[1] == "vision"


def page_inputs(
    pdf: Path, manifest: SliceManifest, force_vision: bool, render_images: bool = True
) -> tuple[list[dict[str, Any]], Literal["text", "vision", "hybrid"]]:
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


def extract_slice(
    manifest_path: Path,
    manifest: SliceManifest,
    profile: ResolvedExtractProfile,
    expected_currency: str,
    force_vision: bool,
    index: int,
    total: int,
) -> Path:
    base = _base_path(manifest_path)
    pdf = base.with_suffix(".pdf")
    evidence_path = base.with_suffix(".evidence.json")
    failed_path = base.with_suffix(".failed.json")
    extraction = None
    try:
        if sha256_file(pdf) != manifest.slice_sha256:
            raise ValueError(f"Slice PDF does not match its manifest: {pdf}; rerun slice-report")
        content, actual_mode = page_inputs(pdf, manifest, force_vision)
        logger.info(
            "[{}/{}] [{} {}] Starting extraction ({} pages)...",
            index,
            total,
            manifest.ticker,
            manifest.fy,
            len(manifest.page_map),
        )
        extraction = request_json(profile, PROMPT, content, ExtractionBatch)
        evidence = EvidenceFile(
            ticker=manifest.ticker,
            fy=manifest.fy,
            kind=manifest.kind,
            slice_sha256=manifest.slice_sha256,
            page_map=manifest.page_map,
            profile=profile.name,
            model=profile.model,
            mode=actual_mode,
            expected_currency=expected_currency,
            extraction=extraction,
        )
        write_json_atomic(evidence_path, evidence.model_dump(mode="json"))
        failed_path.unlink(missing_ok=True)
        logger.info(
            "[{} {}] OK: {} report(s) -> {}",
            manifest.ticker,
            manifest.fy,
            len(extraction.reports),
            evidence_path,
        )
        return evidence_path
    except Exception as error:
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


def extract_reports(settings: AppSettings, options: ExtractOptions) -> list[Path]:
    if options.workers < 1:
        raise ValueError("workers must be positive")
    selected = normalize_ticker(options.ticker) if options.ticker else None
    pending: list[tuple[Path, SliceManifest, str]] = []
    currencies: dict[str, str] = {}
    matched = 0
    for path in sorted(settings.report_slices_dir.glob("*/*.slice.json")):
        manifest = SliceManifest.model_validate_json(path.read_text(encoding="utf-8"))
        if (selected and manifest.ticker != selected) or (
            options.fy is not None and manifest.fy != options.fy
        ):
            continue
        matched += 1
        base = _base_path(path)
        evidence = base.with_suffix(".evidence.json")
        if not options.overwrite and _is_current(
            manifest, base.with_suffix(".pdf"), evidence, options.force_vision
        ):
            logger.info("[{} {}] SKIP: current evidence", manifest.ticker, manifest.fy)
            continue
        if manifest.ticker not in currencies:
            currencies[manifest.ticker] = infer_currency(
                settings, manifest.ticker, options.currency
            )
        pending.append((path, manifest, currencies[manifest.ticker]))
    if not matched and (selected or options.fy is not None):
        raise FileNotFoundError("No matching slices; run slice-report first")
    if not pending:
        return []
    resolved = resolve_extract_profile(settings.extract, options.profile, options.model)
    total = len(pending)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=options.workers)
    results: list[Path] = []
    try:
        future_to_meta = {
            pool.submit(
                extract_slice,
                path,
                manifest,
                resolved,
                expected,
                options.force_vision,
                index,
                total,
            ): manifest
            for index, (path, manifest, expected) in enumerate(pending, start=1)
        }
        for done, future in enumerate(concurrent.futures.as_completed(future_to_meta), start=1):
            result = future.result()
            results.append(result)
            manifest = future_to_meta[future]
            logger.info(
                "[{}/{}] [{} {}] Finished: {}",
                done,
                total,
                manifest.ticker,
                manifest.fy,
                result,
            )
    except KeyboardInterrupt:
        pool.shutdown(wait=False, cancel_futures=True)
        raise
    except Exception:
        pool.shutdown()
        raise
    else:
        pool.shutdown()
    return results
