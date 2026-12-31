"""Offline validation and deterministic Silver materialization from Bronze evidence."""

import logging
import re
from collections.abc import Iterator
from pathlib import Path

import polars as pl

from src.analysis.coalescing import curated_yfinance_calibration
from src.core.curated_models import (
    CURATED_PRIMITIVES,
    CuratedAnnualFile,
    CuratedAnnualReport,
    curated_reports_frame,
    load_curated_file,
    normalize_ticker,
    write_curated_file,
)
from src.core.domain_models import FINANCIAL_REPORT_SCHEMA
from src.core.report_extraction_models import (
    EvidenceCell,
    EvidenceFile,
    ReportExtraction,
    SliceLink,
)

logger = logging.getLogger(__name__)
OUTFLOWS = {"capital_expenditure", "cash_dividends_paid", "repurchase_of_capital_stock"}


def _cells(report: ReportExtraction) -> Iterator[tuple[str, list[EvidenceCell]]]:
    for name in CURATED_PRIMITIVES:
        raw = getattr(report, name)
        yield name, raw if isinstance(raw, list) else ([raw] if raw is not None else [])


def _values(report: ReportExtraction, evidence: EvidenceFile) -> dict[str, float | None]:
    values: dict[str, float | None] = {}
    pages = set(evidence.page_map.values())
    for name, cells in _cells(report):
        total = 0.0
        for cell in cells:
            label = cell.raw_label
            if name == "capital_expenditure" and re.search(r"\bacquisition", label, re.I):
                raise ValueError(f"{name}: acquisitions are not capital expenditure")
            if cell.original_page not in pages:
                raise ValueError(f"{name}: page {cell.original_page} is outside the slice")
            currency_match = cell.column_currency == report.currency or (
                name == "diluted_average_shares" and cell.column_currency == "SHARES"
            )
            if not currency_match or report.currency != evidence.expected_currency:
                raise ValueError(f"{name}: statement/column currency mismatch")
            if name == "ebit" and re.search(
                r"\b(core|adjusted|underlying|non[- ]gaap)\b", label, re.I
            ):
                raise ValueError(f"{name}: non-GAAP metric {label!r}")
            if re.search(r"\b(standalone|non[- ]consolidated|parent company only)\b", label, re.I):
                raise ValueError(f"{name}: standalone statement {label!r}")
            if name in {"net_income", "cash_dividends_paid"} and re.search(
                r"\b(non[- ]controlling|minority interests?|nci)\b", label, re.I
            ):
                raise ValueError(f"{name}: non-controlling interest {label!r}")
            multiplier = cell.unit_multiplier_override or report.unit_multiplier
            total += cell.reported_number * multiplier * cell.table_sign
        if cells and name in OUTFLOWS and total >= 0:
            raise ValueError(f"{name}: outflow must be negative")
        if cells and name == "total_debt" and total < 0:
            raise ValueError(f"{name}: gross debt must not be negative")
        values[name] = total if cells else None
    return values


def _load_evidence(path: Path) -> EvidenceFile | None:
    manifest_path = path.with_name(path.name.replace(".evidence.json", ".slice.json"))
    if not manifest_path.exists():
        return None
    link = SliceLink.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    evidence = EvidenceFile.model_validate_json(path.read_text(encoding="utf-8"))
    fields = {"ticker", "fy", "kind", "slice_sha256", "page_map"}
    if link.model_dump() != evidence.model_dump(include=fields):
        raise ValueError(f"Stale evidence for {path}; rerun extract-report")
    return evidence


def build_curated_ticker(
    ticker: str, slices_dir: Path, curated_dir: Path, fundamentals_dir: Path
) -> tuple[str, CuratedAnnualFile, pl.DataFrame] | None:
    """Rebuild one ticker solely from current, linked evidence artifacts."""
    ticker = normalize_ticker(ticker)
    loaded = [
        evidence
        for path in sorted((slices_dir / ticker).glob("*.evidence.json"))
        if (evidence := _load_evidence(path)) is not None
    ]
    if not loaded:
        return None
    loaded.sort(key=lambda item: (item.kind != "multi_year_summary", item.fy))
    curated_path = curated_dir / f"{ticker}.json"
    previous = load_curated_file(curated_path)
    promoted = {report.report_date.year: report for report in previous.reports if report.verified}
    merged: dict[int, CuratedAnnualReport] = {}
    for evidence in loaded:
        for report in sorted(evidence.extraction.reports, key=lambda item: item.report_date):
            if report.revenue is None and report.total_assets is None:
                continue
            try:
                values = _values(report, evidence)
            except ValueError as error:
                logger.warning("SKIP %s FY%s: %s", ticker, report.report_date.year, error)
                continue
            year = report.report_date.year
            old = merged.get(year)
            if old:
                values = {
                    name: values[name] if values[name] is not None else getattr(old, name)
                    for name in CURATED_PRIMITIVES
                }
            candidate = CuratedAnnualReport(
                report_date=report.report_date,
                currency=report.currency,
                verified=False,
                available_from=report.available_from or (old.available_from if old else None),
                **values,
            )
            prior = promoted.get(year)
            if (
                prior
                and prior.currency == candidate.currency
                and all(
                    getattr(prior, name) == getattr(candidate, name) for name in CURATED_PRIMITIVES
                )
            ):
                candidate = candidate.model_copy(update={"verified": True})
            merged[year] = candidate
    updated = CuratedAnnualFile(reports=sorted(merged.values(), key=lambda item: item.report_date))
    write_curated_file(curated_path, updated)
    provider_path = fundamentals_dir / f"fundamentals_{ticker}.parquet"
    provider = (
        pl.read_parquet(provider_path)
        if provider_path.exists()
        else pl.DataFrame(schema=FINANCIAL_REPORT_SCHEMA)
    )
    calibration = curated_yfinance_calibration(
        provider, curated_reports_frame(ticker, updated.reports)
    )
    return ticker, updated, calibration


def build_curated(
    slices_dir: Path, curated_dir: Path, fundamentals_dir: Path, ticker: str | None = None
) -> list[tuple[str, CuratedAnnualFile, pl.DataFrame]]:
    if ticker:
        tickers = [normalize_ticker(ticker)]
    elif slices_dir.exists():
        tickers = sorted(path.name for path in slices_dir.iterdir() if path.is_dir())
    else:
        tickers = []
    results = []
    for name in tickers:
        result = build_curated_ticker(name, slices_dir, curated_dir, fundamentals_dir)
        if result is not None:
            results.append(result)
    return results
