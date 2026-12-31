"""Reconcile Bronze evidence and calibrate the updated Silver ledger offline."""

from __future__ import annotations

from typing import TYPE_CHECKING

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
from src.etl.extraction_models import EvidenceFile

if TYPE_CHECKING:
    from pathlib import Path


def build_curated(
    slices_dir: Path,
    curated_dir: Path,
    fundamentals_dir: Path,
    ticker: str | None = None,
    *,
    overwrite: bool = False,
) -> list[tuple[str, CuratedAnnualFile, pl.DataFrame]]:
    tickers = (
        [ticker]
        if ticker
        else sorted({p.parent.name for p in slices_dir.glob("*/*.evidence.json")})
    )
    results = []
    for name in tickers:
        result = build_curated_ticker(
            name, slices_dir, curated_dir, fundamentals_dir, overwrite=overwrite
        )
        if result is not None:
            results.append(result)
    return results


def build_curated_ticker(
    ticker: str,
    slices_dir: Path,
    curated_dir: Path,
    fundamentals_dir: Path,
    *,
    overwrite: bool = False,
) -> tuple[str, CuratedAnnualFile, pl.DataFrame] | None:
    ticker = normalize_ticker(ticker)
    evidence = [
        item
        for path in sorted((slices_dir / ticker).glob("*.evidence.json"))
        if (item := EvidenceFile.load_linked(path)) is not None
    ]
    if not evidence:
        return None
    path = curated_dir / f"{ticker}.json"
    baseline = load_curated_file(path)
    updated = baseline.merge_extracted(ticker, _reconcile(ticker, evidence), overwrite=overwrite)
    provider_path = fundamentals_dir / f"fundamentals_{ticker}.parquet"
    provider = (
        pl.read_parquet(provider_path)
        if provider_path.exists()
        else pl.DataFrame(schema=FINANCIAL_REPORT_SCHEMA)
    )
    calibration = curated_yfinance_calibration(
        provider, curated_reports_frame(ticker, updated.reports)
    )
    if updated != baseline:
        write_curated_file(path, updated)
    return ticker, updated, calibration


def _reconcile(ticker: str, evidence: list[EvidenceFile]) -> dict[int, CuratedAnnualReport]:
    incoming: dict[int, CuratedAnnualReport] = {}
    anchor_years: set[int] = set()
    evidence.sort(key=lambda item: (item.kind != "multi_year_summary", item.fy))
    for item in evidence:
        for report in sorted(item.to_curated_reports(), key=lambda report: report.report_date):
            year = report.report_date.year
            is_anchor = item.fy == year and item.kind == "annual_report"
            prior = incoming.get(year)
            if prior is not None:
                prior.require_same_currency(ticker, report)
                updates = report.model_dump(include=set(CURATED_PRIMITIVES), exclude_none=True)
                if is_anchor or year not in anchor_years:
                    updates["report_date"] = report.report_date
                report = prior.model_copy(update=updates)
            if is_anchor:
                anchor_years.add(year)
            incoming[year] = report
    return incoming
