"""Read market Parquet data and build valuation baselines for research and the dashboard.

The caller supplies the current valuation configuration and controls when to refresh.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING
from uuid import uuid4

import polars as pl
from loguru import logger

from src.analysis.coalescing import coalesce_annual_fundamentals
from src.analysis.metrics import MetricsEngine
from src.analysis.valuation_baseline import CuratedAnchor, ValuationBaselineEngine, empty_baseline
from src.core.company_names import normalize_company_names
from src.core.curated_models import (
    CuratedFileStamp,
    curated_file_stamp,
    load_curated_annual,
)
from src.core.domain_models import FINANCIAL_REPORT_SCHEMA, STOCK_PRICE_SCHEMA

if TYPE_CHECKING:
    from pathlib import Path

    from src.config.landing_page import LandingPageConfig
    from src.config.settings import AppSettings


@dataclass
class MarketDataset:
    """Market frames from one load, with a generation ID for derived caches."""

    prices: pl.DataFrame
    fundamentals: pl.DataFrame
    metadata: pl.DataFrame
    fundamentals_quarterly: pl.DataFrame | None = None
    valuation_baselines: pl.DataFrame = field(default_factory=empty_baseline)
    load_id: str = field(default_factory=lambda: uuid4().hex, init=False)
    curated_stamp: CuratedFileStamp = ()


def _read_parquet_directory(directory: Path) -> pl.DataFrame | None:
    files = sorted(path for path in directory.glob("*.parquet") if path.is_file())
    if not files:
        return None
    frame = pl.concat([pl.read_parquet(path) for path in files], how="diagonal_relaxed")
    logger.info(f"Loaded {frame.height:,} records from {len(files)} files in {directory}")
    return frame


def load_market_dataset(settings: AppSettings, landing_config: LandingPageConfig) -> MarketDataset:
    metadata = pl.read_parquet(settings.metadata_dir / "asset_metadata.parquet").pipe(
        normalize_company_names
    )
    prices = _read_parquet_directory(settings.prices_dir)
    if prices is None:
        logger.warning(f"No price files found in {settings.prices_dir}")
        prices = pl.DataFrame(schema=STOCK_PRICE_SCHEMA)

    annual_path = settings.fundamentals_dir / "annual"
    if not annual_path.exists():
        annual_path = settings.fundamentals_dir
    fundamentals = _read_parquet_directory(annual_path)
    if fundamentals is None:
        logger.warning(f"No fundamental files found in {annual_path}")
        fundamentals = pl.DataFrame(schema=FINANCIAL_REPORT_SCHEMA)

    curated_stamp = curated_file_stamp(settings.curated_dir)
    curated = load_curated_annual(settings.curated_dir)
    fundamentals = coalesce_annual_fundamentals(fundamentals, curated)

    quarterly = None
    try:
        quarterly = _read_parquet_directory(settings.fundamentals_dir / "quarterly")
    except (OSError, pl.exceptions.PolarsError) as error:
        logger.error(f"Error loading quarterly fundamentals: {error}")

    metrics = MetricsEngine()
    if not fundamentals.is_empty():
        fundamentals = metrics.calculate_fundamental_metrics(fundamentals)
    fundamentals = metrics.calculate_growth_metrics(
        fundamentals,
        metric_columns=["revenue", "net_income", "diluted_eps", "basic_eps"],
    )
    if not fundamentals.is_empty() and not prices.is_empty():
        prices = metrics.calculate_valuation_metrics(
            metadata, prices.drop_nulls("close"), fundamentals, quarterly
        )

    baseline_config = landing_config.valuation_baseline
    baselines = ValuationBaselineEngine().calculate(
        prices,
        overrides=_analysis_overrides(landing_config),
        pe_good_quantile=baseline_config.pe_good_quantile,
        pe_fair_quantile=baseline_config.pe_fair_quantile,
        pe_elevated_quantile=baseline_config.pe_elevated_quantile,
        fcf_good_quantile=baseline_config.fcf_good_quantile,
        fcf_fair_quantile=baseline_config.fcf_fair_quantile,
        fcf_elevated_quantile=baseline_config.fcf_elevated_quantile,
    )
    return MarketDataset(
        prices,
        fundamentals,
        metadata,
        quarterly,
        baselines,
        curated_stamp=curated_stamp,
    )


def _analysis_overrides(config: LandingPageConfig) -> dict[str, dict[str, CuratedAnchor]]:
    result: dict[str, dict[str, CuratedAnchor]] = {}
    for ticker, overrides in config.valuation_overrides.items():
        anchors: dict[str, CuratedAnchor] = {}
        if (pe := overrides.pe_ratio) is not None:
            anchors["pe_ratio"] = CuratedAnchor(
                pe.good, pe.fair, pe.rationale, pe.review_date, pe.expiry_date
            )
        if (fcf := overrides.fcf_yield) is not None:
            anchors["fcf_yield"] = CuratedAnchor(
                fcf.good_ratio, fcf.fair_ratio, fcf.rationale, fcf.review_date, fcf.expiry_date
            )
        if anchors:
            result[ticker] = anchors
    return result
