"""Global data loader with caching for Streamlit application.

Handles loading and enriching price and fundamental data for the UI.
Uses Streamlit caching to avoid reloading data on every interaction.
"""

from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

import polars as pl
import streamlit as st
from loguru import logger

from src.analysis.fx import FXEngine
from src.analysis.metrics import MetricsEngine
from src.analysis.portfolio import PortfolioEngine
from src.analysis.valuation_baseline import (
    CuratedAnchor,
    ValuationBaselineEngine,
    empty_baseline,
)
from src.app.logic.entry import calculate_timing_history, summarize_timing
from src.app.logic.screener import prepare_screener_snapshot
from src.config.landing_page import LandingPageConfig, load_landing_page_config
from src.config.models import Portfolio
from src.config.settings import Config, load_config
from src.core.admin_engine import UserPortfolioManager
from src.core.company_names import normalize_company_names
from src.core.domain_models import AssetType


@st.cache_resource
def get_app_config() -> Config:
    """Cached app config, so pages don't need a full GlobalDataLoader just for settings."""
    return load_config()


@dataclass
class DashboardData:
    """Container for dashboard data."""

    prices: pl.DataFrame
    fundamentals: pl.DataFrame
    metadata: pl.DataFrame

    fundamentals_quarterly: pl.DataFrame | None = None
    valuation_baselines: pl.DataFrame = field(default_factory=empty_baseline)
    load_id: str = field(default_factory=lambda: uuid4().hex, init=False)


@st.cache_data(max_entries=4, show_spinner=False)
def load_latest_timing(load_id: str, _data: DashboardData) -> pl.DataFrame:
    """Reuse timing until the enriched data load is refreshed, including manual reloads."""
    return (
        _data.prices.select("ticker", "date", "close")
        .pipe(calculate_timing_history)
        .pipe(summarize_timing)
    )


@st.cache_data(max_entries=4, show_spinner=False)
def load_screener_snapshot(
    load_id: str, _data: DashboardData, _fx_engine: FXEngine
) -> pl.DataFrame:
    """Use the same generation as prices, FX and configured valuation anchors."""
    return prepare_screener_snapshot(
        _data.prices,
        _data.fundamentals,
        _data.metadata.filter(pl.col("asset_type") == AssetType.STOCK.value),
        _fx_engine,
        _data.valuation_baselines,
        load_latest_timing(load_id, _data),
    )


class GlobalDataLoader:
    """Centralized data loader with metric calculation.

    Loads parquet files from production directories and enriches them
    with calculated metrics using the MetricsEngine.
    """

    def __init__(self, config_path: Path = Path("config/config.yaml")) -> None:
        """Initialize with configuration.

        Args:
            config_path: Path to main configuration file
        """
        self.config = load_config(config_path)
        self.metrics_engine = MetricsEngine()
        self.valuation_baseline_engine = ValuationBaselineEngine()
        self.portfolio_manager = UserPortfolioManager(config_path.parent, self.config)

    def load_portfolios(self) -> dict[str, Portfolio]:
        """Load portfolio configurations.

        Returns:
            Dictionary of portfolio name to Portfolio objects
        """
        return self.portfolio_manager.get_all_portfolios()

    def load_data(self) -> DashboardData:
        """Load and enrich price and fundamental data.

        Loads raw parquet files and calculates derived metrics.
        Uses Streamlit caching via helper function to prevent reloads.

        Returns:
            Tuple of (prices, fundamentals) DataFrames with calculated metrics
        """
        raw_data = _load_cached_raw_data(
            self.config.settings.metadata_dir,
            self.config.settings.prices_dir,
            self.config.settings.fundamentals_dir,
        )

        prices, fundamentals = _calculate_metrics(
            metadata=raw_data.metadata,
            prices=raw_data.prices,
            fundamentals=raw_data.fundamentals,
            fundamentals_quarterly=raw_data.fundamentals_quarterly,
            metrics_engine=self.metrics_engine,
        )

        landing_page_config = load_landing_page_config()
        baseline_config = landing_page_config.valuation_baseline
        valuation_baselines = self.valuation_baseline_engine.calculate(
            prices,
            overrides=_analysis_overrides(landing_page_config),
            pe_good_quantile=baseline_config.pe_good_quantile,
            pe_fair_quantile=baseline_config.pe_fair_quantile,
            pe_elevated_quantile=baseline_config.pe_elevated_quantile,
            fcf_good_quantile=baseline_config.fcf_good_quantile,
            fcf_fair_quantile=baseline_config.fcf_fair_quantile,
            fcf_elevated_quantile=baseline_config.fcf_elevated_quantile,
        )

        return DashboardData(
            prices=prices,
            fundamentals=fundamentals,
            metadata=raw_data.metadata,
            fundamentals_quarterly=raw_data.fundamentals_quarterly,
            valuation_baselines=valuation_baselines,
        )


def _analysis_overrides(config: LandingPageConfig) -> dict[str, dict[str, CuratedAnchor]]:
    result: dict[str, dict[str, CuratedAnchor]] = {}
    for ticker, overrides in config.valuation_overrides.items():
        anchors: dict[str, CuratedAnchor] = {}
        if overrides.pe_ratio is not None:
            pe_anchor = overrides.pe_ratio
            anchors["pe_ratio"] = CuratedAnchor(
                good=pe_anchor.good,
                fair=pe_anchor.fair,
                rationale=pe_anchor.rationale,
                review_date=pe_anchor.review_date,
                expiry_date=pe_anchor.expiry_date,
            )
        if overrides.fcf_yield is not None:
            fcf_anchor = overrides.fcf_yield
            anchors["fcf_yield"] = CuratedAnchor(
                good=fcf_anchor.good_ratio,
                fair=fcf_anchor.fair_ratio,
                rationale=fcf_anchor.rationale,
                review_date=fcf_anchor.review_date,
                expiry_date=fcf_anchor.expiry_date,
            )
        if anchors:
            result[ticker] = anchors
    return result


def _calculate_metrics(
    metadata: pl.DataFrame,
    prices: pl.DataFrame,
    fundamentals: pl.DataFrame,
    fundamentals_quarterly: pl.DataFrame | None,
    metrics_engine: MetricsEngine,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Helper to calculate metrics on loaded data.

    Args:
        prices: Raw price DataFrame
        fundamentals: Raw fundamental DataFrame
        metrics_engine: Engine for calculating derived metrics

    Returns:
        Tuple of (prices, fundamentals) DataFrames with calculated metrics
    """
    if not fundamentals.is_empty():
        fundamentals = metrics_engine.calculate_fundamental_metrics(fundamentals)
        fundamentals = metrics_engine.calculate_growth_metrics(
            fundamentals,
            metric_columns=[
                "revenue",
                "net_income",
                "diluted_eps",
                "basic_eps",
            ],
        )

    # Enrich prices with valuation metrics if we have both datasets
    if not prices.is_empty() and not fundamentals.is_empty():
        # there has to be at least a close price for the data to make sense
        prices = prices.drop_nulls(subset=["close"])
        prices = metrics_engine.calculate_valuation_metrics(
            metadata,
            prices,
            fundamentals,
            fundamentals_quarterly,
        )
        logger.info("Calculated valuation metrics for price data")

    return prices, fundamentals


@st.cache_data(ttl=3600, show_spinner="Loading data...")
def _load_cached_raw_data(
    metadata_dir: Path,
    prices_dir: Path,
    fundamentals_dir: Path,
) -> DashboardData:
    """Cached helper to load and enrich data.

    Separated from class to work cleanly with Streamlit's caching decorator.
    Cache expires after 1 hour to allow for data updates.

    Args:
        prices_dir: Directory containing price parquet files
        fundamentals_dir: Directory containing fundamental parquet files

    Returns:
        Tuple of (prices, fundamentals) DataFrames
    """
    logger.info("Loading price and fundamental data from disk")
    # Normalize existing lake data as well as newly validated ingestion records.
    df_metadata = pl.read_parquet(metadata_dir / "asset_metadata.parquet").pipe(
        normalize_company_names
    )

    # Load all price files
    price_files = sorted(prices_dir.glob("*.parquet"))
    if not price_files:
        logger.warning(f"No price files found in {prices_dir}")
        df_prices = pl.DataFrame()
    else:
        df_prices = pl.concat([pl.read_parquet(f) for f in price_files], how="diagonal_relaxed")
        logger.info(f"Loaded {df_prices.height:,} price records from {len(price_files)} files")

    annual_path = fundamentals_dir / "annual"
    if not annual_path.exists():
        annual_path = fundamentals_dir

    # Load all fundamental files
    annual_files = sorted(annual_path.glob("*.parquet"))
    if not annual_files:
        logger.warning(f"No fundamental files found in {annual_path}")
        df_annual = pl.DataFrame()
    else:
        df_annual = pl.concat(
            [pl.read_parquet(f) for f in annual_files],
            how="diagonal_relaxed",
        )
        logger.info(
            f"Loaded {df_annual.height:,} fundamental records from {len(annual_files)} files"
        )

    quarterly_path = fundamentals_dir / "quarterly"
    df_quarterly = None

    if quarterly_path.exists():
        try:
            quarterly_files = sorted(quarterly_path.glob("*.parquet"))
            if quarterly_files:
                df_quarterly = pl.concat(
                    [pl.read_parquet(f) for f in quarterly_files],
                    how="diagonal_relaxed",
                )
                logger.info(
                    f"Loaded {df_quarterly.height:,} quarterly fundamental"
                    f" records from {len(quarterly_files)} files"
                )
        except Exception as e:
            logger.error(f"Error loading quarterly fundamentals: {e}")

    return DashboardData(
        prices=df_prices,
        fundamentals=df_annual,
        metadata=df_metadata,
        fundamentals_quarterly=df_quarterly,
    )


# we need the caching to stabilize the selection
@st.cache_data(ttl=3600, show_spinner="Loading data...")
def load_all_stock_data() -> tuple[DashboardData, dict[str, list[str]], FXEngine]:
    # Load data
    try:
        loader = GlobalDataLoader()
        dashboard_data = loader.load_data()
    except Exception as e:
        st.error(f"Failed to load data: {e}")
        logger.error(f"Data loading error: {e}", exc_info=True)
        raise e
    # Get available tickers
    if dashboard_data.prices.is_empty():
        raise (Exception("No price data available"))

    portfolio_dict_raw = loader.load_portfolios()
    # Selectable tickers per portfolio: only currently open positions (split-aware).
    # The overview keeps the full historical `portfolio.tickers` for performance/PnL.
    portfolio_engine = PortfolioEngine()
    portfolio_dict = {
        p.display_name or name: portfolio_engine.get_open_tickers(p, dashboard_data.prices)
        for name, p in portfolio_dict_raw.items()
    }
    fx_engine = FXEngine(dashboard_data.prices, target_currency="EUR")

    return dashboard_data, portfolio_dict, fx_engine
