"""Cached read boundary shared by the dashboard pages.

Landing YAML is read before the cache lookup so edits refresh every consumer together.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import streamlit as st
from loguru import logger

from src.analysis.fx import FXEngine
from src.analysis.portfolio import PortfolioEngine
from src.analysis.timing import calculate_timing_history, summarize_timing
from src.app.logic.screener import prepare_screener_snapshot
from src.config.landing_page import LandingPageConfig, load_landing_page_config
from src.config.settings import load_config
from src.core.curated_models import CuratedFileStamp, curated_file_stamp
from src.core.domain_models import AssetType
from src.core.portfolio_reader import PortfolioReader
from src.research.dataset import load_market_dataset

if TYPE_CHECKING:
    from src.config.models import Portfolio
    from src.config.settings import Config
    from src.research.dataset import MarketDataset


@dataclass
class PreparedDashboard:
    config: Config
    landing_config: LandingPageConfig
    data: MarketDataset
    portfolios: dict[str, Portfolio]
    open_tickers: dict[str, list[str]]
    fx_engine: FXEngine

    @property
    def portfolio_tickers(self) -> dict[str, list[str]]:
        """Key sidebar filter options by their displayed portfolio labels."""
        return {p.ui_name: self.open_tickers[name] for name, p in self.portfolios.items()}


def load_dashboard_data(config_path: Path = Path("config/config.yaml")) -> PreparedDashboard:
    try:
        landing_config = load_landing_page_config(config_path.with_name("landing_page.yaml"))
        config = load_config(config_path)
        curated_stamp = curated_file_stamp(config.settings.curated_dir)
        return _load_cached_dashboard(config_path, landing_config, curated_stamp)
    except Exception as error:
        st.error(f"Failed to load data: {error}")
        logger.exception("Dashboard data loading failed")
        raise


def clear_dashboard_data() -> None:
    _load_cached_dashboard.clear()


@st.cache_data(
    ttl=3600,
    max_entries=4,
    show_spinner="Loading data...",
    hash_funcs={LandingPageConfig: LandingPageConfig.model_dump_json},
)
def _load_cached_dashboard(
    config_path: Path,
    landing_config: LandingPageConfig,
    curated_stamp: CuratedFileStamp,
) -> PreparedDashboard:
    config = load_config(config_path)
    data = load_market_dataset(config.settings, landing_config)
    if data.prices.is_empty():
        raise ValueError("No price data available")

    portfolios = PortfolioReader(config_path.parent, config).get_all_portfolios()
    engine = PortfolioEngine()
    open_tickers = {name: engine.get_open_tickers(p, data.prices) for name, p in portfolios.items()}
    return PreparedDashboard(
        config, landing_config, data, portfolios, open_tickers, FXEngine(data.prices)
    )


@st.cache_data(max_entries=4, show_spinner=False)
def load_latest_timing(load_id: str, _data: MarketDataset) -> pl.DataFrame:
    """Reuse timing until the enriched data load is refreshed, including manual reloads."""
    return (
        _data.prices.select("ticker", "date", "close")
        .pipe(calculate_timing_history)
        .pipe(summarize_timing)
    )


@st.cache_data(max_entries=4, show_spinner=False)
def load_screener_snapshot(
    load_id: str, _data: MarketDataset, _fx_engine: FXEngine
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
