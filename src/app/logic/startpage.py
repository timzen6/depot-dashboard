"""Pure Startpage portfolio and configured-priority watchlist projections.

The watchlist uses the shared valuation baseline as its source of truth and strict
EUR conversion for prices. Missing prices, baselines, or ineligible metrics remain
visible with neutral status rather than disappearing or inheriting a favorable signal.
"""

import polars as pl
from loguru import logger

from src.analysis.fx import FXEngine
from src.analysis.portfolio import PortfolioEngine
from src.analysis.valuation_baseline import Metric
from src.app.logic.common import COUNTRY_REGION_MAP
from src.app.logic.data_loader import DashboardData
from src.app.logic.etf import calculate_etf_weighted_exposure
from src.app.logic.portfolio import get_portfolio_kpis, get_portfolio_performance
from src.config.models import Portfolio
from src.core.domain_models import AssetType
from src.core.etf_loader import ETFLoader

_BASELINE_COLUMNS = (
    "good",
    "fair",
    "anchor_source",
    "status",
    "diagnostic_flags",
    "model_good",
    "model_fair",
    "curated_good",
    "curated_fair",
    "curated_rationale",
    "curated_review_date",
    "curated_expiry_date",
    "current_source",
    "current_data_lag_days",
    "p20",
    "p35",
    "p50",
    "p65",
    "p80",
    "observation_count",
    "report_count",
    "first_observation_date",
    "last_observation_date",
)


def _baseline_projection(
    baselines: pl.DataFrame,
    metric: Metric,
    prefix: str,
) -> pl.DataFrame:
    return baselines.filter(pl.col("metric") == metric).select(
        "ticker",
        pl.col("current_value").alias(metric),
        *[pl.col(column).alias(f"{prefix}_{column}") for column in _BASELINE_COLUMNS],
    )


def prepare_startpage_watchlist(
    data: DashboardData,
    fx_engine: FXEngine,
    selected_tickers: list[str],
) -> pl.DataFrame:
    """Return one row per configured ticker, preserving priority and data gaps."""
    if not selected_tickers:
        return pl.DataFrame()

    priorities = pl.DataFrame({"ticker": selected_tickers}).with_row_index("priority", offset=1)
    latest_prices = (
        data.prices.filter(pl.col("ticker").is_in(selected_tickers))
        .sort(["ticker", "date"])
        .group_by("ticker")
        .last()
        .select("ticker", "date", "close", "currency")
        .pipe(
            lambda df: fx_engine.convert_to_target(
                df,
                "close",
                "currency",
                strict=True,
            )
        )
        .select(
            "ticker",
            pl.col("date").alias("price_date"),
            pl.col("close_EUR").alias("price_eur"),
            pl.col("close_EUR_reason").alias("price_fx_reason"),
        )
    )
    names = data.metadata.select(
        "ticker",
        pl.coalesce(pl.col("display_name"), pl.col("short_name"), pl.col("name")).alias("name"),
    )

    return (
        priorities.join(names, on="ticker", how="left")
        .join(latest_prices, on="ticker", how="left")
        .join(
            _baseline_projection(data.valuation_baselines, "pe_ratio", "pe"),
            on="ticker",
            how="left",
        )
        .join(
            _baseline_projection(data.valuation_baselines, "fcf_yield", "fcf"),
            on="ticker",
            how="left",
        )
        .with_columns(
            pl.coalesce(pl.col("name"), pl.col("ticker")).alias("name"),
            pl.col("pe_status").fill_null("neutral").alias("pe_status"),
            pl.col("fcf_status").fill_null("neutral").alias("fcf_status"),
            pl.col("pe_anchor_source").fill_null("none").alias("pe_anchor_source"),
            pl.col("fcf_anchor_source").fill_null("none").alias("fcf_anchor_source"),
            pl.when(pl.col("pe_diagnostic_flags").is_null())
            .then(pl.concat_list(pl.lit("missing_valuation_baseline")))
            .otherwise(pl.col("pe_diagnostic_flags"))
            .alias("pe_diagnostic_flags"),
            pl.when(pl.col("fcf_diagnostic_flags").is_null())
            .then(pl.concat_list(pl.lit("missing_valuation_baseline")))
            .otherwise(pl.col("fcf_diagnostic_flags"))
            .alias("fcf_diagnostic_flags"),
            pl.when(pl.col("price_date").is_null() & pl.col("price_fx_reason").is_null())
            .then(pl.lit("missing price data"))
            .otherwise(pl.col("price_fx_reason"))
            .alias("price_diagnostic"),
        )
        .sort("priority")
    )


def calculate_multiple_portfolio_metrics(
    data: DashboardData,
    portfolios: list[Portfolio],
    fx_engine: FXEngine,
    portfolio_engine: PortfolioEngine,
    etf_loader: ETFLoader,
) -> pl.DataFrame:
    portfolio_data = []

    for portfolio in portfolios:
        try:
            df_history = get_portfolio_performance(
                portfolio, data.prices, fx_engine, portfolio_engine
            )
            kpis = get_portfolio_kpis(df_history)
            df_latest = (
                df_history.sort(["ticker", "date"])
                .group_by("ticker")
                .last()
                .join(data.metadata, on="ticker", how="left")
            )
            stock_percentage = (
                df_latest.filter(pl.col("asset_type") == AssetType.STOCK)
                .select(pl.col("position_value_EUR"))
                .sum()
                .item()
                / df_latest.select(pl.col("position_value_EUR")).sum().item()
                * 100
            )
            if df_latest.filter(pl.col("asset_type") == AssetType.ETF).height > 0:
                etf_countries = (
                    calculate_etf_weighted_exposure(df_latest, etf_loader.get_all_countries())
                    .drop("weight", "position_value_EUR", "country")
                    .rename(
                        {
                            "weighted_value_EUR": "position_value_EUR",
                            "category": "country",
                        }
                    )
                    .select(["ticker", "country", "position_value_EUR", "asset_type"])
                )
            else:
                etf_countries = pl.DataFrame(
                    {
                        "ticker": [],
                        "country": [],
                        "position_value_EUR": [],
                        "asset_type": [],
                    }
                )
            stock_countries = df_latest.filter(pl.col("asset_type") == AssetType.STOCK).select(
                ["ticker", "country", "position_value_EUR", "asset_type"]
            )
            df_country = (
                pl.concat(
                    [
                        stock_countries,
                        etf_countries,
                    ]
                )
                .with_columns(pl.col("country").replace(COUNTRY_REGION_MAP).alias("region"))
                .group_by("region")
                .agg(pl.col("position_value_EUR").sum())
                .sort("position_value_EUR", descending=True)
                .with_columns(
                    (pl.col("position_value_EUR") / pl.col("position_value_EUR").sum() * 100).alias(
                        "relative"
                    )
                )
            )
            usa_percentage = (
                df_country.filter(pl.col("region") == "USA").select(pl.col("relative")).item()
            )
            europe_percentage = (
                df_country.filter(pl.col("region") == "Europe").select(pl.col("relative")).item()
            )
            portfolio_data.append(
                {
                    "portfolio_name": portfolio.display_name,
                    "current": kpis.current_value,
                    "current_yoy_dividend": kpis.current_yoy_dividend_value,
                    "latest": kpis.latest_date,
                    "yoy_return": kpis.yoy_return_pct,
                    "usa_percentage": usa_percentage,
                    "europe_percentage": europe_percentage,
                    "stock_percentage": stock_percentage,
                }
            )
        except Exception as e:
            logger.error(
                f"Error calculating metrics for portfolio '{portfolio.display_name}': {e}. "
                "Skipping."
            )
            continue

    df_portfolio = pl.DataFrame(portfolio_data)
    return df_portfolio
