"""Logic layer for portfolio overview page.

Handles portfolio performance calculations and KPI aggregation.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from src.app.logic.common import pct_return_expr

if TYPE_CHECKING:
    from src.analysis.fx import FXEngine
    from src.research.dataset import MarketDataset


def get_market_snapshot(
    data: MarketDataset,
    fx_engine: FXEngine,
    tickers: list[str],
) -> pl.DataFrame:
    df_prices = data.prices.filter(pl.col("ticker").is_in(tickers))
    df_fundamentals = data.fundamentals.filter(pl.col("ticker").is_in(tickers))

    df_prices_currency = fx_engine.convert_to_target(
        df_prices, "adj_close", source_currency_col="currency"
    )
    latest_prices = (
        df_prices_currency.sort("date")
        .group_by("ticker")
        .last()
        .rename({"close": "latest_price", "date": "price_date"})
        .with_columns(
            # market cap in billion euros
            (pl.col("adj_close_EUR") * pl.col("diluted_average_shares") / 1_000_000_000).alias(
                "market_cap_b_eur"
            )
        )
    )

    duplicate_columns = [
        col for col in df_fundamentals.columns if col in latest_prices.columns and col != "ticker"
    ]

    latest_fundamentals = (
        df_fundamentals.sort("date")
        .group_by("ticker")
        .last()
        .rename({"date": "fundamentals_date"})
        .drop(duplicate_columns)
    )

    percentage_cols = [
        "fcf_yield",
        "roce",
        "gross_margin",
        "ebit_margin",
        "revenue_growth",
    ]
    percent_transforms = [(pl.col(col) * 100).alias(col) for col in percentage_cols]

    snapshot = (
        latest_prices.join(latest_fundamentals, on="ticker", how="left")
        .select(
            [
                "ticker",
                "data_lag_days",
                "valuation_source",
                "latest_price",
                "market_cap_b_eur",
                "pe_ratio",
                "fcf_yield",
                "roce",
                "gross_margin",
                "ebit_margin",
                "revenue_growth",
                "net_debt_to_ebit",
            ]
        )
        .with_columns(percent_transforms)
    ).join(data.metadata, on="ticker", how="left")

    return snapshot


def prepare_positions_display(df_latest: pl.DataFrame) -> pl.DataFrame:
    """Prepare latest positions for the overview table.

    Adds portfolio weights, drops rows without PnL data and computes the
    total return percentage per position.
    """
    total_value = pl.col("position_value_EUR").sum()
    return (
        df_latest.with_columns(
            pl.when(total_value > 0)
            .then(pl.col("position_value_EUR") / total_value * 100)
            .otherwise(None)
            .alias("weight_pct")
        )
        .sort("position_value_EUR", descending=True)
        # drop only rows without PnL data; keep brand-new positions with PnL == 0
        .filter(pl.col("yoy_absolute_pnl_EUR").is_not_null())
        .with_columns(
            pct_return_expr("total_absolute_pnl_EUR", alias="total_return_pct"),
        )
    )


def position_group_aggregation(
    df_display: pl.DataFrame, group_column: str | pl.Expr
) -> pl.DataFrame:
    """Aggregate positions by group and calculate weights and returns."""
    gr_col = group_column if isinstance(group_column, pl.Expr) else pl.col(group_column)
    total_group_value = pl.col("position_value_EUR").sum()
    return (
        df_display.group_by(gr_col)
        .agg(
            pl.col("position_value_EUR").sum(),
            pl.col("position_dividend_yoy_EUR").sum(),
            pl.col("total_absolute_pnl_EUR").sum(),
            pl.col("yoy_absolute_pnl_EUR").sum(),
        )
        # weight denominator is the total over all groups, so compute before filtering
        .with_columns(
            pl.when(total_group_value > 0)
            .then(pl.col("position_value_EUR") / total_group_value * 100)
            .otherwise(None)
            .alias("weight_pct"),
            pct_return_expr("yoy_absolute_pnl_EUR", alias="yoy_return_pct"),
            pct_return_expr("total_absolute_pnl_EUR", alias="total_return_pct"),
        )
        .filter(pl.col("position_value_EUR") > 100)
        .sort("position_value_EUR", descending=True)
    )
