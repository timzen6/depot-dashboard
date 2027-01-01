"""Stock detail logic package."""

from __future__ import annotations

from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

import polars as pl

from src.analysis.fx import VALUATION_FX_RATE_AGE_DAYS
from src.analysis.valuation_baseline import Metric, reliable_model_references

if TYPE_CHECKING:
    from src.analysis.fx import FXEngine


def get_model_reference(
    baselines: pl.DataFrame,
    ticker: str,
    metric: Metric,
) -> dict[str, Any] | None:
    """Return the current reliable model reference, excluding curated anchors."""
    reference = reliable_model_references(baselines, metric).filter(pl.col("ticker") == ticker)
    return None if reference.is_empty() else reference.row(0, named=True)


def calendar_years_before(value: date, years: int) -> date:
    """Subtract calendar years, mapping leap day to February 28 in non-leap years."""
    try:
        return value.replace(year=value.year - years)
    except ValueError:
        return value.replace(year=value.year - years, day=28)


def resolve_price_history_start(
    selection: str | None,
    sidebar_start: date,
    sidebar_end: date,
    *,
    today: date | None = None,
) -> date | None:
    """Resolve plot-local lookbacks inside the sidebar's hard outer bounds."""
    if selection is None or selection == "Max":
        return None
    if selection in {"3Y", "5Y"}:
        start = calendar_years_before(sidebar_end, int(selection[0]))
    else:
        days = {"1M": 31, "3M": 93, "6M": 186, "YTD": 372}.get(selection)
        if days is None:
            raise ValueError(f"Unknown price history preset: {selection}")
        start = (today or date.today()) - timedelta(days=days)
    return max(start, sidebar_start)


MARKET_CAP_HISTORY_SCHEMA: dict[str, Any] = {
    "date": pl.Date,
    "market_cap": pl.Float64,
    "market_cap_EUR": pl.Float64,
    "market_cap_EUR_reason": pl.String,
}


def prepare_market_cap_history(
    prices: pl.DataFrame,
    fx_engine: FXEngine,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
) -> pl.DataFrame:
    """Project enriched cap estimates to strict EUR while retaining every null gap."""
    required = {"date", "market_cap", "currency"}
    if prices.is_empty() or not required.issubset(prices.columns):
        return pl.DataFrame(schema=MARKET_CAP_HISTORY_SCHEMA)

    selected = prices.select("date", "market_cap", "currency")
    if start_date is not None:
        selected = selected.filter(pl.col("date") >= start_date)
    if end_date is not None:
        selected = selected.filter(pl.col("date") <= end_date)
    selected = selected.filter(pl.col("date").is_not_null())
    if selected.is_empty():
        return pl.DataFrame(schema=MARKET_CAP_HISTORY_SCHEMA)

    valid_cap = (
        pl.col("market_cap").is_not_null()
        & pl.col("market_cap").is_finite()
        & (pl.col("market_cap") > 0)
    )
    masked = selected.with_columns(
        pl.when(valid_cap)
        .then(pl.col("market_cap").cast(pl.Float64))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("market_cap")
    )
    converted = fx_engine.convert_to_target(
        masked,
        "market_cap",
        "currency",
        strict=True,
        max_staleness_days=VALUATION_FX_RATE_AGE_DAYS,
    )
    return converted.select(
        "date",
        "market_cap",
        "market_cap_EUR",
        "market_cap_EUR_reason",
    ).sort("date")


def aggregate_yearly_price_metrics(df_price: pl.DataFrame) -> pl.DataFrame:
    """Aggregate yearly displays without presenting partial FX totals as complete."""
    return (
        df_price.group_by(pl.col("date").dt.year().alias("year"))
        .agg(
            pl.mean("close_EUR").alias("close_EUR"),
            pl.mean("volume").alias("volume"),
            pl.when(
                pl.col("dividend_EUR").is_null().all()
                | pl.col("dividend_EUR_reason").is_not_null().any()
            )
            .then(pl.lit(None, dtype=pl.Float64))
            .otherwise(pl.col("dividend_EUR").sum())
            .alias("dividend_EUR"),
            pl.col("dividend_EUR_reason").drop_nulls().first().alias("dividend_fx_reason"),
            pl.when(pl.col("dividend_EUR_reason").is_not_null().any())
            .then(pl.lit(False))
            .otherwise(pl.col("dividend_EUR").is_null().all())
            .alias("dividend_native_missing"),
            pl.mean("fcf_yield").alias("fcf_yield"),
            pl.mean("dividend_yield").alias("dividend_yield"),
            pl.mean("pe_ratio").alias("pe_ratio"),
            pl.mean("diluted_average_shares").alias("diluted_average_shares"),
        )
        .sort("year")
    )
