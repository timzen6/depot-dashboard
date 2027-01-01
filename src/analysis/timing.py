"""Compute and classify timing signals before converting prices to another currency.

The three-year distance rank uses each ticker's own latest session and history.
"""

import math

import polars as pl

TRADING_DAYS_PER_YEAR = 252
VALUATION_CLASSES = (
    (0.10, "💎", "Deep Pullback"),
    (0.30, "💶", "Pullback"),
    (0.70, "⚖️", "Typical Range"),
    (0.90, "⚡", "Extended"),
    (math.inf, "🔥", "Overextended"),
)
TACTICAL_CLASSES = (
    (-2.0, "💎", "Oversold"),
    (-1.0, "💶", "Pullback"),
    (1.0, "⚖️", "Typical Range"),
    (2.0, "⚡", "Extended"),
    (math.inf, "🔥", "Overbought"),
)


def calculate_timing_history(df_prices: pl.DataFrame) -> pl.DataFrame:
    close = pl.col("timing_close")
    return (
        df_prices.filter(pl.col("date").is_not_null())
        .sort(["ticker", "date"])
        .with_columns(
            pl.when(pl.col("close").is_finite() & (pl.col("close") > 0))
            .then(pl.col("close"))
            .alias("timing_close")
        )
        .with_columns(
            close.rolling_mean(50).over("ticker").alias("sma_50"),
            close.rolling_std(50).over("ticker").alias("std_50"),
            close.rolling_mean(200).over("ticker").alias("sma_200"),
            (close / close.shift(1) - 1).over("ticker").alias("daily_return"),
        )
        .with_columns(
            pl.when(pl.col("std_50") > 0)
            .then((close - pl.col("sma_50")) / pl.col("std_50"))
            .alias("z_score"),
            ((close / pl.col("sma_200") - 1) * 100).alias("dist_200_pct"),
            (
                (pl.col("daily_return").rolling_std(window_size=200).over("ticker"))
                * (TRADING_DAYS_PER_YEAR**0.5)
                * 100
            ).alias("vola_annual_pct"),
        )
        .with_columns(
            pl.when(pl.col(column).is_finite()).then(pl.col(column)).alias(column)
            for column in ("z_score", "dist_200_pct", "vola_annual_pct", "sma_50", "sma_200")
        )
        .drop("timing_close")
    )


def summarize_timing(df_data: pl.DataFrame) -> pl.DataFrame:
    """Anchor the three-year window to each ticker's latest session, regardless of filters."""
    df_window = df_data.filter(
        pl.col("date") >= pl.col("date").max().over("ticker").dt.offset_by("-3y")
    ).sort(["ticker", "date"])

    distance = pl.col("dist_200_pct")
    z_score = pl.col("z_score")
    price = pl.col("close")
    return (
        df_window.group_by("ticker")
        .agg(
            pl.when(z_score.last().is_finite()).then(z_score.last()).alias("z_score"),
            distance.last().alias("trend_dist"),
            pl.col("vola_annual_pct").last(),
            pl.when(price.last().is_finite() & (price.last() > 0))
            .then(price.last())
            .alias("native_price"),
            distance.quantile(0.10).alias("p10_dist"),
            distance.quantile(0.90).alias("p90_dist"),
            pl.when((distance.count() >= 100) & (distance.min() < distance.max()))
            .then((distance < distance.last()).mean())
            .alias("valuation_rank"),
            price.filter(price.is_finite() & (price > 0)).max().alias("all_time_high"),
        )
        .with_columns(
            ((1 - pl.col("native_price") / pl.col("all_time_high")) * 100).alias("draw_down_pct")
        )
    )


def classify_percentile(rank: float | None) -> str:
    if rank is None or not math.isfinite(rank):
        return "— Unavailable"
    return next(f"{icon} {label}" for limit, icon, label in VALUATION_CLASSES if rank < limit)


def classify_z_score(z_score: float | None) -> str:
    if z_score is None or not math.isfinite(z_score):
        return "— Unavailable"
    return next(
        f"{icon} {label}"
        for limit, icon, label in TACTICAL_CLASSES
        if z_score < limit or z_score == limit < 0
    )
