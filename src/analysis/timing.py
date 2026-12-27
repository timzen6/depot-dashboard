"""Compute technical timing signals on local prices before any FX conversion."""

import polars as pl

TRADING_DAYS_PER_YEAR = 252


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
