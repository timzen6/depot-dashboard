"""Stock detail logic package."""

import polars as pl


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
            pl.mean("fair_value_EUR").alias("fair_value_EUR"),
        )
        .sort("year")
    )
