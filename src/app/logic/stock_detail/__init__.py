"""Stock detail logic package."""

from typing import Any

import polars as pl

from src.analysis.valuation_baseline import Metric, reliable_model_references


def get_model_reference(
    baselines: pl.DataFrame,
    ticker: str,
    metric: Metric,
) -> dict[str, Any] | None:
    """Return the current reliable model reference, excluding curated anchors."""
    reference = reliable_model_references(baselines, metric).filter(pl.col("ticker") == ticker)
    return None if reference.is_empty() else reference.row(0, named=True)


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
