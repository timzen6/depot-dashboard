"""Prepare ticker-keyed Screener data before any UI filters or selection.

The latest valuation statuses come from shared baselines; technical indicators
are supplied separately and never depend on EUR conversion.
"""

import polars as pl

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import BASELINE_QUANTILES, reliable_model_references


def prepare_screener_snapshot(
    prices: pl.DataFrame,
    fundamentals: pl.DataFrame,
    metadata: pl.DataFrame,
    fx_engine: FXEngine,
    baselines: pl.DataFrame,
    timing: pl.DataFrame,
) -> pl.DataFrame:
    tickers = metadata.select("ticker")
    # Convert only observations that will be displayed. Retain gaps within the sparkline.
    recent = (
        prices.select(
            "ticker",
            "date",
            "close",
            "currency",
            (
                pl.col("market_cap").cast(pl.Float64)
                if "market_cap" in prices.columns
                else pl.lit(None, dtype=pl.Float64).alias("market_cap")
            ),
        )
        .join(tickers, on="ticker", how="semi")
        .sort(["ticker", "date"])
        .group_by("ticker")
        .tail(30)
        .with_columns(
            pl.when(pl.col("market_cap").is_finite() & (pl.col("market_cap") > 0))
            .then(pl.col("market_cap"))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("market_cap")
        )
        .pipe(
            fx_engine.convert_multiple_to_target,
            ["close", "market_cap"],
            "currency",
            strict=True,
        )
        .with_columns(
            pl.when(pl.col("close_EUR").is_finite() & (pl.col("close_EUR") > 0))
            .then(pl.col("close_EUR"))
            .alias("close_EUR"),
            pl.when(pl.col("market_cap_EUR").is_finite() & (pl.col("market_cap_EUR") > 0))
            .then(pl.col("market_cap_EUR"))
            .alias("market_cap_EUR"),
        )
        .group_by("ticker")
        .agg(
            pl.col("close_EUR").last().alias("close"),
            pl.col("close_EUR_reason").last().alias("close_fx_reason"),
            pl.col("close_EUR").alias("close_30d"),
            pl.col("currency").last().alias("currency"),
            pl.col("market_cap").last().alias("market_cap"),
            pl.col("market_cap_EUR").last().alias("market_cap_EUR"),
        )
    )
    snapshot = (
        metadata.select("ticker", "name", "forward_pe")
        .join(recent, on="ticker", how="left", maintain_order="left")
        .with_columns(
            pl.when(pl.col("close").is_null())
            .then(pl.col("close_fx_reason").fill_null("No valid close price"))
            .alias("close_fx_reason")
        )
    )
    for metric, prefix, status in (
        ("pe_ratio", "pe", "pe_status"),
        ("fcf_yield", "fcf", "fcf_status"),
    ):
        current_eligible = f"{prefix}_current_eligible"
        model_reliable = f"{prefix}_model_reliable"
        snapshot = snapshot.join(
            baselines.filter(pl.col("metric") == metric).select(
                "ticker",
                pl.col("current_value").alias(metric),
                pl.col("status").alias(status),
                pl.col("current_eligible").alias(current_eligible),
                pl.col("model_reliable").alias(model_reliable),
                *(
                    pl.col(quantile).alias(f"{prefix}_{quantile}")
                    for quantile in BASELINE_QUANTILES
                ),
            ),
            on="ticker",
            how="left",
            maintain_order="left",
        ).with_columns(
            pl.col(status).fill_null("neutral"),
            pl.col(current_eligible).fill_null(False),
            pl.col(model_reliable).fill_null(False),
        )
    median_pe = reliable_model_references(baselines, "pe_ratio").select(
        "ticker", pl.col("model_p50").alias("median_pe")
    )
    if timing.is_empty():
        timing = pl.DataFrame(
            schema={"ticker": pl.String, "valuation_rank": pl.Float64, "z_score": pl.Float64}
        )
    return (
        snapshot.join(
            latest_screener_fundamentals(fundamentals),
            on="ticker",
            how="left",
            maintain_order="left",
        )
        .join(
            timing.select("ticker", "valuation_rank", "z_score"),
            on="ticker",
            how="left",
            maintain_order="left",
        )
        .join(median_pe, on="ticker", how="left", maintain_order="left")
        .with_columns((pl.col("fcf_yield") * 100).alias("fcf_yield"))
        .with_columns(
            (pl.col(f"fcf_{quantile}") * 100).alias(f"fcf_{quantile}")
            for quantile in BASELINE_QUANTILES
        )
    )


def latest_screener_fundamentals(fundamentals: pl.DataFrame) -> pl.DataFrame:
    ratios = (
        "roce",
        "ebit_margin",
        "revenue_growth",
        "revenue_growth_5y_avg",
        "total_payout_ratio",
        "cash_conversion_ratio",
        "net_debt_to_ebit",
    )
    if fundamentals.is_empty():
        return pl.DataFrame(schema={"ticker": pl.String, **dict.fromkeys(ratios, pl.Float64)})

    # Use the latest report even when it invalidates a ratio from the previous year.
    return (
        fundamentals.sort(["ticker", "report_date"], nulls_last=False)
        .group_by("ticker")
        .last()
        .with_columns(
            pl.when(pl.col("free_cash_flow").is_finite() & (pl.col("free_cash_flow") > 0))
            .then(pl.col("total_payout_ratio"))
            .alias("total_payout_ratio"),
            pl.when(pl.col("ebit").is_finite() & (pl.col("ebit") > 0))
            .then(pl.col("net_debt") / pl.col("ebit"))
            .alias("net_debt_to_ebit"),
        )
        .select(
            "ticker",
            *(
                pl.when(pl.col(column).is_finite())
                .then(pl.col(column) * (1 if column == "net_debt_to_ebit" else 100))
                .alias(column)
                for column in ratios
            ),
        )
    )
