"""Screener snapshots powered by shared model valuation references."""

import polars as pl

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import empty_baseline, reliable_model_references


def prepare_screener_snapshot(
    df_prices: pl.DataFrame,
    df_fundamentals: pl.DataFrame,
    df_metadata: pl.DataFrame,
    fx_engine: FXEngine,
    selected_tickers: list[str],
    valuation_baselines: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Prepare a snapshot without mechanical fair value or daily-sample reference levels."""
    if not selected_tickers:
        return pl.DataFrame()

    baselines = valuation_baselines if valuation_baselines is not None else empty_baseline()
    if "info" not in df_metadata.columns:
        df_metadata = df_metadata.with_columns(
            (pl.col("country") + " " + pl.col("sector")).alias("info")
        )

    df_fundamentals_latest = (
        df_fundamentals.sort(["ticker", "report_date"])
        .group_by("ticker")
        .agg(
            pl.last("roce").alias("roce"),
            pl.last("ebit_margin").alias("ebit_margin"),
            pl.last("net_debt_to_ebit").alias("net_debt_to_ebit"),
            pl.last("revenue_growth").alias("revenue_growth"),
            # pl.last (not drop_nulls().last()) so a negative-FCF / negative-NI latest
            # year shows blank instead of silently carrying a stale ratio forward.
            pl.last("total_payout_ratio").alias("total_payout_ratio"),
            pl.last("cash_conversion_ratio").alias("cash_conversion_ratio"),
        )
    )

    pe_references = reliable_model_references(baselines, "pe_ratio").select(
        "ticker",
        pl.col("model_p50").alias("median_pe"),
        pl.col("as_of_date").alias("pe_reference_date"),
    )
    fcf_references = reliable_model_references(baselines, "fcf_yield").select(
        "ticker",
        pl.col("model_p50").alias("median_fcf_yield"),
        pl.col("as_of_date").alias("fcf_reference_date"),
    )

    return (
        df_prices.filter(pl.col("ticker").is_in(selected_tickers))
        .pipe(
            lambda df: fx_engine.convert_multiple_to_target(
                df,
                amount_cols=["close"],
                source_currency_col="currency",
                strict=True,
            )
        )
        .sort(["ticker", "date"])
        .with_columns(
            (pl.col("pe_ratio").rank("average") / pl.col("pe_ratio").count())
            .over("ticker")
            .alias("pe_rank")
        )
        .group_by("ticker")
        .agg(
            pl.last("close_EUR").alias("close"),
            pl.last("close_EUR_reason").alias("close_fx_reason"),
            pl.last("dividend_yield").alias("dividend_yield"),
            pl.last("fcf_yield").alias("fcf_yield"),
            pl.last("currency").alias("currency"),
            pl.last("pe_ratio").alias("pe_ratio"),
            pl.last("pe_rank").alias("pe_rank"),
            pl.last("data_lag_days").alias("data_lag_days"),
            pl.tail("close_EUR", 30).alias("close_30d"),
            pl.last("peg_ratio").alias("peg_ratio"),
            pl.last("pegy_ratio").alias("pegy_ratio"),
        )
        .join(df_fundamentals_latest, on="ticker", how="left")
        .join(pe_references, on="ticker", how="left")
        .join(fcf_references, on="ticker", how="left")
        .join(
            df_metadata.select(["ticker", "name", "info", "forward_pe"]),
            on="ticker",
            how="left",
        )
    )
