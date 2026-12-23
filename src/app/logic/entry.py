import math

import polars as pl
from dateutil.relativedelta import relativedelta

from src.analysis.fx import FXEngine

TRADING_DAYS_PER_YEAR = 252


def calculate_volatility_metrics(
    df_prices: pl.DataFrame,
    window_days: int,
    selected_tickers: list[str],
) -> pl.DataFrame:
    """Calculate volatility-related metrics for entry analysis."""
    selected_price_data = (
        df_prices.filter(pl.col("ticker").is_in(selected_tickers))
        .sort(["ticker", "date"])
        # 1. Basics
        .with_columns(
            [
                # tactical indicators for Z-Score and entry limits
                pl.col("close").rolling_mean(50).over("ticker").alias("sma_50"),
                pl.col("close").rolling_std(50).over("ticker").alias("std_50"),
                # structural info to understand the stock and its business
                pl.col("close").rolling_mean(200).over("ticker").alias("sma_200"),
                pl.col("close").rolling_std(200).over("ticker").alias("std_200"),
                pl.col("close").pct_change().over("ticker").alias("daily_return"),
            ]
        )
        # 2. Derived Metrics
        .with_columns(
            # Tactical Z-Score
            ((pl.col("close") - pl.col("sma_50")) / pl.col("std_50")).alias("z_score"),
            # Strategic Distance to 200d SMA %
            (((pl.col("close") / pl.col("sma_200")) - 1) * 100).alias("dist_200_pct"),
            # Annualized Volatility %
            (
                (pl.col("daily_return").rolling_std(window_size=200).over("ticker"))
                * (TRADING_DAYS_PER_YEAR**0.5)
                * 100
            ).alias("vola_annual_pct"),
        )
        # 3. Limit Calculator Logic (Future Lows)
        .with_columns(
            pl.col("low")
            .rolling_min(window_size=window_days)
            .shift(-window_days)
            .over("ticker")
            .alias("future_min_low")
        )
        # 4. Max Discount Calculation
        .with_columns(
            ((pl.col("close") - pl.col("future_min_low")) / pl.col("close") * 100).alias(
                "max_possible_discount_pct"
            )
        )
    )
    return selected_price_data


def prepare_latest_price_display(
    df_prices: pl.DataFrame,
    fx_engine: FXEngine,
    show_in_eur: bool,
) -> pl.DataFrame:
    """Prepare latest selector prices without masking strict EUR failures."""
    latest = df_prices.sort(["ticker", "date"]).group_by("ticker").last()
    converted = fx_engine.convert_to_target(latest, "close", "currency", strict=True)
    price = pl.col("close_EUR") if show_in_eur else pl.col("close")
    currency = pl.lit("EUR") if show_in_eur else pl.col("currency")
    reason = pl.col("close_EUR_reason") if show_in_eur else pl.lit(None, dtype=pl.String)
    return converted.with_columns(
        price.alias("display_price"),
        currency.alias("display_currency"),
        reason.alias("price_fx_reason"),
    ).select("ticker", "display_price", "display_currency", "price_fx_reason")


def calculate_ticker_status(
    df_data: pl.DataFrame,
    selected_tickers: list[str],
    show_in_eur: bool = True,
) -> tuple[pl.DataFrame, dict[str, tuple[float | None, float | None]]]:
    max_date = df_data.select(pl.col("date").max()).item()
    if max_date is None:
        return pl.DataFrame(), {ticker: (None, None) for ticker in selected_tickers}
    date_3y_ago = max_date - relativedelta(years=3)

    # Ensure data is sorted by ticker and date
    df_window = df_data.filter(
        pl.col("ticker").is_in(selected_tickers) & (pl.col("date") >= date_3y_ago)
    ).sort(["ticker", "date"])

    aggregations = [
        # Current Values; technical signals always remain on local prices.
        pl.col("z_score").last().alias("z_score"),
        pl.col("dist_200_pct").last().alias("trend_dist"),
        pl.col("vola_annual_pct").last().alias("vola_annual_pct"),
        pl.col("close").last().alias("native_price"),
        pl.col("currency").last().alias("native_currency"),
        # Historical Context
        pl.col("dist_200_pct").quantile(0.10).alias("p10_dist"),
        pl.col("dist_200_pct").quantile(0.90).alias("p90_dist"),
        pl.len().alias("data_points"),
        # Percentile Rank Calculation
        ((pl.col("dist_200_pct") < pl.col("dist_200_pct").last()).mean().alias("valuation_rank")),
        pl.col("close").max().alias("all_time_high"),
    ]
    has_eur_prices = "close_EUR" in df_window.columns
    has_eur_reason = "close_EUR_reason" in df_window.columns
    if has_eur_prices:
        aggregations.append(pl.col("close_EUR").last().alias("eur_price"))
    if has_eur_reason:
        aggregations.append(pl.col("close_EUR_reason").last().alias("eur_price_reason"))

    df_result = (
        df_window.group_by("ticker")
        .agg(aggregations)
        .with_columns(
            (
                (pl.col("all_time_high") - pl.col("native_price")) / pl.col("all_time_high") * 100
            ).alias("draw_down_pct")
        )
    )
    if show_in_eur:
        display_price = pl.col("eur_price") if has_eur_prices else pl.lit(None, dtype=pl.Float64)
        display_currency = pl.lit("EUR")
        display_reason = (
            pl.col("eur_price_reason")
            if has_eur_reason
            else pl.lit("missing strict EUR conversion")
        )
    else:
        display_price = pl.col("native_price")
        display_currency = pl.col("native_currency")
        display_reason = pl.lit(None, dtype=pl.String)

    df_final = df_result.with_columns(
        pl.when(pl.col("data_points") >= 100)
        .then(pl.col("valuation_rank"))
        .otherwise(None)
        .alias("valuation_rank"),
        display_price.alias("price"),
        display_currency.alias("price_currency"),
        display_reason.alias("price_fx_reason"),
    )
    corridor_rows = (
        df_final.filter(pl.col("data_points") > 100)
        .select("ticker", "p10_dist", "p90_dist")
        .to_dicts()
    )

    ticker_corridors = {row["ticker"]: (row["p10_dist"], row["p90_dist"]) for row in corridor_rows}

    # Fill missing tickers with (None, None) to match original contract
    for t in selected_tickers:
        if t not in ticker_corridors:
            ticker_corridors[t] = (None, None)

    return df_final, ticker_corridors


def format_price(price: float | None, currency_sym: str) -> str:
    if price is None or not math.isfinite(price):
        return "N/A"
    return f"{price:.2f} {currency_sym}"


def format_limit(price: float | None, pct: float | None, currency_sym: str) -> str:
    if price is None or pct is None or not math.isfinite(price) or not math.isfinite(pct):
        return "N/A"
    limit_val = price * (1 - pct / 100)
    return f"{limit_val:.2f} {currency_sym} (-{pct:.1f}%)"


def calculate_limit_recommendation_data(
    selected_price_data: pl.DataFrame,
    df_status: pl.DataFrame,
    selected_tickers: list[str],
    show_in_eur: bool = True,
) -> pl.DataFrame:
    if selected_price_data.is_empty() or df_status.is_empty():
        return pl.DataFrame()

    limit_data = []

    df_latest = (
        selected_price_data.sort(["ticker", "date"])
        .group_by("ticker")
        .last()
        .join(df_status.select(["ticker", "valuation_rank"]), on="ticker", how="left")
    )
    for ticker in selected_tickers:
        df_t = selected_price_data.filter(pl.col("ticker") == ticker).drop_nulls(
            subset=["max_possible_discount_pct"]
        )

        if df_t.height < 50:
            continue

        # Quantiles
        pct_safe = df_t.select(pl.col("max_possible_discount_pct").quantile(0.10)).item()
        pct_balanced = df_t.select(pl.col("max_possible_discount_pct").quantile(0.50)).item()
        pct_aggressive = df_t.select(pl.col("max_possible_discount_pct").quantile(0.75)).item()

        # Current Prices: only monetary displays change; discounts stay local.
        curr_row = df_latest.filter(pl.col("ticker") == ticker)
        fx_reason = None
        if show_in_eur and "close_EUR" in curr_row.columns:
            base_price = curr_row["close_EUR"].item()
            sma_50 = curr_row["sma_50_EUR"].item()
            sma_200 = curr_row["sma_200_EUR"].item()
            currency_sym = "EUR"
            if "close_EUR_reason" in curr_row.columns:
                fx_reason = curr_row["close_EUR_reason"].item()
        elif show_in_eur:
            base_price = None
            sma_50 = None
            sma_200 = None
            currency_sym = "EUR"
            fx_reason = "missing strict EUR conversion"
        else:
            base_price = curr_row["close"].item()
            sma_50 = curr_row["sma_50"].item()
            sma_200 = curr_row["sma_200"].item()
            currency_sym = curr_row["currency"].item() or "N/A"

        curr_rank = curr_row["valuation_rank"].item()  # für Coloring
        curr_zscore = curr_row["z_score"].item()

        limit_data.append(
            {
                "ticker": ticker,
                "current": format_price(base_price, currency_sym),
                "valuation_rank": curr_rank,
                "sma_200": format_price(sma_200, currency_sym),
                "z_score": curr_zscore,
                "sma_50": format_price(sma_50, currency_sym),
                "safe": format_limit(base_price, pct_safe, currency_sym),
                "balanced": format_limit(base_price, pct_balanced, currency_sym),
                "aggressive": format_limit(base_price, pct_aggressive, currency_sym),
                "fx_reason": fx_reason,
            }
        )
    if not limit_data:
        return pl.DataFrame()
    return pl.DataFrame(limit_data).with_columns(pl.col("fx_reason").cast(pl.String))
