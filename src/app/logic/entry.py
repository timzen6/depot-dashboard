"""Local-price timing shared by Entry and the Screener.

Monetary display and historical limit calculations are separate from timing.
"""

import math

import polars as pl

from src.analysis.fx import FXEngine

TRADING_DAYS_PER_YEAR = 252


def calculate_volatility_metrics(
    df_prices: pl.DataFrame,
    window_days: int,
    selected_tickers: list[str],
) -> pl.DataFrame:
    """Add historical limit discounts to the shared timing series."""
    return (
        calculate_timing_history(df_prices.filter(pl.col("ticker").is_in(selected_tickers)))
        .with_columns(
            pl.col("low")
            .rolling_min(window_size=window_days)
            .shift(-window_days)
            .over("ticker")
            .alias("future_min_low")
        )
        .with_columns(
            ((pl.col("close") - pl.col("future_min_low")) / pl.col("close") * 100).alias(
                "max_possible_discount_pct"
            )
        )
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


def prepare_latest_price_display(
    df_prices: pl.DataFrame,
    fx_engine: FXEngine,
    show_in_eur: bool,
) -> pl.DataFrame:
    """Prepare latest selector prices without masking strict EUR failures."""
    latest = (
        df_prices.select("ticker", "date", "close", "currency")
        .sort(["ticker", "date"])
        .group_by("ticker")
        .last()
    )
    if show_in_eur:
        return fx_engine.convert_to_target(latest, "close", "currency", strict=True).select(
            "ticker",
            pl.col("close_EUR").alias("display_price"),
            pl.lit("EUR").alias("display_currency"),
            pl.col("close_EUR_reason").alias("price_fx_reason"),
        )
    return latest.select(
        "ticker",
        pl.col("close").alias("display_price"),
        pl.col("currency").alias("display_currency"),
        pl.lit(None, dtype=pl.String).alias("price_fx_reason"),
    )


def summarize_timing(df_data: pl.DataFrame) -> pl.DataFrame:
    """Anchor the three-year window to each ticker's latest session, regardless of filters."""
    if df_data.is_empty() or df_data["date"].null_count() == df_data.height:
        return pl.DataFrame()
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


def prepare_ticker_status(
    timing: pl.DataFrame,
    selected_tickers: list[str],
    latest_price_display: pl.DataFrame,
) -> tuple[pl.DataFrame, dict[str, tuple[float | None, float | None]]]:
    if timing.is_empty():
        return pl.DataFrame(), {ticker: (None, None) for ticker in selected_tickers}
    df_final = timing.filter(pl.col("ticker").is_in(selected_tickers)).join(
        latest_price_display.select(
            "ticker",
            pl.col("display_price").alias("price"),
            pl.col("display_currency").alias("price_currency"),
            "price_fx_reason",
        ),
        on="ticker",
        how="left",
    )
    corridor_rows = (
        df_final.filter(pl.col("valuation_rank").is_not_null())
        .select("ticker", "p10_dist", "p90_dist")
        .to_dicts()
    )

    ticker_corridors = {row["ticker"]: (row["p10_dist"], row["p90_dist"]) for row in corridor_rows}

    for t in selected_tickers:
        ticker_corridors.setdefault(t, (None, None))

    return df_final, ticker_corridors


VALUATION_CLASSES = (
    (0.10, "💎", "Deep Pullback"),
    (0.30, "↘️", "Pullback"),
    (0.70, "➡️", "Typical Range"),
    (0.90, "↗️", "Extended"),
    (math.inf, "🔥", "Overextended"),
)
TACTICAL_CLASSES = (
    (-2.0, "📉", "Oversold"),
    (-1.0, "↘️", "Pullback"),
    (1.0, "➡️", "Typical Range"),
    (2.0, "↗️", "Extended"),
    (math.inf, "📈", "Overbought"),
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
        df_t = selected_price_data.filter(
            (pl.col("ticker") == ticker) & pl.col("max_possible_discount_pct").is_finite()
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
