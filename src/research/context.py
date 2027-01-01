"""Build local stock research context for one or more tickers.

Categories are evaluated on demand. All numeric metrics remain numeric or null,
and local timing signals are computed before converting monetary fields to EUR.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal

import polars as pl

from src.analysis.timing import (
    calculate_timing_history,
    classify_percentile,
    classify_z_score,
    summarize_timing,
)
from src.analysis.valuation_baseline import BASELINE_QUANTILES, METRICS, reliable_model_references
from src.core.domain_models import fundamental_report_date

if TYPE_CHECKING:
    from collections.abc import Collection

    from src.analysis.fx import FXEngine
    from src.research.dataset import MarketDataset

METRIC_DESCRIPTIONS = {
    "timing": {
        "z_score": (
            "Tactical deviation: (Close - SMA_50) / STD_50. Measures short-term overextension."
        ),
        "dist_200_pct": (
            "Structural trend: % distance to 200-day SMA. >0 indicates uptrend context."
        ),
        "sma200_percentile": (
            "Fraction of valid daily SMA200 distances below the latest distance over the "
            "past three years (0–1). Requires at least 100 observations and a varying range."
        ),
        "valuation_class": "Classification of the three-year SMA200 distance percentile.",
        "tactical_class": "Classification of the 50-day price z-score.",
        "vola_annual_pct": (
            "Annualized volatility based on 200-day window of daily returns."
            "Typically: < 18% = Low, > 30% = High."
        ),
    },
    "valuations": {
        "pe_ratio_ttm": (
            "Current P/E using TTM fundamentals when available; the legacy _ttm key may "
            "reflect annual fallback."
        ),
        "median_pe_ttm": (
            "Reliable five-year monthly model P/E P50; null when model history is insufficient. "
            "The legacy _ttm key may reflect annual fallback in underlying observations."
        ),
        "fcf_yield": (
            "Free Cash Flow per share / Price. Measure of cash generation relative to market cap."
        ),
    },
    "fundamentals": {
        "roce": "Return on Capital Employed. Measures efficiency of capital allocation.",
        "rotce": ("Return on Tangible Capital Employed. ROCE excluding goodwill and intangibles."),
        "net_debt_to_ebit": (
            "Leverage ratio. Higher values indicate higher debt relative to earnings."
        ),
        "cash_conversion_ratio": (
            "Free Cash Flow / Net Income. Higher indicates stronger earnings quality "
            "(cash backing of accounting profit). Null when net income <= 0."
        ),
        "total_payout_ratio": (
            "Total shareholder payout (dividends + buybacks) as a fraction of Free Cash Flow. "
            ">1.0 means returning more cash than FCF generated. Null when FCF <= 0."
        ),
        "revenue_growth_5y_avg": (
            "Geometric annual growth over the longest chain of 3–5 contiguous valid "
            "positive-revenue annual changes ending at the latest report, as a decimal ratio. "
            "Null when fewer than three consecutive changes are available."
        ),
    },
    "sources": {
        "ttm_vs_annual": (
            "Legacy _ttm keys prioritize Trailing Twelve Months (TTM) data but may reflect "
            "annual fallback when TTM is unavailable."
        )
    },
}


ContextCategory = Literal["fundamentals", "valuation", "timing"]
BASELINE_EXPORT_FIELDS = (
    "status",
    "good",
    "fair",
    "anchor_source",
    "current_eligible",
    "model_reliable",
    "current_source",
    "current_data_lag_days",
    "diagnostic_flags",
)
CURATED_EXPORT_FIELDS = ("curated_rationale", "curated_expiry_date")


def build_stock_context(
    dataset: MarketDataset,
    fx_engine: FXEngine,
    tickers: list[str],
    categories: Collection[ContextCategory],
    annual_years: int = 5,
) -> dict[str, dict[str, Any]]:
    """Return split-format sections with annual_years reports at most per ticker.

    Valuation baseline columns are prefixed by metric, with model quantiles kept
    separate from the active Good/Fair anchors.
    """
    if annual_years < 1:
        raise ValueError("annual_years must be positive")
    builder = _ContextBuilder(dataset, fx_engine)
    sections = {
        "fundamentals": lambda: builder.get_fundamentals(tickers, annual_years),
        "valuation": lambda: builder.get_valuations(tickers),
        "timing": lambda: builder.get_timing(tickers),
    }
    return {category: sections[category]() for category in dict.fromkeys(categories)}


def split_json(data: pl.DataFrame) -> dict[str, Any]:
    """Keep numeric values and make non-finite floats and missing values JSON nulls."""
    exprs = []
    for column, dtype in data.schema.items():
        if dtype == pl.Date or isinstance(dtype, pl.Datetime):
            exprs.append(pl.col(column).cast(pl.String))
        elif dtype.is_float():
            value = pl.col(column)
            exprs.append(pl.when(value.is_finite()).then(value.round(3)).alias(column))
    return {"columns": data.columns, "data": data.with_columns(exprs).rows()}


def _select_columns(data: pl.DataFrame, schema: dict[str, pl.DataType]) -> pl.DataFrame:
    return data.select(
        pl.col(column) if column in data.columns else pl.lit(None, dtype=dtype).alias(column)
        for column, dtype in schema.items()
    ).drop_nulls("ticker")


class _ContextBuilder:
    def __init__(self, dataset: MarketDataset, fx_engine: FXEngine) -> None:
        self.dataset = dataset
        self.fx_engine = fx_engine

    def _get_filtered_descriptions(self, category: str, columns: list[str]) -> dict[str, str]:
        return {k: v for k, v in METRIC_DESCRIPTIONS.get(category, {}).items() if k in columns}

    def get_valuations(self, tickers: list[str]) -> dict[str, Any]:
        latest_prices = (
            _select_columns(
                self.dataset.prices,
                {"ticker": pl.String(), "date": pl.Date(), "currency": pl.String()}
                | dict.fromkeys(
                    ("close", "pe_ratio", "fcf_yield", "dividend_yield", "forward_pe"),
                    pl.Float64(),
                ),
            )
            .filter(pl.col("ticker").is_in(tickers) & pl.col("date").is_not_null())
            .sort(["ticker", "date"])
            .group_by("ticker", maintain_order=True)
            .last()
        )
        baselines = self.dataset.valuation_baselines.filter(pl.col("ticker").is_in(tickers))
        model_medians = (
            reliable_model_references(baselines, "pe_ratio")
            .sort("as_of_date")
            .group_by("ticker")
            .last()
            .select("ticker", "model_p50")
        )
        valuations = (
            latest_prices.join(model_medians, on="ticker", how="left", maintain_order="left")
            .pipe(self._convert_quotes, ["close"])
            .select(
                "ticker",
                "date",
                "close",
                "close_EUR",
                "close_EUR_reason",
                "currency",
                "pe_ratio",
                "model_p50",
                "fcf_yield",
                "dividend_yield",
                "forward_pe",
            )
            .rename(
                {
                    "pe_ratio": "pe_ratio_ttm",
                    "model_p50": "median_pe_ttm",
                }
            )
        )
        for metric in METRICS:
            baseline = (
                baselines.filter(pl.col("metric") == metric)
                .sort("as_of_date")
                .group_by("ticker")
                .last()
                .select(
                    "ticker",
                    *[pl.col(field).alias(f"{metric}_{field}") for field in BASELINE_EXPORT_FIELDS],
                    *[pl.col(q).alias(f"{metric}_model_{q}") for q in BASELINE_QUANTILES],
                    *[
                        pl.when(pl.col("curated_active"))
                        .then(pl.col(field))
                        .alias(f"{metric}_{field}")
                        for field in CURATED_EXPORT_FIELDS
                    ],
                )
            )
            valuations = valuations.join(baseline, on="ticker", how="left", maintain_order="left")
        export_valuations = split_json(valuations)
        export_valuations["metric_descriptions"] = self._get_filtered_descriptions(
            "valuations", export_valuations["columns"]
        )
        export_valuations["source_descriptions"] = METRIC_DESCRIPTIONS.get("sources", {})
        return export_valuations

    def get_fundamentals(self, tickers: list[str], annual_years: int) -> dict[str, Any]:
        annual = self.dataset.fundamentals.with_columns(
            report_date=fundamental_report_date(self.dataset.fundamentals)
        )
        export_fundamentals = (
            _select_columns(
                annual,
                {
                    "ticker": pl.String(),
                    "report_date": pl.Date(),
                    "currency": pl.String(),
                    "period_type": pl.String(),
                }
                | dict.fromkeys(
                    (
                        "diluted_eps",
                        "roce",
                        "rotce",
                        "net_debt_to_ebit",
                        "gross_margin",
                        "ebit_margin",
                        "cash_conversion_ratio",
                        "total_payout_ratio",
                        "revenue_growth",
                        "revenue_growth_5y_avg",
                        "net_income_growth",
                    ),
                    pl.Float64(),
                ),
            )
            .filter(pl.col("ticker").is_in(tickers) & (pl.col("period_type") == "annual"))
            .sort(["ticker", "report_date"])
            .group_by("ticker", maintain_order=True)
            .tail(annual_years)
            .drop("period_type")
            .pipe(split_json)
        )
        export_fundamentals["metric_descriptions"] = self._get_filtered_descriptions(
            "fundamentals", export_fundamentals["columns"]
        )
        export_fundamentals["source_descriptions"] = METRIC_DESCRIPTIONS.get("sources", {})
        return export_fundamentals

    def get_timing(self, tickers: list[str]) -> dict[str, Any]:
        history = (
            _select_columns(
                self.dataset.prices,
                {
                    "ticker": pl.String(),
                    "date": pl.Date(),
                    "close": pl.Float64(),
                    "currency": pl.String(),
                },
            )
            .filter(pl.col("ticker").is_in(tickers))
            .pipe(calculate_timing_history)
        )
        ranks = summarize_timing(history).select(
            "ticker", pl.col("valuation_rank").alias("sma200_percentile")
        )
        export_timing = (
            history.group_by("ticker", maintain_order=True)
            .last()
            .join(ranks, on="ticker", how="left", maintain_order="left")
            .with_columns(
                valuation_class=pl.col("sma200_percentile").map_elements(
                    classify_percentile, return_dtype=pl.String, skip_nulls=False
                ),
                tactical_class=pl.col("z_score").map_elements(
                    classify_z_score, return_dtype=pl.String, skip_nulls=False
                ),
            )
            .pipe(self._convert_quotes, ["close", "sma_200", "sma_50"])
            .select(
                "ticker",
                "date",
                "close",
                "close_EUR",
                "close_EUR_reason",
                "currency",
                "sma_50_EUR",
                "sma_200_EUR",
                "z_score",
                "dist_200_pct",
                "sma200_percentile",
                "vola_annual_pct",
                "valuation_class",
                "tactical_class",
            )
            .pipe(split_json)
        )
        export_timing["metric_descriptions"] = self._get_filtered_descriptions(
            "timing", export_timing["columns"]
        )
        return export_timing

    def _convert_quotes(self, frame: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
        converted = self.fx_engine.convert_multiple_to_target(
            frame, columns, "currency", strict=True
        )
        close = pl.col("close")
        close_eur = pl.col("close_EUR")
        invalid_native = close.is_null() | ~close.is_finite() | (close <= 0)
        return converted.with_columns(
            pl.when(~invalid_native & close_eur.is_finite()).then(close_eur).alias("close_EUR"),
            pl.when(invalid_native)
            .then(pl.lit("invalid native amount for EUR conversion"))
            .when(close_eur.is_not_null() & ~close_eur.is_finite())
            .then(pl.lit("non-finite EUR conversion result"))
            .otherwise(pl.col("close_EUR_reason"))
            .alias("close_EUR_reason"),
        )
