"""Build local stock research context for one or more tickers.

Categories are evaluated on demand. All numeric metrics remain numeric or null,
and local timing signals are computed before converting monetary fields to EUR.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal

import polars as pl

from src.analysis.timing import calculate_timing_history
from src.analysis.valuation_baseline import reliable_model_references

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
    },
    "sources": {
        "ttm_vs_annual": (
            "Legacy _ttm keys prioritize Trailing Twelve Months (TTM) data but may reflect "
            "annual fallback when TTM is unavailable."
        )
    },
}


ContextCategory = Literal["fundamentals", "valuation", "timing"]


def build_stock_context(
    dataset: MarketDataset,
    fx_engine: FXEngine,
    tickers: list[str],
    categories: Collection[ContextCategory],
    annual_years: int = 5,
) -> dict[str, dict[str, Any]]:
    """Return requested split-format sections; annual_years caps reports per ticker."""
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
            .filter(pl.col("ticker").is_in(tickers))
            .sort(["ticker", "date"])
            .group_by("ticker", maintain_order=True)
            .last()
        )
        model_medians = (
            reliable_model_references(self.dataset.valuation_baselines, "pe_ratio")
            .sort("as_of_date")
            .group_by("ticker")
            .last()
            .select("ticker", "model_p50")
        )
        export_valuations = (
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
            .pipe(split_json)
        )
        export_valuations["metric_descriptions"] = self._get_filtered_descriptions(
            "valuations", export_valuations["columns"]
        )
        export_valuations["source_descriptions"] = METRIC_DESCRIPTIONS.get("sources", {})
        return export_valuations

    def get_fundamentals(self, tickers: list[str], annual_years: int) -> dict[str, Any]:
        annual = self.dataset.fundamentals
        if "report_date" not in annual.columns and "date" in annual.columns:
            annual = annual.rename({"date": "report_date"})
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
        export_timing = (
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
            .group_by("ticker", maintain_order=True)
            .last()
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
                "vola_annual_pct",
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
        return converted.with_columns(
            pl.when(pl.col("close").is_null() | ~pl.col("close").is_finite())
            .then(pl.lit("invalid native amount for EUR conversion"))
            .when(pl.col("close_EUR").is_not_null() & ~pl.col("close_EUR").is_finite())
            .then(pl.lit("non-finite EUR conversion result"))
            .otherwise(pl.col("close_EUR_reason"))
            .alias("close_EUR_reason")
        )
