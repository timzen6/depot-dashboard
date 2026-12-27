"""Build JSON-ready LLM context through `ContextBuilder`.

Valuation exports use reliable model-only P/E P50 references and preserve numeric nulls;
other categories retain legacy string-sentinel sanitization.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import polars as pl

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import reliable_model_references
from src.app.logic.entry import calculate_timing_history

if TYPE_CHECKING:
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
        "pegy_ratio": (
            "Valuation/Growth adjustment: Forward P/E / (Implied EPS Growth % + Dividend Yield %)."
        ),
        "fcf_yield": (
            "Free Cash Flow per share / Price. Measure of cash generation relative to market cap."
        ),
    },
    "fundamentals": {
        "implied_eps_growth": "Market implied growth: (Forward EPS / Trailing EPS) - 1.",
        "rule_40": (
            "SaaS Efficiency: EBITDA Margin % + Revenue Growth %. >40 is widely considered elite."
        ),
        "roce": "Return on Capital Employed. Measures efficiency of capital allocation.",
        "rotce": ("Return on Tangible Capital Employed. ROCE excluding goodwill and intangibles."),
        "net_debt_to_ebit": (
            "Leverage ratio. Higher values indicate higher debt relative to earnings."
        ),
        "net_debt_to_ebitda": (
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


class ContextBuilder:
    def __init__(self, dashboard_data: MarketDataset, fx_engine: FXEngine) -> None:
        self.dashboard_data = dashboard_data
        self.fx_engine = fx_engine

    def _sanitize(self, data: pl.DataFrame, *, preserve_nulls: bool = False) -> pl.DataFrame:
        """Sanitize for export, optionally retaining numeric nulls for valuation metrics."""
        float_cols = [col for col, dtype in data.schema.items() if dtype == pl.Float64]
        date_cols = [col for col, dtype in data.schema.items() if dtype == pl.Date]

        exprs = []
        for col in date_cols:
            exprs.append(pl.col(col).dt.strftime("%Y-%m-%d").fill_null("N/A").alias(col))

        for col in float_cols:
            if preserve_nulls:
                exprs.append(
                    pl.when(pl.col(col).is_finite())
                    .then(pl.col(col).round(3))
                    .otherwise(pl.lit(None, dtype=pl.Float64))
                    .alias(col)
                )
            else:
                exprs.append(pl.col(col).round(3).fill_null("N/A").alias(col))
        if exprs:
            data = data.with_columns(exprs)
        return data

    def _get_filtered_descriptions(self, category: str, columns: list[str]) -> dict[str, str]:
        return {k: v for k, v in METRIC_DESCRIPTIONS.get(category, {}).items() if k in columns}

    def _to_split_json(self, data: pl.DataFrame) -> dict[str, Any]:
        """Convert DataFrame to a JSON structure suitable for LLM context."""
        return {
            "columns": data.columns,
            "data": data.rows(),
        }

    def get_metadata(self, tickers: list[str]) -> dict[str, Any]:
        df_metadata = (
            self.dashboard_data.metadata.filter(pl.col("ticker").is_in(tickers))
            .select("ticker", "name", "sector", "country", "industry")
            .pipe(self._sanitize)
            .pipe(self._to_split_json)
        )
        return df_metadata

    def get_price_history(self, tickers: list[str]) -> dict[str, Any]:
        raw_prices = self.dashboard_data.prices.filter(pl.col("ticker").is_in(tickers)).select(
            "ticker", "date", "low", "close", "volume"
        )

        # hint: this is not super exact, but reasonable for the LLM Input
        last_30_day_prices = raw_prices.sort(["ticker", "date"]).group_by("ticker").tail(30)

        every_20_day_prices = (
            raw_prices.sort(["ticker", "date"])
            .with_columns(
                # dummy index
                (pl.int_range(0, pl.len()).over("ticker") % 20).alias("day_mod_20")
            )
            .filter(pl.col("day_mod_20") == 0)
            .drop("day_mod_20")
        )

        export_prices = (
            pl.concat([last_30_day_prices, every_20_day_prices])
            .unique()
            .sort(["ticker", "date"])
            .pipe(self._sanitize)
            .pipe(self._to_split_json)
        )
        return export_prices

    def get_valuations(self, tickers: list[str]) -> dict[str, Any]:
        latest_prices = (
            self.dashboard_data.prices.filter(pl.col("ticker").is_in(tickers))
            .group_by("ticker")
            .last()
            .select(
                "ticker",
                "date",
                "close",
                "currency",
                "pe_ratio",
                "fcf_yield",
                "dividend_yield",
                "forward_pe",
            )
        )
        model_medians = reliable_model_references(
            self.dashboard_data.valuation_baselines, "pe_ratio"
        ).select("ticker", pl.col("model_p50").alias("model_median_pe"))
        export_valuations = (
            latest_prices.join(model_medians, on="ticker", how="left")
            .pipe(
                self.fx_engine.convert_multiple_to_target,
                amount_cols=["close"],
                source_currency_col="currency",
                strict=True,
            )
            .select(
                "ticker",
                "date",
                "close",
                "close_EUR",
                "close_EUR_reason",
                "pe_ratio",
                pl.col("model_median_pe").alias("median_pe"),
                "fcf_yield",
                "dividend_yield",
                "forward_pe",
            )
            .pipe(self._sanitize, preserve_nulls=True)
            .rename(
                {
                    "pe_ratio": "pe_ratio_ttm",
                    "median_pe": "median_pe_ttm",
                }
            )
            .pipe(self._to_split_json)
        )
        export_valuations["metric_descriptions"] = self._get_filtered_descriptions(
            "valuations", export_valuations["columns"]
        )
        export_valuations["source_descriptions"] = METRIC_DESCRIPTIONS.get("sources", {})
        return export_valuations

    def get_fundamentals(self, tickers: list[str]) -> dict[str, Any]:
        export_fundamentals = (
            self.dashboard_data.fundamentals.filter(
                pl.col("ticker").is_in(tickers) & (pl.col("period_type") == "annual")
            )
            .sort(["ticker", "report_date"])
            .group_by("ticker")
            .last()
            .select(
                "ticker",
                "report_date",
                "currency",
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
            )
            .pipe(self._sanitize)
            .pipe(self._to_split_json)
        )
        export_fundamentals["metric_descriptions"] = self._get_filtered_descriptions(
            "fundamentals", export_fundamentals["columns"]
        )
        export_fundamentals["source_descriptions"] = METRIC_DESCRIPTIONS.get("sources", {})
        return export_fundamentals

    def get_timing(self, tickers: list[str]) -> dict[str, Any]:
        export_timing = (
            self.dashboard_data.prices.filter(pl.col("ticker").is_in(tickers))
            .pipe(calculate_timing_history)
            .group_by("ticker")
            .last()
            .pipe(
                self.fx_engine.convert_multiple_to_target,
                amount_cols=["close", "sma_200", "sma_50"],
                source_currency_col="currency",
                strict=True,
            )
            .select(
                "ticker",
                "date",
                "close",
                "close_EUR",
                "close_EUR_reason",
                "sma_50_EUR",
                "sma_200_EUR",
                "z_score",
                "dist_200_pct",
                "vola_annual_pct",
            )
            .pipe(self._sanitize)
            .pipe(self._to_split_json)
        )
        export_timing["metric_descriptions"] = self._get_filtered_descriptions(
            "timing", export_timing["columns"]
        )
        return export_timing

    def get_strategy_context(self) -> dict[str, Any]:
        """
        Returns the distilled investment strategy to frame the LLM's analysis.
        Derived from 'Depot Strategie V2' & 'The Quality Core'.
        """
        return {
            "philosophy": {
                "style": "Global Quality Investing (Long-term Buy & Hold)",
                "core_values": [
                    "Quality at a Fair Price",
                    (
                        "Impact > Purity (Support 'Best-in-Class' transformers "
                        "over niche green tech)"
                    ),
                    "Owner-Operator Governance (No Black Boxes)",
                ],
                "portfolio_structure": (
                    "Concentrated Quality Core (15-20 stocks) + Developed Markets ETF Foundation."
                ),
                "goal": ("Reduce ETF dependency over time; wealth accumulation through substance."),
            },
            "selection_criteria": {
                "moat": "Required. Must have a credible 10-Year Scenario (No Melting Ice Cubes).",
                "geography": (
                    "Europe Core (Values/Hidden Champs) "
                    "+ Global Select (US Monopolies "
                    "+ Japan Diversification)."
                ),
                "analysis_model": "4-Factor Model (Earnings Drivers) > GICS Sectors.",
            },
            "execution_rules": {
                "gardener_rule": (
                    "Max 15% per single stock. Rebalance organically (fresh cash/dividends)."
                ),
                "sleep_test": (
                    "Volatility is acceptable; ",
                    "sell ONLY on thesis breach (Governance fraud, Moat erosion).",
                ),
                "cash_rule": r"Invested > Timing. Max 5-10% dry powder.",
            },
        }
