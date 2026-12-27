"""Adapt dashboard export options to the shared research context."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import polars as pl

from src.research.context import build_stock_context, split_json
from src.research.universe import list_universe

if TYPE_CHECKING:
    from src.analysis.fx import FXEngine
    from src.research.context import ContextCategory
    from src.research.dataset import MarketDataset

CATEGORY_OPTIONS: dict[str, tuple[ContextCategory, str]] = {
    "Valuations": ("valuation", "valuations"),
    "Fundamentals": ("fundamentals", "fundamentals"),
    "Timing Data": ("timing", "timing_data"),
}

STRATEGY_CONTEXT = {
    "philosophy": {
        "style": "Global Quality Investing (Long-term Buy & Hold)",
        "core_values": [
            "Quality at a Fair Price",
            "Impact > Purity (Support 'Best-in-Class' transformers over niche green tech)",
            "Owner-Operator Governance (No Black Boxes)",
        ],
        "portfolio_structure": (
            "Concentrated Quality Core (15-20 stocks) + Developed Markets ETF Foundation."
        ),
        "goal": "Reduce ETF dependency over time; wealth accumulation through substance.",
    },
    "selection_criteria": {
        "moat": "Required. Must have a credible 10-Year Scenario (No Melting Ice Cubes).",
        "geography": (
            "Europe Core (Values/Hidden Champs) + Global Select (US Monopolies "
            "+ Japan Diversification)."
        ),
        "analysis_model": "4-Factor Model (Earnings Drivers) > GICS Sectors.",
    },
    "execution_rules": {
        "gardener_rule": "Max 15% per single stock. Rebalance organically (fresh cash/dividends).",
        "sleep_test": (
            "Volatility is acceptable; ",
            "sell ONLY on thesis breach (Governance fraud, Moat erosion).",
        ),
        "cash_rule": "Invested > Timing. Max 5-10% dry powder.",
    },
}


def build_llm_export(
    dataset: MarketDataset, fx_engine: FXEngine, tickers: list[str], options: list[str]
) -> dict[str, Any]:
    categories = [CATEGORY_OPTIONS[option] for option in options if option in CATEGORY_OPTIONS]
    context = build_stock_context(dataset, fx_engine, tickers, [key for key, _ in categories], 1)
    export: dict[str, Any] = {}
    for key, label in categories:
        section = context[key]
        columns = section["columns"]
        indices = [
            index
            for index, column in enumerate(columns)
            if column != "currency" or key == "fundamentals"
        ]
        text_metrics = key != "valuation"
        export[label] = {
            **section,
            "columns": [columns[index] for index in indices],
            "data": [
                tuple(
                    _dashboard_value(columns[index], row[index], text_metrics=text_metrics)
                    for index in indices
                )
                for row in section["data"]
            ],
        }
    if "Strategy Context" in options:
        export["strategy_context"] = STRATEGY_CONTEXT
    if "Metadata" in options:
        export["metadata"] = split_json(
            list_universe(dataset)
            .filter(pl.col("ticker").is_in(tickers))
            .select("ticker", "name", "sector", "country", "industry")
        )
    if "Price History" in options:
        prices = (
            dataset.prices.filter(pl.col("ticker").is_in(tickers))
            .select("ticker", "date", "low", "close", "volume")
            .sort(["ticker", "date"])
        )
        recent = prices.group_by("ticker").tail(30)
        sampled = prices.filter(pl.int_range(0, pl.len()).over("ticker") % 20 == 0)
        history = pl.concat([recent, sampled]).unique().sort(["ticker", "date"])
        export["price_history"] = split_json(
            history.with_columns(
                pl.col(column).round(3).cast(pl.String).fill_null("N/A").alias(column)
                for column, dtype in history.schema.items()
                if dtype.is_float()
            ).with_columns(pl.col("date").cast(pl.String).fill_null("N/A"))
        )
    return {
        export_key: export[export_key]
        for option in options
        if (export_key := _EXPORT_KEYS.get(option)) is not None
    }


_EXPORT_KEYS = {option: label for option, (_, label) in CATEGORY_OPTIONS.items()} | {
    "Strategy Context": "strategy_context",
    "Metadata": "metadata",
    "Price History": "price_history",
}


def _dashboard_value(column: str, value: Any, *, text_metrics: bool) -> Any:
    if column in {"date", "report_date"}:
        return value if value is not None else "N/A"
    if text_metrics and column not in {"ticker", "currency", "close_EUR_reason"}:
        return str(value) if value is not None else "N/A"
    return value
