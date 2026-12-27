"""Valuation LLM exports use reliable model references and JSON-safe numeric metrics.

Synthetic baselines distinguish model P50 values from mechanical price history and curated
anchors. Tests cover unavailable history, nonfinite values, strict EUR conversion and
metric descriptions.
"""

import json
from datetime import date
from typing import Any

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import BASELINE_SCHEMA, empty_baseline
from src.research.context import build_stock_context
from src.research.dataset import MarketDataset

FLOAT_COLUMNS = [
    "close",
    "pe_ratio",
    "median_pe",
    "fcf_yield",
    "dividend_yield",
    "forward_pe",
    "fair_value",
]


def make_prices(**overrides: Any) -> pl.DataFrame:
    row: dict[str, Any] = {
        "ticker": "TEST",
        "date": date(2026, 12, 22),
        "close": 100.0,
        "currency": "EUR",
        "pe_ratio": 22.0,
        "median_pe": 999.0,
        "fcf_yield": 0.04,
        "dividend_yield": 0.02,
        "forward_pe": 18.0,
        "fair_value": 888.0,
    }
    row.update(overrides)
    return pl.DataFrame([row], schema_overrides={column: pl.Float64 for column in FLOAT_COLUMNS})


def make_baseline(**overrides: Any) -> pl.DataFrame:
    row: dict[str, Any] = {column: None for column in BASELINE_SCHEMA}
    row.update(
        {
            "ticker": "TEST",
            "metric": "pe_ratio",
            "as_of_date": date(2026, 12, 22),
            "p20": 18.0,
            "p35": 20.0,
            "p50": 23.456,
            "p65": 26.0,
            "p80": 29.0,
            "observation_count": 60,
            "first_observation_date": date(2021, 12, 31),
            "last_observation_date": date(2026, 11, 30),
            "report_count": 5,
            "model_good": 18.0,
            "model_fair": 23.456,
            "model_reliable": True,
            "curated_good": 7.0,
            "curated_fair": 9.0,
            "curated_rationale": "Synthetic curated anchor",
            "curated_review_date": date(2026, 12, 1),
            "curated_expiry_date": date(2027, 12, 1),
            "curated_active": True,
            "good": 7.0,
            "fair": 9.0,
            "anchor_source": "curated",
            "status": "outside",
            "current_eligible": True,
            "current_source": "TTM",
            "current_data_lag_days": 42,
            "diagnostic_flags": ["curated_model_divergence"],
        }
    )
    row.update(overrides)
    return pl.DataFrame([row], schema=BASELINE_SCHEMA)


def valuation_export(prices: pl.DataFrame, baselines: pl.DataFrame) -> dict[str, Any]:
    fx_prices = pl.DataFrame(schema={"ticker": pl.String, "date": pl.Date, "close": pl.Float64})
    data = MarketDataset(
        prices=prices,
        fundamentals=pl.DataFrame(),
        metadata=pl.DataFrame(),
        valuation_baselines=baselines,
    )
    return build_stock_context(data, FXEngine(fx_prices), ["TEST"], ["valuation"])["valuation"]


def valuation_row(export: dict[str, Any]) -> dict[str, Any]:
    assert len(export["data"]) == 1
    return dict(zip(export["columns"], export["data"][0], strict=True))


def test_valuation_export_uses_model_p50_numeric_metrics_and_omits_fair_value() -> None:
    export = valuation_export(make_prices(), make_baseline())
    row = valuation_row(export)

    assert row["median_pe_ttm"] == pytest.approx(23.456)
    assert row["pe_ratio_ttm"] == pytest.approx(22.0)
    assert row["fcf_yield"] == pytest.approx(0.04)
    for key in ["pe_ratio_ttm", "median_pe_ttm", "fcf_yield"]:
        assert type(row[key]) is float
    assert row["close_EUR"] == pytest.approx(100.0)
    assert row["close_EUR_reason"] is None
    assert "fair_value" not in export["columns"]
    assert "fair_value" not in row
    assert "fair_value" not in export["metric_descriptions"]


def test_valuation_export_includes_both_baselines_and_only_active_override_details() -> None:
    fcf = make_baseline(
        metric="fcf_yield",
        p20=-0.005,
        p35=0.01,
        p50=0.025,
        p65=0.03,
        p80=float("inf"),
        good=0.055,
        fair=0.025,
        anchor_source="model",
        curated_active=False,
        status="neutral",
        current_eligible=False,
        model_reliable=False,
        current_source="Annual",
        current_data_lag_days=437,
        diagnostic_flags=["fundamental_stale", "override_expired"],
    )
    earlier_pe = make_baseline(as_of_date=date(2026, 12, 21), good=8.0)
    export = valuation_export(make_prices(), pl.concat([make_baseline(), fcf, earlier_pe]))
    row = valuation_row(json.loads(json.dumps(export, allow_nan=False)))

    assert row["pe_ratio_status"] == "outside"
    assert (row["pe_ratio_good"], row["pe_ratio_fair"]) == (7.0, 9.0)
    assert row["pe_ratio_anchor_source"] == "curated"
    assert row["pe_ratio_current_eligible"] is True
    assert row["pe_ratio_model_reliable"] is True
    assert row["pe_ratio_curated_rationale"] == "Synthetic curated anchor"
    assert row["pe_ratio_curated_expiry_date"] == "2027-12-01"
    assert row["pe_ratio_current_source"] == "TTM"
    assert row["pe_ratio_current_data_lag_days"] == 42
    assert row["pe_ratio_diagnostic_flags"] == ["curated_model_divergence"]
    assert row["fcf_yield_status"] == "neutral"
    assert (row["fcf_yield_good"], row["fcf_yield_fair"]) == (0.055, 0.025)
    assert row["fcf_yield_anchor_source"] == "model"
    assert row["fcf_yield_current_eligible"] is False
    assert row["fcf_yield_model_reliable"] is False
    assert row["fcf_yield_curated_rationale"] is None
    assert row["fcf_yield_curated_expiry_date"] is None
    assert row["fcf_yield_current_source"] == "Annual"
    assert row["fcf_yield_current_data_lag_days"] == 437
    assert row["fcf_yield_diagnostic_flags"] == ["fundamental_stale", "override_expired"]
    quantiles = (20, 35, 50, 65, 80)
    assert [row[f"pe_ratio_model_p{q}"] for q in quantiles] == [18, 20, 23.456, 26, 29]
    assert [row[f"fcf_yield_model_p{q}"] for q in quantiles] == [-0.005, 0.01, 0.025, 0.03, None]


def test_valuation_export_does_not_require_mechanical_price_columns() -> None:
    prices = make_prices().drop("fair_value", "median_pe")
    row = valuation_row(valuation_export(prices, make_baseline()))

    assert row["median_pe_ttm"] == pytest.approx(23.456)
    assert "fair_value" not in row


def test_unreliable_model_median_is_null_and_curated_anchor_is_ignored() -> None:
    row = valuation_row(valuation_export(make_prices(), make_baseline(model_reliable=False)))

    assert row["median_pe_ttm"] is None


def test_missing_model_median_is_null() -> None:
    row = valuation_row(valuation_export(make_prices(), empty_baseline()))

    assert row["median_pe_ttm"] is None
    assert row["pe_ratio_status"] is None and row["fcf_yield_diagnostic_flags"] is None


@pytest.mark.parametrize("p50", [None, float("nan"), float("inf"), float("-inf"), 0.0, -1.0])
def test_invalid_model_p50_is_null(p50: float | None) -> None:
    export = valuation_export(make_prices(), make_baseline(p50=p50))

    assert valuation_row(export)["median_pe_ttm"] is None
    json.dumps(export, allow_nan=False)


@pytest.mark.parametrize("column", ["pe_ratio", "fcf_yield"])
@pytest.mark.parametrize("value", [None, float("nan"), float("inf"), float("-inf")])
def test_invalid_current_metrics_are_json_null(column: str, value: float | None) -> None:
    export = valuation_export(make_prices(**{column: value}), make_baseline())
    key = "pe_ratio_ttm" if column == "pe_ratio" else column

    assert valuation_row(export)[key] is None
    json.dumps(export, allow_nan=False)


def test_valuation_descriptions_document_model_p50_and_annual_fallback() -> None:
    export = valuation_export(make_prices(), make_baseline())
    descriptions = export["metric_descriptions"]

    assert "annual fallback" in descriptions["pe_ratio_ttm"]
    assert "five-year monthly model P/E P50" in descriptions["median_pe_ttm"]
    assert "null" in descriptions["median_pe_ttm"]
    assert "annual fallback" in descriptions["median_pe_ttm"]
    assert "annual fallback" in export["source_descriptions"]["ttm_vs_annual"]


def test_valuation_export_retains_strict_close_eur_failure() -> None:
    row = valuation_row(valuation_export(make_prices(currency="AUD"), empty_baseline()))

    assert row["close"] == pytest.approx(100.0)
    assert row["close_EUR"] is None
    assert row["close_EUR_reason"] == "unsupported currency AUD for EUR conversion"


def test_valuation_export_drops_undated_quotes() -> None:
    prices = pl.concat([make_prices(), make_prices(date=None, close=200.0)], how="vertical_relaxed")
    row = valuation_row(valuation_export(prices, empty_baseline()))

    assert row["date"] == "2026-12-22"
    assert row["close"] == 100.0
    assert valuation_export(prices.filter(pl.col("date").is_null()), empty_baseline())["data"] == []


@pytest.mark.parametrize("close", [0.0, -1.0, None, float("inf"), float("nan")])
def test_valuation_export_rejects_invalid_native_amount_for_eur(close: float | None) -> None:
    export = valuation_export(make_prices(close=close), empty_baseline())
    row = valuation_row(export)

    assert row["close_EUR"] is None
    assert row["close_EUR_reason"] == "invalid native amount for EUR conversion"
    json.dumps(export, allow_nan=False)
