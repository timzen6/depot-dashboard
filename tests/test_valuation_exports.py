"""Valuation LLM exports use reliable model references and JSON-safe numeric metrics.

Synthetic baselines distinguish model P50 values from mechanical price history and curated
anchors. Tests cover unavailable history, nonfinite values, strict EUR conversion, metric
descriptions, and the opt-in null-preserving sanitizer without changing legacy exports.
"""

import json
from datetime import date
from typing import Any

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import BASELINE_SCHEMA, empty_baseline
from src.app.logic.data_loader import DashboardData
from src.app.logic.llm_context import ContextBuilder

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
        }
    )
    row.update(overrides)
    return pl.DataFrame([row], schema=BASELINE_SCHEMA)


def make_builder(prices: pl.DataFrame, baselines: pl.DataFrame) -> ContextBuilder:
    fx_prices = pl.DataFrame(schema={"ticker": pl.String, "date": pl.Date, "close": pl.Float64})
    data = DashboardData(
        prices=prices,
        fundamentals=pl.DataFrame(),
        metadata=pl.DataFrame(),
        valuation_baselines=baselines,
    )
    return ContextBuilder(data, FXEngine(fx_prices))


def valuation_row(export: dict[str, Any]) -> dict[str, Any]:
    assert len(export["data"]) == 1
    return dict(zip(export["columns"], export["data"][0], strict=True))


def test_valuation_export_uses_model_p50_numeric_metrics_and_omits_fair_value() -> None:
    builder = make_builder(make_prices(), make_baseline())

    export = builder.get_valuations(["TEST"])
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


def test_valuation_export_does_not_require_mechanical_price_columns() -> None:
    prices = make_prices().drop("fair_value", "median_pe")
    builder = make_builder(prices, make_baseline())

    row = valuation_row(builder.get_valuations(["TEST"]))

    assert row["median_pe_ttm"] == pytest.approx(23.456)
    assert "fair_value" not in row


def test_unreliable_model_median_is_null_and_curated_anchor_is_ignored() -> None:
    builder = make_builder(make_prices(), make_baseline(model_reliable=False))

    row = valuation_row(builder.get_valuations(["TEST"]))

    assert row["median_pe_ttm"] is None


def test_missing_model_median_is_null() -> None:
    builder = make_builder(make_prices(), empty_baseline())

    row = valuation_row(builder.get_valuations(["TEST"]))

    assert row["median_pe_ttm"] is None


@pytest.mark.parametrize("p50", [None, float("nan"), float("inf"), float("-inf"), 0.0, -1.0])
def test_invalid_model_p50_is_null(p50: float | None) -> None:
    builder = make_builder(make_prices(), make_baseline(p50=p50))

    export = builder.get_valuations(["TEST"])

    assert valuation_row(export)["median_pe_ttm"] is None
    json.dumps(export, allow_nan=False)


@pytest.mark.parametrize("column", ["pe_ratio", "fcf_yield"])
@pytest.mark.parametrize("value", [None, float("nan"), float("inf"), float("-inf")])
def test_invalid_current_metrics_are_json_null(column: str, value: float | None) -> None:
    builder = make_builder(make_prices(**{column: value}), make_baseline())

    export = builder.get_valuations(["TEST"])
    key = "pe_ratio_ttm" if column == "pe_ratio" else column

    assert valuation_row(export)[key] is None
    json.dumps(export, allow_nan=False)


def test_null_preserving_sanitizer_retains_float_dtype_and_legacy_contract() -> None:
    builder = make_builder(make_prices(), empty_baseline())
    frame = pl.DataFrame(
        {"metric": [1.0, None, float("nan"), float("inf"), float("-inf")]},
        schema={"metric": pl.Float64},
    )

    preserved = builder._sanitize(frame, preserve_nulls=True)
    legacy = builder._sanitize(frame)

    assert preserved.schema["metric"] == pl.Float64
    assert preserved["metric"].to_list() == [1.0, None, None, None, None]
    assert legacy.schema["metric"] == pl.String
    assert legacy["metric"].to_list() == ["1.0", "N/A", "NaN", "inf", "-inf"]


def test_valuation_descriptions_document_model_p50_and_annual_fallback() -> None:
    builder = make_builder(make_prices(), make_baseline())

    export = builder.get_valuations(["TEST"])
    descriptions = export["metric_descriptions"]

    assert "annual fallback" in descriptions["pe_ratio_ttm"]
    assert "five-year monthly model P/E P50" in descriptions["median_pe_ttm"]
    assert "null" in descriptions["median_pe_ttm"]
    assert "annual fallback" in descriptions["median_pe_ttm"]
    assert "annual fallback" in export["source_descriptions"]["ttm_vs_annual"]


def test_valuation_export_retains_strict_close_eur_failure() -> None:
    builder = make_builder(make_prices(currency="AUD"), empty_baseline())

    row = valuation_row(builder.get_valuations(["TEST"]))

    assert row["close"] == pytest.approx(100.0)
    assert row["close_EUR"] is None
    assert row["close_EUR_reason"] == "unsupported currency AUD for EUR conversion"
