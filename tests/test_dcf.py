"""Issue #84 — rDCF guardrails tests.

Covers the three guardrails added to the Reverse DCF tool:
- Cash conversion (constant / linear modes, backward compatibility)
- Terminal PE plausibility check (Reverse Gordon Growth + edge cases)
- Annual value distribution (11 bars, tv_share)
"""

import polars as pl
import pytest

from src.app.logic.dcf import (
    CurrentStockData,
    DCFInputs,
    _project_cashflows,
    run_dcf_simulation,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_stock_data(**overrides: float | str) -> CurrentStockData:
    defaults: dict[str, float | str] = {
        "ticker": "TEST",
        "currency": "USD",
        "revenue": 1000.0,
        "net_income": 100.0,
        "earnings_per_share": 1.0,
        "free_cash_flow": 90.0,
        "diluted_average_shares": 100.0,
        "profit_margin": 0.10,
        "revenue_growth": 0.05,
        "mean_revenue_growth": 0.05,
        "cash_conversion_ratio": 0.90,
        "mean_cash_conversion_ratio": 0.90,
        "current_price": 50.0,
        "current_pe": 50.0,
        "median_pe": 20.0,
        "sector_pe": 22.0,
    }
    return CurrentStockData(**{**defaults, **overrides})  # type: ignore[arg-type]


def make_inputs(**overrides: float | str) -> DCFInputs:
    defaults: dict[str, float | str] = {
        "projected_margin_5y": 0.12,
        "projected_margin_10y": 0.12,
        "projected_growth_5y": 0.08,
        "projected_growth_10y": 0.06,
        "discount_rate": 0.10,
        "terminal_pe": 20.0,
    }
    return DCFInputs(**{**defaults, **overrides})  # type: ignore[arg-type]


def legacy_total_value(data: CurrentStockData, inputs: DCFInputs) -> float:
    """Pre-guardrail formula (FCF = Net Income, CC = 100%) computed in plain Python."""
    revenue = data.revenue
    total = 0.0
    net_income_10 = 0.0
    for year in range(1, 11):
        if year <= 5:
            rate = inputs.projected_growth_5y
            margin = (
                inputs.projected_margin_5y - data.profit_margin
            ) / 5 * year + data.profit_margin
        else:
            rate = (inputs.projected_growth_10y - inputs.projected_growth_5y) / 5 * (
                year - 5
            ) + inputs.projected_growth_5y
            margin = (inputs.projected_margin_10y - inputs.projected_margin_5y) / 5 * (
                year - 5
            ) + inputs.projected_margin_5y
        revenue *= 1 + rate
        net_income = revenue * margin
        total += net_income / (1 + inputs.discount_rate) ** year
        if year == 10:
            net_income_10 = net_income
    terminal_value = net_income_10 * inputs.terminal_pe / (1 + inputs.discount_rate) ** 10
    return total + terminal_value


# ---------------------------------------------------------------------------
# A. Cash Conversion
# ---------------------------------------------------------------------------


def test_legacy_inputs_without_cc_fields_are_backward_compatible() -> None:
    """Legacy JSON payloads (no CC fields) must yield identical results to the old formula."""
    data = make_stock_data()
    inputs = DCFInputs(
        projected_margin_5y=0.12,
        projected_margin_10y=0.15,
        projected_growth_5y=0.08,
        projected_growth_10y=0.05,
        discount_rate=0.09,
        terminal_pe=18.0,
    )
    assert inputs.cc_mode == "constant"
    assert inputs.constant_cc == 1.0

    df = _project_cashflows(data, inputs)
    assert df["cc"].to_list() == pytest.approx([1.0] * 10)
    assert df["fcf"].to_list() == pytest.approx(df["net_income"].to_list())

    result = run_dcf_simulation(data, inputs)
    assert result.total_value == pytest.approx(legacy_total_value(data, inputs))


def test_constant_cc_scales_fcf_pv_exactly_and_keeps_tv_unchanged() -> None:
    """FCF PV scales exactly by the constant CC; Terminal Value (NI-based) is unchanged."""
    data = make_stock_data()
    base = run_dcf_simulation(data, make_inputs(cc_mode="constant", constant_cc=1.0))
    scaled = run_dcf_simulation(data, make_inputs(cc_mode="constant", constant_cc=0.83))

    df = _project_cashflows(data, make_inputs(cc_mode="constant", constant_cc=0.83))
    assert df["cc"].to_list() == pytest.approx([0.83] * 10)
    assert df["fcf"].to_list() == pytest.approx([ni * 0.83 for ni in df["net_income"].to_list()])

    fcf_pv_base = base.total_value - base.terminal_value
    fcf_pv_scaled = scaled.total_value - scaled.terminal_value
    assert fcf_pv_scaled == pytest.approx(fcf_pv_base * 0.83)
    assert scaled.terminal_value == pytest.approx(base.terminal_value)
    assert scaled.terminal_value_per_share == pytest.approx(base.terminal_value_per_share)


def test_linear_cc_matches_constant_mode_when_flat() -> None:
    """current_cc == projected_cc_5y == projected_cc_10y -> linear == constant exactly."""
    data = make_stock_data(cash_conversion_ratio=0.80, mean_cash_conversion_ratio=0.80)
    linear = run_dcf_simulation(
        data,
        make_inputs(cc_mode="linear", projected_cc_5y=0.80, projected_cc_10y=0.80),
    )
    constant = run_dcf_simulation(data, make_inputs(cc_mode="constant", constant_cc=0.80))
    assert linear.total_value == pytest.approx(constant.total_value)
    assert linear.terminal_value == pytest.approx(constant.terminal_value)


def test_linear_cc_interpolation_matches_margin_pattern() -> None:
    data = make_stock_data(cash_conversion_ratio=0.60)
    inputs = make_inputs(cc_mode="linear", projected_cc_5y=0.80, projected_cc_10y=1.00)
    df = _project_cashflows(data, inputs)
    cc = df.sort("year")["cc"].to_list()
    # Years 1-5: 0.60 -> 0.80 (steps of 0.04); Years 6-10: 0.80 -> 1.00 (steps of 0.04)
    assert cc == pytest.approx([0.64, 0.68, 0.72, 0.76, 0.80, 0.84, 0.88, 0.92, 0.96, 1.00])


def test_projection_yields_required_columns() -> None:
    df = _project_cashflows(make_stock_data(), make_inputs())
    assert isinstance(df, pl.DataFrame)
    for col in ["year", "net_income", "cc", "fcf", "discounted_fcf"]:
        assert col in df.columns
    assert len(df) == 10
