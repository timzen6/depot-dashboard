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
    check_terminal_pe,
    compute_value_distribution,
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


# ---------------------------------------------------------------------------
# B. Terminal PE Plausibility Check (Reverse Gordon Growth)
# ---------------------------------------------------------------------------


def test_check_terminal_pe_green_below_3_5pct() -> None:
    # r=10%, cc=1.0, PE=15 -> g_implied = (1.5 - 1) / 16 = 3.125%
    check = check_terminal_pe(15.0, 0.10, 1.0, 0.05, 20.0)
    assert check.status == "ok"
    assert check.implied_g == pytest.approx(0.03125)
    assert check.implied_pe == pytest.approx(1.0 * 1.05 / 0.05)  # 21.0x


def test_check_terminal_pe_green_boundary_exactly_3_5pct() -> None:
    # PE solving g_implied == 3.5% exactly: PE = cc * (1 + g) / (r - g)
    pe = 1.0 * (1 + 0.035) / (0.10 - 0.035)
    check = check_terminal_pe(pe, 0.10, 1.0, 0.05, 20.0)
    assert check.implied_g == pytest.approx(0.035)
    assert check.status == "ok"  # <= 3.5% is green


def test_check_terminal_pe_yellow_boundary_exactly_5pct() -> None:
    # PE=21, r=10%, cc=1.0 -> g_implied = (2.1 - 1) / 22 = 5.0% exactly -> yellow
    check = check_terminal_pe(21.0, 0.10, 1.0, 0.05, 20.0)
    assert check.implied_g == pytest.approx(0.05)
    assert check.status == "warn"


def test_check_terminal_pe_red_above_5pct() -> None:
    # PE=22 -> g_implied = 1.2 / 23 ≈ 5.22%
    check = check_terminal_pe(22.0, 0.10, 1.0, 0.05, 20.0)
    assert check.status == "error"
    assert check.implied_g == pytest.approx(1.2 / 23)


def test_check_terminal_pe_hard_cap_overrides_green_growth() -> None:
    # PE=29 > 28 hard cap, even though g_implied = (29*0.05 - 1) / 30 = 1.5% is green
    check = check_terminal_pe(29.0, 0.05, 1.0, 0.03, 20.0)
    assert check.implied_g == pytest.approx(0.015)
    assert check.status == "error"


def test_check_terminal_pe_plan_example_30x_at_9pct_with_95pct_cc() -> None:
    # Manual UI check from the plan: g_implied ≈ 5.6% -> red
    check = check_terminal_pe(30.0, 0.09, 0.95, 0.05, 20.0)
    assert check.implied_g == pytest.approx((30 * 0.09 - 0.95) / (30 + 0.95))
    assert check.implied_g == pytest.approx(0.056, abs=0.001)
    assert check.status == "error"


def test_check_terminal_pe_edge_discount_rate_not_above_growth() -> None:
    # r <= g: implied PE undefined, dedicated warning message, never crashes
    check = check_terminal_pe(20.0, 0.05, 1.0, 0.06, 18.0)
    assert check.implied_pe is None
    assert any("not computable" in m for m in check.messages)
    assert check.implied_g == pytest.approx(0.0)  # traffic light still works
    assert check.status == "ok"


def test_check_terminal_pe_edge_non_positive_terminal_pe() -> None:
    check = check_terminal_pe(0.0, 0.10, 1.0, 0.05, 20.0)
    assert check.status == "error"
    assert check.implied_g is None
    assert check.implied_pe is None
    assert check.messages


def test_check_terminal_pe_messages_reference_median_pe() -> None:
    check = check_terminal_pe(20.0, 0.10, 1.0, 0.05, 18.5)
    assert any("18.5" in m for m in check.messages)


# ---------------------------------------------------------------------------
# C. Annual Value Distribution
# ---------------------------------------------------------------------------


def test_value_distribution_has_11_bars_and_sums_to_total() -> None:
    data = make_stock_data()
    inputs = make_inputs(cc_mode="constant", constant_cc=0.83)
    result = run_dcf_simulation(data, inputs)
    dist = compute_value_distribution(data, inputs)

    assert len(dist) == 11
    assert dist["is_terminal"].to_list() == [False] * 10 + [True]
    assert dist["label"].to_list() == [f"Year {y}" for y in range(1, 11)] + ["Terminal Value"]
    assert dist["value_per_share"].sum() == pytest.approx(result.total_value_per_share)

    expected_tv_share = result.terminal_value_per_share / result.total_value_per_share
    assert dist["tv_share"].to_list() == pytest.approx([expected_tv_share] * 11)
    tv_bar = dist.filter(pl.col("is_terminal"))
    assert tv_bar["value_per_share"].item() == pytest.approx(result.terminal_value_per_share)


def test_value_distribution_default_cc_matches_legacy_result() -> None:
    data = make_stock_data()
    inputs = make_inputs()  # legacy: CC = 1.0 constant
    dist = compute_value_distribution(data, inputs)
    expected = legacy_total_value(data, inputs) / data.diluted_average_shares
    assert dist["value_per_share"].sum() == pytest.approx(expected)
