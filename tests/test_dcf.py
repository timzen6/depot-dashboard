"""Reverse DCF guardrail and reliable valuation-reference tests.

Covers cash conversion, terminal P/E checks, value distributions, observed/scenario FCF yields,
strict EUR targets, and model-only median P/E handling. Scenario calculations must remain unchanged
when descriptive median history is missing or invalid.
"""

import json
import math
from dataclasses import asdict
from datetime import date
from typing import Any

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import BASELINE_SCHEMA, empty_baseline
from src.app.logic.dcf import stack_value_distribution
from src.app.views.dcf import _format_model_median_pe, _terminal_pe_default
from src.research.dataset import MarketDataset
from src.research.dcf import (
    DcfBaseline,
    DCFInputs,
    NamedDcfScenario,
    _project_cashflows,
    cc_soft_cap_warning,
    check_terminal_pe,
    compute_value_distribution,
    currencies_comparable,
    get_dcf_baseline,
    run_dcf_scenarios,
    run_dcf_simulation,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_stock_data(**overrides: Any) -> DcfBaseline:
    defaults: dict[str, Any] = {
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
        "current_price_date": date(2026, 12, 22),
        "price_currency": "USD",
        "current_pe": 50.0,
        "model_p50": 20.0,
        "sector_pe": 22.0,
        "observed_fcf_yield": 0.018,
        "observed_fcf_source": "TTM",
        "observed_fcf_report_date": date(2026, 12, 15),
        "annual_fcf_yield": 0.018,
        "base_year_date": date(2026, 12, 15),
        "annual_history": [],
        "mean_profit_margin": 0.10,
        "current_price_eur": None,
        "current_price_eur_fx_reason": None,
    }
    return DcfBaseline(**{**defaults, **overrides})


def make_inputs(**overrides: Any) -> DCFInputs:
    defaults: dict[str, Any] = {
        "projected_margin_5y": 0.12,
        "projected_margin_10y": 0.12,
        "projected_growth_5y": 0.08,
        "projected_growth_10y": 0.06,
        "discount_rate": 0.10,
        "terminal_pe": 20.0,
    }
    return DCFInputs(**{**defaults, **overrides})


def make_baseline(**overrides: Any) -> pl.DataFrame:
    row: dict[str, Any] = {column: None for column in BASELINE_SCHEMA}
    row.update(
        {
            "ticker": "TEST",
            "metric": "pe_ratio",
            "as_of_date": date(2026, 12, 22),
            "p20": 18.0,
            "p35": 20.0,
            "p50": 23.0,
            "p65": 26.0,
            "p80": 29.0,
            "observation_count": 60,
            "first_observation_date": date(2021, 12, 31),
            "last_observation_date": date(2026, 11, 30),
            "report_count": 5,
            "model_good": 18.0,
            "model_fair": 23.0,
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


def empty_fx() -> FXEngine:
    return FXEngine(
        pl.DataFrame(schema={"ticker": pl.String, "date": pl.Date, "close": pl.Float64})
    )


def make_extract_dashboard(baselines: pl.DataFrame) -> MarketDataset:
    prices = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "date": date(2026, 12, 22),
                "close": 50.0,
                "currency": "USD",
                "pe_ratio": 25.0,
                "forward_pe": 20.0,
                "median_pe": 999.0,
                "fcf": 120.0,
                "fcf_shares": 100.0,
                "fcf_currency": "USD",
                "fcf_source": "TTM",
                "fcf_metric_date": date(2026, 12, 15),
            }
        ]
    )
    fundamentals = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "date": date(2026, 12, 15),
                "period_type": "annual",
                "currency": "USD",
                "revenue": 1000.0,
                "net_income": 100.0,
                "free_cash_flow": 90.0,
                "diluted_average_shares": 100.0,
                "roce": 0.15,
                "net_profit_margin": 0.10,
                "ebit_margin": 0.20,
                "revenue_growth": 0.05,
                "diluted_eps": 1.0,
                "cash_conversion_ratio": 0.90,
            }
        ]
    )
    metadata = pl.DataFrame([{"ticker": "TEST", "sector": "Technology"}])
    return MarketDataset(
        prices=prices,
        fundamentals=fundamentals,
        metadata=metadata,
        valuation_baselines=baselines,
    )


def legacy_total_value(data: DcfBaseline, inputs: DCFInputs) -> float:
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


@pytest.mark.parametrize(
    ("terminal_pe", "discount_rate", "cc_10", "growth_10y", "status", "implied_g", "implied_pe"),
    [
        # green: g = (1.5 - 1) / 16 = 3.125%
        (15.0, 0.10, 1.0, 0.05, "ok", 0.03125, 21.0),
        # green boundary: PE solving g_implied == 3.5% exactly
        (1.035 / 0.065, 0.10, 1.0, 0.05, "ok", 0.035, 21.0),
        # yellow boundary: g = (2.1 - 1) / 22 = 5.0% exactly
        (21.0, 0.10, 1.0, 0.05, "warn", 0.05, 21.0),
        # red: g = 1.2 / 23 ≈ 5.22%
        (22.0, 0.10, 1.0, 0.05, "error", 1.2 / 23, 21.0),
        # hard cap (PE > 28) overrides a green implied g of 1.5%
        (29.0, 0.05, 1.0, 0.03, "error", 0.015, 1.03 / 0.02),
        # plan example: 30x at 9% with 95% CC -> g ≈ 5.6%
        (30.0, 0.09, 0.95, 0.05, "error", (30 * 0.09 - 0.95) / 30.95, 0.95 * 1.05 / 0.04),
    ],
)
def test_check_terminal_pe_thresholds(
    terminal_pe: float,
    discount_rate: float,
    cc_10: float,
    growth_10y: float,
    status: str,
    implied_g: float,
    implied_pe: float,
) -> None:
    check = check_terminal_pe(terminal_pe, discount_rate, cc_10, growth_10y, 20.0)
    assert check.status == status
    assert check.implied_g == pytest.approx(implied_g)
    assert check.implied_pe == pytest.approx(implied_pe)


def test_check_terminal_pe_edge_discount_rate_not_above_growth() -> None:
    # r <= g: implied PE undefined, dedicated warning message, never crashes
    check = check_terminal_pe(20.0, 0.05, 1.0, 0.06, 18.0)
    assert check.implied_pe is None
    assert check.implied_g == pytest.approx(0.0)  # traffic light still works
    assert check.status == "ok"


def test_check_terminal_pe_edge_non_positive_terminal_pe() -> None:
    check = check_terminal_pe(0.0, 0.10, 1.0, 0.05, 20.0)
    assert check.status == "error"
    assert check.implied_g is None
    assert check.implied_pe is None
    assert check.messages


def test_check_terminal_pe_valid_median_describes_model_p50() -> None:
    check = check_terminal_pe(20.0, 0.10, 1.0, 0.05, 20.0)
    assert check.messages[0] == (
        "For reference: this company's five-year monthly model median P/E (P50) is 20.0x. "
        "Note: a high median P/E reflects past growth — a terminal P/E must be justifiable by "
        "growth that can persist forever."
    )


@pytest.mark.parametrize("median_pe", [None, float("nan"), float("inf"), float("-inf"), 0.0, -10.0])
def test_check_terminal_pe_invalid_median_preserves_calculations(
    median_pe: float | None,
) -> None:
    reference = check_terminal_pe(20.0, 0.10, 1.0, 0.05, 20.0)
    check = check_terminal_pe(20.0, 0.10, 1.0, 0.05, median_pe)

    assert "N/A" in check.messages[0]
    assert check.messages[1:] == reference.messages[1:]
    assert check.status == reference.status
    assert check.summary == reference.summary
    assert check.implied_g == pytest.approx(reference.implied_g)
    assert check.implied_pe == pytest.approx(reference.implied_pe)


def test_run_dcf_simulation_allows_missing_model_median() -> None:
    reference = run_dcf_simulation(make_stock_data(), make_inputs())
    result = run_dcf_simulation(make_stock_data(model_p50=None), make_inputs())

    assert result.total_value == pytest.approx(reference.total_value)
    assert result.terminal_pe_check.implied_g == pytest.approx(
        reference.terminal_pe_check.implied_g
    )
    assert result.terminal_pe_check.implied_pe == pytest.approx(
        reference.terminal_pe_check.implied_pe
    )
    assert "N/A" in result.terminal_pe_check.messages[0]


@pytest.mark.parametrize(("model_reliable", "expected"), [(True, 23.0), (False, None)])
def test_extract_data_uses_only_reliable_model_p50(
    model_reliable: bool, expected: float | None
) -> None:
    data = make_extract_dashboard(make_baseline(model_reliable=model_reliable))

    result = get_dcf_baseline(data, empty_fx(), "TEST")

    assert result.model_p50 == expected


def test_extract_data_without_model_baseline_has_no_median() -> None:
    result = get_dcf_baseline(make_extract_dashboard(empty_baseline()), empty_fx(), "TEST")
    assert result.model_p50 is None


@pytest.mark.parametrize("median_pe", [None, float("nan"), float("inf"), float("-inf"), 0.0, -10.0])
def test_model_median_view_displays_invalid_values_as_na(median_pe: float | None) -> None:
    assert _format_model_median_pe(median_pe) == "N/A"


@pytest.mark.parametrize("sector_pe", [None, float("nan"), float("inf"), float("-inf"), 0.0, -10.0])
def test_terminal_pe_default_falls_back_from_invalid_sector(sector_pe: float | None) -> None:
    data = make_stock_data(sector_pe=sector_pe, model_p50=20.0)
    assert _terminal_pe_default(data) == 20.0


def test_terminal_pe_default_priority_fallback_and_clamping() -> None:
    assert _terminal_pe_default(make_stock_data(sector_pe=22.0, model_p50=20.0)) == 22.0
    assert _terminal_pe_default(make_stock_data(sector_pe=None, model_p50=None)) == 15.0
    assert _terminal_pe_default(make_stock_data(sector_pe=100.0)) == 50.0
    assert _terminal_pe_default(make_stock_data(sector_pe=1.0)) == 5.0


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

    tv_bar = dist.filter(pl.col("is_terminal"))
    assert tv_bar["value_per_share"].item() == pytest.approx(result.terminal_value_per_share)


def test_value_distribution_default_cc_matches_legacy_result() -> None:
    data = make_stock_data()
    inputs = make_inputs()  # legacy: CC = 1.0 constant
    dist = compute_value_distribution(data, inputs)
    expected = legacy_total_value(data, inputs) / data.diluted_average_shares
    assert dist["value_per_share"].sum() == pytest.approx(expected)


def test_stack_value_distribution_keeps_year_segments_in_buckets() -> None:
    data = make_stock_data()
    inputs = make_inputs(cc_mode="constant", constant_cc=0.83)
    dist = compute_value_distribution(data, inputs)
    stacked = stack_value_distribution(dist)

    assert len(stacked) == 11
    expected_buckets = ["Years 1-5"] * 5 + ["Years 6-10"] * 5 + ["Terminal Value"]
    assert stacked["bucket"].to_list() == expected_buckets
    assert stacked["segment"].to_list() == [f"Year {y}" for y in range(1, 11)] + ["Terminal Value"]
    assert stacked["is_terminal"].to_list() == [False] * 10 + [True]
    # Sums are preserved: stacked total == 11-bar total
    assert stacked["value_per_share"].sum() == pytest.approx(dist["value_per_share"].sum())
    # Each segment keeps its original per-year value
    fcf_only = dist.filter(~pl.col("is_terminal")).sort("year")
    assert stacked.filter(~pl.col("is_terminal"))["value_per_share"].to_list() == pytest.approx(
        fcf_only["value_per_share"].to_list()
    )


def test_check_terminal_pe_explains_ceiling_with_concrete_pe_anchor() -> None:
    """V-like case: PE 25 at r=10%, CC=100% -> g_implied = 5.77% -> red."""
    check = check_terminal_pe(25.0, 0.10, 1.0, 0.07, 31.5)
    assert check.status == "error"
    assert check.implied_g == pytest.approx((25.0 * 0.10 - 1.0) / 26.0)
    assert check.implied_g == pytest.approx(0.0577, abs=0.0005)
    assert check.implied_pe == pytest.approx(1.07 / 0.03)


def test_check_terminal_pe_edge_discount_rate_equals_growth() -> None:
    """r == g exactly: no ZeroDivisionError, implied_pe is None with a clear message."""
    check = check_terminal_pe(20.0, 0.05, 1.0, 0.05, 18.0)
    assert check.implied_pe is None
    assert check.implied_g == pytest.approx(0.0)


def test_check_terminal_pe_negative_implied_g_is_ok_but_ultra_conservative() -> None:
    """implied_g < 0 (terminal_pe=8, r=10%, cc=100% -> g = -2.22%) is still green."""
    check = check_terminal_pe(8.0, 0.10, 1.0, 0.05, 20.0)
    assert check.implied_g == pytest.approx((8.0 * 0.10 - 1.0) / 9.0)
    assert check.implied_g < 0
    assert check.status == "ok"


# ---------------------------------------------------------------------------
# D. cc_mode isolation
# ---------------------------------------------------------------------------


def test_linear_mode_ignores_constant_cc() -> None:
    """In linear mode, changing constant_cc must have zero effect on the result."""
    data = make_stock_data()
    base = run_dcf_simulation(
        data,
        make_inputs(
            cc_mode="linear", constant_cc=0.50, projected_cc_5y=0.80, projected_cc_10y=0.90
        ),
    )
    other = run_dcf_simulation(
        data,
        make_inputs(
            cc_mode="linear", constant_cc=1.00, projected_cc_5y=0.80, projected_cc_10y=0.90
        ),
    )
    assert base.total_value == pytest.approx(other.total_value)
    assert base.pv_fcf_total == pytest.approx(other.pv_fcf_total)


def test_constant_mode_ignores_projected_cc() -> None:
    """In constant mode, changing projected_cc_5y/10y must have zero effect on the result."""
    data = make_stock_data()
    base = run_dcf_simulation(
        data,
        make_inputs(
            cc_mode="constant", constant_cc=0.83, projected_cc_5y=0.10, projected_cc_10y=0.20
        ),
    )
    other = run_dcf_simulation(
        data,
        make_inputs(
            cc_mode="constant", constant_cc=0.83, projected_cc_5y=1.00, projected_cc_10y=1.10
        ),
    )
    assert base.total_value == pytest.approx(other.total_value)
    assert base.pv_fcf_total == pytest.approx(other.pv_fcf_total)


# ---------------------------------------------------------------------------
# E. CC soft-cap safeguard (CC > 1.05) in both modes
# ---------------------------------------------------------------------------


def test_cc_soft_cap_warning_constant_mode() -> None:
    assert cc_soft_cap_warning(make_inputs(cc_mode="constant", constant_cc=1.10)) is not None
    assert cc_soft_cap_warning(make_inputs(cc_mode="constant", constant_cc=1.05)) is None
    # inactive linear fields must not trigger in constant mode
    assert (
        cc_soft_cap_warning(
            make_inputs(
                cc_mode="constant", constant_cc=0.90, projected_cc_5y=1.20, projected_cc_10y=1.20
            )
        )
        is None
    )


def test_cc_soft_cap_warning_linear_mode() -> None:
    assert (
        cc_soft_cap_warning(
            make_inputs(cc_mode="linear", projected_cc_5y=0.90, projected_cc_10y=1.10)
        )
        is not None
    )
    assert (
        cc_soft_cap_warning(
            make_inputs(cc_mode="linear", projected_cc_5y=1.05, projected_cc_10y=1.05)
        )
        is None
    )
    # inactive constant_cc must not trigger in linear mode
    assert (
        cc_soft_cap_warning(
            make_inputs(
                cc_mode="linear", constant_cc=1.50, projected_cc_5y=0.90, projected_cc_10y=0.90
            )
        )
        is None
    )


# ---------------------------------------------------------------------------
# F. Enriched DCFResult payload + backward compatibility + JSON export
# ---------------------------------------------------------------------------


def test_dcf_result_enriched_fields_and_backward_compatibility() -> None:
    data = make_stock_data()
    inputs = make_inputs(cc_mode="constant", constant_cc=0.83)
    result = run_dcf_simulation(data, inputs)

    # legacy fields still present and consistent
    assert result.n_year == 10
    assert result.total_value == pytest.approx(result.pv_fcf_total + result.terminal_value)
    assert result.total_value_per_share == pytest.approx(
        result.total_value / data.diluted_average_shares
    )
    assert result.terminal_value_per_share == pytest.approx(
        result.terminal_value / data.diluted_average_shares
    )

    # new fields
    assert result.pv_fcf_total == pytest.approx(result.total_value - result.terminal_value)
    assert result.pv_fcf_per_share == pytest.approx(
        result.pv_fcf_total / data.diluted_average_shares
    )
    assert result.tv_share == pytest.approx(result.terminal_value / result.total_value)
    assert result.terminal_pe_check.status in {"ok", "warn", "error"}
    assert result.terminal_pe_check.messages

    # whole payload (as used by the page's JSON export via asdict) is serializable
    json.dumps(asdict(result), allow_nan=False)


def test_dcf_result_tv_share_safe_when_total_value_zero() -> None:
    """All-zero margins -> total_value == 0: tv_share must be 0.0, not ZeroDivisionError."""
    data = make_stock_data(profit_margin=0.0)
    inputs = make_inputs(projected_margin_5y=0.0, projected_margin_10y=0.0)
    result = run_dcf_simulation(data, inputs)
    assert result.total_value == 0.0
    assert result.tv_share == 0.0
    json.dumps(asdict(result))


def test_value_distribution_safe_when_total_value_zero() -> None:
    data = make_stock_data(profit_margin=0.0)
    inputs = make_inputs(projected_margin_5y=0.0, projected_margin_10y=0.0)
    dist = compute_value_distribution(data, inputs)
    assert dist["value_per_share"].sum() == 0.0


def test_negative_cash_conversion_flows_through_projection() -> None:
    data = make_stock_data(cash_conversion_ratio=-0.20, mean_cash_conversion_ratio=-0.20)
    result = run_dcf_simulation(data, make_inputs(cc_mode="constant", constant_cc=-0.20))
    assert result.pv_fcf_total < 0
    assert result.total_value == pytest.approx(result.pv_fcf_total + result.terminal_value)


@pytest.mark.parametrize("terminal_cc", [-15.0, -16.0])
def test_named_dcf_scenario_flags_undefined_terminal_growth(terminal_cc: float) -> None:
    inputs = make_inputs(terminal_pe=15.0, constant_cc=terminal_cc)
    (scenario,) = run_dcf_scenarios(
        make_stock_data(), empty_fx(), [NamedDcfScenario("Stress", inputs)]
    )
    check = scenario.result.terminal_pe_check
    assert scenario.result.pv_fcf_total < 0
    assert check.status == "error"
    assert check.implied_g is None


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"discount_rate": -1.0}, "discount_rate must be greater than -100%"),
        ({"projected_growth_5y": float("nan")}, "projected_growth_5y must be finite"),
        ({"terminal_pe": float("inf")}, "terminal_pe must be finite"),
        ({"constant_cc": float("inf")}, "constant_cc must be finite"),
        (
            {"cc_mode": "linear", "projected_cc_10y": float("inf")},
            "projected_cc_10y must be finite",
        ),
    ],
)
def test_named_dcf_scenario_rejects_invalid_assumptions(
    overrides: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        run_dcf_scenarios(
            make_stock_data(), empty_fx(), [NamedDcfScenario("Invalid", make_inputs(**overrides))]
        )


# ---------------------------------------------------------------------------
# G. Observed and scenario FCF yields
# ---------------------------------------------------------------------------


def test_extract_data_computes_observed_and_annual_fcf_yields_with_provenance() -> None:
    result = get_dcf_baseline(make_extract_dashboard(make_baseline()), empty_fx(), "TEST")

    assert result.observed_fcf_yield == pytest.approx(120.0 / 100.0 / 50.0)
    assert result.annual_fcf_yield == pytest.approx(90.0 / 100.0 / 50.0)
    assert result.observed_fcf_source == "TTM"
    assert result.observed_fcf_report_date == date(2026, 12, 15)
    assert result.current_price_date == date(2026, 12, 22)
    assert result.price_currency == "USD"


def test_extract_data_observed_fcf_yield_rejects_currency_mismatch() -> None:
    dashboard = make_extract_dashboard(make_baseline())
    dashboard.prices = dashboard.prices.with_columns(pl.lit("EUR").alias("fcf_currency"))

    result = get_dcf_baseline(dashboard, empty_fx(), "TEST")

    assert result.observed_fcf_yield is None
    assert result.annual_fcf_yield == pytest.approx(90.0 / 100.0 / 50.0)


def test_extract_data_annual_fcf_yield_rejects_currency_mismatch() -> None:
    dashboard = make_extract_dashboard(make_baseline())
    dashboard.fundamentals = dashboard.fundamentals.with_columns(pl.lit("EUR").alias("currency"))

    result = get_dcf_baseline(dashboard, empty_fx(), "TEST")

    assert result.annual_fcf_yield is None
    assert result.observed_fcf_yield == pytest.approx(120.0 / 100.0 / 50.0)


def test_gbp_pence_mismatch_preserves_native_math_but_disables_yields() -> None:
    assert not currencies_comparable("GBP", "GBp")
    dashboard = make_extract_dashboard(make_baseline())
    dashboard.prices = dashboard.prices.with_columns(
        pl.lit("GBp").alias("currency"),
        pl.lit("GBP").alias("fcf_currency"),
    )
    dashboard.fundamentals = dashboard.fundamentals.with_columns(pl.lit("GBP").alias("currency"))
    data = get_dcf_baseline(dashboard, empty_fx(), "TEST")

    result = run_dcf_simulation(data, make_inputs())
    reference = run_dcf_simulation(
        make_stock_data(currency="GBP", price_currency="GBP"), make_inputs()
    )

    assert data.observed_fcf_yield is None
    assert data.annual_fcf_yield is None
    assert result.forward_fcf_yield_y1 is None
    assert result.total_value == pytest.approx(reference.total_value)
    assert result.total_value_per_share == pytest.approx(reference.total_value_per_share)
    assert result.terminal_value == pytest.approx(reference.terminal_value)
    assert result.pv_fcf_total == pytest.approx(reference.pv_fcf_total)


def test_blank_currencies_disable_observed_annual_and_forward_yields() -> None:
    assert not currencies_comparable("", " ")
    assert not currencies_comparable("USD", " ")
    dashboard = make_extract_dashboard(make_baseline())
    dashboard.prices = dashboard.prices.with_columns(
        pl.lit(" ").alias("currency"),
        pl.lit("\t").alias("fcf_currency"),
    )
    dashboard.fundamentals = dashboard.fundamentals.with_columns(pl.lit("").alias("currency"))
    data = get_dcf_baseline(dashboard, empty_fx(), "TEST")

    result = run_dcf_simulation(data, make_inputs())

    assert data.observed_fcf_yield is None
    assert data.annual_fcf_yield is None
    assert result.forward_fcf_yield_y1 is None


@pytest.mark.parametrize("value", [None, 0.0, -1.0, float("nan"), float("inf")])
@pytest.mark.parametrize("column", ["fcf", "fcf_shares", "close"])
def test_extract_data_observed_fcf_yield_guards_invalid_inputs(
    column: str, value: float | None
) -> None:
    dashboard = make_extract_dashboard(make_baseline())
    dashboard.prices = dashboard.prices.with_columns(pl.lit(value).alias(column))

    result = get_dcf_baseline(dashboard, empty_fx(), "TEST")

    if column == "fcf" and value is not None and math.isfinite(value):
        assert result.observed_fcf_yield == pytest.approx(value / 100.0 / 50.0)
    else:
        assert result.observed_fcf_yield is None


@pytest.mark.parametrize("value", [None, 0.0, -1.0, float("nan"), float("inf")])
@pytest.mark.parametrize("column", ["free_cash_flow", "diluted_average_shares", "close"])
def test_extract_data_annual_fcf_yield_guards_invalid_inputs(
    column: str, value: float | None
) -> None:
    dashboard = make_extract_dashboard(make_baseline())
    if column == "close":
        dashboard.prices = dashboard.prices.with_columns(pl.lit(value).alias(column))
    else:
        dashboard.fundamentals = dashboard.fundamentals.with_columns(pl.lit(value).alias(column))

    result = get_dcf_baseline(dashboard, empty_fx(), "TEST")

    if column == "free_cash_flow" and value is not None and math.isfinite(value):
        assert result.annual_fcf_yield == pytest.approx(value / 100.0 / 50.0)
    else:
        assert result.annual_fcf_yield is None


def test_dcf_result_year_1_fcf_yield_formulas() -> None:
    data = make_stock_data()
    inputs = make_inputs(cc_mode="constant", constant_cc=0.83)
    projected = _project_cashflows(data, inputs)

    result = run_dcf_simulation(data, inputs)

    expected_fcf_1_per_share = projected.select(pl.col("fcf").first()).item() / 100.0
    assert result.fcf_year_1_per_share == pytest.approx(expected_fcf_1_per_share)
    assert result.implied_fcf_yield_y1 == pytest.approx(
        expected_fcf_1_per_share / result.total_value_per_share
    )
    assert result.forward_fcf_yield_y1 == pytest.approx(expected_fcf_1_per_share / 50.0)
    assert result.implied_pe == pytest.approx(result.total_value_per_share / 1.0)


def test_forward_fcf_yield_rejects_currency_mismatch_without_changing_native_math() -> None:
    comparable = run_dcf_simulation(make_stock_data(), make_inputs())
    mismatched = run_dcf_simulation(make_stock_data(price_currency="EUR"), make_inputs())

    assert mismatched.forward_fcf_yield_y1 is None
    assert mismatched.implied_fcf_yield_y1 == pytest.approx(comparable.implied_fcf_yield_y1)
    assert mismatched.total_value_per_share == pytest.approx(comparable.total_value_per_share)


@pytest.mark.parametrize("price", [0.0, -1.0, float("nan"), float("inf"), float("-inf")])
def test_forward_fcf_yield_guards_invalid_current_price(price: float) -> None:
    result = run_dcf_simulation(make_stock_data(current_price=price), make_inputs())

    assert result.forward_fcf_yield_y1 is None
    assert result.implied_fcf_yield_y1 is not None


def test_implied_fcf_yield_guards_zero_and_negative_dcf_value() -> None:
    zero = run_dcf_simulation(
        make_stock_data(profit_margin=0.0),
        make_inputs(projected_margin_5y=0.0, projected_margin_10y=0.0),
    )
    negative = run_dcf_simulation(
        make_stock_data(profit_margin=-0.10),
        make_inputs(projected_margin_5y=-0.10, projected_margin_10y=-0.10),
    )

    assert zero.total_value_per_share == 0.0
    assert zero.implied_fcf_yield_y1 is None
    assert negative.total_value_per_share < 0.0
    assert negative.implied_fcf_yield_y1 is None
    assert negative.tv_share is None


def test_implied_fcf_yield_guards_non_finite_dcf_value() -> None:
    result = run_dcf_simulation(make_stock_data(), make_inputs(terminal_pe=1e308))

    assert result.total_value is None
    assert result.terminal_value is None
    assert result.pv_fcf_total is not None
    assert result.total_value_per_share is None
    assert result.implied_fcf_yield_y1 is None
    assert result.tv_share is None
    json.dumps(asdict(result), allow_nan=False)


def test_dcf_scenario_with_overflowing_fcf_and_fair_terminal_pe_is_json_safe() -> None:
    (scenario,) = run_dcf_scenarios(
        make_stock_data(),
        empty_fx(),
        [NamedDcfScenario("Overflow", make_inputs(constant_cc=1e308))],
    )

    assert scenario.result.pv_fcf_total is None
    assert scenario.result.total_value is None
    assert scenario.result.terminal_value is not None
    assert scenario.result.terminal_pe_check.implied_pe is None
    assert scenario.value_per_share_eur is None
    assert scenario.value_eur_fx_reason == "invalid native amount for EUR conversion"
    json.dumps(asdict(scenario), allow_nan=False)


def test_dcf_scenario_with_overflowing_terminal_discount_factor_is_json_safe() -> None:
    result = run_dcf_simulation(make_stock_data(), make_inputs(discount_rate=1e40))

    assert result.terminal_value == 0.0
    json.dumps(asdict(result), allow_nan=False)


@pytest.mark.parametrize("shares", [None, 0.0, -1.0, float("nan"), float("inf")])
def test_invalid_shares_make_per_share_metrics_unavailable_without_changing_totals(
    shares: float | None,
) -> None:
    data = make_stock_data(diluted_average_shares=shares)
    reference = run_dcf_simulation(make_stock_data(), make_inputs())

    result = run_dcf_simulation(data, make_inputs())
    distribution = compute_value_distribution(data, make_inputs())

    assert result.total_value == pytest.approx(reference.total_value)
    assert result.terminal_value == pytest.approx(reference.terminal_value)
    assert result.total_value_per_share is None
    assert result.terminal_value_per_share is None
    assert result.pv_fcf_per_share is None
    assert result.fcf_year_1_per_share is None
    assert result.implied_fcf_yield_y1 is None
    assert result.forward_fcf_yield_y1 is None
    assert result.implied_pe is None
    assert result.tv_share == pytest.approx(reference.tv_share)
    assert distribution.is_empty()
    assert distribution.columns == ["year", "value_per_share", "label", "is_terminal"]


@pytest.mark.parametrize("eps", [0.0, -1.0, float("nan"), float("inf")])
def test_implied_pe_guards_invalid_eps(eps: float) -> None:
    result = run_dcf_simulation(make_stock_data(earnings_per_share=eps), make_inputs())

    assert result.total_value_per_share is not None
    assert result.implied_pe is None


# ---------------------------------------------------------------------------
# H. Strict EUR targets leave native DCF results untouched
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("currency", ["USD", "KRW"])
def test_named_dcf_scenarios_preserve_native_parity_with_strict_eur(currency: str) -> None:
    engine = FXEngine(
        pl.DataFrame(
            {
                "ticker": ["EURUSD=X"],
                "date": [date(2026, 12, 22)],
                "close": [1.25],
            }
        )
    )
    dataset = make_extract_dashboard(make_baseline())
    dataset.fundamentals = dataset.fundamentals.with_columns(currency=pl.lit(currency))
    dataset.prices = dataset.prices.with_columns(currency=pl.lit(currency))
    data = get_dcf_baseline(dataset, engine, "TEST")
    scenarios = [
        NamedDcfScenario("Base", make_inputs()),
        NamedDcfScenario("Stress", make_inputs(terminal_pe=12.0, cc_mode="linear")),
    ]
    results = run_dcf_scenarios(data, engine, scenarios)
    assert [result.name for result in results] == ["Base", "Stress"]
    assert data.current_price == 50.0
    assert data.current_price_eur == (40.0 if currency == "USD" else None)
    for scenario, result in zip(scenarios, results, strict=True):
        assert result.result == run_dcf_simulation(data, scenario.inputs)
        native_value = result.result.total_value_per_share
        assert native_value is not None
        assert result.value_eur_fx_reason == data.current_price_eur_fx_reason
        if currency == "KRW":
            assert result.value_per_share_eur is None
            assert "unsupported currency KRW" in (result.value_eur_fx_reason or "")
        else:
            assert result.value_per_share_eur == pytest.approx(native_value / 1.25)
            assert result.value_eur_fx_reason is None


def test_dcf_baseline_uses_five_annual_reports_and_finite_means() -> None:
    dataset = make_extract_dashboard(make_baseline())
    dataset.fundamentals = pl.concat(
        [
            dataset.fundamentals.with_columns(
                date=pl.lit(date(year, 12, 15)),
                report_date=pl.lit(None if year == 2026 else date(year, 12, 31), dtype=pl.Date),
                revenue_growth=pl.lit(float("nan") if year == 2025 else (year - 2020) / 100),
            )
            for year in range(2020, 2027)
        ]
    )
    baseline = get_dcf_baseline(dataset, empty_fx(), "TEST")
    assert baseline.base_year_date == date(2026, 12, 15)
    assert [year.date.year for year in baseline.annual_history] == list(range(2022, 2027))
    assert baseline.annual_history[-2].date == date(2025, 12, 31)
    assert baseline.annual_history[-2].revenue_growth is None
    assert baseline.mean_revenue_growth == pytest.approx(0.0375)
    assert baseline.mean_profit_margin == pytest.approx(0.10)
    assert baseline.mean_cash_conversion_ratio == pytest.approx(0.90)
