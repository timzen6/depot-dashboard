"""Shared interactive EUR-first valuation scenario cards."""

import math
from typing import Literal, cast

import streamlit as st

from src.app.logic.valuation_scenarios import (
    ScenarioMode,
    ScenarioResult,
    ValuationSnapshot,
    solve_valuation_scenario,
)

ScenarioSurface = Literal["startpage", "asset_detail"]
_MODE_LABELS: dict[ScenarioMode, str] = {
    "price_eur": "Limit (€)",
    "pe": "P/E (×)",
    "fcf_yield_pct": "FCF Yield (%)",
}
_MODE_INPUTS: dict[ScenarioMode, tuple[str, float, str]] = {
    "price_eur": ("Limit (€)", 1.0, "e.g. 100.00"),
    "pe": ("Target P/E (×)", 0.5, "e.g. 20.0"),
    "fcf_yield_pct": ("Target FCF Yield (%)", 0.1, "e.g. 5.0"),
}


def scenario_widget_key(
    surface: ScenarioSurface,
    ticker: str,
    slot: int,
    widget: str,
) -> str:
    """Keep widget state independent across surfaces, tickers, and scenario slots."""
    return f"val_scen_{surface}_{ticker}_{slot}_{widget}"


def _format_value(value: float | None, *, suffix: str = "", decimals: int = 2) -> str:
    if value is None or not math.isfinite(value):
        return "N/A"
    return f"{value:,.{decimals}f}{suffix}"


def _format_delta(value: float | None) -> str:
    if value is None or not math.isfinite(value):
        return "N/A"
    return f"{value:+,.2f}%"


def _leg_caption(source: str | None, reason: str | None) -> str:
    provenance = source or "Provenance unavailable"
    return f"{provenance} · {reason}" if reason else provenance


def _render_snapshot_strip(snapshot: ValuationSnapshot) -> None:
    close_column, pe_column, fcf_column, forward_column = st.columns(4)
    with close_column:
        st.metric("Close (EUR)", _format_value(snapshot.close_eur, suffix=" €"))
        quote_date = snapshot.price_date.isoformat() if snapshot.price_date else "date unavailable"
        st.caption(f"Quote as of {quote_date}")
        if snapshot.currency != "EUR" and snapshot.close_native is not None:
            st.caption(f"Native close: {snapshot.close_native:,.2f} {snapshot.currency or 'N/A'}")
        if snapshot.fx_reason:
            st.caption(f"FX unavailable: {snapshot.fx_reason}")
        elif snapshot.price_reason:
            st.caption(snapshot.price_reason)
    with pe_column:
        st.metric("Current P/E", _format_value(snapshot.pe.metric, suffix="×"))
        st.caption(_leg_caption(snapshot.pe.source, snapshot.pe.reason))
    with fcf_column:
        fcf_yield_pct = snapshot.fcf.metric * 100.0 if snapshot.fcf.metric is not None else None
        st.metric("Current FCF Yield", _format_value(fcf_yield_pct, suffix="%"))
        st.caption(_leg_caption(snapshot.fcf.source, snapshot.fcf.reason))
    with forward_column:
        st.metric("Forward P/E", _format_value(snapshot.forward_pe, suffix="×"))
        st.caption("Provider estimate · read-only")


def _available_modes(snapshot: ValuationSnapshot) -> list[ScenarioMode]:
    modes: list[ScenarioMode] = []
    if snapshot.close_eur is not None:
        modes.append("price_eur")
    if snapshot.implied_eps_eur is not None:
        modes.append("pe")
    if snapshot.implied_fcf_per_share_eur is not None:
        modes.append("fcf_yield_pct")
    return modes


def _render_result(snapshot: ValuationSnapshot, result: ScenarioResult, has_input: bool) -> None:
    limit_column, delta_column = st.columns(2)
    with limit_column:
        st.metric(
            "Implied Limit (€)",
            _format_value(result.target_price_eur, suffix=" €"),
        )
    with delta_column:
        st.metric("Δ vs. Close (%)", _format_delta(result.delta_close_pct))
    pe_column, fcf_column = st.columns(2)
    with pe_column:
        st.metric("Implied P/E (×)", _format_value(result.implied_pe, suffix="×"))
    with fcf_column:
        st.metric(
            "Implied FCF Yield (%)",
            _format_value(result.implied_fcf_yield_pct, suffix="%"),
        )
    if has_input and result.reason:
        st.caption(result.reason)
    if result.target_price_native is not None and snapshot.currency != "EUR":
        fx_date = (
            f" · FX as of {snapshot.fx_rate_date.isoformat()}"
            if snapshot.fx_rate_date is not None
            else ""
        )
        st.caption(
            f"Native reference: {result.target_price_native:,.2f} "
            f"{snapshot.currency or 'N/A'}{fx_date}"
        )


def _render_scenario_card(
    snapshot: ValuationSnapshot,
    surface: ScenarioSurface,
    slot: int,
    modes: list[ScenarioMode],
) -> None:
    with st.container(border=True):
        st.markdown(f"**Scenario {slot + 1}**")
        mode = cast(
            "ScenarioMode",
            st.segmented_control(
                "Input mode",
                options=modes,
                default=modes[0],
                format_func=_MODE_LABELS.__getitem__,
                key=scenario_widget_key(surface, snapshot.ticker, slot, "mode"),
            )
            or modes[0],
        )
        label, step, placeholder = _MODE_INPUTS[mode]
        value = st.number_input(
            label,
            min_value=0.0,
            value=None,
            step=step,
            format="%.2f",
            placeholder=placeholder,
            key=scenario_widget_key(surface, snapshot.ticker, slot, f"{mode}_value"),
        )
        result = solve_valuation_scenario(snapshot, mode, value)
        _render_result(snapshot, result, has_input=value is not None)


@st.fragment()
def render_valuation_scenarios(
    snapshot: ValuationSnapshot,
    *,
    surface: ScenarioSurface,
) -> None:
    """Render independent scenario cards without rerunning the containing page."""
    st.caption(
        "Compare broker-ready EUR limits implied by a target price, P/E, or FCF yield. "
        "Fundamentals stay fixed at the snapshot below; this is a scenario conversion, "
        "not a fair-value forecast."
    )
    _render_snapshot_strip(snapshot)
    modes = _available_modes(snapshot)
    if not modes:
        reason = (
            snapshot.price_reason
            or snapshot.fx_reason
            or snapshot.pe.reason
            or snapshot.fcf.reason
            or "No scenario inputs are available."
        )
        st.info(f"Valuation scenarios unavailable: {reason}")
        return

    scenario_count = st.pills(
        "Number of scenarios",
        options=[1, 2, 3],
        default=1,
        key=f"val_scen_{surface}_{snapshot.ticker}_count",
    )
    columns = st.columns(scenario_count or 1)
    for slot, column in enumerate(columns):
        with column:
            _render_scenario_card(snapshot, surface, slot, modes)
