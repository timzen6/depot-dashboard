"""EUR-first valuation snapshots and deterministic limit scenario math.

Snapshots use the latest unfiltered enriched quote and only valuation baselines matching
that quote date. Each fundamental leg degrades independently; missing EUR FX never falls
back to a native price under a EUR label.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from typing import TYPE_CHECKING, Any, Literal

import polars as pl

from src.analysis.fx import VALUATION_FX_RATE_AGE_DAYS

if TYPE_CHECKING:
    from collections.abc import Iterable

    from src.analysis.fx import FXEngine
    from src.analysis.valuation_baseline import Metric
    from src.research.dataset import MarketDataset

ScenarioMode = Literal["price_eur", "pe", "fcf_yield_pct"]


@dataclass(frozen=True)
class ValuationLeg:
    """One current fundamental leg and its actionability diagnostic."""

    metric: float | None = None
    source: str | None = None
    current_eligible: bool = False
    reason: str | None = "missing valuation baseline"
    report_date: date | None = None
    data_lag_days: int | None = None


@dataclass(frozen=True)
class ValuationSnapshot:
    """Latest quote and fixed fundamentals shared by all scenario cards."""

    ticker: str
    price_date: date | None = None
    close_native: float | None = None
    currency: str | None = None
    close_eur: float | None = None
    fx_rate_to_native: float | None = None
    fx_rate_date: date | None = None
    fx_reason: str | None = None
    price_reason: str | None = None
    pe: ValuationLeg = field(default_factory=ValuationLeg)
    fcf: ValuationLeg = field(default_factory=ValuationLeg)
    forward_pe: float | None = None
    implied_eps_eur: float | None = None
    implied_fcf_per_share_eur: float | None = None


@dataclass(frozen=True)
class ScenarioResult:
    """Unrounded scenario outputs; unavailable values remain ``None``."""

    target_price_eur: float | None = None
    delta_close_pct: float | None = None
    implied_pe: float | None = None
    implied_fcf_yield_pct: float | None = None
    target_price_native: float | None = None
    reason: str | None = None


def _finite_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    numeric = float(value)
    return numeric if math.isfinite(numeric) else None


def _positive_float(value: object) -> float | None:
    numeric = _finite_float(value)
    return numeric if numeric is not None and numeric > 0 else None


def _as_date(value: object) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    return value if isinstance(value, date) else None


def _baseline_row(
    baselines: pl.DataFrame,
    ticker: str,
    metric: Metric,
    price_date: date | None,
) -> dict[str, Any] | None:
    required = {"ticker", "metric", "price_date", "current_value", "current_eligible"}
    if price_date is None or baselines.is_empty() or not required.issubset(baselines.columns):
        return None
    rows = (
        baselines.filter(
            (pl.col("ticker") == ticker)
            & (pl.col("metric") == metric)
            & (pl.col("price_date") == price_date)
        )
        .head(1)
        .to_dicts()
    )
    return rows[0] if rows else None


def _leg_ineligibility_reason(row: dict[str, Any], metric: Metric) -> str | None:
    value = _finite_float(row.get("current_value"))
    if value is None:
        return f"missing or non-finite {'P/E' if metric == 'pe_ratio' else 'FCF yield'}"
    if value <= 0:
        return "non-positive earnings/P/E" if metric == "pe_ratio" else "non-positive FCF yield"

    raw_flags = row.get("diagnostic_flags")
    flags = {str(flag) for flag in raw_flags} if isinstance(raw_flags, list | tuple) else set()
    flag_reasons = (
        ("stale_fundamentals", "stale fundamentals"),
        ("missing_fundamentals", "missing fundamentals"),
        ("invalid_fundamental_date", "invalid fundamental date"),
        ("currency_mismatch", "currency mismatch"),
        ("currency_unknown", "fundamental currency unavailable"),
        ("metadata_scale_mismatch", "metadata scale mismatch"),
        ("stale_price", "stale price"),
        ("non_positive_eps", "non-positive earnings"),
    )
    for flag, reason in flag_reasons:
        if flag in flags:
            return reason
    if not bool(row.get("current_eligible", False)):
        return f"current {'P/E' if metric == 'pe_ratio' else 'FCF yield'} is ineligible"
    return None


def _prepare_leg(
    baselines: pl.DataFrame,
    ticker: str,
    metric: Metric,
    price_date: date | None,
    close_eur: float | None,
    price_reason: str | None,
    fx_reason: str | None,
) -> ValuationLeg:
    row = _baseline_row(baselines, ticker, metric, price_date)
    if row is None:
        return ValuationLeg(reason=price_reason or fx_reason or "missing baseline for quote date")

    raw_lag = row.get("current_data_lag_days")
    leg = ValuationLeg(
        metric=_finite_float(row.get("current_value")),
        source=str(row["current_source"]) if row.get("current_source") else None,
        current_eligible=bool(row.get("current_eligible", False)),
        report_date=_as_date(row.get("current_report_date")),
        data_lag_days=int(raw_lag) if isinstance(raw_lag, int | float) else None,
    )
    reason: str | None
    if _positive_float(close_eur) is None:
        reason = price_reason or fx_reason or "missing EUR close"
    else:
        reason = _leg_ineligibility_reason(row, metric)
    return replace(leg, reason=reason)


def _forward_pe(latest: dict[str, Any], data: MarketDataset, ticker: str) -> float | None:
    provider_value = _positive_float(latest.get("forward_pe"))
    if provider_value is not None or data.metadata.is_empty() or "forward_pe" not in data.metadata:
        return provider_value
    rows = data.metadata.filter(pl.col("ticker") == ticker).head(1).to_dicts()
    return _positive_float(rows[0].get("forward_pe")) if rows else None


def prepare_valuation_snapshot(
    data: MarketDataset,
    ticker: str,
    fx_engine: FXEngine,
) -> ValuationSnapshot:
    """Build one latest-quote snapshot without applying chart or watchlist filters."""
    price_rows = (
        data.prices.filter(pl.col("ticker") == ticker).sort("date").tail(1).to_dicts()
        if not data.prices.is_empty() and "ticker" in data.prices
        else []
    )
    latest = price_rows[0] if price_rows else {}
    price_date = _as_date(latest.get("date"))
    close_native = _finite_float(latest.get("close"))
    raw_currency = latest.get("currency")
    currency = str(raw_currency).strip().upper() if raw_currency else None

    price_reason = None
    if price_date is None:
        price_reason = "missing quote date" if latest else "missing price data"
    elif _positive_float(close_native) is None:
        price_reason = (
            "missing close price"
            if close_native is None
            else "invalid close price; expected a finite positive value"
        )

    fx_rate: float | None = None
    fx_rate_date: date | None = None
    fx_reason = price_reason
    if price_date is not None:
        fx_rate, fx_rate_date, fx_reason = fx_engine.rate_as_of(
            price_date,
            currency,
            max_staleness_days=VALUATION_FX_RATE_AGE_DAYS,
        )

    close_eur = None
    positive_native_close = _positive_float(close_native)
    positive_fx_rate = _positive_float(fx_rate)
    if positive_native_close is not None and positive_fx_rate is not None and fx_reason is None:
        converted = positive_native_close / positive_fx_rate
        close_eur = _positive_float(converted)
        if close_eur is None:
            price_reason = "invalid EUR close after conversion"

    pe = _prepare_leg(
        data.valuation_baselines,
        ticker,
        "pe_ratio",
        price_date,
        close_eur,
        price_reason,
        fx_reason,
    )
    fcf = _prepare_leg(
        data.valuation_baselines,
        ticker,
        "fcf_yield",
        price_date,
        close_eur,
        price_reason,
        fx_reason,
    )

    positive_close_eur = _positive_float(close_eur)
    pe_metric = _positive_float(pe.metric)
    implied_eps = None
    if (
        pe.reason is None
        and pe.current_eligible
        and positive_close_eur is not None
        and pe_metric is not None
    ):
        implied_eps = _positive_float(positive_close_eur / pe_metric)
        if implied_eps is None:
            pe = replace(pe, reason="implied EUR EPS is not finite and positive")
    fcf_metric = _positive_float(fcf.metric)
    implied_fcf = None
    if (
        fcf.reason is None
        and fcf.current_eligible
        and positive_close_eur is not None
        and fcf_metric is not None
    ):
        implied_fcf = _positive_float(positive_close_eur * fcf_metric)
        if implied_fcf is None:
            fcf = replace(fcf, reason="implied EUR FCF per share is not finite and positive")

    return ValuationSnapshot(
        ticker=ticker,
        price_date=price_date,
        close_native=close_native,
        currency=currency,
        close_eur=close_eur,
        fx_rate_to_native=fx_rate,
        fx_rate_date=fx_rate_date,
        fx_reason=fx_reason,
        price_reason=price_reason,
        pe=pe,
        fcf=fcf,
        forward_pe=_forward_pe(latest, data, ticker),
        implied_eps_eur=implied_eps,
        implied_fcf_per_share_eur=implied_fcf,
    )


def prepare_valuation_snapshots(
    data: MarketDataset,
    fx_engine: FXEngine,
    tickers: Iterable[str],
) -> dict[str, ValuationSnapshot]:
    """Prepare independent snapshots above interactive fragments."""
    return {ticker: prepare_valuation_snapshot(data, ticker, fx_engine) for ticker in tickers}


def solve_valuation_scenario(
    snapshot: ValuationSnapshot,
    mode: ScenarioMode,
    value: object,
) -> ScenarioResult:
    """Solve one positive finite scenario input without rounding intermediate values."""
    numeric_value = _positive_float(value)
    if numeric_value is None:
        return ScenarioResult(reason="Enter a finite positive value.")
    close_eur = _positive_float(snapshot.close_eur)
    if close_eur is None:
        return ScenarioResult(
            reason=snapshot.price_reason or snapshot.fx_reason or "EUR close is unavailable."
        )

    eps_eur = _positive_float(snapshot.implied_eps_eur)
    fcf_per_share_eur = _positive_float(snapshot.implied_fcf_per_share_eur)
    raw_target_price: float
    if mode == "price_eur":
        raw_target_price = numeric_value
    elif mode == "pe":
        if eps_eur is None:
            return ScenarioResult(reason=snapshot.pe.reason or "P/E leg is unavailable.")
        raw_target_price = numeric_value * eps_eur
    elif mode == "fcf_yield_pct":
        if fcf_per_share_eur is None:
            return ScenarioResult(reason=snapshot.fcf.reason or "FCF yield leg is unavailable.")
        target_yield_ratio = numeric_value / 100.0
        if target_yield_ratio == 0.0:
            return ScenarioResult(reason="FCF yield input is too small to solve.")
        raw_target_price = fcf_per_share_eur / target_yield_ratio
    else:
        return ScenarioResult(reason="Unsupported scenario mode.")

    target_price_eur = _positive_float(raw_target_price)
    if target_price_eur is None:
        return ScenarioResult(reason="Scenario target is not finite and positive.")
    delta_close_pct = _finite_float((target_price_eur / close_eur - 1.0) * 100.0)
    implied_pe = _positive_float(target_price_eur / eps_eur) if eps_eur is not None else None
    implied_fcf_yield_pct = (
        _positive_float((fcf_per_share_eur / target_price_eur) * 100.0)
        if fcf_per_share_eur is not None
        else None
    )
    fx_rate_to_native = _positive_float(snapshot.fx_rate_to_native)
    target_price_native = (
        _positive_float(target_price_eur * fx_rate_to_native)
        if fx_rate_to_native is not None and snapshot.currency != "EUR"
        else None
    )
    if delta_close_pct is None:
        return ScenarioResult(reason="Scenario delta is not finite.")
    if eps_eur is not None and implied_pe is None:
        return ScenarioResult(reason="Implied P/E is not finite and positive.")
    if fcf_per_share_eur is not None and implied_fcf_yield_pct is None:
        return ScenarioResult(reason="Implied FCF yield is not finite and positive.")

    return ScenarioResult(
        target_price_eur=target_price_eur,
        delta_close_pct=delta_close_pct,
        implied_pe=implied_pe,
        implied_fcf_yield_pct=implied_fcf_yield_pct,
        target_price_native=target_price_native,
    )
