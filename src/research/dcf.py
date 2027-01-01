"""Read reverse DCF baselines and run ADR 005 scenarios in native currency.

EUR targets use strict FX as of the latest quote date. Descriptive model-only
P/E history informs the guardrails without changing scenario values.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import polars as pl

from src.analysis.valuation_baseline import reliable_model_references
from src.core.domain_models import Sector, fundamental_report_date

if TYPE_CHECKING:
    from datetime import date

    from src.analysis.fx import FXEngine
    from src.research.dataset import MarketDataset


@dataclass
class TerminalPECheck:
    status: Literal["ok", "warn", "error"]
    summary: str
    implied_g: float | None
    implied_pe: float | None
    messages: list[str]


@dataclass
class DCFResult:
    # Native-currency company values and guarded per-share metrics
    n_year: int
    total_value: float | None
    total_value_per_share: float | None
    terminal_value: float | None
    terminal_value_per_share: float | None
    # Enriched guardrail payload (Issue #84)
    pv_fcf_total: float | None  # sum of discounted FCFs, years 1-10
    pv_fcf_per_share: float | None  # pv_fcf_total / diluted_average_shares
    tv_share: float | None  # 0.0 at zero total value; None when undefined
    terminal_pe_check: TerminalPECheck
    fcf_year_1_per_share: float | None
    implied_fcf_yield_y1: float | None
    forward_fcf_yield_y1: float | None
    implied_pe: float | None


@dataclass
class DcfAnnualMetrics:
    date: date
    revenue_growth: float | None
    net_profit_margin: float | None
    cash_conversion_ratio: float | None


@dataclass
class DcfBaseline:
    """The base-year date is also the source date for the annual FCF yield."""

    ticker: str
    currency: str | None
    revenue: float
    net_income: float | None
    earnings_per_share: float | None
    free_cash_flow: float | None
    diluted_average_shares: float | None
    profit_margin: float
    revenue_growth: float | None
    revenue_growth_5y_avg: float | None
    mean_revenue_growth: float | None
    cash_conversion_ratio: float | None
    mean_cash_conversion_ratio: float | None
    current_price: float | None
    current_price_date: date | None
    price_currency: str | None
    current_pe: float | None
    model_p50: float | None
    sector_pe: float
    observed_fcf_yield: float | None
    observed_fcf_source: str
    observed_fcf_report_date: date | None
    annual_fcf_yield: float | None
    base_year_date: date
    annual_history: list[DcfAnnualMetrics]
    mean_profit_margin: float | None
    current_price_eur: float | None
    current_price_eur_fx_reason: str | None


@dataclass
class DCFInputs:
    projected_margin_5y: float
    projected_margin_10y: float
    projected_growth_5y: float
    projected_growth_10y: float
    discount_rate: float
    terminal_pe: float
    # Cash conversion guardrails (defaults guarantee backward compatibility:
    # legacy payloads without CC fields behave as FCF = Net Income, CC = 100%)
    cc_mode: Literal["constant", "linear"] = "constant"
    constant_cc: float = 1.0
    projected_cc_5y: float = 1.0
    projected_cc_10y: float = 1.0


@dataclass
class NamedDcfScenario:
    name: str
    inputs: DCFInputs


@dataclass
class DcfScenarioResult:
    name: str
    result: DCFResult
    value_per_share_eur: float | None
    value_eur_fx_reason: str | None


# Guardrail thresholds (calibrated for 10y Quality compounder DCFs)
G_IMPLIED_GREEN_MAX = 0.035  # g_implied <= 3.5%: conservative, ~long-term nominal GDP
G_IMPLIED_YELLOW_MAX = 0.05  # <= 5.0%: quality buffer for wide-moat compounders
TERMINAL_PE_HARD_CAP = 28.0
TV_SHARE_GREEN_MAX = 0.65
TV_SHARE_YELLOW_MAX = 0.75
CC_SOFT_CAP = 1.05


sector_pe_mapping = {
    Sector.TECHNOLOGY.value: 22,
    Sector.HEALTHCARE.value: 20,
    Sector.FINANCIALS.value: 12,
    Sector.CONSUMER_DISCRETIONARY.value: 20,
    Sector.CONSUMER_STAPLES.value: 18,
    Sector.ENERGY.value: 12,
    Sector.INDUSTRIALS.value: 18,
    Sector.MATERIALS.value: 15,
    Sector.UTILITIES.value: 12,
    Sector.REAL_ESTATE.value: 15,
    Sector.COMMUNICATION.value: 20,
}
HISTORY_METRICS = ("revenue_growth", "net_profit_margin", "cash_conversion_ratio")


def _finite_positive(value: float | None) -> float | None:
    if value is None or not math.isfinite(value) or value <= 0:
        return None
    return value


def _safe_ratio(numerator: float | None, denominator: float | None) -> float | None:
    if numerator is None or not math.isfinite(numerator):
        return None
    if denominator is None or not math.isfinite(denominator) or denominator <= 0:
        return None
    return _finite(numerator / denominator)


def _finite(value: float | None) -> float | None:
    return value if value is not None and math.isfinite(value) else None


def _strict_eur(
    amount: float | None,
    source_currency: str | None,
    on_date: date | None,
    fx_engine: FXEngine,
) -> tuple[float | None, str | None]:
    if amount is None or not math.isfinite(amount):
        return None, "invalid native amount for EUR conversion"
    value, reason = fx_engine.convert_amount(amount, on_date, source_currency, strict=True)
    if value is not None and not math.isfinite(value):
        return None, "non-finite EUR conversion result"
    return value, reason


def currencies_comparable(left: str | None, right: str | None) -> bool:
    if left is None or right is None:
        return False
    normalized_left = left.strip()
    normalized_right = right.strip()
    if not normalized_left or not normalized_right:
        return False
    return normalized_left == normalized_right


def _observed_fcf_yield(
    fcf: float | None, shares: float | None, price: float | None
) -> float | None:
    fcf_per_share = _safe_ratio(fcf, shares)
    return _safe_ratio(fcf_per_share, price)


def get_dcf_baseline(dataset: MarketDataset, fx_engine: FXEngine, ticker: str) -> DcfBaseline:
    """Use up to five annual reports; require finite base-year revenue and margin."""
    prices_last = dataset.prices
    if not prices_last.is_empty():
        prices_last = prices_last.filter(pl.col("ticker") == ticker).sort("date")
    latest_price = prices_last.row(-1, named=True) if not prices_last.is_empty() else {}
    current_price = _finite(latest_price.get("close"))
    price_currency = latest_price.get("currency")
    price_date = latest_price.get("date")
    current_price_eur, price_fx_reason = _strict_eur(
        current_price, price_currency, price_date, fx_engine
    )

    if dataset.fundamentals.is_empty():
        raise ValueError(f"No annual fundamentals for {ticker}")
    annual = (
        dataset.fundamentals.filter(
            (pl.col("ticker") == ticker) & (pl.col("period_type") == "annual")
        )
        .with_columns(report_date=fundamental_report_date(dataset.fundamentals))
        .drop_nulls("report_date")
        .sort("report_date")
        .tail(5)
        .with_columns(
            pl.when(pl.col(metric).is_finite()).then(pl.col(metric)).alias(metric)
            for metric in HISTORY_METRICS
        )
    )
    if annual.is_empty():
        raise ValueError(f"No annual fundamentals for {ticker}")
    latest_fundamentals = annual.row(-1, named=True)
    revenue = _finite(latest_fundamentals["revenue"])
    margin = latest_fundamentals["net_profit_margin"]
    if revenue is None or margin is None:
        raise ValueError(f"No finite base-year revenue and margin for {ticker}")
    means = annual.select(pl.col(*HISTORY_METRICS).mean()).row(0, named=True)

    sector = None
    if {"ticker", "sector"}.issubset(dataset.metadata.columns):
        sectors = dataset.metadata.filter(pl.col("ticker") == ticker)["sector"]
        sector = sectors[0] if not sectors.is_empty() else None
    sector_pe = sector_pe_mapping.get(sector or "", 15)
    model_references = (
        reliable_model_references(dataset.valuation_baselines, "pe_ratio")
        .filter(pl.col("ticker") == ticker)
        .sort("as_of_date")
        .tail(1)
    )
    model_p50 = model_references["model_p50"][0] if not model_references.is_empty() else None
    observed_fcf_yield = (
        _observed_fcf_yield(latest_price.get("fcf"), latest_price.get("fcf_shares"), current_price)
        if currencies_comparable(latest_price.get("fcf_currency"), price_currency)
        else None
    )
    annual_fcf_yield = (
        _observed_fcf_yield(
            latest_fundamentals["free_cash_flow"],
            latest_fundamentals["diluted_average_shares"],
            current_price,
        )
        if currencies_comparable(latest_fundamentals["currency"], price_currency)
        else None
    )
    return DcfBaseline(
        ticker=ticker,
        currency=latest_fundamentals["currency"],
        revenue=revenue,
        net_income=_finite(latest_fundamentals["net_income"]),
        free_cash_flow=_finite(latest_fundamentals["free_cash_flow"]),
        diluted_average_shares=_finite(latest_fundamentals["diluted_average_shares"]),
        profit_margin=margin,
        revenue_growth=_finite(latest_fundamentals["revenue_growth"]),
        revenue_growth_5y_avg=_finite(latest_fundamentals["revenue_growth_5y_avg"]),
        mean_revenue_growth=_finite(means["revenue_growth"]),
        earnings_per_share=_finite(latest_fundamentals["diluted_eps"]),
        current_price=current_price,
        current_price_date=price_date,
        price_currency=price_currency,
        current_pe=_finite(latest_price.get("pe_ratio")),
        model_p50=model_p50,
        sector_pe=sector_pe,
        cash_conversion_ratio=latest_fundamentals["cash_conversion_ratio"],
        mean_cash_conversion_ratio=_finite(means["cash_conversion_ratio"]),
        observed_fcf_yield=observed_fcf_yield,
        observed_fcf_source=latest_price.get("fcf_source") or "N/A",
        observed_fcf_report_date=latest_price.get("fcf_metric_date"),
        annual_fcf_yield=annual_fcf_yield,
        base_year_date=latest_fundamentals["report_date"],
        annual_history=[
            DcfAnnualMetrics(*row)
            for row in annual.select("report_date", *HISTORY_METRICS).iter_rows()
        ],
        mean_profit_margin=_finite(means["net_profit_margin"]),
        current_price_eur=current_price_eur,
        current_price_eur_fx_reason=price_fx_reason,
    )


def run_dcf_scenarios(
    baseline: DcfBaseline, fx_engine: FXEngine, scenarios: list[NamedDcfScenario]
) -> list[DcfScenarioResult]:
    """Preserve scenario order and use statement currency for each EUR target."""
    results = []
    for scenario in scenarios:
        result = run_dcf_simulation(baseline, scenario.inputs)
        eur, reason = _strict_eur(
            result.total_value_per_share, baseline.currency, baseline.current_price_date, fx_engine
        )
        results.append(DcfScenarioResult(scenario.name, result, eur, reason))
    return results


def _project_cashflows(data: DcfBaseline, inputs: DCFInputs) -> pl.DataFrame:
    """Project Years 1-10. FCF_t = Net_Income_t * CC_t (CC branched on cc_mode).

    - "constant": a single constant_cc applies to all years.
    - "linear": Years 1-5 interpolate current_cc -> projected_cc_5y,
      Years 6-10 interpolate projected_cc_5y -> projected_cc_10y (mirrors `margin`).
    """
    assumptions = {
        "projected_margin_5y": inputs.projected_margin_5y,
        "projected_margin_10y": inputs.projected_margin_10y,
        "projected_growth_5y": inputs.projected_growth_5y,
        "projected_growth_10y": inputs.projected_growth_10y,
        "discount_rate": inputs.discount_rate,
        "terminal_pe": inputs.terminal_pe,
    }
    if inputs.cc_mode == "constant":
        assumptions["constant_cc"] = inputs.constant_cc
    elif inputs.cc_mode == "linear":
        assumptions["projected_cc_5y"] = inputs.projected_cc_5y
        assumptions["projected_cc_10y"] = inputs.projected_cc_10y
    else:
        raise ValueError("cc_mode must be 'constant' or 'linear'")
    for name, value in assumptions.items():
        if not math.isfinite(value):
            raise ValueError(f"{name} must be finite")
    if inputs.discount_rate <= -1:
        raise ValueError("discount_rate must be greater than -100%")

    if inputs.cc_mode == "constant":
        cc = pl.lit(inputs.constant_cc)
    else:
        base_cc = data.cash_conversion_ratio
        if base_cc is None or not math.isfinite(base_cc):
            raise ValueError("Linear cash conversion requires a finite base-year ratio")
        cc = (
            pl.when(pl.col("year") <= 5)
            .then((inputs.projected_cc_5y - base_cc) / 5 * pl.col("year") + base_cc)
            .otherwise(
                (inputs.projected_cc_10y - inputs.projected_cc_5y) / 5 * (pl.col("year") - 5)
                + inputs.projected_cc_5y
            )
        )
    df_init = pl.DataFrame({"year": list(range(1, 11))}).with_columns(
        rate=pl.when(pl.col("year") <= 5)
        .then(inputs.projected_growth_5y)
        .otherwise(
            (inputs.projected_growth_10y - inputs.projected_growth_5y) / 5 * (pl.col("year") - 5)
            + inputs.projected_growth_5y
        ),
        margin=pl.when(pl.col("year") <= 5)
        .then(
            (inputs.projected_margin_5y - data.profit_margin) / 5 * pl.col("year")
            + data.profit_margin
        )
        .otherwise(
            (inputs.projected_margin_10y - inputs.projected_margin_5y) / 5 * (pl.col("year") - 5)
            + inputs.projected_margin_5y
        ),
        cc=cc,
    )

    revenue = (1 + pl.col("rate")).cum_prod() * data.revenue
    net_income = revenue * pl.col("margin")
    fcf = net_income * pl.col("cc")
    df_dcf = df_init.with_columns(
        revenue.alias("revenue"),
        net_income.alias("net_income"),
        fcf.alias("fcf"),
        # discounted free cash flow
        (fcf / ((1 + inputs.discount_rate) ** pl.col("year"))).alias("discounted_fcf"),
    )
    return df_dcf


def _compute_terminal_value(df_dcf: pl.DataFrame, inputs: DCFInputs) -> float:
    # Terminal Value stays equity-based on Net Income: TV = NI_10 * terminal_pe
    discount_factor = pl.lit(1 + inputs.discount_rate).pow(10)
    return float(
        df_dcf.select(pl.col("net_income").last() * inputs.terminal_pe / discount_factor).item()
    )


def run_dcf_simulation(data: DcfBaseline, inputs: DCFInputs) -> DCFResult:
    df_dcf = _project_cashflows(data, inputs)
    pv_fcf_total = df_dcf.select(pl.col("discounted_fcf").sum()).item()
    terminal_value = _compute_terminal_value(df_dcf, inputs)

    total_value = pv_fcf_total + terminal_value
    shares = data.diluted_average_shares
    total_value_per_share = _safe_ratio(total_value, shares)
    tv_share = 0.0 if total_value == 0 else _safe_ratio(terminal_value, total_value)
    fcf_year_1_per_share = _safe_ratio(df_dcf.select(pl.col("fcf").first()).item(), shares)
    implied_fcf_yield_y1 = _safe_ratio(fcf_year_1_per_share, total_value_per_share)
    forward_fcf_yield_y1 = (
        _safe_ratio(fcf_year_1_per_share, data.current_price)
        if currencies_comparable(data.currency, data.price_currency)
        else None
    )

    cc_10 = inputs.constant_cc if inputs.cc_mode == "constant" else inputs.projected_cc_10y
    pe_check = check_terminal_pe(
        terminal_pe=inputs.terminal_pe,
        discount_rate=inputs.discount_rate,
        cc_10=cc_10,
        growth_10y=inputs.projected_growth_10y,
        median_pe_ttm=data.model_p50,
    )

    result = DCFResult(
        n_year=10,
        total_value=_finite(total_value),
        total_value_per_share=total_value_per_share,
        terminal_value=_finite(terminal_value),
        terminal_value_per_share=_safe_ratio(terminal_value, shares),
        pv_fcf_total=_finite(pv_fcf_total),
        pv_fcf_per_share=_safe_ratio(pv_fcf_total, shares),
        tv_share=tv_share,
        terminal_pe_check=pe_check,
        fcf_year_1_per_share=fcf_year_1_per_share,
        implied_fcf_yield_y1=implied_fcf_yield_y1,
        forward_fcf_yield_y1=forward_fcf_yield_y1,
        implied_pe=_safe_ratio(total_value_per_share, data.earnings_per_share),
    )
    return result


def check_terminal_pe(
    terminal_pe: float,
    discount_rate: float,
    cc_10: float,
    growth_10y: float,
    median_pe_ttm: float | None,
) -> TerminalPECheck:
    """Reverse Gordon Growth plausibility check for the equity-based Terminal Value.

    TV = NI_10 * terminal_pe and TV = FCF_11 / (r - g) with FCF_11 = NI_10 * cc_10 * (1 + g)
    => g_implied = (terminal_pe * r - cc_10) / (terminal_pe + cc_10).
    Because TV is equity-based, r is the Cost of Equity / hurdle rate (discount_rate).
    """
    if median_pe_ttm is not None and math.isfinite(median_pe_ttm) and median_pe_ttm > 0:
        median_reference = f"{median_pe_ttm:.1f}x"
    else:
        median_reference = "N/A (reliable model history is unavailable)"
    messages: list[str] = [
        f"For reference: this company's five-year monthly model median P/E (P50) is "
        f"{median_reference}. Note: a high median P/E reflects past growth — a terminal P/E "
        "must be justifiable by growth that can persist forever."
    ]
    if terminal_pe <= 0:
        return TerminalPECheck(
            status="error",
            summary="Invalid terminal PE",
            implied_g=None,
            implied_pe=None,
            messages=[*messages, "Terminal PE must be positive — implied growth is undefined."],
        )

    implied_g = _safe_ratio(terminal_pe * discount_rate - cc_10, terminal_pe + cc_10)
    if implied_g is None:
        return TerminalPECheck(
            status="error",
            summary="Undefined implied perpetual growth",
            implied_g=None,
            implied_pe=None,
            messages=[
                *messages,
                "Terminal PE plus terminal cash conversion must be positive and "
                "the implied growth calculation must be finite.",
            ],
        )

    if discount_rate <= growth_10y:
        implied_pe = None
        messages.append(
            "A fair terminal PE is not computable here: the discount rate "
            f"({discount_rate:.1%}) must be above the projected 10y growth ({growth_10y:.1%})."
        )
    elif (implied_pe := _safe_ratio(cc_10 * (1 + growth_10y), discount_rate - growth_10y)) is None:
        messages.append("A fair terminal PE is not computable: the calculation is non-finite.")
    elif growth_10y <= G_IMPLIED_YELLOW_MAX:
        messages.append(
            f"At your projected 10y growth of {growth_10y:.1%}, a fair terminal PE would be "
            f"{implied_pe:.1f}x — you entered {terminal_pe:.1f}x."
        )
    else:
        messages.append(
            f"Your projected Year-10 growth ({growth_10y:.1%}) exceeds the "
            f"{G_IMPLIED_YELLOW_MAX:.1%} perpetual ceiling (plugging it into Gordon Growth "
            f"yields an unrealistic {implied_pe:.1f}x). Perpetual growth must fade below "
            f"{G_IMPLIED_YELLOW_MAX:.1%} after Year 10."
        )

    # Concrete anchor: the terminal PE that corresponds to the yellow ceiling at this
    # discount rate (reverse Gordon growth), so users see why e.g. 25x is flagged at r=10%.
    if implied_g > G_IMPLIED_GREEN_MAX and discount_rate > G_IMPLIED_YELLOW_MAX:
        pe_at_ceiling = cc_10 * (1 + G_IMPLIED_YELLOW_MAX) / (discount_rate - G_IMPLIED_YELLOW_MAX)
        messages.append(
            f"Rule of thumb at your {discount_rate:.1%} discount rate: any terminal PE above "
            f"~{pe_at_ceiling:.1f}x already implies more than {G_IMPLIED_YELLOW_MAX:.1%} "
            f"perpetual growth (you entered {terminal_pe:.1f}x)."
        )

    status: Literal["ok", "warn", "error"]
    summary: str
    if terminal_pe > TERMINAL_PE_HARD_CAP:
        status = "error"
        summary = "Above the hard cap"
        messages.append(
            f"Terminal PE {terminal_pe:.1f}x exceeds the hard cap of "
            f"{TERMINAL_PE_HARD_CAP:.0f}x — that much exit-multiple optimism is rarely justified."
        )
    elif implied_g > G_IMPLIED_YELLOW_MAX:
        status = "error"
        summary = "Implies too much perpetual growth"
        messages.append(
            f"Your terminal PE of {terminal_pe:.1f}x at a {discount_rate:.1%} discount rate is "
            f"equivalent to assuming {implied_g:.2%} growth every year, forever, after year 10 "
            f"— above the {G_IMPLIED_YELLOW_MAX:.1%} ceiling (roughly long-term nominal GDP). "
            "Only defensible for exceptional moats; stress-test the thesis."
        )
    elif implied_g > G_IMPLIED_GREEN_MAX:
        status = "warn"
        summary = "Needs a moat justification"
        messages.append(
            f"Your terminal PE of {terminal_pe:.1f}x at a {discount_rate:.1%} discount rate "
            f"implies {implied_g:.2%} perpetual growth after year 10 — inside the "
            f"{G_IMPLIED_GREEN_MAX:.1%}–{G_IMPLIED_YELLOW_MAX:.1%} buffer zone. Acceptable for "
            "wide-moat compounders, but be ready to justify it."
        )
    elif implied_g < 0:
        status = "ok"
        summary = "Ultra-conservative terminal assumption"
        messages.append(
            f"Implied perpetual growth of {implied_g:.2%} (< 0%) — ultra-conservative; "
            "prices in a slow nominal (and real) decline after Year 10."
        )
    else:
        status = "ok"
        summary = "Conservative terminal assumption"
        messages.append(
            f"Implied perpetual growth of {implied_g:.2%} (≤ {G_IMPLIED_GREEN_MAX:.1%}) — "
            "conservative, in line with long-term nominal GDP plus pricing power."
        )
    return TerminalPECheck(
        status=status,
        summary=summary,
        implied_g=implied_g,
        implied_pe=implied_pe,
        messages=messages,
    )


def cc_soft_cap_warning(inputs: DCFInputs) -> str | None:
    """Soft-cap safeguard: warning text when an *active* CC input exceeds CC_SOFT_CAP.

    Active inputs depend on the mode: only `constant_cc` in "constant" mode,
    only `projected_cc_5y` / `projected_cc_10y` in "linear" mode. Returns None otherwise.
    """
    active = (
        [inputs.constant_cc]
        if inputs.cc_mode == "constant"
        else [inputs.projected_cc_5y, inputs.projected_cc_10y]
    )
    if max(active) > CC_SOFT_CAP:
        return (
            f"Cash conversion above {CC_SOFT_CAP:.0%} implies FCF > Net Income — only plausible "
            "for negative-working-capital business models. Please double-check."
        )
    return None


def compute_value_distribution(data: DcfBaseline, inputs: DCFInputs) -> pl.DataFrame:
    """11 bars: discounted FCF per share (Years 1-10) + discounted TV per share (bar 11).

    The sum of `value_per_share` equals `DCFResult.total_value_per_share` for valid inputs.
    Invalid share counts return an empty frame with the same schema.
    """
    shares = _finite_positive(data.diluted_average_shares)
    if shares is None:
        return pl.DataFrame(
            schema={
                "year": pl.Int64,
                "value_per_share": pl.Float64,
                "label": pl.String,
                "is_terminal": pl.Boolean,
            }
        )
    df_dcf = _project_cashflows(data, inputs)
    tv_per_share = _safe_ratio(_compute_terminal_value(df_dcf, inputs), shares)

    fcf_bars = df_dcf.select(
        pl.col("year"),
        (pl.col("discounted_fcf") / shares).alias("value_per_share"),
    ).with_columns(
        pl.format("Year {}", pl.col("year")).alias("label"),
        pl.lit(False).alias("is_terminal"),
    )
    tv_bar = pl.DataFrame(
        {"year": [10], "value_per_share": [tv_per_share]},
        schema_overrides={"value_per_share": pl.Float64},
    ).with_columns(
        pl.lit("Terminal Value").alias("label"),
        pl.lit(True).alias("is_terminal"),
    )
    return pl.concat([fcf_bars, tv_bar])
