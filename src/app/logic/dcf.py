from collections.abc import Generator
from dataclasses import dataclass
from typing import Any, Literal

import polars as pl

from src.app.logic.data_loader import DashboardData
from src.core.domain_models import Sector


class DCFScenario:
    def __init__(self, scenario_dict: dict[str, list[float]]):
        self.data = scenario_dict
        self.keys = list(scenario_dict.keys())
        self.values = list(zip(*scenario_dict.values(), strict=False))

    def __len__(self) -> int:
        return len(self.values)

    def get_input(self, index: int) -> dict[str, float]:
        if index < 0 or index >= len(self):
            raise IndexError("Scenario index out of range")
        return {k: v[index] for k, v in self.data.items()}

    def get_var_records(self) -> list[tuple[str, float]]:
        return list(zip(*self.data.values(), strict=False))

    def __iter__(self) -> Generator[dict[str, float], None, None]:
        for i in range(len(self)):
            yield {k: v[i] for k, v in self.data.items()}


@dataclass
class DCFResult:
    n_year: int
    total_value: float
    total_value_per_share: float
    terminal_value: float
    terminal_value_per_share: float


@dataclass
class CurrentStockData:
    ticker: str
    currency: str
    revenue: float
    net_income: float
    earnings_per_share: float
    free_cash_flow: float
    diluted_average_shares: float
    profit_margin: float
    revenue_growth: float
    mean_revenue_growth: float
    cash_conversion_ratio: float
    mean_cash_conversion_ratio: float
    current_price: float
    current_pe: float
    median_pe: float
    sector_pe: float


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


# Guardrail thresholds (calibrated for 10y Quality compounder DCFs)
G_IMPLIED_GREEN_MAX = 0.035  # g_implied <= 3.5%: conservative, ~long-term nominal GDP
G_IMPLIED_YELLOW_MAX = 0.05  # <= 5.0%: quality buffer for wide-moat compounders
TERMINAL_PE_HARD_CAP = 28.0
TV_SHARE_GREEN_MAX = 0.65
TV_SHARE_YELLOW_MAX = 0.75
CC_SOFT_CAP = 1.05


@dataclass
class TerminalPECheck:
    status: Literal["ok", "warn", "error"]
    implied_g: float | None
    implied_pe: float | None
    messages: list[str]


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
PRICE_COLS = [
    "ticker",
    "date",
    "close",
    "currency",
    "pe_ratio",
    "forward_pe",
    "median_pe",
]
FUND_COLS = [
    "ticker",
    "date",
    "currency",
    "revenue",
    "net_income",
    "free_cash_flow",
    "diluted_average_shares",
    "roce",
    "net_profit_margin",
    "ebit_margin",
    "revenue_growth",
    "diluted_eps",
    "cash_conversion_ratio",
]


def extract_data(ticker: str, data: DashboardData) -> CurrentStockData:
    sector = data.metadata.filter(pl.col("ticker") == ticker).select("sector").item()
    sector_pe = sector_pe_mapping.get(sector, 15)
    prices_last = (
        data.prices.filter(pl.col("ticker") == ticker).sort("date").tail(1).select(PRICE_COLS)
    )
    current_price = prices_last.select("close").item()
    mean_revenue_growth = (
        data.fundamentals.filter((pl.col("ticker") == ticker) & (pl.col("period_type") == "annual"))
        .select("revenue_growth")
        .filter(pl.col("revenue_growth").is_not_null())
        .select(pl.col("revenue_growth").mean())
        .item()
    )
    fundamentals_last = (
        data.fundamentals.filter((pl.col("ticker") == ticker) & (pl.col("period_type") == "annual"))
        .sort("date")
        .tail(1)
        .select(FUND_COLS)
    )
    median_pe = prices_last.select("median_pe").item()
    mean_cash_conversion_ratio = (
        data.fundamentals.filter((pl.col("ticker") == ticker) & (pl.col("period_type") == "annual"))
        .select("cash_conversion_ratio")
        .filter(pl.col("cash_conversion_ratio").is_not_null())
        .select(pl.col("cash_conversion_ratio").mean())
        .item()
    )
    return_data = CurrentStockData(
        ticker=ticker,
        currency=fundamentals_last.select("currency").item(),
        revenue=fundamentals_last.select("revenue").item(),
        net_income=fundamentals_last.select("net_income").item(),
        free_cash_flow=fundamentals_last.select("free_cash_flow").item(),
        diluted_average_shares=fundamentals_last.select("diluted_average_shares").item(),
        profit_margin=fundamentals_last.select("net_profit_margin").item(),
        revenue_growth=fundamentals_last.select("revenue_growth").item(),
        mean_revenue_growth=mean_revenue_growth,
        earnings_per_share=fundamentals_last.select("diluted_eps").item(),
        current_price=current_price,
        current_pe=prices_last.select("pe_ratio").item(),
        median_pe=median_pe,
        sector_pe=sector_pe,
        cash_conversion_ratio=fundamentals_last.select("cash_conversion_ratio").item(),
        mean_cash_conversion_ratio=mean_cash_conversion_ratio,
    )
    return return_data


def _project_cashflows(data: CurrentStockData, inputs: DCFInputs) -> pl.DataFrame:
    """Project Years 1-10. FCF_t = Net_Income_t * CC_t (CC branched on cc_mode).

    - "constant": a single constant_cc applies to all years.
    - "linear": Years 1-5 interpolate current_cc -> projected_cc_5y,
      Years 6-10 interpolate projected_cc_5y -> projected_cc_10y (mirrors `margin`).
    """
    df_init = pl.DataFrame(
        {
            "year": list(range(1, 11)),
        }
    ).with_columns(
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
        cc=pl.when(inputs.cc_mode == "constant")
        .then(pl.lit(inputs.constant_cc))
        .when(pl.col("year") <= 5)
        .then(
            (inputs.projected_cc_5y - data.cash_conversion_ratio) / 5 * pl.col("year")
            + data.cash_conversion_ratio
        )
        .otherwise(
            (inputs.projected_cc_10y - inputs.projected_cc_5y) / 5 * (pl.col("year") - 5)
            + inputs.projected_cc_5y
        ),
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
    return float(
        df_dcf.select(pl.col("net_income").last()).item()
        * inputs.terminal_pe
        / ((1 + inputs.discount_rate) ** 10)
    )


def run_dcf_simulation(data: CurrentStockData, inputs: DCFInputs) -> DCFResult:
    df_dcf = _project_cashflows(data, inputs)
    terminal_value = _compute_terminal_value(df_dcf, inputs)

    total_value = df_dcf.select(pl.col("discounted_fcf").sum()).item() + terminal_value

    result = DCFResult(
        n_year=10,
        total_value=total_value,
        total_value_per_share=total_value / data.diluted_average_shares,
        terminal_value=terminal_value,
        terminal_value_per_share=terminal_value / data.diluted_average_shares,
    )
    return result


def check_terminal_pe(
    terminal_pe: float,
    discount_rate: float,
    cc_10: float,
    growth_10y: float,
    median_pe_ttm: float,
) -> TerminalPECheck:
    """Reverse Gordon Growth plausibility check for the equity-based Terminal Value.

    TV = NI_10 * terminal_pe and TV = FCF_11 / (r - g) with FCF_11 = NI_10 * cc_10 * (1 + g)
    => g_implied = (terminal_pe * r - cc_10) / (terminal_pe + cc_10).
    Because TV is equity-based, r is the Cost of Equity / hurdle rate (discount_rate).
    """
    messages: list[str] = [f"Reference: historical median PE (TTM) = {median_pe_ttm:.1f}x"]
    if terminal_pe <= 0:
        return TerminalPECheck(
            status="error",
            implied_g=None,
            implied_pe=None,
            messages=[*messages, "Terminal PE must be positive; implied growth is undefined."],
        )

    implied_g = (terminal_pe * discount_rate - cc_10) / (terminal_pe + cc_10)

    if discount_rate <= growth_10y:
        implied_pe = None
        messages.append(
            f"Implied terminal PE not computable: discount rate ({discount_rate:.1%}) "
            f"must exceed the projected 10y growth ({growth_10y:.1%})."
        )
    else:
        implied_pe = cc_10 * (1 + growth_10y) / (discount_rate - growth_10y)
        messages.append(
            f"Implied terminal PE at g_10y = {growth_10y:.1%}: {implied_pe:.1f}x "
            f"(vs. terminal PE input {terminal_pe:.1f}x)"
        )

    status: Literal["ok", "warn", "error"]
    if terminal_pe > TERMINAL_PE_HARD_CAP:
        status = "error"
        messages.append(
            f"Terminal PE {terminal_pe:.1f}x exceeds the hard cap of "
            f"{TERMINAL_PE_HARD_CAP:.0f}x (excessive exit-multiple optimism)."
        )
    elif implied_g > G_IMPLIED_YELLOW_MAX:
        status = "error"
        messages.append(
            f"Implied perpetual growth g = {implied_g:.2%} > {G_IMPLIED_YELLOW_MAX:.1%}: "
            "assumes perpetual above-GDP growth beyond Year 10."
        )
    elif implied_g > G_IMPLIED_GREEN_MAX:
        status = "warn"
        messages.append(
            f"Implied perpetual growth g = {implied_g:.2%} in the quality buffer "
            f"({G_IMPLIED_GREEN_MAX:.1%} < g <= {G_IMPLIED_YELLOW_MAX:.1%}); "
            "requires conscious thesis justification."
        )
    else:
        status = "ok"
        messages.append(
            f"Implied perpetual growth g = {implied_g:.2%} <= {G_IMPLIED_GREEN_MAX:.1%}: "
            "conservative, aligned with long-term nominal GDP + pricing power."
        )
    return TerminalPECheck(
        status=status,
        implied_g=implied_g,
        implied_pe=implied_pe,
        messages=messages,
    )


def compute_value_distribution(data: CurrentStockData, inputs: DCFInputs) -> pl.DataFrame:
    """11 bars: discounted FCF per share (Years 1-10) + discounted TV per share (bar 11).

    The sum of `value_per_share` equals `DCFResult.total_value_per_share`;
    `tv_share` (TV / total value per share) is attached as a constant column.
    """
    df_dcf = _project_cashflows(data, inputs)
    tv_per_share = _compute_terminal_value(df_dcf, inputs) / data.diluted_average_shares

    fcf_bars = df_dcf.select(
        pl.col("year"),
        (pl.col("discounted_fcf") / data.diluted_average_shares).alias("value_per_share"),
    ).with_columns(
        pl.format("Year {}", pl.col("year")).alias("label"),
        pl.lit(False).alias("is_terminal"),
    )
    tv_bar = pl.DataFrame({"year": [10], "value_per_share": [tv_per_share]}).with_columns(
        pl.lit("Terminal Value").alias("label"),
        pl.lit(True).alias("is_terminal"),
    )
    distribution = pl.concat([fcf_bars, tv_bar])
    total_per_share = distribution.select(pl.col("value_per_share").sum()).item()
    tv_share = tv_per_share / total_per_share
    return distribution.with_columns(pl.lit(tv_share).alias("tv_share"))


def run_sensitivity_analysis(
    data: CurrentStockData,
    base_inputs: dict[str, float],
    s1: DCFScenario,
    s2: DCFScenario,
) -> pl.DataFrame:
    scenarios = []
    for i in range(len(s1)):
        for j in range(len(s2)):
            input_dict: dict[str, Any] = {
                **s1.get_input(i),
                **s2.get_input(j),
                **base_inputs,
            }

            test_input = DCFInputs(
                **input_dict,
            )
            result = run_dcf_simulation(data, test_input)
            scenarios.append(
                {
                    "row_id": i,
                    "col_id": j,
                    "value_per_share": result.total_value_per_share,
                    "implied_pe": result.total_value_per_share / data.earnings_per_share,
                }
            )
    df_scenarios = pl.DataFrame(scenarios)
    return df_scenarios
