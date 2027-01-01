"""Financial metrics calculation engine using Polars.

Provides fundamental and valuation metrics for portfolio analysis. Currency checks are
scoped to the selected report or TTM window, and fresh annual data can replace stale TTM.
"""

import math
from datetime import date
from typing import Any

import polars as pl
from loguru import logger

from src.analysis.coalescing import TimeAlignment, join_fundamentals_asof
from src.analysis.split_normalization import normalize_fundamentals_for_splits
from src.analysis.ttm import TTMEngine
from src.analysis.valuation_baseline import (
    MAX_ANNUAL_FUNDAMENTAL_AGE_DAYS,
    MAX_TTM_FUNDAMENTAL_AGE_DAYS,
)

# Calendar years and 52/53-week fiscal years can cross a calendar-year boundary.
_MIN_ANNUAL_REPORT_GAP_DAYS = 350
_MAX_ANNUAL_REPORT_GAP_DAYS = 380


def _five_years_before(report_date: date) -> date:
    """Return the rolling-window boundary, including for leap-day report dates."""
    try:
        return report_date.replace(year=report_date.year - 5)
    except ValueError:
        return report_date.replace(year=report_date.year - 5, day=28)


def _currency_status(price_currency: pl.Expr, fundamental_currency: pl.Expr) -> pl.Expr:
    return (
        pl.when(price_currency.is_null() | fundamental_currency.is_null())
        .then(pl.lit("unknown"))
        .when(price_currency == fundamental_currency)
        .then(pl.lit("comparable"))
        .otherwise(pl.lit("mismatch"))
    )


def _derived_eps(shares: pl.Expr) -> pl.Expr:
    """Derive EPS only when the share-count denominator is positive and finite."""
    valid_shares = shares.is_finite() & shares.gt(0)
    return pl.when(valid_shares).then(pl.col("net_income") / shares).otherwise(None)


def _consolidated_currency_status(pe_status: pl.Expr, fcf_status: pl.Expr) -> pl.Expr:
    return (
        pl.when((pe_status == "mismatch") | (fcf_status == "mismatch"))
        .then(pl.lit("mismatch"))
        .when((pe_status == "unknown") | (fcf_status == "unknown"))
        .then(pl.lit("unknown"))
        .otherwise(pl.lit("comparable"))
    )


class MetricsEngine:
    """Calculates financial metrics from raw price and fundamental data.

    Implements fundamental ratio calculations and time-series valuation metrics
    using pure Polars expressions for performance.
    """

    def __init__(self) -> None:
        self.ttm_engine = TTMEngine()

    def _ensure_schema(self, df_to_check: pl.DataFrame, required_cols: list[str]) -> pl.DataFrame:
        """Ensure that all required columns exist in the DataFrame."""
        existing_cols = set(df_to_check.columns)
        missing_cols = [c for c in required_cols if c not in existing_cols]
        if missing_cols:
            exprs = []
            for c in missing_cols:
                dtype: Any
                # Heuristic to determine type based on column name
                if "date" in c:
                    dtype = pl.Date
                elif any(x in c for x in ["ticker", "currency", "period", "source"]):
                    dtype = pl.Utf8
                else:
                    dtype = pl.Float64

                exprs.append(pl.repeat(None, pl.len(), dtype=dtype).alias(c))

            df_to_check = df_to_check.with_columns(exprs)

        return df_to_check

    def calculate_fundamental_metrics(self, df_fund: pl.DataFrame) -> pl.DataFrame:
        """Add calculated fundamental metrics to raw fundamentals data.

        Computes capital efficiency and leverage metrics using Polars expressions.
        Handles missing columns gracefully by conditionally calculating metrics.

        Args:
            df_fund: Raw fundamentals DataFrame with yearly granularity.
                Expected columns: ticker, date, ebit, total_assets,
                total_current_liabilities, long_term_debt, cash_and_equivalents,
                operating_cash_flow, capital_expenditure, basic_average_shares.

        Returns:
            DataFrame with added columns:
                - capital_employed
                - roce
                - free_cash_flow
                - net_debt
                - interest_coverage (if interest_expense exists)
                - cash_conversion_ratio (null when net_income <= 0)
                - dividend_payout_ratio / buyback_payout_ratio / total_payout_ratio
                  (null when free_cash_flow <= 0)
        """
        if df_fund.is_empty():
            logger.warning("Fundamentals DataFrame is empty, skipping fundamental metrics")
            return df_fund
        logger.info(f"Calculating fundamental metrics for {df_fund.height} records")

        required_cols = [
            # fmt: off
            "ticker",
            # ROCE
            "total_assets",
            "total_current_liabilities",
            # Capital
            "total_equity",
            "total_debt",
            "long_term_debt",
            "short_term_debt",
            "cash_and_equivalents",
            # ROTCE
            "goodwill",
            "intangible_assets",
            "goodwill_and_intangible_assets",
            # FCF
            "operating_cash_flow",
            "capital_expenditure",
            "free_cash_flow",
            # Capital Allocation (Payouts)
            "cash_dividends_paid",
            "repurchase_of_capital_stock",
            "net_common_stock_issuance",
            # Profitability / Margins
            "revenue",
            "gross_profit",
            "ebit",
            "net_income",
            "interest_expense",
            # Per-share fallbacks (raw curated rows omit derived EPS columns)
            "basic_eps",
            "diluted_eps",
            "basic_average_shares",
            "diluted_average_shares",
            # fmt: on
        ]

        if "report_date" in df_fund.columns and "date" not in df_fund.columns:
            df_fund = df_fund.with_columns(pl.col("report_date").alias("date"))

        df_fund = self._ensure_schema(df_fund, required_cols)

        # Base metrics
        exprs = []

        # EPS expressions -> sometimes eps is missing,
        # we need a fallback where we calculate it from net income and shares
        eps_expr = pl.coalesce(pl.col("basic_eps"), _derived_eps(pl.col("basic_average_shares")))
        exprs.append(eps_expr.alias("basic_eps"))
        diluted_eps_expr = pl.coalesce(
            pl.col("diluted_eps"), _derived_eps(pl.col("diluted_average_shares"))
        )
        exprs.append(diluted_eps_expr.alias("diluted_eps"))

        # Debt
        debt_expr = pl.coalesce(
            pl.col("total_debt"),
            pl.col("long_term_debt").fill_null(0) + pl.col("short_term_debt").fill_null(0),
        )

        # Intangibles
        intangibles_expr = pl.coalesce(
            pl.col("goodwill_and_intangible_assets"),
            pl.col("goodwill").fill_null(0) + pl.col("intangible_assets").fill_null(0),
        )

        # Core Metrics
        capital_employed_expr = pl.col("total_assets") - pl.col("total_current_liabilities")

        # Capital Employed
        exprs.append(capital_employed_expr.alias("capital_employed"))

        tangible_cap_expr = (
            pl.col("total_equity")
            + debt_expr.fill_null(0)
            - pl.col("cash_and_equivalents").fill_null(0)
            - intangibles_expr.fill_null(0)
        )
        exprs.append(tangible_cap_expr.alias("tangible_capital_employed"))

        # Net Debt
        exprs.append(
            (debt_expr.fill_null(0) - pl.col("cash_and_equivalents").fill_null(0)).alias("net_debt")
        )

        # Free Cash Flow (calculated)
        fcf_calculated = pl.col("operating_cash_flow") + pl.col("capital_expenditure")
        exprs.append(fcf_calculated.alias("fcf_calculated"))

        exprs.append(
            pl.coalesce(pl.col("free_cash_flow"), fcf_calculated).alias("free_cash_flow_final")
        )

        # Ratios

        # ROCE: negative EBIT is truthful; only invalid capital denominators are null.
        valid_capital_employed = capital_employed_expr.is_finite() & capital_employed_expr.gt(0)
        exprs.append(
            pl.when(valid_capital_employed)
            .then(pl.col("ebit") / capital_employed_expr)
            .otherwise(None)
            .alias("roce")
        )
        # ROTCE
        exprs.append(
            pl.when(tangible_cap_expr.gt(0))
            .then(pl.col("ebit") / tangible_cap_expr)
            .otherwise(None)
            .alias("rotce")
        )
        # Net Debt to EBIT
        exprs.append((debt_expr / pl.col("ebit")).alias("net_debt_to_ebit"))

        proxy_ebitda_expr = pl.col("ebit") - pl.col("net_income") + pl.col("operating_cash_flow")
        exprs.append(proxy_ebitda_expr.alias("proxy_ebitda"))
        # Net Debt to EBITDA
        exprs.append((debt_expr / proxy_ebitda_expr).alias("net_debt_to_ebitda"))

        # Interest Coverage
        exprs.append((pl.col("ebit") / pl.col("interest_expense").abs()).alias("interest_coverage"))
        # Margins
        exprs.append((pl.col("net_income") / pl.col("revenue")).alias("net_profit_margin"))
        exprs.append((pl.col("gross_profit") / pl.col("revenue")).alias("gross_margin"))
        exprs.append((pl.col("ebit") / pl.col("revenue")).alias("ebit_margin"))

        df_fund = df_fund.with_columns(exprs).with_columns(
            pl.col("free_cash_flow_final").alias("free_cash_flow")
        )

        # --- Capital Allocation & Cash Conversion ---
        # Cast to Float64 so all-null (Null dtype) columns can be negated safely.
        df_fund = df_fund.with_columns(
            pl.col("cash_dividends_paid").cast(pl.Float64),
            pl.col("repurchase_of_capital_stock").cast(pl.Float64),
            pl.col("net_common_stock_issuance").cast(pl.Float64),
        )
        # Outflows are stored as negative in yfinance; take abs() for positive payout magnitude.
        # Null is preserved so we can distinguish "not reported" from a real zero payout.
        dividend_outflow_expr = (
            pl.when(pl.col("cash_dividends_paid").is_null())
            .then(None)
            .when(pl.col("cash_dividends_paid") <= 0)
            .then(pl.col("cash_dividends_paid").abs())
            .otherwise(0.0)  # guard against anomalous positive inflow rows
        )
        # Prefer gross repurchase_of_capital_stock (always <= 0).
        # Fallback to -net_common_stock_issuance when gross is missing (e.g. 8001.T).
        # Positive net_common_stock_issuance = net dilution -> 0.0 buyback outflow.
        net_buyback_fallback_expr = (
            pl.when(pl.col("net_common_stock_issuance").is_null())
            .then(None)
            .when(pl.col("net_common_stock_issuance") < 0)
            .then(-pl.col("net_common_stock_issuance"))
            .otherwise(0.0)
        )
        buyback_outflow_expr = pl.coalesce(
            pl.when(pl.col("repurchase_of_capital_stock") <= 0)
            .then(pl.col("repurchase_of_capital_stock").abs())
            .otherwise(None),
            net_buyback_fallback_expr,
        )

        # Payout ratios are only meaningful when FCF > 0 (null otherwise, never inf/negative).
        fcf_positive = pl.col("free_cash_flow").is_finite() & pl.col("free_cash_flow").gt(0)

        dividend_payout_expr = (
            pl.when(fcf_positive)
            .then(dividend_outflow_expr / pl.col("free_cash_flow"))
            .otherwise(None)
        )
        buyback_payout_expr = (
            pl.when(fcf_positive)
            .then(buyback_outflow_expr / pl.col("free_cash_flow"))
            .otherwise(None)
        )
        # Total payout is null when FCF <= 0 OR when neither dividend nor buyback is reported.
        # When one component is present and the other is null (dividend-only / buyback-only),
        # treat the absent component as 0.0 so Total Payout still computes accurately.
        total_payout_expr = (
            pl.when(
                fcf_positive
                & (dividend_outflow_expr.is_not_null() | buyback_outflow_expr.is_not_null())
            )
            .then(
                (dividend_outflow_expr.fill_null(0.0) + buyback_outflow_expr.fill_null(0.0))
                / pl.col("free_cash_flow")
            )
            .otherwise(None)
        )
        # Cash conversion is only meaningful when net income > 0.
        # Negative FCF with positive NI still yields a (valid, negative) ratio.
        positive_net_income = pl.col("net_income").is_finite() & pl.col("net_income").gt(0)
        cash_conversion_expr = (
            pl.when(positive_net_income)
            .then(pl.col("free_cash_flow") / pl.col("net_income"))
            .otherwise(None)
        )

        df_fund = df_fund.with_columns(
            dividend_payout_expr.alias("dividend_payout_ratio"),
            buyback_payout_expr.alias("buyback_payout_ratio"),
            total_payout_expr.alias("total_payout_ratio"),
            cash_conversion_expr.alias("cash_conversion_ratio"),
        ).drop("free_cash_flow_final")
        return df_fund

    def _pound_fix(self, df: pl.DataFrame, value_cols: list[str] | None = None) -> pl.DataFrame:
        """Normalize pence-denominated prices to pounds."""
        if "currency" not in df.columns:
            return df
        columns = [col for col in value_cols or [] if col in df.columns]
        if not columns:
            return df
        expr = [
            pl.when(pl.col("currency") == "GBp")
            .then(pl.col(col) / 100)
            .otherwise(pl.col(col))
            .alias(col)
            for col in columns
        ]
        expr.append(
            pl.when(pl.col("currency") == "GBp")
            .then(pl.lit("GBP"))
            .otherwise(pl.col("currency"))
            .alias("currency")
        )
        return df.with_columns(expr)

    def _normalize_fundamental_currency(self, df: pl.DataFrame) -> pl.DataFrame:
        """Align labels only; local GBp fundamentals are already major-unit values."""
        return df.with_columns(
            pl.when(pl.col("currency") == "GBp")
            .then(pl.lit("GBP"))
            .otherwise(pl.col("currency"))
            .alias("currency")
        )

    def calculate_valuation_metrics(
        self,
        metadata: pl.DataFrame,
        df_prices: pl.DataFrame,
        df_annual: pl.DataFrame,
        df_quarterly: pl.DataFrame | None = None,
        *,
        time_alignment: TimeAlignment | str = TimeAlignment.PERIOD_ALIGNED,
    ) -> pl.DataFrame:
        """
        Calculate daily valuation metrics by merging prices and fundamentals.

        Strategy: HYBRID MERGE
        1. Calculate TTM data from quarterly reports (if available).
        2. Merge both Annual and TTM data onto the price history (asof join).
        3. Calculate ratios prioritizing TTM data, falling back to Annual data.

        Args:
            df_prices: Daily price history.
            df_annual: Annual financial reports.
            df_quarterly: Quarterly financial reports (optional).

        Returns:
            DataFrame with added valuation columns.
        """
        logger.info(f"Calculating valuation metrics for {df_prices.height} price records")
        if df_prices.is_empty():
            logger.warning("Price DataFrame is empty, skipping valuation metrics")
            return df_prices

        df_prices = self._ensure_schema(df_prices, ["currency"]).pipe(
            self._pound_fix,
            value_cols=["open", "high", "low", "close", "adj_close", "dividend"],
        )

        # A. Annual Data
        if not df_annual.is_empty():
            df_annual = self._ensure_schema(
                df_annual,
                [
                    # fmt: off
                    "ticker",
                    "report_date",
                    "available_from",
                    "currency",
                    "diluted_eps",
                    "diluted_average_shares",
                    "revenue",
                    "free_cash_flow",
                    "basic_average_shares",
                    "cash_dividends_paid",
                    # fmt: on
                ],
            )
            # Align EPS/share counts with the split-adjusted close (raw data stays untouched)
            df_annual = normalize_fundamentals_for_splits(df_annual, df_prices, metadata).pipe(
                self._normalize_fundamental_currency
            )
            q_annual = df_annual.select(
                [
                    pl.col("ticker"),
                    pl.col("report_date"),
                    pl.col("available_from"),
                    pl.col("currency").alias("currency_annual"),
                    pl.col("diluted_eps").alias("eps_annual"),
                    pl.col("revenue").alias("revenue_annual"),
                    pl.col("free_cash_flow").alias("fcf_annual"),
                    # Prefer diluted for conservative valuation, fallback to basic if missing
                    pl.coalesce(
                        pl.col("diluted_average_shares"), pl.col("basic_average_shares")
                    ).alias("shares_annual"),
                    # We also need dividends for yield calculation
                    pl.col("cash_dividends_paid").abs().alias("dividend_annual"),
                ]
            ).sort("report_date")
        else:
            q_annual = pl.DataFrame()
        # B. TTM Data
        if df_quarterly is not None and not df_quarterly.is_empty():
            df_quarterly = self._ensure_schema(
                df_quarterly,
                [
                    # fmt: off
                    "ticker",
                    "report_date",
                    "currency",
                    "diluted_eps",
                    "diluted_average_shares",
                    "revenue",
                    "free_cash_flow",
                    "share_issued",
                    # fmt: on
                ],
            )
            # Must run per quarter, before TTM sums EPS across a split boundary
            df_quarterly = normalize_fundamentals_for_splits(
                df_quarterly, df_prices, metadata
            ).pipe(self._normalize_fundamental_currency)
            ttm_tmp = self.ttm_engine.calculate_ttm_history(df_quarterly)
            if ttm_tmp.is_empty():
                q_ttm = pl.DataFrame()
            else:
                q_ttm = (
                    ttm_tmp.filter(pl.col("currency_count") == 1)
                    .select(
                        [
                            pl.col("ticker"),
                            pl.col("report_date"),
                            pl.col("currency").alias("currency_ttm"),
                            # Rename to avoid collision
                            pl.col("net_income_ttm").alias("net_income_ttm"),
                            pl.col("diluted_eps_ttm").alias("eps_ttm"),
                            pl.col("revenue_ttm"),
                            pl.col("free_cash_flow_ttm").alias("fcf_ttm"),
                            # Prefer diluted TTM
                            pl.coalesce(
                                pl.col("share_issued_ttm"),
                                pl.col("diluted_average_shares_ttm"),
                                pl.col("basic_average_shares_ttm"),
                            ).alias("shares_ttm"),
                        ]
                    )
                    .with_columns(
                        pl.coalesce(
                            pl.col("eps_ttm"),
                            pl.col("net_income_ttm") / pl.col("shares_ttm"),
                        ).alias("eps_ttm")
                    )
                    .sort("report_date")
                )
        else:
            q_ttm = pl.DataFrame()

        df_p = df_prices.sort(["ticker", "date"])
        if not q_annual.is_empty():
            df_p = join_fundamentals_asof(df_p, q_annual, time_alignment)
        if not q_ttm.is_empty():
            df_p = join_fundamentals_asof(df_p, q_ttm, time_alignment, suffix="_ttm")
        # Important Ensure Schema Consistency
        expected_ttm_cols = [
            "eps_ttm",
            "revenue_ttm",
            "fcf_ttm",
            "shares_ttm",
            "report_date_ttm",
            "currency_ttm",
        ]
        df_p = self._ensure_schema(df_p, expected_ttm_cols)
        expected_annual_cols = [
            "eps_annual",
            "revenue_annual",
            "fcf_annual",
            "shares_annual",
            "dividend_annual",
            "report_date",
            "currency_annual",
        ]
        df_p = self._ensure_schema(df_p, expected_annual_cols)

        ttm_report_age = (pl.col("date") - pl.col("report_date_ttm")).dt.total_days()
        annual_report_age = (pl.col("date") - pl.col("report_date")).dt.total_days()
        annual_report_fresh = (
            annual_report_age.is_not_null()
            & (annual_report_age >= 0)
            & (annual_report_age <= MAX_ANNUAL_FUNDAMENTAL_AGE_DAYS)
        )

        # Prefer TTM while it is fresh, but do not let it mask a usable annual report.
        # If neither source is fresh, retain TTM so diagnostics can explain the staleness.
        use_annual_eps = (
            pl.col("eps_annual").is_not_null()
            & (
                pl.col("eps_ttm").is_null()
                | ((ttm_report_age > MAX_TTM_FUNDAMENTAL_AGE_DAYS) & annual_report_fresh)
            )
        ).fill_null(False)
        use_ttm_eps = pl.col("eps_ttm").is_not_null() & ~use_annual_eps
        eps_expr = (
            pl.when(use_ttm_eps)
            .then(pl.col("eps_ttm"))
            .when(use_annual_eps)
            .then(pl.col("eps_annual"))
            .otherwise(None)
        )
        report_date_expr = (
            pl.when(use_ttm_eps)
            .then(pl.col("report_date_ttm"))
            .when(use_annual_eps)
            .then(pl.col("report_date"))
            .otherwise(None)
        )
        eps_currency_expr = (
            pl.when(use_ttm_eps)
            .then(pl.col("currency_ttm"))
            .when(use_annual_eps)
            .then(pl.col("currency_annual"))
            .otherwise(None)
        )
        fallback_shares = (
            pl.col("shares") if "shares" in df_p.columns else pl.lit(None, dtype=pl.Float64)
        )
        shares_expr = pl.coalesce(
            pl.when(use_ttm_eps)
            .then(pl.col("shares_ttm"))
            .when(use_annual_eps)
            .then(pl.col("shares_annual"))
            .otherwise(None),
            fallback_shares,
        )

        rev_expr = pl.coalesce(pl.col("revenue_ttm"), pl.col("revenue_annual"))
        rps_expr = rev_expr / shares_expr

        use_annual_fcf = (
            pl.col("fcf_annual").is_not_null()
            & (
                pl.col("fcf_ttm").is_null()
                | ((ttm_report_age > MAX_TTM_FUNDAMENTAL_AGE_DAYS) & annual_report_fresh)
            )
        ).fill_null(False)
        use_ttm_fcf = pl.col("fcf_ttm").is_not_null() & ~use_annual_fcf
        fcf_val_expr = (
            pl.when(use_ttm_fcf)
            .then(pl.col("fcf_ttm"))
            .when(use_annual_fcf)
            .then(pl.col("fcf_annual"))
            .otherwise(None)
        )
        fcf_report_date_expr = (
            pl.when(use_ttm_fcf)
            .then(pl.col("report_date_ttm"))
            .when(use_annual_fcf)
            .then(pl.col("report_date"))
            .otherwise(None)
        )
        fcf_currency_expr = (
            pl.when(use_ttm_fcf)
            .then(pl.col("currency_ttm"))
            .when(use_annual_fcf)
            .then(pl.col("currency_annual"))
            .otherwise(None)
        )
        fcf_shares_expr = pl.coalesce(
            pl.when(use_ttm_fcf)
            .then(pl.col("shares_ttm"))
            .when(use_annual_fcf)
            .then(pl.col("shares_annual"))
            .otherwise(None),
            fallback_shares,
        )
        fcfps_expr = fcf_val_expr / fcf_shares_expr

        df_enriched = (
            df_p.with_columns(
                [
                    eps_expr.alias("eps"),
                    eps_currency_expr.alias("eps_currency"),
                    fcf_val_expr.alias("fcf"),
                    fcf_currency_expr.alias("fcf_currency"),
                    fcf_shares_expr.alias("fcf_shares"),
                    _currency_status(pl.col("currency"), eps_currency_expr).alias(
                        "pe_currency_status"
                    ),
                    _currency_status(pl.col("currency"), fcf_currency_expr).alias(
                        "fcf_currency_status"
                    ),
                    pl.when(use_ttm_eps)
                    .then(pl.lit("TTM"))
                    .when(use_annual_eps)
                    .then(pl.lit("Annual"))
                    .otherwise(pl.lit("N/A"))
                    .alias("valuation_source"),
                    pl.when(use_ttm_fcf)
                    .then(pl.lit("TTM"))
                    .when(use_annual_fcf)
                    .then(pl.lit("Annual"))
                    .otherwise(pl.lit("N/A"))
                    .alias("fcf_source"),
                    report_date_expr.alias("metric_date"),
                    fcf_report_date_expr.alias("fcf_metric_date"),
                    shares_expr.alias("diluted_average_shares"),
                ]
            )
            .with_columns(
                [
                    pl.when(pl.col("pe_currency_status") == "comparable")
                    .then(pl.col("close") / pl.col("eps"))
                    .otherwise(None)
                    .alias("pe_ratio"),
                    (pl.col("close") / rps_expr).alias("ps_ratio"),
                    (pl.col("close") * pl.col("diluted_average_shares")).alias("market_cap"),
                    pl.when(pl.col("fcf_currency_status") == "comparable")
                    .then(fcfps_expr / pl.col("close"))
                    .otherwise(None)
                    .alias("fcf_yield"),
                    # Dividend Yield (Using Annual Dividend for safety)
                    (pl.col("dividend_annual") / shares_expr / pl.col("close")).alias(
                        "div_yield_calc"
                    ),
                ]
            )
            .with_columns(
                _consolidated_currency_status(
                    pl.col("pe_currency_status"), pl.col("fcf_currency_status")
                ).alias("valuation_currency_status")
            )
            .drop(
                [
                    "currency_annual",
                    "currency_ttm",
                    "pe_currency_status",
                    "fcf_currency_status",
                ]
            )
            .with_columns(
                [
                    (pl.col("date") - pl.col("metric_date")).dt.total_days().alias("data_lag_days"),
                    (pl.col("date") - pl.col("fcf_metric_date"))
                    .dt.total_days()
                    .alias("fcf_data_lag_days"),
                ]
            )
        )
        # also add dividends

        if "dividend" in df_enriched.columns:
            df_enriched = df_enriched.sort(["ticker", "date"])
            df_div_rolling = (
                df_enriched.select(["ticker", "date", "dividend"])
                .with_columns(pl.col("dividend").fill_null(0))
                .rolling(
                    index_column="date",
                    period="1y",
                    group_by="ticker",
                    closed="right",
                )
                .agg(pl.col("dividend").sum().alias("rolling_dividend_sum"))
            )
            df_enriched = df_enriched.join(
                df_div_rolling, on=["ticker", "date"], how="left"
            ).with_columns(
                (pl.col("rolling_dividend_sum") / pl.col("close")).alias("dividend_yield")
            )
        else:
            df_enriched = df_enriched.with_columns(
                pl.lit(0).alias("rolling_dividend_sum"),
                pl.lit(0).alias("dividend_yield"),
            )

        # Calculate forward-looking metrics using metadata (yfinance estimates)
        df_enriched = (
            df_enriched.join(
                metadata.select(
                    [
                        "ticker",
                        "forward_pe",
                        "forward_eps",
                        "trailing_eps",
                        "trailing_pe",
                        "trailing_peg_ratio",
                        "revenue_growth",
                    ]
                ),
                on="ticker",
                how="left",
            )
            .rename(
                {
                    "revenue_growth": "revenue_growth_meta",
                    "trailing_eps": "metadata_trailing_eps",
                    "trailing_pe": "metadata_trailing_pe",
                }
            )
            .with_columns(
                # trailing eps: the split-normalized calculation wins over the yfinance value
                pl.coalesce(eps_expr, pl.col("metadata_trailing_eps")).alias("trailing_eps"),
            )
            .with_columns(
                # implied growth
                pl.when(pl.col("trailing_eps").gt(0))
                .then(pl.col("forward_eps") / pl.col("trailing_eps") - 1)
                .otherwise(None)
                .alias("implied_eps_growth")
            )
            .with_columns(
                # peg ratio
                pl.when(pl.col("implied_eps_growth") > 0)
                .then(pl.col("forward_pe") / (pl.col("implied_eps_growth") * 100))
                .otherwise(None)
                .alias("peg_ratio"),
                # pegy ratio
                pl.when(pl.col("implied_eps_growth") + pl.col("dividend_yield") > 0)
                .then(
                    pl.col("forward_pe")
                    / (100 * (pl.col("implied_eps_growth") + pl.col("dividend_yield")))
                )
                .otherwise(None)
                .alias("pegy_ratio"),
            )
        )

        return df_enriched

    def calculate_growth_metrics(
        self,
        df_fundamentals: pl.DataFrame,
        metric_columns: list[str],
    ) -> pl.DataFrame:
        """Calculate validated YoY rates and trailing geometric annual revenue growth."""
        df_sorted = self._ensure_schema(
            df_fundamentals, ["ticker", "report_date", "currency", *metric_columns]
        ).sort(["ticker", "report_date"], nulls_last=True)
        df_sorted = df_sorted.with_columns(
            pl.col("currency").cast(pl.String),
            pl.len().over(["ticker", "report_date"]).alias("_report_date_count"),
        )

        current_date = pl.col("report_date")
        prior_date = current_date.shift(1).over("ticker")
        report_gap = (current_date - prior_date).dt.total_days()
        current_currency = pl.col("currency")
        prior_currency = current_currency.shift(1).over("ticker")
        valid_period = (
            report_gap.is_between(_MIN_ANNUAL_REPORT_GAP_DAYS, _MAX_ANNUAL_REPORT_GAP_DAYS)
            & (pl.col("_report_date_count") == 1)
            & (pl.col("_report_date_count").shift(1).over("ticker") == 1)
        )
        valid_currency = (
            current_currency.is_not_null()
            & prior_currency.is_not_null()
            & (current_currency == prior_currency)
            & (current_currency.str.strip_chars() != "")
            & (prior_currency.str.strip_chars() != "")
        )
        growth_cols = []
        for column in metric_columns:
            current = pl.col(column).cast(pl.Float64)
            prior = current.shift(1).over("ticker")
            factor = current / prior
            growth = factor - 1
            valid = (
                valid_period
                & valid_currency
                & current.is_finite()
                & prior.is_finite()
                & (prior > 0)
                & factor.is_finite()
                & growth.is_finite()
            ).fill_null(False)
            validated_factor = pl.when(valid).then(factor).otherwise(None).cast(pl.Float64)
            growth_cols.append((validated_factor - 1).alias(f"{column}_growth"))
            if column == "revenue":
                # Preserve the ratio itself: 1 + rounded growth can turn a negative factor into 0.
                growth_cols.append(validated_factor.alias("_revenue_factor"))
        df_sorted = df_sorted.with_columns(growth_cols)

        if "revenue" not in metric_columns:
            return df_sorted.drop("_report_date_count")

        averages: list[float | None] = []
        history: list[tuple[date, float]] = []
        current_ticker: str | None = None
        for row in df_sorted.iter_rows(named=True):
            if row["ticker"] != current_ticker:
                current_ticker = row["ticker"]
                history = []
            report_date = row["report_date"]
            if report_date is not None:
                window_start = _five_years_before(report_date)
                while history and history[0][0] <= window_start:
                    history.pop(0)
            factor = row["_revenue_factor"]
            if (
                report_date is not None
                and factor is not None
                and math.isfinite(factor)
                and factor >= 0
            ):
                history.append((report_date, factor))
                if len(history) > 5:
                    history.pop(0)
            average = None
            if report_date is not None and row["_report_date_count"] == 1 and len(history) >= 3:
                factors = [factor for _, factor in history]
                average = (
                    -1.0
                    if 0.0 in factors
                    else math.expm1(
                        math.fsum(math.log(factor) for factor in factors) / len(factors)
                    )
                )
            averages.append(average)

        return df_sorted.with_columns(
            pl.Series("revenue_growth_5y_avg", averages, dtype=pl.Float64)
        ).drop("_report_date_count", "_revenue_factor")
