"""Streamlit rendering for the portfolio overview, earnings, and valuation watchlist.

The watchlist always shows configured priority, strict EUR price, current P/E and FCF
yield, active anchors, status, and diagnostics. Additional model/curated evidence is
collapsed into details so unavailable values remain neutral rather than decorative.
"""

from datetime import date, timedelta
from typing import Literal

import polars as pl
import streamlit as st

from src.app.logic.data_loader import DashboardData
from src.app.views.colors import Colors
from src.core.domain_models import ReportType


def render_portfolio_overview_table(
    df_portfolio: pl.DataFrame,
) -> None:
    st.dataframe(
        df_portfolio,
        column_config={
            "portfolio_name": "Name",
            "current": st.column_config.NumberColumn("Current Value", format="%.0f"),
            "current_yoy_dividend": st.column_config.NumberColumn("YoY Dividend", format="%.0f"),
            "yoy_return": st.column_config.NumberColumn("YoY Return", format="%.1f%%"),
            "usa_percentage": st.column_config.NumberColumn("🇺🇸 %", format="%.1f%%", width="small"),
            "europe_percentage": st.column_config.NumberColumn(
                "🇪🇺 %", format="%.1f%%", width="small"
            ),
            "stock_percentage": st.column_config.NumberColumn("Stocks %", format="%.1f%%"),
        },
    )


def render_recent_reports_section(data: DashboardData, selected_ticker: list[str]) -> None:
    tmp_meta = (
        data.metadata.filter(pl.col("ticker").is_in(selected_ticker))
        .select(["ticker", "display_name", "short_name", "earnings_date", "dividend_date"])
        .with_columns(pl.coalesce(pl.col("display_name"), pl.col("short_name")).alias("name"))
        .drop("short_name", "display_name")
    )
    tmp_fund = (
        (
            data.fundamentals.filter(pl.col("ticker").is_in(selected_ticker))
            .select(["ticker", "date", "period_type"])
            .sort(["ticker", "date"], descending=False)
        )
        .filter(pl.col("period_type") == ReportType.ANNUAL)
        .group_by("ticker")
        .agg(pl.col("date").last())
        .with_columns(
            # eastimated next fiscal year end by adding 1 year
            (pl.col("date") + pl.duration(days=365)).alias("est_next_annual_earning")
        )
        .rename({"date": "last_annual_earning"})
    )

    tmp = tmp_meta.join(tmp_fund, on="ticker", how="left").sort(
        ["est_next_annual_earning", "ticker"]
    )
    # for now we take the estimated next annual earning to
    # have annual report alerts consistently
    # (quarterly reports are not always available and less relevant in general)
    today = date.today()
    end_lookup = today + timedelta(days=30)
    tmp_next_earnings = tmp.filter(pl.col("est_next_annual_earning") <= end_lookup)
    if tmp_next_earnings.is_empty():
        st.info("No upcoming earnings dates in the next 30 days.")
    else:
        st.subheader("Upcoming Earnings Dates")
        st.dataframe(
            tmp_next_earnings,
            column_order=["ticker", "name", "est_next_annual_earning"],
            column_config={
                "est_next_annual_earning": st.column_config.DateColumn(
                    "Next Annual Earnings",
                    format="YYYY-MM-DD",
                ),
                "ticker": "Ticker",
                "name": "Company Name",
            },
        )
    tmp_recent_earnings = tmp.filter(
        pl.col("last_annual_earning") >= today - timedelta(days=90)
    ).sort(["last_annual_earning", "ticker"], descending=True)
    if tmp_recent_earnings.is_empty():
        st.info("No recent earnings reports.")
    else:
        st.subheader("Recently Reported Earnings")
        st.dataframe(
            tmp_recent_earnings,
            column_order=["ticker", "name", "last_annual_earning"],
            column_config={
                "last_annual_earning": st.column_config.DateColumn(
                    "Last Annual Earnings",
                    format="YYYY-MM-DD",
                ),
                "ticker": "Ticker",
                "name": "Company Name",
            },
        )


def _valuation_status_style(value: object) -> str:
    color = {
        "good": Colors.light_green,
        "fair": Colors.light_blue,
        "outside": Colors.light_red,
    }.get(str(value))
    return f"background-color: {color}; color: black" if color else ""


def _render_anchor_details(
    df_snapshot: pl.DataFrame,
    prefix: Literal["pe", "fcf"],
) -> None:
    number_columns = {
        "model_good": "Model Good",
        "model_fair": "Model Fair",
        "curated_good": "Curated Good",
        "curated_fair": "Curated Fair",
        "p20": "P20",
        "p35": "P35",
        "p50": "P50",
        "p65": "P65",
        "p80": "P80",
    }
    columns = [
        "ticker",
        *[f"{prefix}_{column}" for column in number_columns],
        f"{prefix}_anchor_source",
        f"{prefix}_observation_count",
        f"{prefix}_report_count",
        f"{prefix}_first_observation_date",
        f"{prefix}_last_observation_date",
        f"{prefix}_current_source",
        f"{prefix}_current_data_lag_days",
        f"{prefix}_curated_rationale",
        f"{prefix}_curated_review_date",
        f"{prefix}_curated_expiry_date",
    ]
    details = df_snapshot.select(columns)
    value_format = "%.2f"
    if prefix == "fcf":
        details = details.with_columns(
            [(pl.col(f"fcf_{column}") * 100).alias(f"fcf_{column}") for column in number_columns]
        )
        value_format = "%.2f%%"

    st.dataframe(
        details,
        hide_index=True,
        height="content",
        column_config={
            "ticker": st.column_config.TextColumn("Ticker", width="small"),
            **{
                f"{prefix}_{column}": st.column_config.NumberColumn(
                    label,
                    format=value_format,
                )
                for column, label in number_columns.items()
            },
            f"{prefix}_anchor_source": st.column_config.TextColumn("Active Source"),
            f"{prefix}_observation_count": st.column_config.NumberColumn(
                "Monthly Observations", format="%d"
            ),
            f"{prefix}_report_count": st.column_config.NumberColumn(
                "Underlying Reports", format="%d"
            ),
            f"{prefix}_first_observation_date": st.column_config.DateColumn("First Observation"),
            f"{prefix}_last_observation_date": st.column_config.DateColumn("Last Observation"),
            f"{prefix}_current_source": st.column_config.TextColumn("Current Source"),
            f"{prefix}_current_data_lag_days": st.column_config.NumberColumn(
                "Fundamental Age (days)", format="%d"
            ),
            f"{prefix}_curated_rationale": st.column_config.TextColumn(
                "Curated Rationale", width="large"
            ),
            f"{prefix}_curated_review_date": st.column_config.DateColumn("Curated Review"),
            f"{prefix}_curated_expiry_date": st.column_config.DateColumn("Curated Expiry"),
        },
    )


def render_stocks_to_watch_table(
    df_snapshot: pl.DataFrame,
) -> None:
    if df_snapshot.is_empty():
        st.info("No watchlist tickers configured.")
        return

    df_display = df_snapshot.with_columns(
        (pl.col("fcf_yield") * 100).alias("fcf_yield"),
        (pl.col("fcf_good") * 100).alias("fcf_good"),
        (pl.col("fcf_fair") * 100).alias("fcf_fair"),
        pl.when(pl.col("pe_diagnostic_flags").list.len() == 0)
        .then(pl.lit("—"))
        .otherwise(
            pl.format(
                "⚠ {}",
                pl.col("pe_diagnostic_flags").list.join(", ").str.replace_all("_", " "),
            )
        )
        .alias("pe_diagnostics"),
        pl.when(pl.col("fcf_diagnostic_flags").list.len() == 0)
        .then(pl.lit("—"))
        .otherwise(
            pl.format(
                "⚠ {}",
                pl.col("fcf_diagnostic_flags").list.join(", ").str.replace_all("_", " "),
            )
        )
        .alias("fcf_diagnostics"),
    ).to_pandas()

    styler = df_display.style.apply(
        lambda _: df_display["pe_status"].map(_valuation_status_style),
        subset=["pe_ratio", "pe_status"],
    ).apply(
        lambda _: df_display["fcf_status"].map(_valuation_status_style),
        subset=["fcf_yield", "fcf_status"],
    )
    column_order = [
        "priority",
        "ticker",
        "name",
        "price_eur",
        "pe_ratio",
        "pe_good",
        "pe_fair",
        "pe_anchor_source",
        "pe_status",
        "pe_diagnostics",
        "fcf_yield",
        "fcf_good",
        "fcf_fair",
        "fcf_anchor_source",
        "fcf_status",
        "fcf_diagnostics",
    ]
    if df_display["price_diagnostic"].notna().any():
        column_order.insert(4, "price_diagnostic")

    st.dataframe(
        styler,
        hide_index=True,
        column_order=column_order,
        height="content",
        column_config={
            "priority": st.column_config.NumberColumn("Priority", format="%d", width="small"),
            "ticker": st.column_config.TextColumn("Ticker", width="small"),
            "name": st.column_config.TextColumn("Name", width="medium"),
            "price_eur": st.column_config.NumberColumn("Price (€)", format="%.2f"),
            "price_diagnostic": st.column_config.TextColumn("Price Note", width="medium"),
            "pe_ratio": st.column_config.NumberColumn("Current P/E", format="%.2f"),
            "pe_good": st.column_config.NumberColumn(
                "P/E Good", format="%.2f", help="Active Good anchor; lower P/E is better."
            ),
            "pe_fair": st.column_config.NumberColumn(
                "P/E Fair", format="%.2f", help="Active Fair anchor; lower P/E is better."
            ),
            "pe_anchor_source": st.column_config.TextColumn("P/E Anchor Source"),
            "pe_status": st.column_config.TextColumn("P/E Status"),
            "pe_diagnostics": st.column_config.TextColumn("P/E Diagnostics", width="large"),
            "fcf_yield": st.column_config.NumberColumn("Current FCF Yield", format="%.2f%%"),
            "fcf_good": st.column_config.NumberColumn(
                "FCF Good",
                format="%.2f%%",
                help="Active Good anchor; higher FCF yield is better.",
            ),
            "fcf_fair": st.column_config.NumberColumn(
                "FCF Fair",
                format="%.2f%%",
                help="Active Fair anchor; higher FCF yield is better.",
            ),
            "fcf_anchor_source": st.column_config.TextColumn("FCF Anchor Source"),
            "fcf_status": st.column_config.TextColumn("FCF Status"),
            "fcf_diagnostics": st.column_config.TextColumn("FCF Diagnostics", width="large"),
        },
    )
    st.caption(
        "Anchors use the active source shown. Neutral means the current value is missing, "
        "stale, incomparable, non-positive, tied, or otherwise not meaningful; diagnostics "
        "provide the reason. Historical anchors are context, not price targets."
    )

    with st.expander("Model and curated valuation anchor details"):
        pe_tab, fcf_tab = st.tabs(["P/E", "FCF yield"])
        with pe_tab:
            _render_anchor_details(df_snapshot, "pe")
        with fcf_tab:
            _render_anchor_details(df_snapshot, "fcf")
