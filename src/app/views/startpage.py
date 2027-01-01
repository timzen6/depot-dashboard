"""Streamlit rendering for the compact Startpage overview and progressive details.

The watchlist keeps identity, current values, and semantic color in the main table. Active
anchors, sources, diagnostics, and historical evidence appear only for the selected row.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

import polars as pl
import streamlit as st

from src.app.views.constants import assign_info_emojis
from src.app.views.tables import (
    key_to_selected_tickers,
    prepare_ticker_selection,
    style_valuation_cells,
)
from src.app.views.valuation_scenarios import render_valuation_scenarios

if TYPE_CHECKING:
    from collections.abc import Mapping

    from src.app.logic.startpage import (
        AnchorPrefix,
        RecentReportsData,
        StartpageWatchlistData,
    )
    from src.app.logic.valuation_scenarios import ValuationSnapshot

_WATCHLIST_KEY = "startpage_watchlist"
_REPORT_TABLE_HEIGHT = 240
_WATCHLIST_COLUMNS = (
    "ticker_emoji",
    "name",
    "info",
    "price_eur",
    "pe_ratio",
    "fcf_yield",
    "details",
)


def render_portfolio_overview_table(
    df_portfolio: pl.DataFrame,
) -> None:
    st.dataframe(
        df_portfolio,
        hide_index=True,
        height="content",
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


def _render_report_table(
    reports: pl.DataFrame,
    date_column: str,
    date_label: str,
    empty_message: str,
) -> None:
    if reports.is_empty():
        st.info(empty_message)
        return
    st.dataframe(
        reports,
        column_order=["name", date_column],
        hide_index=True,
        height=_REPORT_TABLE_HEIGHT,
        column_config={
            "name": st.column_config.TextColumn("Name", width="medium"),
            date_column: st.column_config.DateColumn(date_label, format="YYYY-MM-DD"),
        },
    )


def render_recent_reports_section(reports: RecentReportsData) -> None:
    """Render report tables side by side, stacking in reading order on narrow screens."""
    upcoming_column, recent_column = st.columns(2)
    with upcoming_column:
        st.subheader("Upcoming Earnings Dates")
        _render_report_table(
            reports.upcoming,
            "est_next_annual_earning",
            "Next Annual Earnings",
            "No upcoming earnings dates in the next 30 days.",
        )
    with recent_column:
        st.subheader("Recently Reported Earnings")
        _render_report_table(
            reports.recent,
            "last_annual_earning",
            "Last Annual Earnings",
            "No recent earnings reports.",
        )


def _render_anchor_details(
    details: pl.DataFrame,
    prefix: AnchorPrefix,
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
    value_format = "%.2f%%" if prefix == "fcf" else "%.2f"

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


def _format_detail_value(value: object, suffix: str = "") -> str:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return "—"
    if isinstance(value, (int, float)):
        return f"{value:.2f}{suffix}"
    return str(value)


def _format_eur_price(value: object) -> str:
    formatted = _format_detail_value(value)
    return "—" if formatted == "—" else f"€{formatted}"


def _render_active_valuation(row: dict[str, Any], prefix: AnchorPrefix) -> None:
    is_fcf = prefix == "fcf"
    label = "FCF Yield" if is_fcf else "P/E"
    current_column = "fcf_yield" if is_fcf else "pe_ratio"
    suffix = "%" if is_fcf else ""
    summary = pl.DataFrame(
        {
            "Field": ["Current", "Good", "Fair", "Source", "Status"],
            "Value": [
                _format_detail_value(row[current_column], suffix),
                _format_detail_value(row[f"{prefix}_good"], suffix),
                _format_detail_value(row[f"{prefix}_fair"], suffix),
                _format_detail_value(row[f"{prefix}_anchor_source"]),
                _format_detail_value(row[f"{prefix}_status"]),
            ],
            "EUR price": [
                _format_eur_price(row["price_eur"]),
                _format_eur_price(row[f"{prefix}_good_price_eur"]),
                _format_eur_price(row[f"{prefix}_fair_price_eur"]),
                "—",
                "—",
            ],
        }
    )
    st.markdown(f"**{label}**")
    st.dataframe(
        summary,
        hide_index=True,
        height="content",
        column_order=["Field", "Value", "EUR price"],
        column_config={
            "Field": st.column_config.TextColumn(width="small"),
            "Value": st.column_config.TextColumn("Mark / value", width="small"),
            "EUR price": st.column_config.TextColumn(width="small"),
        },
    )
    diagnostics = row[f"{prefix}_diagnostics"]
    if diagnostics and diagnostics != "—":
        st.warning(str(diagnostics))
    notes = row[f"{prefix}_notes"]
    if notes and notes != "—":
        st.caption(f"Note: {notes}")


def _render_selected_watchlist_details(
    watchlist: StartpageWatchlistData,
    row: dict[str, Any],
    snapshot: ValuationSnapshot,
) -> None:
    ticker = str(row["ticker"])
    with st.container(border=True):
        st.subheader(f"{row['ticker_emoji']} {row['name']} · {ticker}")
        price_diagnostic = row["price_diagnostic"]
        if price_diagnostic:
            st.warning(f"Price data: {price_diagnostic}")

        pe_column, fcf_column = st.columns(2)
        with pe_column:
            _render_active_valuation(row, "pe")
        with fcf_column:
            _render_active_valuation(row, "fcf")

        st.markdown("**Historical model and curated anchors**")
        pe_tab, fcf_tab = st.tabs(["P/E", "FCF yield"])
        with pe_tab:
            _render_anchor_details(
                watchlist.pe_details.filter(pl.col("ticker") == ticker),
                "pe",
            )
        with fcf_tab:
            _render_anchor_details(
                watchlist.fcf_details.filter(pl.col("ticker") == ticker),
                "fcf",
            )

        st.divider()
        st.markdown("**EUR valuation scenarios**")
        render_valuation_scenarios(snapshot, surface="startpage")


@st.fragment()
def render_stocks_to_watch_table(
    watchlist: StartpageWatchlistData,
    valuation_snapshots: Mapping[str, ValuationSnapshot],
) -> None:
    if watchlist.table.is_empty():
        key_to_selected_tickers(_WATCHLIST_KEY, [])
        st.info("No watchlist tickers configured.")
        return

    df_with_icons = watchlist.table.pipe(
        assign_info_emojis, "sector", "country", "asset_type", "name"
    ).with_columns(
        pl.when(
            pl.col("price_diagnostic").is_not_null()
            | pl.col("pe_has_warnings")
            | pl.col("fcf_has_warnings")
        )
        .then(pl.lit("⚠️"))
        .otherwise(pl.lit(""))
        .alias("details")
    )
    visible_tickers = df_with_icons.get_column("ticker").to_list()
    widget_key, on_select = prepare_ticker_selection(_WATCHLIST_KEY, visible_tickers)
    df_display = df_with_icons.to_pandas()
    styler = style_valuation_cells(
        df_display,
        {"pe_ratio": "pe_status", "fcf_yield": "fcf_status"},
        visible_columns=_WATCHLIST_COLUMNS,
    )
    st.dataframe(
        styler,
        hide_index=True,
        column_order=_WATCHLIST_COLUMNS,
        height="content",
        key=widget_key,
        on_select=on_select,
        selection_mode="single-row",
        column_config={
            "ticker_emoji": st.column_config.TextColumn("", width="small", help="Company emoji"),
            "name": st.column_config.TextColumn("Name", width="medium"),
            "info": st.column_config.TextColumn(
                "", width="small", help="Country flag followed by sector emoji"
            ),
            "price_eur": st.column_config.NumberColumn(
                "Price (€)",
                format="%.2f",
                width="small",
                help="Strict EUR close; select details for any price warning.",
            ),
            "pe_ratio": st.column_config.NumberColumn(
                "P/E",
                format="%.2f",
                width="small",
                help="P/E details: Good/Fair EUR prices, exact status, source, and diagnostics.",
            ),
            "fcf_yield": st.column_config.NumberColumn(
                "FCF Yield",
                format="%.2f%%",
                width="small",
                help=("FCF details: Good/Fair EUR prices, exact status, source, and diagnostics."),
            ),
            "details": st.column_config.TextColumn(
                "",
                width="small",
                help="Click for details; ⚠️ marks price or severe valuation warnings",
            ),
        },
    )

    selected_tickers = key_to_selected_tickers(_WATCHLIST_KEY, visible_tickers)
    if selected_tickers:
        selected_ticker = selected_tickers[0]
        _render_selected_watchlist_details(
            watchlist,
            df_with_icons.filter(pl.col("ticker") == selected_ticker).row(0, named=True),
            valuation_snapshots[selected_ticker],
        )
    else:
        st.caption(
            "Select details for thresholds, EUR prices, sources, and diagnostics; "
            "⚠️ marks price or severe valuation warnings. "
            "Green means Good; amber means Elevated (above Fair); red means Outside. "
            "Fair and Neutral have no fill. Historical anchors are context, not price targets."
        )
