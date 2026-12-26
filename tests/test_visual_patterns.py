"""Focused regressions for shared compact-table visual and selection patterns."""

from datetime import date
from unittest.mock import Mock

import pandas as pd
import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

import src.app.views.startpage as startpage_view
from src.app.views.constants import assign_info_emojis
from src.app.views.tables import style_valuation_cells


def test_predefined_company_and_country_sector_emojis_are_compact() -> None:
    metadata = pl.DataFrame(
        {
            "ticker": ["AAPL"],
            "name": ["Apple"],
            "sector": ["Technology"],
            "country": ["United States"],
            "asset_type": ["stock"],
        }
    )

    result = metadata.pipe(assign_info_emojis)

    assert result.select("ticker_emoji").item() == "🍎"
    assert result.select("info").item() == "🇺🇸💻"


def test_requested_company_symbols_cover_all_local_share_classes() -> None:
    expected = {
        "ASSA-B.ST": "🔒",
        "GEBN.SW": "🚽",
        "ATCO-A.ST": "💨",
        "ATCO-B.ST": "💨",
        "8001.T": "🚢",
        "MTD": "⚖️",
        "TMO": "🧪",
        "HEN3.DE": "🧺",
        "INGR": "🌽",
        "GOOG": "🔎",
        "GOOGL": "🔎",
    }
    tickers = list(expected)
    metadata = pl.DataFrame(
        {
            "ticker": tickers,
            "name": tickers,
            "sector": ["Industrials"] * len(tickers),
            "country": ["United States"] * len(tickers),
            "asset_type": ["stock"] * len(tickers),
        }
    )

    result = metadata.pipe(assign_info_emojis)

    actual = dict(zip(result["ticker"].to_list(), result["ticker_emoji"].to_list(), strict=True))
    assert actual == expected


def test_missing_metadata_does_not_look_like_an_etf() -> None:
    metadata = pl.DataFrame(
        {
            "ticker": ["MISSING"],
            "name": ["MISSING"],
            "sector": [None],
            "country": [None],
            "asset_type": [None],
        }
    )

    result = metadata.pipe(assign_info_emojis)

    assert result.select("ticker_emoji").item() == "🏢"
    assert result.select("info").item() == "🏳️👻"


def test_report_table_uses_fixed_scroll_height(monkeypatch: pytest.MonkeyPatch) -> None:
    dataframe = Mock()
    monkeypatch.setattr(startpage_view.st, "dataframe", dataframe)

    startpage_view._render_report_table(
        pl.DataFrame({"name": ["Test Corp"], "est_next_annual_earning": [date(2027, 1, 15)]}),
        "est_next_annual_earning",
        "Next Annual Earnings",
        "No upcoming earnings",
    )

    assert dataframe.call_args.kwargs["height"] == 240


def test_valuation_styler_transmits_only_visible_columns_and_applies_warning_styles() -> None:
    frame = pd.DataFrame(
        {
            "name": ["Good", "Fair", "Elevated", "Outside", "Neutral"],
            "pe_ratio": [10.0, 20.0, 25.0, 30.0, 40.0],
            "pe_status": ["good", "fair", "elevated", "outside", "neutral"],
            "pe_good": [12.0, 12.0, 12.0, 12.0, 12.0],
        }
    )

    styler = style_valuation_cells(
        frame,
        {"pe_ratio": "pe_status"},
        visible_columns=["name", "pe_ratio"],
    )

    assert styler.data.columns.tolist() == ["name", "pe_ratio"]
    html = styler.to_html()
    assert html.count("background-color") == 2
    assert "#f59e0b" in html
    assert "#fca5a5" in html
    assert "#6ee7b7" not in html
    assert "#93c5fd" not in html


def test_row_selection_clears_on_same_count_reorder_and_filter_changes() -> None:
    at = AppTest.from_string(
        """
import streamlit as st
from src.app.views.tables import reconcile_row_selection

reconcile_row_selection(
    "table",
    "stored_identities",
    st.session_state["current_identities"],
)
"""
    )
    at.session_state["current_identities"] = ["A", "B"]
    at.session_state["table"] = {
        "selection": {"rows": [0], "columns": [], "cells": []},
    }
    at.run()
    assert not at.exception
    assert at.session_state["table"]["selection"]["rows"] == [0]

    at.session_state["current_identities"] = ["B", "A"]
    at.run()
    assert not at.exception
    assert at.session_state["table"]["selection"]["rows"] == []

    at.session_state["table"] = {
        "selection": {"rows": [0], "columns": [], "cells": []},
    }
    at.session_state["current_identities"] = ["B"]
    at.run()
    assert not at.exception
    assert at.session_state["table"]["selection"]["rows"] == []
