"""Shared visual patterns for compact, progressively disclosed data tables.

Good valuations are green, elevated valuations amber, and outside valuations red.
Fair and neutral states have no fill; exact meanings remain available in progressive
details.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence

import pandas as pd
import streamlit as st
from pandas.io.formats.style import Styler

from src.app.views.colors import Colors


def valuation_status_style(value: object) -> str:
    """Style Good/Elevated/Outside; Fair and Neutral remain visually quiet."""
    color = {
        "good": Colors.light_green,
        "elevated": Colors.yellow,
        "outside": Colors.light_red,
    }.get(str(value))
    return f"background-color: {color}; color: black" if color else ""


def style_valuation_cells(
    df: pd.DataFrame,
    value_to_status_columns: Mapping[str, str],
    visible_columns: Iterable[str] | None = None,
) -> Styler:
    """Style value cells while transmitting only the requested display columns."""
    display_df = df if visible_columns is None else df.loc[:, list(visible_columns)]
    styler = display_df.style
    for value_column, status_column in value_to_status_columns.items():
        if value_column not in display_df.columns:
            continue
        styler = styler.apply(
            lambda _, column=status_column: df[column].map(valuation_status_style),
            subset=[value_column],
        )
    return styler


def selected_row_indices(key: str, row_count: int) -> list[int]:
    """Return valid selected rows, discarding stale indices after data or filter changes."""
    selected_rows = st.session_state.get(key, {}).get("selection", {}).get("rows", [])
    return [index for index in selected_rows if 0 <= index < row_count]


def prepare_ticker_selection(key: str, tickers: Sequence[str]) -> tuple[str, Callable[[], None]]:
    """Project saved symbols onto the new rows; bind events to the rows that emitted them."""
    rows = tuple(tickers)
    mapping_key = f"{key}_rendered_tickers"
    revision_key = f"{key}_render_revision"
    state_key = f"{key}_selected_tickers"
    selected = key_to_selected_tickers(key, rows)
    if st.session_state.get(mapping_key) != rows:
        st.session_state[revision_key] = st.session_state.get(revision_key, 0) + 1
        st.session_state[mapping_key] = rows
    revision = st.session_state[revision_key]
    widget_key = f"{key}:{revision}"
    if widget_key not in st.session_state:
        st.session_state[widget_key] = {
            "selection": {"rows": [i for i, ticker in enumerate(rows) if ticker in selected]},
        }

    def on_select() -> None:
        if st.session_state.get(revision_key) == revision:
            st.session_state[state_key] = [
                rows[i] for i in selected_row_indices(widget_key, len(rows))
            ]

    return widget_key, on_select


def key_to_selected_tickers(key: str, visible_tickers: Sequence[str]) -> list[str]:
    """Keep only the saved symbols still visible; never resolve old positions here."""
    state_key = f"{key}_selected_tickers"
    visible = set(visible_tickers)
    selected = [ticker for ticker in st.session_state.get(state_key, []) if ticker in visible]
    st.session_state[state_key] = selected
    return selected


def reconcile_row_selection(
    key: str,
    identities_key: str,
    row_identities: list[str],
) -> None:
    """Clear positional selection whenever the ordered row identities change."""
    previous_identities = st.session_state.get(identities_key)
    if previous_identities is not None and previous_identities != row_identities:
        st.session_state[key] = {
            "selection": {"rows": [], "columns": [], "cells": []},
        }
    st.session_state[identities_key] = list(row_identities)
