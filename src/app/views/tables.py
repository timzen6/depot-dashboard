"""Shared visual patterns for compact, progressively disclosed data tables.

Semantic colors highlight only actionable extremes. Fair and neutral states intentionally
have no fill; their exact meaning remains available in the row's progressive details.
"""

from collections.abc import Iterable, Mapping

import pandas as pd
import streamlit as st
from pandas.io.formats.style import Styler

from src.app.views.colors import Colors


def valuation_status_style(value: object) -> str:
    """Style favorable and outside valuations while leaving Fair/Neutral visually quiet."""
    color = {
        "good": Colors.light_green,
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
