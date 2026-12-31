"""Common UI components shared across pages.

Pure rendering functions for reusable Streamlit widgets.
"""

import math

import plotly.express as px
import polars as pl
import streamlit as st

from src.app.logic.portfolio import PortfolioKPIs
from src.app.views.colors import COLOR_SCALE_CONTRAST
from src.app.views.constants import CURRENCY_SYMBOLS, get_valid_portfolios
from src.config.models import Portfolio


def format_market_cap(value: float | None, currency: str | None) -> str:
    """Format positive capitalization compactly without hiding invalid values."""
    if value is None or not math.isfinite(value) or value <= 0 or not currency:
        return "N/A"
    symbol = CURRENCY_SYMBOLS.get(currency, currency)
    for threshold, suffix in ((1e12, "T"), (1e9, "B"), (1e6, "M")):
        if value >= threshold:
            unit = f"{suffix} {symbol}" if len(symbol) > 1 else f"{suffix}{symbol}"
            return f"{value / threshold:,.2f} {unit}"
    return f"{value:,.2f} {symbol}"


def portfolio_selection(
    portfolios: list[Portfolio],
    on_sidebar: bool = True,
    allow_none: bool = False,
    default_index: int = 1,
    default_portfolio: str | None = None,
) -> Portfolio | None:
    """Render a portfolio selection dropdown in the sidebar.

    Args:
        portfolios: List of Portfolio objects to choose from
        on_sidebar: Render in the sidebar instead of the main area
        allow_none: Prepend a "-- None --" option
        default_index: Fallback index if default_portfolio is not found
        default_portfolio: Configured portfolio name to pre-select (e.g. settings.default_portfolio)

    Returns:
        Selected Portfolio object or None if no selection
    """
    portfolio_options: dict[str, Portfolio | None] = {p.ui_name: p for p in portfolios}
    if allow_none:
        portfolio_options = {"-- None --": None, **portfolio_options}
    options = list(portfolio_options.keys())
    if default_portfolio in portfolio_options:
        index = options.index(default_portfolio)
    else:
        index = min(default_index, len(options) - 1)
    container = st.sidebar if on_sidebar else st
    selected_ui_name = container.selectbox(
        "Select Portfolio",
        options=options,
        index=index,
    )
    return portfolio_options.get(selected_ui_name)


def portfolio_filter_multiselect(
    portfolio_dict: dict[str, list[str]],
    default_portfolios: list[str] | None = None,
) -> list[str]:
    """Sidebar multiselect to filter by portfolios, keeping only valid configured defaults."""
    return st.sidebar.multiselect(
        "Filter by Portfolios (optional)",
        options=list(portfolio_dict.keys()),
        default=get_valid_portfolios(portfolio_dict, default_portfolios or []),
    )


def render_kpi_cards(metrics: PortfolioKPIs) -> None:
    """Render key performance indicators as metric cards.

    Displays metrics in a responsive column layout using Streamlit's
    native metric component for consistent styling.

    Args:
        metrics: Dictionary with keys:
            - current_value: Current portfolio/ticker value
            - start_value: Starting value
            - total_return_pct: Total return percentage
            - yoy_return_pct: Year-over-year return percentage
            - latest_date: Most recent data date
    """
    cols = st.columns(6)

    with cols[0]:
        st.metric(
            label="Current Value",
            value=f"{metrics.current_value:,.0f} €",
        )

    with cols[1]:
        st.metric(
            label="Total Return",
            value=f"{metrics.total_return_pct:+.1f}%",
            delta=f"{metrics.total_return_pct:+.1f}%",
        )

    with cols[2]:
        st.metric(
            label="YoY Return",
            value=f"{metrics.yoy_return_pct:+.2f}%",
            delta=f"{metrics.yoy_return_pct:+.2f}%",
        )

    with cols[3]:
        st.metric(
            label="Latest Update",
            value=str(metrics.latest_date),
        )
    with cols[4]:
        st.metric(
            label="Start Date",
            value=str(metrics.start_date),
        )

    yoy_dividend = metrics.current_yoy_dividend_value
    start_value = metrics.start_value
    if start_value == 0:
        dividend_percent = 0.0
    else:
        dividend_percent = (yoy_dividend / start_value * 100) if start_value != 0 else 0.0
    with cols[5]:
        st.metric(
            label="Dividends (Last 12M)",
            value=(f"{metrics.current_yoy_dividend_value:,.0f} € ({dividend_percent:.2f}%)"),
        )


def render_sidebar_header(title: str, description: str | None = None) -> None:
    """Render consistent sidebar header with optional description.

    Args:
        title: Main sidebar title
        description: Optional description text below title
    """
    st.sidebar.title(title)
    if description:
        st.sidebar.caption(description)
    st.sidebar.divider()


def render_empty_state(message: str, icon: str = "📊") -> None:
    """Render empty state placeholder when no data is available.

    Args:
        message: Message to display
        icon: Emoji icon to show
    """
    st.info(f"{icon} {message}")


GLOBAL_MARGINS = dict(t=30, l=5, r=5, b=0)
GLOBAL_FONT = dict(
    family="Arial",
    size=16,
)


def make_sunburst_chart(
    df: pl.DataFrame,
    path: list[str],
    title: str | None = None,
    value: str = "position_value_EUR",
) -> px.sunburst:
    fig = px.sunburst(
        df,
        path=path,
        values=value,
        color_discrete_sequence=COLOR_SCALE_CONTRAST,
        title=title,
    )
    fig.update_traces(
        insidetextorientation="horizontal",
        textinfo="label+percent parent",
        marker=dict(line=dict(color="#FFFFFF", width=2.0)),
    )
    fig.update_layout(
        height=400,
        margin=GLOBAL_MARGINS,
        showlegend=False,  # Stabilizes layout.
        font=GLOBAL_FONT,
        uniformtext=dict(
            minsize=10,  # If text < 10px is required to fit, hide it instead.
            mode="hide",  # options: 'hide' | 'show'
        ),
    )
    return fig


def style_pie_chart(fig: px.pie) -> None:
    fig.update_traces(
        textposition="inside",
        textinfo="label+percent",
        marker=dict(line=dict(color="#FFFFFF", width=2.0)),
    )
    fig.update_layout(
        height=400,
        margin=GLOBAL_MARGINS,
        showlegend=False,
        font=GLOBAL_FONT,
    )


def make_pie_chart(df: pl.DataFrame, names: str, values: str, title: str | None = None) -> px.pie:
    fig = px.pie(
        df,
        names=names,
        values=values,
        color_discrete_sequence=COLOR_SCALE_CONTRAST,
        title=title,
    )
    style_pie_chart(fig)
    return fig
