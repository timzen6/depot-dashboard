"""Chart rendering components for stock detail page.

Pure visualization functions using Plotly for interactive charts.
"""

import math
from dataclasses import dataclass
from datetime import date
from typing import Any

import plotly.express as px
import plotly.graph_objects as go
import polars as pl
import streamlit as st
from plotly.subplots import make_subplots

from src.analysis.fx import VALUATION_FX_RATE_AGE_DAYS, FXEngine
from src.app.logic.common import get_strategy_factor_profiles
from src.app.logic.stock_detail import aggregate_yearly_price_metrics
from src.app.logic.valuation_scenarios import ValuationSnapshot
from src.app.views.colors import (
    COLOR_SCALE_CONTRAST,
    COLOR_SCALE_GREEN_RED,
    STRATEGY_FACTOR_COLOR_MAP,
    Colors,
)
from src.app.views.common import format_market_cap, make_pie_chart, style_pie_chart
from src.app.views.constants import (
    COUNTRY_FLAGS,
    CURRENCY_SYMBOLS,
    get_sector_emoji_from_str,
)
from src.core.domain_models import AssetType, ETFComposition
from src.core.stock_data import StockData
from src.core.strategy_engine import StrategyEngine


@dataclass
class MetricDisplayInfo:
    label: str
    scale: float
    unit: str
    display_name: str
    # Show "N/A" instead of hiding the metric when the latest value is None
    # (e.g. payout ratios with negative FCF) so the widget doesn't silently disappear.
    show_na: bool = False


def _project_metric_history(
    df_fund: pl.DataFrame,
    metrics: dict[str, str],
    *,
    scale: float = 1.0,
) -> pl.DataFrame:
    """Project display metrics without imposing a null-filtering policy."""
    return (
        df_fund.select(["date", *metrics])
        .rename(metrics)
        .unpivot(index="date", variable_name="metric", value_name="value")
        .with_columns((pl.col("value") * scale).alias("value"))
    )


def _style_fundamental_chart(
    fig: go.Figure,
    *,
    legend_title: str | None = None,
    show_legend: bool | None = None,
) -> None:
    layout: dict[str, Any] = {"template": "plotly_white", "height": 400}
    if legend_title is not None:
        layout["legend_title_text"] = legend_title
    if show_legend is not None:
        layout["showlegend"] = show_legend
    fig.update_layout(**layout)


def _grouped_metric_bar(
    df_fund: pl.DataFrame,
    *,
    title: str,
    labels: dict[str, str],
    color_map: dict[str, str] | None = None,
    color_sequence: list[str] | None = None,
) -> go.Figure:
    fig = px.bar(
        df_fund,
        x="date",
        y="value",
        color="metric",
        title=title,
        labels=labels,
        barmode="group",
        color_discrete_map=color_map,
        color_discrete_sequence=color_sequence,
    )
    _style_fundamental_chart(fig, legend_title="")
    return fig


def render_factor_profile_chart(
    stock_metadata: dict[str, str],
    strategy_engine: StrategyEngine,
) -> None:
    asset_type = stock_metadata.get("asset_type", "")
    selected_ticker = stock_metadata.get("ticker", "")
    sector = stock_metadata.get("sector", "")
    if asset_type == AssetType.STOCK:
        df_strategy_factors = get_strategy_factor_profiles(
            pl.DataFrame([{"ticker": selected_ticker, "sector": sector}]),
            strategy_engine,
        )
        # Check if all factor values are equal to sector reference (no unique profile)
        tmp = df_strategy_factors.with_columns(pl.col("is_sector_reference").cast(pl.String)).pivot(  # noqa: PD010
            index=["factor"],
            values="value",
            on="is_sector_reference",
        )  # noqa: PD010
        is_identical = tmp.select((pl.col("true") == pl.col("false")).all()).item()
        if is_identical:
            st.info("No unique factor profile for this stock; using sector reference")
        df_strategy_factors = df_strategy_factors.with_columns(
            pl.when(pl.col("is_sector_reference"))
            .then(pl.lit("Sector Reference"))
            .otherwise(pl.lit("Stock Profile"))
            .alias("Profile Type"),
            pl.col("factor").replace(strategy_engine.factor_mapping),
        )
        fig_profile = px.bar(
            df_strategy_factors,
            x="factor",
            y="value",
            color="Profile Type",
            barmode="group",
            height=300,
            color_discrete_sequence=COLOR_SCALE_CONTRAST,
        )
        fig_profile.update_yaxes(
            range=[0, 0.8],
            # hide tick values
            tickvals=[],
        )

        fig_profile.update_layout(
            title="Stock Strategy Factor Profile",
            template="plotly_white",
            legend_title_text="",
            height=250,
            xaxis_title="",
            yaxis_title="",
        )

        st.plotly_chart(fig_profile, use_container_width=True)


def render_title_section(
    ticker: str,
    metadata: dict[str, str],
    strategy_engine: StrategyEngine,
    snapshot: ValuationSnapshot,
    sidebar_end_date: date,
) -> None:
    """Render company context and the latest unfiltered valuation snapshot."""
    company_name = metadata.get("short_name", "")
    if not company_name:
        company_name = metadata.get("name", "")

    col1, col2 = st.columns([1, 1])
    with col1:
        st.title(f"🔍 {ticker} - {company_name}")

        asset_type = metadata.get("asset_type", "N/A")
        if asset_type != "stock":
            st.subheader(f"Asset Type: {asset_type.upper()}")
            return

        country_name = metadata.get("country", "")
        country_flag = COUNTRY_FLAGS.get(country_name, "")

        sector = metadata.get("sector") or metadata.get("sector_raw", "N/A")
        sector_emoji = get_sector_emoji_from_str(sector)

        st.subheader(
            f"{sector} {sector_emoji} | {metadata.get('industry', 'N/A')} |"
            f" {country_flag or country_name}"
        )
        valuation_source = snapshot.pe.source or "N/A"
        data_lag_days = snapshot.pe.data_lag_days
        current_pe = snapshot.pe.metric
        current_pe_label = (
            f"{current_pe:.1f}×" if current_pe is not None and math.isfinite(current_pe) else "N/A"
        )
        current_fcf = snapshot.fcf.metric
        current_fcf_label = (
            f"{current_fcf * 100:.1f}%"
            if current_fcf is not None and math.isfinite(current_fcf)
            else "N/A"
        )
        snapshot_caption = (
            f"P/E: {valuation_source} · FCF Yield: {current_fcf_label} "
            f"({snapshot.fcf.source or 'N/A'})"
        )
        reasons = list(
            dict.fromkeys(reason for reason in (snapshot.pe.reason, snapshot.fcf.reason) if reason)
        )
        if reasons:
            snapshot_caption += f" · {'; '.join(reasons)}"
        if snapshot.price_date is not None and sidebar_end_date < snapshot.price_date:
            snapshot_caption += f" · as of {snapshot.price_date.isoformat()}"

        subcol1, subcol2 = st.columns(2)
        with subcol1:
            st.metric(
                value=valuation_source,
                label="Valuation Source 🏷",
                delta_color="inverse",
                delta_arrow="off",
            )
            next_earnings_date = metadata.get("earnings_date")
            if next_earnings_date:
                st.metric(
                    value=str(next_earnings_date),
                    label="Next Earnings Date 📅",
                    delta_color="inverse",
                    delta_arrow="off",
                )
        with subcol2:
            st.metric(
                value=data_lag_days if data_lag_days is not None else "N/A",
                label="Data Lag (Days) ⏱",
                delta_color="inverse",
                delta=(
                    "  ⚠️ Warning: Data Lag  "
                    if data_lag_days is not None and data_lag_days > 180
                    else None
                ),
                delta_arrow="off",
            )
            st.metric("Current P/E", current_pe_label)
            st.caption(snapshot_caption)
            next_dividend_date = metadata.get("dividend_date")
            if next_dividend_date:
                st.metric(
                    value=str(next_dividend_date),
                    label="Next Dividend Date 💰",
                    delta_color="inverse",
                    delta_arrow="off",
                )
    with col2:
        render_factor_profile_chart(metadata, strategy_engine)


def render_latest_price_info(
    df_price: pl.DataFrame,
    fx_engine: FXEngine,
) -> None:
    """Render EUR-first price metrics with labeled native values and FX gaps."""
    if df_price.is_empty():
        st.warning("No price data to display latest info")
        return

    ath = df_price.select(pl.col("close").max()).item()
    latest = df_price.tail(1).to_dicts()[0]
    currency: str | None = latest.get("currency", "USD")
    currency_label = currency or "N/A"
    symbol = CURRENCY_SYMBOLS.get(currency_label, currency_label)

    def convert(amount: float) -> tuple[float | None, str | None]:
        return fx_engine.convert_amount(
            date=latest["date"],
            amount=amount,
            source_currency=currency,
            strict=True,
            max_staleness_days=VALUATION_FX_RATE_AGE_DAYS,
        )

    def format_eur(value: float | None) -> str:
        if value is None or not math.isfinite(value):
            return "N/A"
        return f"{value:,.2f} €"

    def native_caption(label: str, value: float) -> str:
        return f"{label} (native): {value:,.2f} {symbol}"

    latest_eur, fx_reason = convert(latest["close"])
    open_eur, _ = convert(latest["open"])
    high_eur, _ = convert(latest["high"])
    low_eur, _ = convert(latest["low"])
    ath_eur, _ = convert(ath)
    market_cap: float | None = latest.get("market_cap")
    market_cap_eur = None
    if market_cap is not None and math.isfinite(market_cap) and market_cap > 0:
        market_cap_eur, _ = convert(market_cap)

    cols = st.columns(5)
    with cols[0]:
        st.metric(label="Latest Close (EUR)", value=format_eur(latest_eur))
        st.caption(native_caption("Latest Close", latest["close"]))
        st.metric(label="Market Cap (EUR)", value=format_market_cap(market_cap_eur, "EUR"))
        st.caption(f"Market Cap (native): {format_market_cap(market_cap, currency_label)}")

    with cols[1]:
        st.metric(label="Open (EUR)", value=format_eur(open_eur))
        st.caption(native_caption("Open", latest["open"]))
        st.metric(label="All-Time High (EUR)", value=format_eur(ath_eur))
        st.caption(native_caption("All-Time High", ath))

    with cols[2]:
        st.metric(label="High (EUR)", value=format_eur(high_eur))
        st.caption(native_caption("High", latest["high"]))
        draw_down = ((ath - latest["close"]) / ath) * 100
        st.metric(label="Drawdown from ATH", value=f"{draw_down:.1f} %")

    with cols[3]:
        st.metric(label="Low (EUR)", value=format_eur(low_eur))
        st.caption(native_caption("Low", latest["low"]))

    with cols[4]:
        st.metric(label="Volume", value=f"{latest['volume']:,.0f}")

    if fx_reason:
        st.caption(f"EUR values unavailable for {latest['date']}: {fx_reason}")


def render_pe_ratio_chart(
    df_price: pl.DataFrame,
    ticker: str,
    start_date: date | None = None,
    model_reference: dict[str, Any] | None = None,
    use_log: bool = False,
    *,
    height: int = 400,
) -> None:
    """Render P/E history with current, reliability-gated model reference lines."""
    if df_price.is_empty():
        st.warning(f"No price data available for {ticker}")
        return
    df_price = df_price.select(["date", "pe_ratio"]).filter(
        pl.col("pe_ratio").is_not_null() & pl.col("pe_ratio").is_finite()
    )
    if start_date:
        df_price = df_price.filter(pl.col("date") >= start_date)
    if df_price.is_empty():
        st.warning(f"No finite P/E data available for {ticker} in selected date range")
        return

    fig = px.line(
        df_price,
        x="date",
        y="pe_ratio",
        title=f"{ticker} P/E Ratio History",
        labels={"pe_ratio": "P/E Ratio", "date": "Date"},
        color_discrete_sequence=[Colors.blue],
    )
    if model_reference is not None:
        for key, color, dash in (
            ("p20", COLOR_SCALE_GREEN_RED[0], "dot"),
            ("model_p50", COLOR_SCALE_GREEN_RED[2], "dash"),
            ("p80", COLOR_SCALE_GREEN_RED[4], "dot"),
        ):
            fig.add_hline(
                y=float(model_reference[key]),
                line_dash=dash,
                line_color=color,
            )
    fig.update_layout(template="plotly_white", height=height, legend_title_text="")
    fig.update_yaxes(type="log" if use_log else "linear")
    st.plotly_chart(fig, use_container_width=True)
    if model_reference is not None:
        st.caption(
            "The dotted and dashed lines mark the model's P20, median (P50), and P80 "
            "P/E reference levels."
        )


def render_fcf_yield_chart(
    df_price: pl.DataFrame,
    ticker: str,
    fx_engine: FXEngine,
    start_date: date | None = None,
    use_log: bool = True,
    model_reference: dict[str, Any] | None = None,
    *,
    height: int = 500,
) -> None:
    if (
        df_price.is_empty()
        or "fcf_yield" not in df_price.columns
        or df_price["fcf_yield"].is_null().all()
    ):
        st.warning(f"No price data available for {ticker}")
        return
    df_price = df_price.sort(["ticker", "date"]).pipe(
        fx_engine.convert_multiple_to_target,
        amount_cols=["close"],
        source_currency_col="currency",
        strict=True,
        max_staleness_days=VALUATION_FX_RATE_AGE_DAYS,
    )

    if start_date:
        df_price = df_price.filter(pl.col("date") >= start_date)
    if df_price.is_empty():
        st.warning(f"No price data available for {ticker} in selected date range")
        return
    if df_price["close_EUR"].is_null().all():
        reason = df_price.select(pl.col("close_EUR_reason").drop_nulls().first()).item()
        st.warning(
            f"No valid EUR price data available for {ticker}: "
            f"{reason or 'missing or invalid native price'}"
        )
        return

    price_stats = df_price.filter(pl.col("close_EUR").is_finite())
    if price_stats.is_empty():
        st.warning(f"No finite EUR price data available for {ticker}")
        return
    yield_stats = df_price.filter(
        pl.col("fcf_yield").is_not_null() & pl.col("fcf_yield").is_finite()
    )
    if yield_stats.is_empty():
        st.warning(f"No finite FCF yield data available for {ticker} in selected date range")
        return

    # Set ranges manually because Plotly otherwise leaves excessive space.
    price_min = price_stats.select(pl.col("close_EUR").min()).item()
    price_max = price_stats.select(pl.col("close_EUR").max()).item()
    if use_log:
        safe_min = max(price_min, 0.01)
        safe_max = max(price_max, 0.01)
        y_min = math.log10(safe_min)
        y_max = math.log10(safe_max)
        log_padding = (y_max - y_min) * 0.1
        y_min = y_min - log_padding
        y_max = y_max + log_padding
    else:
        padding = (price_max - price_min) * 0.1
        y_min = price_min - padding
        y_max = price_max + padding

    median_yield = (
        float(model_reference["model_p50"]) * 100 if model_reference is not None else None
    )
    yield_min = yield_stats.select(pl.col("fcf_yield").min()).item() * 100
    yield_max = yield_stats.select(pl.col("fcf_yield").max()).item() * 100
    yield_range = yield_max - yield_min
    yield_padding = yield_range * 0.1
    yield_range_values = [yield_min, yield_max]
    if median_yield is not None:
        yield_range_values.append(median_yield)
    y2_min = max(min(yield_range_values) - yield_padding, 0)
    y2_max = max(yield_range_values) + yield_padding

    latest_yield = df_price.tail(1).select(pl.col("fcf_yield")).item()
    current_yield = (
        latest_yield * 100 if latest_yield is not None and math.isfinite(latest_yield) else None
    )
    current_yield_label = f"{current_yield:.1f}%" if current_yield is not None else "N/A"
    df_price = df_price.with_columns(
        pl.when(pl.col("fcf_yield").is_finite())
        .then(pl.col("fcf_yield") * 100)
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("fcf_yield_pct")
    )

    fig = make_subplots(specs=[[{"secondary_y": True}]])

    # Lina A: Stock Price
    fig.add_trace(
        go.Scatter(
            x=df_price["date"],
            y=df_price["close_EUR"],
            name="Stock Price",
            line=dict(color=Colors.blue),
        ),
        secondary_y=False,
    )
    # Line B: FCF Yield
    fig.add_trace(
        go.Scatter(
            x=df_price["date"],
            y=df_price["fcf_yield_pct"],
            name="FCF Yield (%)",
            line=dict(color=Colors.green),
        ),
        secondary_y=True,
    )
    if median_yield is not None:
        fig.add_hline(
            y=median_yield,
            line_dash="dot",
            line_color=Colors.amber,
            annotation_text=f"Current model P50 reference: {median_yield:.1f}%",
            annotation_position="bottom right",
            secondary_y=True,
        )

    # Styling & Log Scale Logic
    fig.update_layout(
        title=dict(
            text=f"💎 Valuation Radar: Price vs. FCF Yield (Current: {current_yield_label})",
            font=dict(size=16),
        ),
        hovermode="x unified",
        legend=dict(orientation="h", y=1.1),
        margin=dict(t=80, l=10, r=10, b=10),
        height=height,
    )

    # Axes Updates
    fig.update_yaxes(
        title_text="Price",
        type="log" if use_log else "linear",
        range=[y_min, y_max],
        showgrid=False,
        secondary_y=False,
    )
    fig.update_yaxes(
        title_text="FCF Yield %",
        range=[y2_min, y2_max],
        showgrid=True,
        secondary_y=True,
    )

    st.plotly_chart(fig, use_container_width=True)
    latest_fx_reason = df_price.tail(1).select("close_EUR_reason").item()
    if latest_fx_reason:
        st.caption(f"Latest EUR price unavailable: {latest_fx_reason}")
    if model_reference is not None:
        st.caption(
            f"Current model FCF yield references as of {model_reference['as_of_date']}: "
            f"P20 {float(model_reference['p20']) * 100:.1f}%, "
            f"P35 {float(model_reference['p35']) * 100:.1f}%, "
            f"P50 {float(model_reference['p50']) * 100:.1f}%, "
            f"P65 {float(model_reference['p65']) * 100:.1f}%, "
            f"P80 {float(model_reference['p80']) * 100:.1f}%; "
            f"{model_reference['observation_count']} monthly observations from "
            f"{model_reference['report_count']} reports."
        )
    else:
        st.caption(
            "Current model FCF yield reference unavailable: reliable monthly history is "
            "insufficient or tied."
        )


def render_price_chart(
    df_price: pl.DataFrame,
    ticker: str,
    simple_display_mode: bool,
    fx_engine: FXEngine,
    use_euro: bool = True,
    start_date: date | None = None,
    use_log: bool = False,
) -> None:
    """Render price history with volume as candlestick chart.

    Args:
        df_price: Price data with columns [date, open, high, low, close, volume]
        ticker: Stock ticker symbol for chart title
    """
    if df_price.is_empty():
        st.warning(f"No price data available for {ticker}")
        return
    currency = df_price.select(pl.first("currency")).item()
    symbol = CURRENCY_SYMBOLS.get(currency, currency)

    if use_euro:
        df_price = fx_engine.convert_multiple_to_target(
            df_price,
            amount_cols=["open", "high", "low", "close"],
            source_currency_col="currency",
            strict=True,
            max_staleness_days=VALUATION_FX_RATE_AGE_DAYS,
        )
    close_column = "close_EUR" if use_euro else "close"
    display_symbol = "€" if use_euro else symbol

    if simple_display_mode:
        df_price = df_price.with_columns(
            # Compute the average before filtering so the selected window keeps its history.
            pl.col(close_column).rolling_mean(window_size=200).alias("MA200"),
            pl.col(close_column).alias("Closing Price"),
        )
    if start_date:
        df_price = df_price.filter(pl.col("date") >= start_date)
    if use_euro:
        valid_eur = df_price.filter(
            pl.col("close_EUR").is_not_null()
            & pl.col("close_EUR").is_finite()
            & (pl.col("close_EUR") > 0)
        )
        if valid_eur.is_empty():
            reason = (
                df_price.select(pl.col("close_EUR_reason").drop_nulls().first()).item()
                if not df_price.is_empty()
                else None
            )
            message = f"No valid EUR price data available for {ticker} in the selected date range"
            st.info(f"{message}: {reason}" if reason else f"{message}.")
            return

    if simple_display_mode:
        fig = px.line(
            df_price,
            x="date",
            y=["Closing Price", "MA200"],
            title=f"{ticker} Closing Price History",
            labels={
                "date": "Date",
            },
            color_discrete_sequence=COLOR_SCALE_CONTRAST,
        )
        fig.update_layout(legend_title_text="")
        fig.update_yaxes(
            title_text=f"Price ({display_symbol})",
            type="log" if use_log else "linear",
        )
        st.plotly_chart(
            fig,
            use_container_width=True,
            key=(
                f"{ticker}_simple_price_chart"
                if not use_euro
                else f"{ticker}_simple_price_chart_eur"
            ),
        )
        return

    # Create subplot with secondary y-axis for volume
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.03,
        subplot_titles=(f"{ticker} Price", "Volume"),
        row_heights=[0.7, 0.3],
    )

    # Candlestick chart
    open_col = "open_EUR" if use_euro else "open"
    high_col = "high_EUR" if use_euro else "high"
    low_col = "low_EUR" if use_euro else "low"
    fig.add_trace(
        go.Candlestick(
            x=df_price["date"],
            open=df_price[open_col],
            high=df_price[high_col],
            low=df_price[low_col],
            close=df_price[close_column],
            name="OHLC",
        ),
        row=1,
        col=1,
    )

    # Volume bars
    fig.add_trace(
        go.Bar(
            x=df_price["date"],
            y=df_price["volume"],
            name="Volume",
            marker_color="blue",
        ),
        row=2,
        col=1,
    )

    fig.update_layout(
        title=f"{ticker} Price History",
        xaxis_title="Date",
        yaxis_title=f"Price ({display_symbol})",
        template="plotly_white",
        height=600,
        showlegend=False,
        hovermode="x unified",
    )

    fig.update_xaxes(rangeslider_visible=False)
    fig.update_yaxes(type="log" if use_log else "linear", row=1, col=1)

    st.plotly_chart(fig, use_container_width=True)


def render_market_cap_chart(
    df_price: pl.DataFrame,
    ticker: str,
    native_currency: str,
    *,
    use_euro: bool,
    use_log: bool,
) -> None:
    """Render estimated market cap with explicit null gaps and strict EUR conversion."""
    value_column = "market_cap_EUR" if use_euro else "market_cap"
    currency = "EUR" if use_euro else native_currency
    st.caption(
        "Estimate: close × point-in-time diluted shares. Missing share counts, prices, "
        "or FX rates older than 14 calendar days remain gaps."
    )
    valid = (
        df_price.filter(
            pl.col(value_column).is_not_null()
            & pl.col(value_column).is_finite()
            & (pl.col(value_column) > 0)
        )
        if value_column in df_price.columns
        else pl.DataFrame()
    )
    if valid.is_empty():
        reason = (
            df_price.select(pl.col("market_cap_EUR_reason").drop_nulls().first()).item()
            if use_euro and "market_cap_EUR_reason" in df_price.columns and not df_price.is_empty()
            else None
        )
        st.info(
            "No valid market cap data in the selected window." + (f" {reason}" if reason else "")
        )
        return

    fig = go.Figure(
        go.Scatter(
            x=df_price["date"],
            y=df_price[value_column],
            mode="lines",
            name=f"Market Cap ({currency})",
            line=dict(color=Colors.blue),
            connectgaps=False,
        )
    )
    fig.update_layout(
        title=f"{ticker} Market Cap History ({currency})",
        template="plotly_white",
        height=400,
        hovermode="x unified",
        legend_title_text="",
    )
    fig.update_yaxes(
        title_text=f"Market Cap ({currency})",
        type="log" if use_log else "linear",
    )
    st.plotly_chart(
        fig,
        use_container_width=True,
        key=f"{ticker}_market_cap_{currency}",
    )
    if use_euro and "market_cap_EUR_reason" in df_price.columns:
        reason = df_price.select(pl.col("market_cap_EUR_reason").drop_nulls().first()).item()
        if reason:
            st.caption(f"EUR conversion gaps: {reason}")


def render_quality_chart(df_fund: pl.DataFrame) -> None:
    """Render fundamental metrics over time (ROCE, Margins, FCF)."""
    ticker = df_fund.select(pl.first("ticker")).item() if "ticker" in df_fund.columns else "Unknown"
    if df_fund.is_empty():
        st.warning(f"No fundamental data available for {ticker}")
        return

    # Create tabs for different metric categories
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs(
        [
            "Capital Efficiency",
            "Margins",
            "Cash Flow",
            "Cash Conversion Ratio",
            "Capital Allocation",
            "M&A Indicators",
        ]
    )

    currency = df_fund.select(pl.first("currency")).item()
    symbol = CURRENCY_SYMBOLS.get(currency, currency)

    df_fund = (
        df_fund.sort("date")
        .filter(pl.col("revenue").is_not_null())
        .with_columns(
            (pl.col("roce") * 100).alias("ROCE %"),
            (pl.col("rotce") * 100).alias("ROTCE %"),
            (pl.col("ebit_margin") * 100).alias("ebit_margin%"),
            (pl.col("gross_margin") * 100).alias("gross_margin%"),
            (pl.col("net_profit_margin") * 100).alias("net_profit_margin%"),
        )
    )

    with tab1:
        # ROCE Chart
        if "roce" in df_fund.columns:
            df_roce = _project_metric_history(
                df_fund,
                {"ROCE %": "ROCE %", "ROTCE %": "ROTCE %"},
            )
            fig_roce = _grouped_metric_bar(
                df_roce,
                title=f"{ticker} Return on Capital Employed (ROCE / ROTCE)",
                labels={
                    "date": "Date",
                    "value": "Percentage (%)",
                    "metric": "variable",
                },
                color_sequence=COLOR_SCALE_CONTRAST,
            )
            fig_roce.update_layout(yaxis={"range": [0, 100]})
            st.plotly_chart(fig_roce, use_container_width=True)
        else:
            st.info("ROCE data not available")
    with tab2:
        df_margins = _project_metric_history(
            df_fund,
            {
                "gross_margin%": "Gross Margin",
                "ebit_margin%": "EBIT Margin",
                "net_profit_margin%": "Net Profit Margin",
            },
        )
        fig_margins = _grouped_metric_bar(
            df_margins,
            title=f"{ticker} Gross and EBIT Margins",
            labels={"value": "Margin (%)", "date": "Date", "metric": "Margin Type"},
            color_sequence=COLOR_SCALE_CONTRAST,
        )
        st.plotly_chart(fig_margins, use_container_width=True)

    with tab3:
        # Free Cash Flow Chart
        if "free_cash_flow" in df_fund.columns:
            tmp_fcf = (
                df_fund.select(["date", "free_cash_flow"])
                .filter(pl.col("free_cash_flow").is_not_null())
                .with_columns(pl.col("free_cash_flow").gt(0).alias("fcf_positive"))
            )
            fig_fcf = px.bar(
                tmp_fcf,
                x="date",
                y="free_cash_flow",
                color="fcf_positive",
                labels={"free_cash_flow": f"Free Cash Flow ({symbol})", "date": "Date"},
                title=f"{ticker} Free Cash Flow",
                color_discrete_map={True: Colors.green, False: Colors.red},
            )
            _style_fundamental_chart(fig_fcf, show_legend=False)
            st.plotly_chart(fig_fcf, use_container_width=True)
        else:
            st.info("Free Cash Flow data not available")
    with tab4:
        if "cash_conversion_ratio" in df_fund.columns:
            df_ccr = (
                df_fund.select(["date", "cash_conversion_ratio"])
                .filter(pl.col("cash_conversion_ratio").is_not_null())
                .with_columns((pl.col("cash_conversion_ratio") * 100).alias("ccr_pct"))
            )
            fig_ccr = px.bar(
                df_ccr,
                x="date",
                y="ccr_pct",
                labels={
                    "ccr_pct": "Cash Conversion Ratio (%)",
                    "date": "Date",
                },
                title=f"{ticker} Cash Conversion Ratio (FCF / Net Income)",
                color_discrete_sequence=COLOR_SCALE_CONTRAST,
            )
            fig_ccr.add_hline(
                y=100, line_dash="dash", line_color=Colors.amber, annotation_text="100%"
            )
            _style_fundamental_chart(fig_ccr)
            st.plotly_chart(fig_ccr, use_container_width=True)
            n_neg_ni = df_fund.filter(
                pl.col("net_income").is_not_null() & (pl.col("net_income") <= 0)
            ).height
            if n_neg_ni > 0:
                st.caption(
                    f"{n_neg_ni} period(s) with zero/negative net income are omitted "
                    "(cash conversion ratio undefined)."
                )
        else:
            st.info("Cash Conversion Ratio data not available")
    with tab5:
        # Capital Allocation: stacked Dividend vs. Buyback payout as % of FCF
        if "dividend_payout_ratio" in df_fund.columns and "buyback_payout_ratio" in df_fund.columns:
            df_payout = (
                df_fund.filter(pl.col("total_payout_ratio").is_not_null())
                .select(["date", "dividend_payout_ratio", "buyback_payout_ratio"])
                .with_columns(
                    (pl.col("dividend_payout_ratio").fill_null(0.0) * 100).alias(
                        "dividend_payout_ratio"
                    ),
                    (pl.col("buyback_payout_ratio").fill_null(0.0) * 100).alias(
                        "buyback_payout_ratio"
                    ),
                )
                .unpivot(
                    index="date",
                    on=["dividend_payout_ratio", "buyback_payout_ratio"],
                    variable_name="component",
                    value_name="payout_pct",
                )
                .with_columns(
                    pl.col("component").replace(
                        {
                            "dividend_payout_ratio": "Dividend Payout (%)",
                            "buyback_payout_ratio": "Buyback Payout (%)",
                        }
                    )
                )
            )
            if df_payout.is_empty():
                st.info("Capital allocation data not available (no positive FCF or payout data).")
            else:
                fig_payout = px.bar(
                    df_payout,
                    x="date",
                    y="payout_pct",
                    color="component",
                    barmode="stack",
                    labels={"payout_pct": "Payout (% of FCF)", "date": "Date"},
                    title=f"{ticker} Capital Allocation (Payout as % of Free Cash Flow)",
                    color_discrete_map={
                        "Dividend Payout (%)": Colors.blue,
                        "Buyback Payout (%)": Colors.teal,
                    },
                )
                fig_payout.add_hline(
                    y=100,
                    line_dash="dash",
                    line_color=Colors.amber,
                    annotation_text="100% FCF",
                )
                fig_payout.update_layout(
                    template="plotly_white",
                    height=400,
                    legend_title_text="",
                )
                st.plotly_chart(fig_payout, use_container_width=True)
                n_neg_fcf = df_fund.filter(pl.col("free_cash_flow") <= 0).height
                if n_neg_fcf > 0:
                    st.caption(
                        f"{n_neg_fcf} period(s) with zero/negative FCF are omitted "
                        "from payout ratios."
                    )
        else:
            st.info("Capital allocation data not available (no payout data).")
    with tab6:
        df_gw_tmp = (
            df_fund.select(
                [
                    "date",
                    "goodwill_and_other_intangible_assets",
                    "goodwill",
                    "intangible_assets",
                    "total_assets",
                ]
            )
            .with_columns(
                pl.coalesce(
                    pl.col("goodwill_and_other_intangible_assets"),
                    pl.col("goodwill") + pl.col("intangible_assets"),
                ).alias("goodwill_and_other_intangible_assets")
            )
            .with_columns(
                # calculate goodwill ratio
                (
                    pl.col("goodwill_and_other_intangible_assets") / pl.col("total_assets") * 100
                ).alias("Goodwill Ratio %")
            )
            .rename(
                {
                    "goodwill_and_other_intangible_assets": "Goodwill & Intangibles",
                    "goodwill": "Goodwill",
                    "intangible_assets": "Intangibles",
                }
            )
        )
        df_ma = _project_metric_history(
            df_gw_tmp,
            {
                "Goodwill & Intangibles": "Goodwill & Intangibles",
                "Goodwill": "Goodwill",
                "Intangibles": "Intangibles",
            },
        )
        fig_ma = _grouped_metric_bar(
            df_ma,
            title=f"{ticker} M&A Indicators",
            labels={"metric": "variable"},
            color_sequence=COLOR_SCALE_CONTRAST,
        )
        fig_ma.update_layout(xaxis_title="Date", yaxis_title=f"Amount ({symbol})")
        st.plotly_chart(fig_ma, use_container_width=True)


def render_valuation_data(
    stock_data: StockData,
    fx_engine: FXEngine,
    model_reference: dict[str, Any] | None = None,
) -> None:
    """Render key valuation and fundamental metrics as Streamlit metrics."""

    df_price = stock_data.prices
    latest_price_metrics = df_price.tail(1)

    latest_price_metrics = latest_price_metrics.pipe(
        fx_engine.convert_multiple_to_target,
        amount_cols=["rolling_dividend_sum"],
        source_currency_col="currency",
        strict=True,
        max_staleness_days=VALUATION_FX_RATE_AGE_DAYS,
    )
    yearly_price_metrics = aggregate_yearly_price_metrics(
        df_price.pipe(
            fx_engine.convert_multiple_to_target,
            amount_cols=["close", "dividend"],
            source_currency_col="currency",
            strict=True,
            max_staleness_days=VALUATION_FX_RATE_AGE_DAYS,
        )
    )
    st.subheader("💰 Valuation Metrics")
    col1, col2 = st.columns([1, 3])
    with col1:
        sub_col1, sub_col2 = st.columns(2)
        with sub_col1:
            forward_pe = stock_data.metadata.get("forward_pe", None)
            if forward_pe is not None:
                st.metric(
                    "Forward P/E Ratio",
                    f"{forward_pe:.1f}",
                )
        with sub_col2:
            median_pe = float(model_reference["model_p50"]) if model_reference is not None else None
            st.metric(
                "Model Median P/E",
                f"{median_pe:.1f}x" if median_pe is not None else "N/A",
                help="Current reliable five-year monthly model P50; curated anchors are not used.",
            )
            if model_reference is not None:
                st.caption(f"Model reference as of {model_reference['as_of_date']}")
        with sub_col1:
            st.metric(
                "Current Dividend Yield",
                f"{latest_price_metrics.select('dividend_yield').item() * 100:.1f}%",
            )
        with sub_col2:
            rolling_dividend_eur = latest_price_metrics.select("rolling_dividend_sum_EUR").item()
            st.metric(
                "Current Dividend (Rolling 12M)",
                f"{rolling_dividend_eur:.2f} €" if rolling_dividend_eur is not None else "N/A",
            )
            dividend_reason = latest_price_metrics.select("rolling_dividend_sum_EUR_reason").item()
            if dividend_reason:
                st.caption(f"EUR unavailable: {dividend_reason}")

    with col2:
        tab1, tab2, tab3, tab4 = st.tabs(["P/E Ratio", "Yield", "Dilution", "Dividends"])
        tmp_metrics = (
            yearly_price_metrics.select(
                "year",
                "fcf_yield",
                "dividend_yield",
                "pe_ratio",
                "diluted_average_shares",
                "dividend_EUR",
            )
            .with_columns(
                (pl.col("fcf_yield") * 100).alias("fcf_yield"),
                (pl.col("dividend_yield") * 100).alias("dividend_yield"),
            )
            # unpivot for bar chart
            .unpivot(
                index="year",
                variable_name="metric",
                value_name="yield",
            )
            # drop nulls
            .filter(pl.col("yield").is_not_null())
        )
        with tab1:
            fig = px.bar(
                tmp_metrics.filter(pl.col("metric") == "pe_ratio"),
                x="year",
                y="yield",
                labels={"yield": "P/E Ratio", "year": "Year"},
                color_discrete_sequence=COLOR_SCALE_CONTRAST,
            )
            st.plotly_chart(fig, use_container_width=True)
        with tab2:
            fig = px.bar(
                tmp_metrics.filter(
                    pl.col("metric").is_in(["fcf_yield", "dividend_yield"])
                ).with_columns(
                    pl.col("metric").replace(
                        {
                            "fcf_yield": "FCF Yield",
                            "dividend_yield": "Dividend Yield",
                        }
                    )
                ),
                x="year",
                y="yield",
                color="metric",
                barmode="group",
                labels={
                    "yield": "Yield (%)",
                    "year": "Year",
                },
                color_discrete_sequence=COLOR_SCALE_CONTRAST,
            )
            fig.update_layout(legend_title_text="")
            st.plotly_chart(fig, use_container_width=True)
        with tab3:
            fig = px.bar(
                tmp_metrics.filter(pl.col("metric") == "diluted_average_shares"),
                x="year",
                y="yield",
                labels={"yield": "Diluted Average Shares", "year": "Year"},
                color_discrete_sequence=COLOR_SCALE_CONTRAST,
            )
            st.plotly_chart(fig, use_container_width=True)
        with tab4:
            failed_dividend_years = (
                yearly_price_metrics.filter(pl.col("dividend_fx_reason").is_not_null())
                .get_column("year")
                .to_list()
            )
            if failed_dividend_years:
                st.caption(
                    "Yearly dividend total unavailable for "
                    f"{failed_dividend_years}: one or more EUR conversions failed."
                )
            native_missing_years = (
                yearly_price_metrics.filter(pl.col("dividend_native_missing"))
                .get_column("year")
                .to_list()
            )
            if native_missing_years:
                st.caption(
                    "Yearly dividend total unavailable for "
                    f"{native_missing_years}: native dividend data is missing."
                )
            fig = px.bar(
                tmp_metrics.filter(pl.col("metric") == "dividend_EUR"),
                x="year",
                y="yield",
                labels={"yield": "Dividend Amount (€)", "year": "Year"},
                color_discrete_sequence=COLOR_SCALE_CONTRAST,
            )
            st.plotly_chart(fig, use_container_width=True)


def _ratio_label(value: float | None, good_threshold: float) -> str | None:
    if value is None:
        return None
    if value < good_threshold:
        return "🟢🟢🟢"
    if value >= 2.5:
        return "🔴🔴🔴"
    return None


def _rule_of_40_label(rule_of_40: float) -> str:
    if rule_of_40 >= 40:
        return "🟢🟢🟢"
    if rule_of_40 > 30:
        return "🟢🟢"
    if rule_of_40 > 25:
        return "🟢"
    if rule_of_40 > 15:
        return "🟡"
    return "🔴"


def render_analyst_metrics(stock_data: StockData) -> None:
    df_price = stock_data.prices
    latest_price_metrics = df_price.tail(1)
    st.subheader("📊 Analyst Estimates: Forward Looking")
    cols = st.columns(6)
    with cols[0]:
        n_analyst_estimates = stock_data.metadata.get("number_of_analyst_opinions", 0) or 0
        st.metric(
            "Number of Analyst Estimates",
            f"{n_analyst_estimates}",
        )
        fwd_pe = latest_price_metrics.select("forward_pe").item()
        trailing_pe = latest_price_metrics.select("pe_ratio").item()
        delta_pe = fwd_pe - trailing_pe if fwd_pe and trailing_pe else None
        if fwd_pe:
            st.metric(
                "Estimated Forward P/E Ratio",
                f"{fwd_pe:.2f}",
                delta=f"{delta_pe:.2f}" if delta_pe is not None else None,
                delta_color="inverse",
            )
        if trailing_pe:
            st.metric(
                "Trailing P/E Ratio",
                f"{trailing_pe:.2f}",
            )
    with cols[1]:
        implied_eps_growth = latest_price_metrics.select("implied_eps_growth").item()
        if implied_eps_growth:
            st.metric(
                "Implied EPS Growth",
                f"{implied_eps_growth * 100:.1f}%",
            )
        for label, column, good_threshold in (
            ("PEG Ratio", "peg_ratio", 1.0),
            ("PEGY Ratio", "pegy_ratio", 1.2),
        ):
            ratio = latest_price_metrics.select(column).item()
            ratio_label = _ratio_label(ratio, good_threshold=good_threshold)
            if not ratio or ratio <= 0:
                st.metric(label, "N/A")
            else:
                st.metric(
                    label,
                    f"{ratio:.2f}",
                    delta=ratio_label,
                    delta_color="off",
                    delta_arrow="off",
                )
    with cols[2]:
        ebitda_margin = stock_data.metadata.get("ebitda_margin", None)
        revenue_growth = stock_data.metadata.get("revenue_growth", None)
        if ebitda_margin is not None and revenue_growth is not None:
            ebitda_margin_pct = float(ebitda_margin) * 100.0
            revenue_growth_pct = float(revenue_growth) * 100.0
            st.metric(
                "EBITDA Margin",
                f"{ebitda_margin_pct:.2f}%",
            )
            st.metric(
                "Revenue Growth",
                f"{revenue_growth_pct:.2f}%",
            )
            rule_of_40 = ebitda_margin_pct + revenue_growth_pct
            rule40_label = _rule_of_40_label(rule_of_40)
            st.metric(
                "Rule of 40",
                f"{rule_of_40:.2f}%",
                delta=rule40_label,
                delta_color="off",
                delta_arrow="off",
            )


def render_quality_data(stock_data: StockData, fx_engine: FXEngine) -> None:
    metrics_col1 = [
        MetricDisplayInfo("roce", 100, "%", "ROCE"),
        MetricDisplayInfo("gross_margin", 100, "%", "Gross Margin"),
        MetricDisplayInfo("free_cash_flow_EUR", 1e-9, "B", "Free Cash Flow", show_na=True),
    ]
    metrics_col2 = [
        MetricDisplayInfo("rotce", 100, "%", "ROTCE"),
        MetricDisplayInfo("ebit_margin", 100, "%", "EBIT Margin"),
        MetricDisplayInfo("cash_conversion_ratio", 100, "%", "Cash Conversion Ratio", show_na=True),
        MetricDisplayInfo("total_payout_ratio", 100, "%", "Total Payout Ratio (FCF)", show_na=True),
    ]
    df_fund = stock_data.fundamentals.pipe(
        fx_engine.convert_multiple_to_target,
        amount_cols=["free_cash_flow"],
        source_currency_col="currency",
        strict=True,
        max_staleness_days=VALUATION_FX_RATE_AGE_DAYS,
    )
    fcf_fx_reason = df_fund.tail(1).select("free_cash_flow_EUR_reason").item()
    if fcf_fx_reason:
        st.caption(f"Latest EUR free cash flow unavailable: {fcf_fx_reason}")

    st.subheader("💎 Quality Metrics")
    col1, col2, col3 = st.columns([1, 1, 4])
    with col1:
        render_quality_metrics(df_fund, metrics_col1)
    with col2:
        render_quality_metrics(df_fund, metrics_col2)
    with col3:
        render_quality_chart(df_fund)


def render_quality_metrics(df_fund: pl.DataFrame, metrics: list[MetricDisplayInfo]) -> None:
    latest_fund = df_fund.tail(1)
    # all values should be in EUR for display
    symbol = "€"

    for metric in metrics:
        label = metric.display_name
        scale = metric.scale
        unit = metric.unit
        if metric.label in latest_fund.columns:
            value = latest_fund.select(metric.label).item()
            if value is not None:
                if unit == "%":
                    display_value = f"{value * scale:.2f}{unit}"
                else:
                    display_value = f"{value * scale:.2f}{unit} {symbol}"
                st.metric(label, display_value)
            elif metric.show_na:
                st.metric(label, "N/A")


def render_growth_data(stock_data: StockData) -> None:
    """Render growth metrics over time."""
    ticker = stock_data.ticker
    df_fund = stock_data.fundamentals
    if df_fund.is_empty():
        st.warning(f"No fundamental data available for {ticker}")
        return
    currency = df_fund.select(pl.first("currency")).item()
    symbol = CURRENCY_SYMBOLS.get(currency, currency)

    st.subheader("🚀 Growth Metrics")
    col1, col2 = st.columns([1, 4])
    with col1:
        latest_fund = df_fund.tail(1)

        def growth_metric(label: str, column: str, help_text: str | None = None) -> None:
            value = latest_fund.select(column).item() if column in latest_fund.columns else None
            display = f"{value * 100:.2f}%" if value is not None and math.isfinite(value) else "N/A"
            st.metric(label, display, help=help_text)

        growth_metric("Latest Revenue Growth", "revenue_growth")
        growth_metric("Latest Net Income Growth", "net_income_growth")
        growth_metric(
            "5Y Avg Revenue Growth",
            "revenue_growth_5y_avg",
            "Geometric mean of 3–5 contiguous valid positive-revenue annual changes "
            "ending at the latest report.",
        )
    with col2:
        tab1, tab2 = st.tabs(["Growth Metrics", "Total Revenue & Net Income"])
        with tab1:
            df_growth = _project_metric_history(
                df_fund.filter(
                    pl.col("revenue_growth").is_not_null()
                    | pl.col("net_income_growth").is_not_null()
                    | pl.col("revenue_growth_5y_avg").is_not_null()
                ),
                {
                    "revenue_growth": "Revenue Growth",
                    "net_income_growth": "Net Income Growth",
                    "revenue_growth_5y_avg": "5Y Avg Revenue Growth",
                },
                scale=100,
            )
            if df_growth.is_empty():
                st.info("Growth data not available")
            else:
                fig_growth = _grouped_metric_bar(
                    df_growth,
                    title=f"{ticker} Growth Metrics Over Time",
                    labels={"value": "Growth (%)", "date": "Date"},
                    color_map={
                        "Revenue Growth": COLOR_SCALE_CONTRAST[0],
                        "Net Income Growth": COLOR_SCALE_CONTRAST[1],
                        "5Y Avg Revenue Growth": COLOR_SCALE_CONTRAST[2],
                    },
                )
                st.plotly_chart(fig_growth, use_container_width=True)
        with tab2:
            df_revenue_income = _project_metric_history(
                df_fund.filter(
                    pl.col("revenue").is_not_null() | pl.col("net_income").is_not_null()
                ),
                {"revenue": "Total Revenue", "net_income": "Net Income"},
                scale=1e-9,
            )
            fig_revenue_income = _grouped_metric_bar(
                df_revenue_income,
                title=f"{ticker} Total Revenue & Net Income Over Time",
                labels={"value": f"Amount B({symbol})", "date": "Date"},
                color_map={"Total Revenue": Colors.blue, "Net Income": Colors.orange},
            )
            st.plotly_chart(fig_revenue_income, use_container_width=True)


def render_health_data(stock_data: StockData) -> None:
    """Render health metrics over time."""
    st.subheader("🏥 Health Metrics")
    df_fund = stock_data.fundamentals
    ticker = stock_data.ticker
    currency = df_fund.select(pl.first("currency")).item()
    symbol = CURRENCY_SYMBOLS.get(currency, currency)
    latest_fund = df_fund.tail(1)
    col1, col2 = st.columns([1, 4])
    with col1:
        st.metric(
            "Latest Net Debt",
            f"{latest_fund.select('net_debt').item() / 1e6:.2f} M {symbol}",
        )
        st.metric(
            "Latest Net Debt to EBIT",
            f"{latest_fund.select('net_debt_to_ebit').item():.2f}",
        )
        st.metric(
            "Latest Net Debt to EBITDA",
            f"{latest_fund.select('net_debt_to_ebitda').item():.2f}",
        )
    with col2:
        tab1, tab2 = st.tabs(["Net Debt", "Net Debt to EBIT"])
        with tab1:
            fig_net_debt = px.bar(
                df_fund.drop_nulls("net_debt"),
                x="date",
                y="net_debt",
                labels={"net_debt": f"Net Debt ({symbol})", "date": "Date"},
                title=f"{ticker} Net Debt Over Time",
                color_discrete_sequence=[Colors.blue],
            )
            _style_fundamental_chart(fig_net_debt)
            st.plotly_chart(fig_net_debt, use_container_width=True)
        with tab2:
            df_debt_ratios = _project_metric_history(
                df_fund,
                {
                    "net_debt_to_ebit": "Net Debt to EBIT",
                    "net_debt_to_ebitda": "Net Debt to EBITDA",
                },
            )
            fig_net_debt_ebit = _grouped_metric_bar(
                df_debt_ratios,
                title=f"{ticker} Net Debt to EBIT(DA) Over Time",
                labels={"value": "Debt Ratio", "date": "Date", "metric": "Metric"},
                color_sequence=[Colors.blue, Colors.orange],
            )
            st.plotly_chart(fig_net_debt_ebit, use_container_width=True)


def render_etf_composition_charts(
    etf_comp: ETFComposition, strategy_engine: StrategyEngine
) -> None:
    """Render ETF composition charts for sectors and countries."""
    st.subheader(f"ETF Information | TER: {etf_comp.ter}% | Strategy: {etf_comp.strategy}")
    col1, col2, col3 = st.columns(3)
    with col1:
        s_fig = make_pie_chart(
            etf_comp.sectors_df,
            names="category",
            values="weight",
            title="Sector Allocation",
        )
        st.plotly_chart(s_fig, use_container_width=True)
        holdings_df = etf_comp.top_holdings_df.select(
            [
                pl.col("holding_name").alias("name"),
                (pl.col("weight") * 100).round(2).alias("weight_%"),
            ]
        )
        st.markdown("### Top Holdings")
        st.dataframe(
            holdings_df,
            column_order=["name", "weight_%"],
            column_config={
                "name": "Holding Name",
                "weight_%": "Weight (%)",
            },
        )
    with col2:
        c_fig = make_pie_chart(
            etf_comp.countries_df,
            names="category",
            values="weight",
            title="Country Allocation",
        )
        st.plotly_chart(c_fig, use_container_width=True)
    with col3:
        direct_estimate = strategy_engine.get_factor_profile(etf_comp.ticker, sector="ETF")

        factor_mapping = strategy_engine.factor_mapping
        factor_mapping["unclassified"] = "Unclassified"

        df_direct = (
            pl.DataFrame(direct_estimate.to_dict())
            .unpivot(
                variable_name="metric",
                value_name="value",
            )
            .with_columns(
                pl.col("metric").replace(factor_mapping),
            )
        )

        fig_direct = px.pie(
            df_direct,
            names="metric",
            values="value",
            title="Strategy Factor Exposure (direct estimate)",
            color="metric",
            color_discrete_map=STRATEGY_FACTOR_COLOR_MAP,
        )
        style_pie_chart(fig_direct)
        st.plotly_chart(fig_direct, use_container_width=True)

        st.caption(
            "Usually the direct estimate should better capture the "
            "actual factor exposure of the ETF."
            " However, the sector-weighted exposure is provided for comparison."
        )

        sector_df = etf_comp.sectors_df.with_columns(pl.lit("dummy").alias("ticker"))
        factors = strategy_engine.calculate_portfolio_exposure(
            sector_df,
            value_column="weight",
            sector_column="category",
        ).with_columns(
            # for all factor names map Real Assetes / Industry to Real Assets
            pl.col("key").replace(factor_mapping).alias("factor"),
        )
        fig_factor = px.pie(
            factors,
            names="factor",
            values="proportion",
            color="factor",
            title="Strategy Factor Exposure (weighted sector allocation)",
            color_discrete_map=STRATEGY_FACTOR_COLOR_MAP,
        )
        style_pie_chart(fig_factor)
        st.plotly_chart(fig_factor, use_container_width=True)


def render_fundamentals_reference(df_fund: pl.DataFrame) -> None:
    """Render key fundamental metrics as Reference for Debugging."""
    raw_fundamentals = df_fund.select(
        [
            # fmt: off
            "ticker",
            "report_date",
            "revenue",
            "gross_profit",
            "ebit",
            "net_income",
            "tax_provision",
            "interest_expense",
            "diluted_eps",
            "basic_eps",
            "operating_cash_flow",
            "capital_expenditure",
            "free_cash_flow",
            "cash_dividends_paid",
            "repurchase_of_capital_stock",
            "net_common_stock_issuance",
            "basic_average_shares",
            "diluted_average_shares",
            "share_issued",
            "total_assets",
            "total_current_liabilities",
            "total_equity",
            "long_term_debt",
            "short_term_debt",
            "cash_and_equivalents",
            "total_debt",
            "goodwill",
            "intangible_assets",
            "goodwill_and_intangible_assets",
            # fmt: on
        ]
    )
    basic_fundamentals = df_fund.select(
        [
            "ticker",
            "report_date",
            "revenue",
            "net_income",
            "roce",
            "gross_margin",
            "ebit_margin",
            "net_profit_margin",
            "free_cash_flow",
            "cash_conversion_ratio",
            "dividend_payout_ratio",
            "buyback_payout_ratio",
            "total_payout_ratio",
            "net_debt",
            "net_debt_to_ebit",
            "net_debt_to_ebitda",
        ]
    )
    record_fundamentals = raw_fundamentals.unpivot(
        index=[
            "report_date",
        ],
        variable_name="metric",
        value_name="value",
    ).sort(["report_date", "metric"], descending=[True, False])
    with st.expander("Show Raw Fundamental Data"):
        st.dataframe(
            raw_fundamentals,
            use_container_width=True,
        )
        st.divider()
        st.dataframe(
            basic_fundamentals,
            use_container_width=True,
        )
        st.divider()
        st.dataframe(
            record_fundamentals,
            use_container_width=True,
        )
