"""Pure Startpage portfolio, report-calendar, and watchlist projections.

The watchlist uses the shared valuation baseline as its source of truth and strict
EUR conversion for prices. Missing or invalid prices, baselines, and ineligible metrics
remain available with neutral status rather than disappearing or inheriting a signal.
"""

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Literal

import polars as pl
from loguru import logger

from src.analysis.fx import FXEngine
from src.analysis.portfolio import PortfolioEngine
from src.analysis.valuation_baseline import Metric
from src.app.logic.common import COUNTRY_REGION_MAP
from src.app.logic.data_loader import DashboardData
from src.app.logic.etf import calculate_etf_weighted_exposure
from src.app.logic.portfolio import get_portfolio_kpis, get_portfolio_performance
from src.config.models import Portfolio
from src.core.company_names import normalize_company_names
from src.core.domain_models import AssetType, ReportType
from src.core.etf_loader import ETFLoader


@dataclass(frozen=True)
class StartpageWatchlistData:
    """Display-ready tables prepared independently of Streamlit rendering."""

    table: pl.DataFrame
    pe_details: pl.DataFrame
    fcf_details: pl.DataFrame


@dataclass(frozen=True)
class RecentReportsData:
    """Upcoming and recent annual report tables in display order."""

    upcoming: pl.DataFrame
    recent: pl.DataFrame


_BASELINE_COLUMNS = (
    "good",
    "fair",
    "anchor_source",
    "status",
    "diagnostic_flags",
    "model_good",
    "model_fair",
    "curated_good",
    "curated_fair",
    "curated_rationale",
    "curated_review_date",
    "curated_expiry_date",
    "current_source",
    "current_data_lag_days",
    "p20",
    "p35",
    "p50",
    "p65",
    "p80",
    "observation_count",
    "report_count",
    "first_observation_date",
    "last_observation_date",
)
_ANCHOR_VALUE_COLUMNS = (
    "model_good",
    "model_fair",
    "curated_good",
    "curated_fair",
    "p20",
    "p35",
    "p50",
    "p65",
    "p80",
)
_ANCHOR_DETAIL_COLUMNS = (
    "anchor_source",
    "observation_count",
    "report_count",
    "first_observation_date",
    "last_observation_date",
    "current_source",
    "current_data_lag_days",
    "curated_rationale",
    "curated_review_date",
    "curated_expiry_date",
)
AnchorPrefix = Literal["pe", "fcf"]
_INFORMATIONAL_DIAGNOSTIC_FLAGS = ("annual_fcf_fallback", "mixed_fcf_source_history")


def _baseline_projection(
    baselines: pl.DataFrame,
    metric: Metric,
    prefix: str,
) -> pl.DataFrame:
    return baselines.filter(pl.col("metric") == metric).select(
        "ticker",
        pl.col("current_value").alias(metric),
        *[pl.col(column).alias(f"{prefix}_{column}") for column in _BASELINE_COLUMNS],
    )


def _latest_price_snapshot(
    prices: pl.DataFrame,
    fx_engine: FXEngine,
    selected_tickers: list[str],
) -> pl.DataFrame:
    converted = (
        prices.filter(pl.col("ticker").is_in(selected_tickers))
        .sort(["ticker", "date"])
        .group_by("ticker")
        .last()
        .select("ticker", "date", "close", "currency")
        .pipe(
            lambda df: fx_engine.convert_to_target(
                df,
                "close",
                "currency",
                strict=True,
            )
        )
    )
    native_close = pl.col("close")
    eur_close = pl.col("close_EUR")
    fx_reason = pl.col("close_EUR_reason")
    invalid_native = native_close.is_null() | ~native_close.is_finite() | (native_close <= 0)
    invalid_eur = eur_close.is_null() | ~eur_close.is_finite() | (eur_close <= 0)
    price_diagnostic = (
        pl.when(native_close.is_null())
        .then(pl.lit("missing close price"))
        .when(invalid_native)
        .then(pl.lit("invalid close price; expected a finite positive value"))
        .when(fx_reason.is_not_null())
        .then(fx_reason)
        .when(eur_close.is_null())
        .then(pl.lit("missing EUR close after conversion"))
        .when(invalid_eur)
        .then(pl.lit("invalid EUR close after conversion; expected a finite positive value"))
        .otherwise(pl.lit(None, dtype=pl.String))
    )

    return converted.with_columns(
        pl.when(invalid_native | fx_reason.is_not_null() | invalid_eur)
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(eur_close)
        .alias("close_EUR"),
        price_diagnostic.alias("price_diagnostic"),
    ).select(
        "ticker",
        pl.col("date").alias("price_date"),
        pl.col("close_EUR").alias("price_eur"),
        "price_diagnostic",
    )


def _anchor_details(rows: pl.DataFrame, prefix: AnchorPrefix) -> pl.DataFrame:
    details = rows.select(
        "ticker",
        *[f"{prefix}_{column}" for column in _ANCHOR_VALUE_COLUMNS],
        *[f"{prefix}_{column}" for column in _ANCHOR_DETAIL_COLUMNS],
    )
    if prefix == "fcf":
        return details.with_columns(
            [
                (pl.col(f"fcf_{column}") * 100).alias(f"fcf_{column}")
                for column in _ANCHOR_VALUE_COLUMNS
            ]
        )
    return details


def _diagnostic_text(flags: pl.Expr) -> pl.Expr:
    return (
        pl.when(flags.list.len() == 0)
        .then(pl.lit("—"))
        .otherwise(flags.list.join(", ").str.replace_all("_", " "))
    )


def _flags_by_severity(flags: pl.Expr, *, informational: bool) -> pl.Expr:
    is_informational = pl.element().is_in(_INFORMATIONAL_DIAGNOSTIC_FLAGS)
    return flags.list.filter(is_informational if informational else ~is_informational)


def _has_warning_diagnostics(flags: pl.Expr) -> pl.Expr:
    return _flags_by_severity(flags, informational=False).list.len() > 0


def _positive_inputs(*columns: str) -> pl.Expr:
    return pl.all_horizontal(
        [
            pl.col(column).is_not_null() & pl.col(column).is_finite() & (pl.col(column) > 0)
            for column in columns
        ]
    )


def _display_table(rows: pl.DataFrame) -> pl.DataFrame:
    """Prepare compact values, diagnostic severity, and implied EUR anchor prices.

    Current EPS in EUR is price / P/E; current FCF per share in EUR is price × FCF yield.
    Anchor prices use those current fundamentals and remain unavailable for neutral/invalid rows.
    """
    pe_inputs_valid = (pl.col("pe_status") != "neutral") & _positive_inputs(
        "price_eur", "pe_ratio", "pe_good", "pe_fair"
    )
    fcf_inputs_valid = (pl.col("fcf_status") != "neutral") & _positive_inputs(
        "price_eur", "fcf_yield", "fcf_good", "fcf_fair"
    )
    return rows.with_columns(
        (pl.col("fcf_yield") * 100).alias("fcf_yield"),
        (pl.col("fcf_good") * 100).alias("fcf_good"),
        (pl.col("fcf_fair") * 100).alias("fcf_fair"),
        _diagnostic_text(
            _flags_by_severity(pl.col("pe_diagnostic_flags"), informational=False)
        ).alias("pe_diagnostics"),
        _diagnostic_text(
            _flags_by_severity(pl.col("pe_diagnostic_flags"), informational=True)
        ).alias("pe_notes"),
        _diagnostic_text(
            _flags_by_severity(pl.col("fcf_diagnostic_flags"), informational=False)
        ).alias("fcf_diagnostics"),
        _diagnostic_text(
            _flags_by_severity(pl.col("fcf_diagnostic_flags"), informational=True)
        ).alias("fcf_notes"),
        _has_warning_diagnostics(pl.col("pe_diagnostic_flags")).alias("pe_has_warnings"),
        _has_warning_diagnostics(pl.col("fcf_diagnostic_flags")).alias("fcf_has_warnings"),
        pl.when(pe_inputs_valid)
        .then(pl.col("price_eur") * pl.col("pe_good") / pl.col("pe_ratio"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("pe_good_price_eur"),
        pl.when(pe_inputs_valid)
        .then(pl.col("price_eur") * pl.col("pe_fair") / pl.col("pe_ratio"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("pe_fair_price_eur"),
        pl.when(fcf_inputs_valid)
        .then(pl.col("price_eur") * pl.col("fcf_yield") / pl.col("fcf_good"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("fcf_good_price_eur"),
        pl.when(fcf_inputs_valid)
        .then(pl.col("price_eur") * pl.col("fcf_yield") / pl.col("fcf_fair"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("fcf_fair_price_eur"),
    )


def prepare_startpage_watchlist(
    data: DashboardData,
    fx_engine: FXEngine,
    selected_tickers: list[str],
) -> StartpageWatchlistData:
    """Prepare configured-order tables while preserving all data gaps."""
    if not selected_tickers:
        return StartpageWatchlistData(pl.DataFrame(), pl.DataFrame(), pl.DataFrame())

    priorities = pl.DataFrame({"ticker": selected_tickers}).with_row_index("priority", offset=1)
    names = data.metadata.pipe(normalize_company_names).select(
        "ticker",
        pl.coalesce(pl.col("display_name"), pl.col("short_name"), pl.col("name")).alias("name"),
        "country",
        "sector",
        "asset_type",
    )
    rows = (
        priorities.join(names, on="ticker", how="left")
        .join(
            _latest_price_snapshot(data.prices, fx_engine, selected_tickers),
            on="ticker",
            how="left",
        )
        .join(
            _baseline_projection(data.valuation_baselines, "pe_ratio", "pe"),
            on="ticker",
            how="left",
        )
        .join(
            _baseline_projection(data.valuation_baselines, "fcf_yield", "fcf"),
            on="ticker",
            how="left",
        )
        .with_columns(
            pl.coalesce(pl.col("name"), pl.col("ticker")).alias("name"),
            pl.col("pe_status").fill_null("neutral").alias("pe_status"),
            pl.col("fcf_status").fill_null("neutral").alias("fcf_status"),
            pl.col("pe_anchor_source").fill_null("none").alias("pe_anchor_source"),
            pl.col("fcf_anchor_source").fill_null("none").alias("fcf_anchor_source"),
            pl.when(pl.col("pe_diagnostic_flags").is_null())
            .then(pl.concat_list(pl.lit("missing_valuation_baseline")))
            .otherwise(pl.col("pe_diagnostic_flags"))
            .alias("pe_diagnostic_flags"),
            pl.when(pl.col("fcf_diagnostic_flags").is_null())
            .then(pl.concat_list(pl.lit("missing_valuation_baseline")))
            .otherwise(pl.col("fcf_diagnostic_flags"))
            .alias("fcf_diagnostic_flags"),
            pl.when(pl.col("price_date").is_null() & pl.col("price_diagnostic").is_null())
            .then(pl.lit("missing price data"))
            .otherwise(pl.col("price_diagnostic"))
            .alias("price_diagnostic"),
        )
        .sort("priority")
        .drop("priority")
    )
    return StartpageWatchlistData(
        table=_display_table(rows),
        pe_details=_anchor_details(rows, "pe"),
        fcf_details=_anchor_details(rows, "fcf"),
    )


def prepare_recent_reports(
    data: DashboardData,
    selected_tickers: list[str],
    today: date | None = None,
) -> RecentReportsData:
    """Prepare compact annual-report tables with bounded upcoming/recent windows."""
    if not selected_tickers or data.fundamentals.is_empty():
        return RecentReportsData(pl.DataFrame(), pl.DataFrame())

    current_date = today or date.today()
    metadata = data.metadata.pipe(normalize_company_names)
    names = metadata.filter(pl.col("ticker").is_in(selected_tickers)).select(
        "ticker",
        pl.coalesce(
            pl.col("display_name"),
            pl.col("short_name"),
            pl.col("name"),
            pl.col("ticker"),
        ).alias("name"),
    )
    annual_reports = (
        data.fundamentals.filter(pl.col("ticker").is_in(selected_tickers))
        .select("ticker", "date", "period_type")
        .filter(pl.col("period_type") == ReportType.ANNUAL)
        .sort(["ticker", "date"])
        .group_by("ticker")
        .agg(pl.col("date").last())
        .with_columns(
            # Estimated next fiscal year end keeps annual report alerts consistent.
            (pl.col("date") + pl.duration(days=365)).alias("est_next_annual_earning")
        )
        .rename({"date": "last_annual_earning"})
    )
    reports = names.join(annual_reports, on="ticker", how="left").sort(
        ["est_next_annual_earning", "ticker"]
    )
    upcoming = reports.filter(
        pl.col("est_next_annual_earning").is_between(
            current_date,
            current_date + timedelta(days=30),
            closed="both",
        )
    ).select("name", "est_next_annual_earning")
    recent = reports.filter(
        pl.col("last_annual_earning").is_between(
            current_date - timedelta(days=90),
            current_date,
            closed="both",
        )
    ).sort(["last_annual_earning", "ticker"], descending=True)
    return RecentReportsData(
        upcoming=upcoming,
        recent=recent.select("name", "last_annual_earning"),
    )


def calculate_multiple_portfolio_metrics(
    data: DashboardData,
    portfolios: list[Portfolio],
    fx_engine: FXEngine,
    portfolio_engine: PortfolioEngine,
    etf_loader: ETFLoader,
) -> pl.DataFrame:
    portfolio_data = []

    for portfolio in portfolios:
        try:
            df_history = get_portfolio_performance(
                portfolio, data.prices, fx_engine, portfolio_engine
            )
            kpis = get_portfolio_kpis(df_history)
            df_latest = (
                df_history.sort(["ticker", "date"])
                .group_by("ticker")
                .last()
                .join(data.metadata, on="ticker", how="left")
            )
            stock_percentage = (
                df_latest.filter(pl.col("asset_type") == AssetType.STOCK)
                .select(pl.col("position_value_EUR"))
                .sum()
                .item()
                / df_latest.select(pl.col("position_value_EUR")).sum().item()
                * 100
            )
            if df_latest.filter(pl.col("asset_type") == AssetType.ETF).height > 0:
                etf_countries = (
                    calculate_etf_weighted_exposure(df_latest, etf_loader.get_all_countries())
                    .drop("weight", "position_value_EUR", "country")
                    .rename(
                        {
                            "weighted_value_EUR": "position_value_EUR",
                            "category": "country",
                        }
                    )
                    .select(["ticker", "country", "position_value_EUR", "asset_type"])
                )
            else:
                etf_countries = pl.DataFrame(
                    {
                        "ticker": [],
                        "country": [],
                        "position_value_EUR": [],
                        "asset_type": [],
                    }
                )
            stock_countries = df_latest.filter(pl.col("asset_type") == AssetType.STOCK).select(
                ["ticker", "country", "position_value_EUR", "asset_type"]
            )
            df_country = (
                pl.concat(
                    [
                        stock_countries,
                        etf_countries,
                    ]
                )
                .with_columns(pl.col("country").replace(COUNTRY_REGION_MAP).alias("region"))
                .group_by("region")
                .agg(pl.col("position_value_EUR").sum())
                .sort("position_value_EUR", descending=True)
                .with_columns(
                    (pl.col("position_value_EUR") / pl.col("position_value_EUR").sum() * 100).alias(
                        "relative"
                    )
                )
            )
            usa_percentage = (
                df_country.filter(pl.col("region") == "USA").select(pl.col("relative")).item()
            )
            europe_percentage = (
                df_country.filter(pl.col("region") == "Europe").select(pl.col("relative")).item()
            )
            portfolio_data.append(
                {
                    "portfolio_name": portfolio.display_name,
                    "current": kpis.current_value,
                    "current_yoy_dividend": kpis.current_yoy_dividend_value,
                    "latest": kpis.latest_date,
                    "yoy_return": kpis.yoy_return_pct,
                    "usa_percentage": usa_percentage,
                    "europe_percentage": europe_percentage,
                    "stock_percentage": stock_percentage,
                }
            )
        except Exception as e:
            logger.error(
                f"Error calculating metrics for portfolio '{portfolio.display_name}': {e}. "
                "Skipping."
            )
            continue

    df_portfolio = pl.DataFrame(portfolio_data)
    return df_portfolio
