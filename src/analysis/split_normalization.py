"""Non-destructive split normalization of fundamental reports.

Prices are split-adjusted by the provider, while per-share fundamentals (EPS, share
counts) can sit on the pre-split basis until the provider restates them. This module
aligns each report row to the *current* split basis using the `stock_splits` events
already stored in the price history. Raw fundamentals on disk are never modified.
"""

import math
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

import polars as pl
from loguru import logger

PER_SHARE_COLUMNS = ("diluted_eps", "basic_eps", "dividend_per_share")
# Order = preference when picking the row's reference share count S(r)
SHARE_COUNT_COLUMNS = ("share_issued", "diluted_average_shares", "basic_average_shares")

_SHARE_FACTOR_COL = "_share_factor"
_PER_SHARE_FACTOR_COL = "_per_share_factor"


def normalize_fundamentals_for_splits(
    df_fund: pl.DataFrame,
    df_prices: pl.DataFrame,
    metadata: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Align per-share fields of each report row with the current split basis.

    Per row r, F(r) is the product of all splits after the report date. Because the
    provider may already have restated a row, the row is only adjusted when its share
    count is closer to the pre-split expectation (S_now / F) than to S_now. Share counts
    and per-share metrics are judged independently (the provider can restate EPS but not
    the share count, or vice versa): counts by their own value, per-share metrics by the
    implied share count net_income / diluted_eps. Totals such as net income or revenue
    are never touched.

    Args:
        df_fund: Quarterly or annual reports (needs `ticker` and `report_date`).
        df_prices: Price history containing `ticker`, `date` and `stock_splits`.
        metadata: Optional asset metadata with `ticker` and `shares_outstanding`.

    Returns:
        Copy of `df_fund` with EPS divided and share counts multiplied by F(r) for
        rows still on a pre-split basis.
    """
    if df_fund.is_empty() or df_prices.is_empty() or "stock_splits" not in df_prices.columns:
        return df_fund

    splits_by_ticker = _collect_splits(df_prices)
    if not splits_by_ticker:
        return df_fund

    shares_now = _current_shares(metadata)
    per_share_cols = [c for c in PER_SHARE_COLUMNS if c in df_fund.columns]
    share_cols = [c for c in SHARE_COUNT_COLUMNS if c in df_fund.columns]
    lookup_cols = [
        c
        for c in ["ticker", "report_date", "net_income", "diluted_eps", *share_cols]
        if c in df_fund.columns
    ]

    warned_tickers: set[str] = set()
    factors = [
        _row_factors(row, splits_by_ticker.get(row["ticker"], []), shares_now, warned_tickers)
        for row in df_fund.select(lookup_cols).iter_rows(named=True)
    ]

    return (
        df_fund.with_columns(
            pl.Series(_SHARE_FACTOR_COL, [f[0] for f in factors], dtype=pl.Float64),
            pl.Series(_PER_SHARE_FACTOR_COL, [f[1] for f in factors], dtype=pl.Float64),
        )
        .with_columns(
            *[pl.col(c).cast(pl.Float64) / pl.col(_PER_SHARE_FACTOR_COL) for c in per_share_cols],
            *[pl.col(c).cast(pl.Float64) * pl.col(_SHARE_FACTOR_COL) for c in share_cols],
        )
        .drop(_SHARE_FACTOR_COL, _PER_SHARE_FACTOR_COL)
    )


def _collect_splits(df_prices: pl.DataFrame) -> dict[str, list[tuple[date, float]]]:
    split_rows = (
        df_prices.filter(pl.col("stock_splits").is_not_null() & (pl.col("stock_splits") > 0))
        .filter(pl.col("stock_splits") != 1.0)
        .select("ticker", "date", "stock_splits")
        .iter_rows()
    )
    splits: dict[str, list[tuple[date, float]]] = {}
    for ticker, split_date, factor in split_rows:
        splits.setdefault(ticker, []).append((split_date, factor))
    return splits


def _current_shares(metadata: pl.DataFrame | None) -> dict[str, float]:
    if metadata is None or "shares_outstanding" not in metadata.columns:
        return {}
    return {
        ticker: shares
        for ticker, shares in metadata.select("ticker", "shares_outstanding").iter_rows()
        if _is_positive(shares)
    }


def _is_positive(value: float | None) -> bool:
    return value is not None and math.isfinite(value) and value > 0


def _first_positive(row: Mapping[str, Any], columns: Sequence[str]) -> float | None:
    return next((row[c] for c in columns if _is_positive(row.get(c))), None)


def _is_pre_split(shares: float, shares_now: float, factor: float) -> bool:
    """True if `shares` is closer (log-space) to the pre-split than to the current basis."""
    dist_pre = abs(math.log(shares / (shares_now / factor)))
    dist_post = abs(math.log(shares / shares_now))
    return dist_pre < dist_post


def _implied_shares(row: Mapping[str, Any]) -> float | None:
    net_income, eps = row.get("net_income"), row.get("diluted_eps")
    if not net_income or not eps:
        return None
    s_implied = net_income / eps
    return s_implied if _is_positive(s_implied) else None


def _row_factors(
    row: Mapping[str, Any],
    splits: Sequence[tuple[date, float]],
    shares_now: Mapping[str, float],
    warned_tickers: set[str],
) -> tuple[float, float]:
    """Return (share_factor, per_share_factor) for this row; 1.0 means leave unchanged."""
    ticker, report_date = row["ticker"], row["report_date"]
    factor = math.prod(f for split_date, f in splits if split_date > report_date)
    if math.isclose(factor, 1.0):
        return 1.0, 1.0

    s_now = shares_now.get(ticker)
    if s_now is None:
        if ticker not in warned_tickers:
            warned_tickers.add(ticker)
            logger.warning(
                f"[{ticker}] shares_outstanding missing - cannot detect split basis, "
                "applying split factors to all affected reports"
            )
        return factor, factor

    s_row = _first_positive(row, SHARE_COUNT_COLUMNS)
    if s_row is None:
        logger.warning(
            f"[{ticker}] {report_date}: no share count to detect split basis, "
            f"applying split factor {factor}"
        )
        share_factor = factor
    else:
        share_factor = factor if _is_pre_split(s_row, s_now, factor) else 1.0

    s_implied = _implied_shares(row)
    if s_implied is None:
        return share_factor, share_factor

    per_share_factor = factor if _is_pre_split(s_implied, s_now, factor) else 1.0
    if per_share_factor != share_factor:
        logger.warning(
            f"[{ticker}] {report_date}: split basis disagreement between share count "
            f"and net_income/diluted_eps (F={factor}, S(r)={s_row}, "
            f"S_implied={s_implied:,.0f}, S_now={s_now:,.0f}); "
            f"share factor {share_factor}, per-share factor {per_share_factor}"
        )
    return share_factor, per_share_factor
