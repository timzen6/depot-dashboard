"""Provider-first annual backfill and explicit fundamental time alignment.

Curated values only fill missing provider fields or older annual periods. Matching uses
report year or a short date tolerance, and all ratio calculations remain downstream.
"""

from collections.abc import Mapping
from enum import StrEnum
from typing import Any

import polars as pl

from src.core.curated_models import CURATED_ANNUAL_SCHEMA, CURATED_PRIMITIVES
from src.core.domain_models import FINANCIAL_REPORT_SCHEMA

DEFAULT_REPORT_DATE_TOLERANCE_DAYS = 7
DEFAULT_PUBLICATION_LAG_DAYS = 90
_PAIR_METADATA = {"ticker", "report_date", "period_type", "currency", "available_from"}


class TimeAlignment(StrEnum):
    POINT_IN_TIME = "point_in_time"
    PERIOD_ALIGNED = "period_aligned"


def _cast_and_complete(frame: pl.DataFrame, schema: Mapping[str, Any]) -> pl.DataFrame:
    expressions = [
        pl.col(name).cast(dtype) if name in frame.columns else pl.lit(None, dtype=dtype).alias(name)
        for name, dtype in schema.items()
    ]
    return frame.with_columns(expressions)


def _provider_frame(frame: pl.DataFrame) -> pl.DataFrame:
    if not frame.is_empty() and not {"ticker", "report_date"}.issubset(frame.columns):
        raise ValueError("Annual provider data requires ticker and report_date columns")
    return _cast_and_complete(frame, FINANCIAL_REPORT_SCHEMA)


def _curated_frame(frame: pl.DataFrame) -> pl.DataFrame:
    return _cast_and_complete(frame, CURATED_ANNUAL_SCHEMA).filter(pl.col("verified"))


def _normalized_curated(frame: pl.DataFrame) -> pl.DataFrame:
    indexed = frame.with_row_index("_curated_row")
    return indexed.rename(
        {name: f"{name}_curated" for name in indexed.columns if name != "_curated_row"}
    )


def _select_matches(
    provider: pl.DataFrame,
    curated: pl.DataFrame,
    tolerance_days: int,
) -> pl.DataFrame:
    date_distance = (pl.col("report_date") - pl.col("report_date_curated")).dt.total_days().abs()
    same_period = (pl.col("ticker") == pl.col("ticker_curated")) & (
        (pl.col("report_date").dt.year() == pl.col("report_date_curated").dt.year())
        | (date_distance <= tolerance_days)
    )
    return (
        provider.join_where(curated, same_period, how="inner")
        .with_columns(date_distance.alias("_date_distance"))
        .sort(["_date_distance", "_provider_row", "_curated_row"])
        .unique(subset=["_provider_row"], keep="first", maintain_order=True)
        .unique(subset=["_curated_row"], keep="first", maintain_order=True)
        .drop("_date_distance")
    )


def _reject_currency_mismatches(matches: pl.DataFrame) -> None:
    mismatches = matches.filter((pl.col("currency") != pl.col("currency_curated")).fill_null(True))
    if mismatches.is_empty():
        return
    row = mismatches.row(0, named=True)
    raise ValueError(
        f"Currency mismatch for {row['ticker']} annual period {row['report_date']}: "
        f"yfinance={row['currency']!r}, curated={row['currency_curated']!r}; "
        "matched periods must use identical currency labels"
    )


def _complete_pairs(
    pairs: pl.DataFrame,
    provider_schema: Mapping[str, Any],
) -> pl.DataFrame:
    missing: list[pl.Expr] = []
    for name, dtype in provider_schema.items():
        if name not in pairs.columns:
            missing.append(pl.lit(None, dtype=dtype).alias(name))
    for name, dtype in CURATED_ANNUAL_SCHEMA.items():
        normalized = f"{name}_curated"
        if normalized not in pairs.columns:
            missing.append(pl.lit(None, dtype=dtype).alias(normalized))
    for name in ("_provider_row", "_curated_row"):
        if name not in pairs.columns:
            missing.append(pl.lit(None, dtype=pl.UInt32).alias(name))
    return pairs.with_columns(missing)


def _render_pairs(
    pairs: pl.DataFrame,
    provider_schema: Mapping[str, Any],
) -> pl.DataFrame:
    pairs = _complete_pairs(pairs, provider_schema)
    merged_columns = [
        (
            pl.coalesce(pl.col(name), pl.col(f"{name}_curated")).alias(name)
            if name in CURATED_PRIMITIVES or name in _PAIR_METADATA
            else pl.col(name)
        )
        for name in provider_schema
    ]
    curated_backfill = pl.any_horizontal(
        [
            pl.col(name).is_null() & pl.col(f"{name}_curated").is_not_null()
            for name in CURATED_PRIMITIVES
        ]
    )
    source = (
        pl.when(pl.col("_provider_row").is_null())
        .then(pl.lit("curated_annual"))
        .when(pl.col("_curated_row").is_null())
        .then(pl.lit("yfinance"))
        .when(curated_backfill)
        .then(pl.lit("mixed"))
        .otherwise(pl.lit("yfinance"))
        .alias("fundamental_source")
    )
    return pairs.with_columns([*merged_columns, source]).select(
        [*provider_schema, "fundamental_source"]
    )


def coalesce_annual_fundamentals(
    yfinance: pl.DataFrame,
    curated_annual: pl.DataFrame,
    *,
    report_date_tolerance_days: int = DEFAULT_REPORT_DATE_TOLERANCE_DAYS,
) -> pl.DataFrame:
    """Backfill annual provider rows field-by-field, then append older verified reports."""
    if report_date_tolerance_days < 0:
        raise ValueError("report_date_tolerance_days must be non-negative")

    provider = _provider_frame(yfinance)
    curated = _curated_frame(curated_annual)
    provider_schema = dict(provider.schema)
    indexed_provider = provider.with_row_index("_provider_row")
    indexed_curated = _normalized_curated(curated)
    matches = _select_matches(indexed_provider, indexed_curated, report_date_tolerance_days)
    # Reject mismatched statement currencies instead of mixing units field-by-field.
    _reject_currency_mismatches(matches)

    provider_ids = matches.select("_provider_row").to_series()
    curated_ids = matches.select("_curated_row").to_series()
    unmatched_provider = indexed_provider.filter(
        ~pl.col("_provider_row").is_in(provider_ids.implode())
    )
    unmatched_curated = indexed_curated.filter(~pl.col("_curated_row").is_in(curated_ids.implode()))

    return pl.concat(
        [
            _render_pairs(matches, provider_schema),
            _render_pairs(unmatched_provider, provider_schema),
            _render_pairs(unmatched_curated, provider_schema),
        ],
        how="vertical_relaxed",
    ).sort(["ticker", "report_date"])


CALIBRATION_SCHEMA: dict[str, Any] = {
    "ticker": pl.Utf8,
    "report_date": pl.Date,
    "curated_report_date": pl.Date,
    "primitive": pl.Utf8,
    "verified": pl.Boolean,
    "yfinance_value": pl.Float64,
    "curated_value": pl.Float64,
    "difference": pl.Float64,
}


def curated_yfinance_calibration(
    yfinance: pl.DataFrame,
    curated_annual: pl.DataFrame,
    *,
    report_date_tolerance_days: int = DEFAULT_REPORT_DATE_TOLERANCE_DAYS,
) -> pl.DataFrame:
    """Return raw curated-minus-provider differences for matched overlap years."""
    if report_date_tolerance_days < 0:
        raise ValueError("report_date_tolerance_days must be non-negative")
    provider = _provider_frame(yfinance).with_row_index("_provider_row")
    curated = _normalized_curated(_cast_and_complete(curated_annual, CURATED_ANNUAL_SCHEMA))
    matches = _select_matches(provider, curated, report_date_tolerance_days)
    if matches.is_empty():
        return pl.DataFrame(schema=CALIBRATION_SCHEMA)

    comparisons = []
    for name in CURATED_PRIMITIVES:
        comparisons.append(
            matches.select(
                pl.col("ticker"),
                pl.col("report_date"),
                pl.col("report_date_curated").alias("curated_report_date"),
                pl.lit(name).alias("primitive"),
                pl.col("verified_curated").alias("verified"),
                pl.col(name).alias("yfinance_value"),
                pl.col(f"{name}_curated").alias("curated_value"),
            )
            .with_columns((pl.col("curated_value") - pl.col("yfinance_value")).alias("difference"))
            .filter(pl.col("yfinance_value").is_not_null() | pl.col("curated_value").is_not_null())
        )
    return (
        pl.concat(comparisons, how="vertical_relaxed")
        .select(list(CALIBRATION_SCHEMA))
        .sort(["ticker", "report_date", "primitive"])
    )


def join_fundamentals_asof(
    prices: pl.DataFrame,
    fundamentals: pl.DataFrame,
    time_alignment: TimeAlignment | str = TimeAlignment.PERIOD_ALIGNED,
    *,
    suffix: str = "_right",
) -> pl.DataFrame:
    """Join the latest report by fiscal date or by its deterministic availability date."""
    if not {"ticker", "date"}.issubset(prices.columns):
        raise ValueError("Prices require ticker and date columns")
    if not {"ticker", "report_date"}.issubset(fundamentals.columns):
        raise ValueError("Fundamentals require ticker and report_date columns")

    mode = TimeAlignment(time_alignment)
    right = fundamentals.with_columns(
        pl.col("available_from").cast(pl.Date)
        if "available_from" in fundamentals.columns
        else pl.lit(None, dtype=pl.Date).alias("available_from")
    )
    join_date = pl.col("report_date")
    if mode == TimeAlignment.POINT_IN_TIME:
        join_date = pl.coalesce(
            pl.col("available_from"),
            pl.col("report_date") + pl.duration(days=DEFAULT_PUBLICATION_LAG_DAYS),
        )
    right = right.with_columns(join_date.alias("_alignment_date")).sort(
        ["ticker", "_alignment_date"]
    )
    return (
        prices.sort(["ticker", "date"])
        .join_asof(
            right,
            left_on="date",
            right_on="_alignment_date",
            by="ticker",
            strategy="backward",
            suffix=suffix,
            check_sortedness=False,
        )
        .drop("_alignment_date", strict=False)
    )
