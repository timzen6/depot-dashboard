"""Shared historical valuation anchors, eligibility checks, and diagnostics.

The five-step pipeline is: (1) select the five-year window and latest snapshot,
(2) sample the last valid trading day per month, (3) calculate quantiles and reliability
gates, (4) resolve curated overrides, and (5) classify current eligibility, diagnostics,
and status. Monthly sampling gives each period even time weight and avoids presenting
daily observations as independent fundamental reports. If a month-end is invalid, the
last valid trading day in that month is used instead.

Current prices may be at most 7 days old; TTM fundamentals may be 180 days old and
annual fundamentals 430 days old. Unknown sources are ineligible. The
`metadata_scale_mismatch` heuristic flags calculated/metadata P/E and EPS values that
differ by more than 3× with offsetting log ratios within 0.25. It neutralizes current
status without filtering history or inventing an FX/ADR conversion.

Statement dates are used as report dates; this is diagnostic history, not a point-in-time
backtest. FCF yields are ratios throughout this module (0.025 means 2.5%). The display
spread remains P20/P35/P50/P65/P80 while Good/Fair/Elevated anchor quantiles are configurable.
"""

import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal

import polars as pl

Metric = Literal["pe_ratio", "fcf_yield"]
ValuationStatus = Literal["good", "fair", "elevated", "outside", "neutral"]

METRICS: tuple[Metric, ...] = ("pe_ratio", "fcf_yield")
MIN_MONTHLY_OBSERVATIONS = 12
MIN_REPORT_COUNT = 2
MIN_PRICE_OBSERVATIONS = 30
MAX_PRICE_AGE_DAYS = 7
MAX_TTM_FUNDAMENTAL_AGE_DAYS = 180
MAX_ANNUAL_FUNDAMENTAL_AGE_DAYS = 430
EXTREME_PE_THRESHOLD = 100.0
EXTREME_PE_MONTHS = 3
DEPRESSED_EPS_RATIO = 0.5
CURATED_ELEVATED_BUFFER = 1.15

_REQUIRED_PRICE_COLUMNS = {
    "ticker",
    "date",
    "close",
    "currency",
    "pe_ratio",
    "fcf_yield",
    "eps",
    "fcf_shares",
    "metric_date",
    "fcf_metric_date",
    "valuation_source",
    "fcf_source",
    "eps_currency",
    "fcf_currency",
    "valuation_currency_status",
}

BASELINE_SCHEMA: dict[str, Any] = {
    "ticker": pl.Utf8,
    "metric": pl.Utf8,
    "as_of_date": pl.Date,
    "price_date": pl.Date,
    "price_currency": pl.Utf8,
    "current_value": pl.Float64,
    "current_report_date": pl.Date,
    "current_source": pl.Utf8,
    "current_data_lag_days": pl.Int64,
    "current_currency": pl.Utf8,
    "metadata_scale_mismatch": pl.Boolean,
    "p20": pl.Float64,
    "p35": pl.Float64,
    "p50": pl.Float64,
    "p65": pl.Float64,
    "p80": pl.Float64,
    "observation_count": pl.Int64,
    "first_observation_date": pl.Date,
    "last_observation_date": pl.Date,
    "report_count": pl.Int64,
    "model_good": pl.Float64,
    "model_fair": pl.Float64,
    "model_reliable": pl.Boolean,
    "curated_good": pl.Float64,
    "curated_fair": pl.Float64,
    "curated_rationale": pl.Utf8,
    "curated_review_date": pl.Date,
    "curated_expiry_date": pl.Date,
    "curated_active": pl.Boolean,
    "good": pl.Float64,
    "fair": pl.Float64,
    "anchor_source": pl.Utf8,
    "current_eligible": pl.Boolean,
    "status": pl.Utf8,
    "diagnostic_flags": pl.List(pl.Utf8),
}


@dataclass(frozen=True)
class CuratedAnchor:
    """Analysis-ready curated thresholds; FCF yield values must already be ratios."""

    good: float
    fair: float
    rationale: str
    review_date: date
    expiry_date: date


def empty_baseline() -> pl.DataFrame:
    return pl.DataFrame(schema=BASELINE_SCHEMA)


def reliable_model_references(baselines: pl.DataFrame, metric: Metric) -> pl.DataFrame:
    """Select reliable model-only references; curated anchors never participate.

    A missing row means the descriptive P50 is unavailable because the model sample is
    sparse, tied, or invalid. FCF P50 remains signed; P/E P50 must be positive.
    """
    valid_p50 = pl.col("p50").is_finite()
    if metric == "pe_ratio":
        valid_p50 &= pl.col("p50") > 0
    return (
        baselines.filter(
            (pl.col("metric") == metric) & pl.col("model_reliable").fill_null(False) & valid_p50
        )
        .select(
            "ticker",
            "as_of_date",
            "p20",
            "p35",
            "p50",
            "p65",
            "p80",
            "observation_count",
            "first_observation_date",
            "last_observation_date",
            "report_count",
            pl.col("p50").alias("model_p50"),
        )
        .sort("ticker")
    )


def _max_fundamental_age_days(source: str) -> int | None:
    if source == "TTM":
        return MAX_TTM_FUNDAMENTAL_AGE_DAYS
    if source == "Annual":
        return MAX_ANNUAL_FUNDAMENTAL_AGE_DAYS
    return None


class ValuationBaselineEngine:
    """Build one current baseline row per ticker and valuation metric."""

    def calculate(
        self,
        prices: pl.DataFrame,
        as_of: date | None = None,
        overrides: Mapping[str, Mapping[str, CuratedAnchor]] | None = None,
        *,
        pe_good_quantile: float = 0.20,
        pe_fair_quantile: float = 0.50,
        pe_elevated_quantile: float = 0.65,
        fcf_good_quantile: float = 0.80,
        fcf_fair_quantile: float = 0.50,
        fcf_elevated_quantile: float = 0.35,
    ) -> pl.DataFrame:
        """Build baseline rows through five explicit stages.

        1. Filter to the inclusive five-year/as-of window and take each ticker's latest
           snapshot. 2. Partition last-valid-day monthly samples by ticker. 3. Calculate
           the fixed display spread, configurable Good/Fair/Elevated anchors, and reliability
           gates. 4. Resolve active curated anchors, falling back to model anchors on expiry.
           5. Apply current eligibility, diagnostics, and valuation status.

        Monthly last-valid sampling prevents daily price frequency from dominating the
        sample and falls back within a month when its final trading observation is invalid.
        Eligibility enforces 7-day price, 180-day TTM, and 430-day annual staleness limits.
        The metadata scale heuristic only suppresses current actionability; it preserves
        the observed values and historical sample for review.
        """
        if prices.is_empty() or not _REQUIRED_PRICE_COLUMNS.issubset(prices.columns):
            return empty_baseline()

        resolved_as_of = as_of or _as_date(prices["date"].max())
        if resolved_as_of is None:
            return empty_baseline()

        curated = overrides or {}
        available = prices.filter(pl.col("date") <= resolved_as_of).sort(["ticker", "date"])
        if available.is_empty():
            return empty_baseline()

        window = available.filter(pl.col("date") >= _years_before(resolved_as_of, 5))
        latest_rows = (
            available.group_by("ticker", maintain_order=True)
            .agg(pl.all().last())
            .sort("ticker")
            .to_dicts()
        )
        price_counts = dict(
            window.group_by("ticker").agg(pl.col("date").count().alias("count")).iter_rows()
        )
        non_positive_eps_history = dict(
            window.group_by("ticker")
            .agg(
                (pl.col("eps").filter(pl.col("eps") <= 0).count() > 0).alias(
                    "non_positive_eps_history"
                )
            )
            .iter_rows()
        )
        for latest in latest_rows:
            latest["non_positive_eps_history"] = non_positive_eps_history.get(
                latest["ticker"], False
            )
            latest["metadata_scale_mismatch"] = _metadata_scale_mismatch(latest)
        monthly = {metric: _monthly_samples(window, metric) for metric in METRICS}
        monthly_by_ticker = {
            metric: samples.partition_by("ticker", as_dict=True)
            for metric, samples in monthly.items()
        }
        empty_monthly = {metric: samples.head(0) for metric, samples in monthly.items()}

        rows = [
            self._build_row(
                latest=latest,
                metric=metric,
                sample=monthly_by_ticker[metric].get((latest["ticker"],), empty_monthly[metric]),
                as_of=resolved_as_of,
                price_observation_count=price_counts.get(latest["ticker"], 0),
                override=curated.get(latest["ticker"], {}).get(metric),
                good_quantile=(pe_good_quantile if metric == "pe_ratio" else fcf_good_quantile),
                fair_quantile=(pe_fair_quantile if metric == "pe_ratio" else fcf_fair_quantile),
                elevated_quantile=(
                    pe_elevated_quantile if metric == "pe_ratio" else fcf_elevated_quantile
                ),
            )
            for latest in latest_rows
            for metric in METRICS
        ]
        return pl.DataFrame(rows, schema=BASELINE_SCHEMA).sort(["ticker", "metric"])

    def _build_row(
        self,
        latest: dict[str, Any],
        metric: Metric,
        sample: pl.DataFrame,
        as_of: date,
        price_observation_count: int,
        override: CuratedAnchor | None,
        good_quantile: float,
        fair_quantile: float,
        elevated_quantile: float,
    ) -> dict[str, Any]:
        value_column = metric
        report_column = "metric_date" if metric == "pe_ratio" else "fcf_metric_date"
        source_column = "valuation_source" if metric == "pe_ratio" else "fcf_source"
        currency_column = "eps_currency" if metric == "pe_ratio" else "fcf_currency"

        price_date = _as_date(latest.get("date"))
        report_date = _as_date(latest.get(report_column))
        raw_current = latest.get(value_column)
        current_value = _finite_float(raw_current)
        current_lag = _days_between(price_date, report_date)
        currency_status = _metric_currency_status(latest, metric)
        current_source = latest.get(source_column) or "N/A"
        close = _finite_float(latest.get("close"))
        shares = _finite_float(latest.get("fcf_shares"))
        scale_mismatch = bool(latest.get("metadata_scale_mismatch", False))

        stats = _sample_stats(sample, value_column, report_column)
        model_good, model_fair, model_elevated = _model_anchors(
            sample, value_column, good_quantile, fair_quantile, elevated_quantile
        )
        model_reliable = _model_is_reliable(stats, model_good, model_fair, model_elevated)
        curated_active = override is not None and as_of <= override.expiry_date
        active_good = override.good if curated_active and override else model_good
        active_fair = override.fair if curated_active and override else model_fair
        active_elevated: float | None
        if curated_active and override:
            active_elevated = (
                override.fair * CURATED_ELEVATED_BUFFER
                if metric == "pe_ratio"
                else override.fair / CURATED_ELEVATED_BUFFER
            )
        else:
            active_elevated = model_elevated
        anchor_source = (
            "curated" if curated_active else "model" if model_good is not None else "none"
        )

        flags = _diagnostic_flags(
            latest=latest,
            sample=sample,
            metric=metric,
            stats=stats,
            as_of=as_of,
            price_date=price_date,
            report_date=report_date,
            current_lag=current_lag,
            raw_current=raw_current,
            current_value=current_value,
            currency_status=currency_status,
            current_source=current_source,
            price_observation_count=price_observation_count,
            model_reliable=model_reliable,
            model_good=model_good,
            model_fair=model_fair,
            model_elevated=model_elevated,
            curated_active=curated_active,
            active_good=active_good,
            active_fair=active_fair,
        )
        current_eligible = _current_is_eligible(
            metric=metric,
            as_of=as_of,
            price_date=price_date,
            report_date=report_date,
            current_lag=current_lag,
            current_value=current_value,
            current_source=current_source,
            currency_status=currency_status,
            close=close,
            shares=shares,
            scale_mismatch=scale_mismatch,
        )
        status = _classify(
            metric=metric,
            current_value=current_value,
            good=active_good,
            fair=active_fair,
            elevated=active_elevated,
            current_eligible=current_eligible,
            anchor_source=anchor_source,
            model_reliable=model_reliable,
        )

        return {
            "ticker": latest["ticker"],
            "metric": metric,
            "as_of_date": as_of,
            "price_date": price_date,
            "price_currency": latest.get("currency"),
            "current_value": current_value,
            "current_report_date": report_date,
            "current_source": current_source,
            "current_data_lag_days": current_lag,
            "current_currency": latest.get(currency_column),
            "metadata_scale_mismatch": scale_mismatch,
            **stats,
            "model_good": model_good,
            "model_fair": model_fair,
            "model_reliable": model_reliable,
            "curated_good": override.good if override else None,
            "curated_fair": override.fair if override else None,
            "curated_rationale": override.rationale if override else None,
            "curated_review_date": override.review_date if override else None,
            "curated_expiry_date": override.expiry_date if override else None,
            "curated_active": curated_active,
            "good": active_good,
            "fair": active_fair,
            "anchor_source": anchor_source,
            "current_eligible": current_eligible,
            "status": status,
            "diagnostic_flags": flags,
        }


def _metric_currency_status(latest: Mapping[str, Any], metric: Metric) -> str:
    consolidated = latest.get("valuation_currency_status")
    if consolidated == "mismatch":
        return "mismatch"
    if consolidated not in {"comparable", "unknown"}:
        return "unknown"
    price_currency = latest.get("currency")
    fundamental_currency = latest.get("eps_currency" if metric == "pe_ratio" else "fcf_currency")
    if price_currency is None or fundamental_currency is None:
        return "unknown"
    return "comparable" if price_currency == fundamental_currency else "mismatch"


def _monthly_samples(prices: pl.DataFrame, metric: Metric) -> pl.DataFrame:
    report_column = "metric_date" if metric == "pe_ratio" else "fcf_metric_date"
    currency_column = "eps_currency" if metric == "pe_ratio" else "fcf_currency"
    comparable_currency = (
        pl.col("valuation_currency_status").is_in(["comparable", "unknown"])
        & pl.col("currency").is_not_null()
        & pl.col(currency_column).is_not_null()
        & (pl.col("currency") == pl.col(currency_column))
    )
    valid = (
        pl.col(metric).is_not_null()
        & pl.col(metric).is_finite()
        & (pl.col("close") > 0)
        & pl.col("close").is_finite()
        & pl.col(report_column).is_not_null()
        & comparable_currency
    )
    if metric == "pe_ratio":
        valid &= pl.col(metric) > 0
    else:
        valid &= (pl.col("fcf_shares") > 0) & pl.col("fcf_shares").is_finite()

    return (
        prices.filter(valid)
        .with_columns(pl.col("date").dt.truncate("1mo").alias("_month"))
        .sort(["ticker", "date"])
        .group_by(["ticker", "_month"], maintain_order=True)
        .agg(pl.all().last())
        .sort(["ticker", "date"])
    )


def _sample_stats(sample: pl.DataFrame, value_column: str, report_column: str) -> dict[str, Any]:
    if sample.is_empty():
        return {
            "p20": None,
            "p35": None,
            "p50": None,
            "p65": None,
            "p80": None,
            "observation_count": 0,
            "first_observation_date": None,
            "last_observation_date": None,
            "report_count": 0,
        }

    values = sample.select(
        *[
            pl.col(value_column).quantile(q, interpolation="linear").alias(f"p{int(q * 100)}")
            for q in (0.2, 0.35, 0.5, 0.65, 0.8)
        ],
        pl.col(value_column).count().alias("observation_count"),
        pl.col("date").min().alias("first_observation_date"),
        pl.col("date").max().alias("last_observation_date"),
        pl.col(report_column).n_unique().alias("report_count"),
    ).row(0, named=True)
    return dict(values)


def _model_anchors(
    sample: pl.DataFrame,
    value_column: str,
    good_quantile: float,
    fair_quantile: float,
    elevated_quantile: float,
) -> tuple[float | None, float | None, float | None]:
    if sample.is_empty():
        return None, None, None
    anchors = sample.select(
        pl.col(value_column).quantile(good_quantile, interpolation="linear").alias("good"),
        pl.col(value_column).quantile(fair_quantile, interpolation="linear").alias("fair"),
        pl.col(value_column).quantile(elevated_quantile, interpolation="linear").alias("elevated"),
    ).row(0, named=True)
    return (
        _finite_float(anchors["good"]),
        _finite_float(anchors["fair"]),
        _finite_float(anchors["elevated"]),
    )


def _model_is_reliable(
    stats: Mapping[str, Any],
    good: float | None,
    fair: float | None,
    elevated: float | None,
) -> bool:
    if (
        good is None
        or fair is None
        or elevated is None
        or _tied(good, fair)
        or _tied(fair, elevated)
        or _tied(stats["p20"], stats["p80"])
    ):
        return False
    return (
        int(stats["observation_count"]) >= MIN_MONTHLY_OBSERVATIONS
        and int(stats["report_count"]) >= MIN_REPORT_COUNT
    )


def _diagnostic_flags(
    *,
    latest: Mapping[str, Any],
    sample: pl.DataFrame,
    metric: Metric,
    stats: Mapping[str, Any],
    as_of: date,
    price_date: date | None,
    report_date: date | None,
    current_lag: int | None,
    raw_current: Any,
    current_value: float | None,
    currency_status: str,
    current_source: str,
    price_observation_count: int,
    model_reliable: bool,
    model_good: float | None,
    model_fair: float | None,
    model_elevated: float | None,
    curated_active: bool,
    active_good: float | None,
    active_fair: float | None,
) -> list[str]:
    flags: list[str] = []
    if price_observation_count < MIN_PRICE_OBSERVATIONS:
        flags.append("sparse_price_history")
    if stats["observation_count"] < MIN_MONTHLY_OBSERVATIONS:
        flags.append("sparse_baseline")
    if stats["report_count"] < MIN_REPORT_COUNT:
        flags.append("sparse_report_history")
    if (
        not model_reliable
        and model_good is not None
        and (
            _tied(model_good, model_fair)
            or _tied(model_fair, model_elevated)
            or _tied(stats["p20"], stats["p80"])
        )
    ):
        flags.append("tied_baseline")
    if metric == "fcf_yield" and any(
        value is not None and value <= 0 for value in (model_good, model_fair, model_elevated)
    ):
        flags.append("non_positive_model_anchors")
    if price_date is None or (as_of - price_date).days > MAX_PRICE_AGE_DAYS:
        flags.append("stale_price")
    max_fundamental_age = _max_fundamental_age_days(current_source)
    if report_date is None or max_fundamental_age is None:
        flags.append("missing_fundamentals")
    elif current_lag is None or current_lag < 0:
        flags.append("invalid_fundamental_date")
    elif current_lag > max_fundamental_age:
        flags.append("stale_fundamentals")
    if currency_status == "mismatch":
        flags.append("currency_mismatch")
    elif currency_status != "comparable":
        flags.append("currency_unknown")
    if latest.get("metadata_scale_mismatch", False):
        flags.append("metadata_scale_mismatch")
    if metric == "pe_ratio" and latest.get("non_positive_eps_history", False):
        flags.append("non_positive_eps_history")
    if raw_current is not None and current_value is None:
        flags.append("nonfinite_current_metric")
    elif current_value is None:
        flags.append("missing_current_metric")
    elif current_value <= 0:
        flags.append("non_positive_pe" if metric == "pe_ratio" else "non_positive_fcf_yield")
    if metric == "fcf_yield":
        if current_source == "Annual":
            flags.append("annual_fcf_fallback")
        if not sample.is_empty():
            sample_sources = set(sample["fcf_source"].drop_nulls().unique().to_list())
            if {"Annual", "TTM"}.issubset(sample_sources):
                flags.append("mixed_fcf_source_history")
    if curated_active and active_good is not None and _tied(active_good, active_fair):
        flags.append("tied_curated_anchors")
    if metric == "pe_ratio":
        flags.extend(_pe_diagnostics(latest, sample))
    return list(dict.fromkeys(flags))


def _pe_diagnostics(latest: Mapping[str, Any], sample: pl.DataFrame) -> list[str]:
    flags: list[str] = []
    current_eps = _finite_float(latest.get("eps"))
    if current_eps is not None and current_eps <= 0:
        flags.append("non_positive_eps")
    elif current_eps is not None and not sample.is_empty():
        historical_median = sample.select(pl.col("eps").filter(pl.col("eps") > 0).median()).item()
        if (
            historical_median is not None
            and math.isfinite(historical_median)
            and historical_median > 0
            and current_eps < DEPRESSED_EPS_RATIO * historical_median
        ):
            flags.append("depressed_eps")

    recent = sample.sort("date").tail(EXTREME_PE_MONTHS)["pe_ratio"].to_list()
    if len(recent) == EXTREME_PE_MONTHS and all(
        value is not None and value > EXTREME_PE_THRESHOLD for value in recent
    ):
        flags.append("sustained_extreme_pe")
    return flags


def _metadata_scale_mismatch(latest: Mapping[str, Any]) -> bool:
    calculated_pe = _finite_float(latest.get("pe_ratio"))
    metadata_pe = _finite_float(latest.get("metadata_trailing_pe"))
    calculated_eps = _finite_float(latest.get("eps"))
    metadata_eps = _finite_float(latest.get("metadata_trailing_eps"))
    if (
        calculated_pe is None
        or metadata_pe is None
        or calculated_eps is None
        or metadata_eps is None
        or calculated_pe <= 0
        or metadata_pe <= 0
        or calculated_eps <= 0
        or metadata_eps <= 0
    ):
        return False

    pe_log_ratio = math.log(calculated_pe / metadata_pe)
    eps_log_ratio = math.log(calculated_eps / metadata_eps)
    return (
        abs(pe_log_ratio) > math.log(3)
        and abs(eps_log_ratio) > math.log(3)
        and abs(pe_log_ratio + eps_log_ratio) <= 0.25
    )


def _current_is_eligible(
    *,
    metric: Metric,
    as_of: date,
    price_date: date | None,
    report_date: date | None,
    current_lag: int | None,
    current_value: float | None,
    current_source: str,
    currency_status: str,
    close: float | None,
    shares: float | None,
    scale_mismatch: bool,
) -> bool:
    max_fundamental_age = _max_fundamental_age_days(current_source)
    if (
        scale_mismatch
        or max_fundamental_age is None
        or price_date is None
        or report_date is None
        or current_lag is None
        or current_value is None
        or current_value <= 0
        or close is None
        or close <= 0
        or currency_status != "comparable"
        or not 0 <= current_lag <= max_fundamental_age
        or (as_of - price_date).days > MAX_PRICE_AGE_DAYS
    ):
        return False
    return metric == "pe_ratio" or (shares is not None and shares > 0)


def _classify(
    *,
    metric: Metric,
    current_value: float | None,
    good: float | None,
    fair: float | None,
    elevated: float | None,
    current_eligible: bool,
    anchor_source: str,
    model_reliable: bool,
) -> ValuationStatus:
    if (
        not current_eligible
        or current_value is None
        or good is None
        or fair is None
        or elevated is None
        or good <= 0
        or fair <= 0
        or elevated <= 0
        or _tied(good, fair)
        or _tied(good, elevated)
        or _tied(fair, elevated)
        or (anchor_source == "model" and not model_reliable)
        or (metric == "pe_ratio" and (good > fair or fair > elevated))
        or (metric == "fcf_yield" and (good < fair or fair < elevated))
    ):
        return "neutral"
    if metric == "pe_ratio":
        if current_value <= good:
            return "good"
        if current_value <= fair:
            return "fair"
        if current_value <= elevated:
            return "elevated"
        return "outside"
    if current_value >= good:
        return "good"
    if current_value >= fair:
        return "fair"
    if current_value >= elevated:
        return "elevated"
    return "outside"


def _years_before(value: date, years: int) -> date:
    try:
        return value.replace(year=value.year - years)
    except ValueError:
        return value.replace(year=value.year - years, day=28)


def _as_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return None


def _finite_float(value: Any) -> float | None:
    if not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return float(value)


def _days_between(later: date | None, earlier: date | None) -> int | None:
    if later is None or earlier is None:
        return None
    return (later - earlier).days


def _tied(first: Any, second: Any) -> bool:
    left, right = _finite_float(first), _finite_float(second)
    return (
        left is not None
        and right is not None
        and math.isclose(left, right, rel_tol=1e-12, abs_tol=1e-12)
    )
