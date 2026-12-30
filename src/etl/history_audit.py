"""Read-only 20-year yfinance price, FX, and currency health audits.

Provider payloads are validated and mapped at the ingestion boundary. Anomaly scans operate
on Polars frames and never modify the stored price or fundamentals ledgers.
"""

from datetime import date, timedelta
from typing import Any

import polars as pl
from loguru import logger
from polars.datatypes import DataTypeClass
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator

from src.core.domain_models import STOCK_PRICE_SCHEMA
from src.core.file_manager import validate_schema
from src.core.mapper import map_prices_to_df
from src.etl.extract import DataExtractor

AUDIT_HISTORY_YEARS = 20
MINIMUM_HISTORY_YEARS = 15
FX_MAX_GAP_DAYS = 7
MAX_STALE_DAYS = 7
PRICE_MAX_GAP_DAYS = 366
HISTORY_TOLERANCE_DAYS = 31
DAYS_PER_YEAR = 365.2425
SPLIT_RATIOS = (0.1, 0.2, 0.25, 1 / 3, 0.5, 2.0, 3.0, 4.0, 5.0, 10.0)

HISTORY_AUDIT_SCHEMA: dict[str, DataTypeClass] = {
    "ticker": pl.String,
    "status": pl.String,
    "rows": pl.Int64,
    "first_date": pl.Date,
    "last_date": pl.Date,
    "history_years": pl.Float64,
    "max_gap_days": pl.Int64,
    "quote_currency": pl.String,
    "statement_currency": pl.String,
    "findings": pl.String,
}


class AuditCurrencies(BaseModel):
    """Validate the independent quote and statement currency labels supplied by yfinance."""

    model_config = ConfigDict(extra="ignore")

    quote_currency: str | None = Field(
        default=None,
        validation_alias=AliasChoices("quote_currency", "currency", "quoteCurrency"),
    )
    statement_currency: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "statement_currency", "financialCurrency", "statementCurrency"
        ),
    )

    @field_validator("quote_currency", "statement_currency", mode="before")
    @classmethod
    def normalize_currency(cls, value: Any) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("Currency labels must be strings")
        value = value.strip()
        if not value:
            return None
        # Yahoo distinguishes pence quotes as `GBp`; most other labels are uppercase.
        return "GBp" if value == "GBp" else value.upper()


def years_before(as_of: date, years: int) -> date:
    """Return a calendar-year offset, including a valid leap-day fallback."""
    try:
        return as_of.replace(year=as_of.year - years)
    except ValueError:
        return as_of.replace(year=as_of.year - years, day=28)


def _error_row(ticker: str, message: str) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "ticker": ticker,
                "status": "ERROR",
                "rows": 0,
                "first_date": None,
                "last_date": None,
                "history_years": 0.0,
                "max_gap_days": 0,
                "quote_currency": None,
                "statement_currency": None,
                "findings": f"audit_error: {message}",
            }
        ],
        schema=HISTORY_AUDIT_SCHEMA,
    )


def _ordered_prices(prices: pl.DataFrame) -> pl.DataFrame:
    validate_schema(prices, STOCK_PRICE_SCHEMA)
    ordered = prices.sort("date").with_columns(
        pl.col("close").shift(1).alias("previous_close"),
        pl.col("date").shift(1).alias("previous_date"),
    )
    valid_ratio = (
        pl.col("previous_close").is_finite()
        & pl.col("close").is_finite()
        & (pl.col("previous_close") > 0)
        & (pl.col("close") > 0)
    ).fill_null(False)
    return ordered.with_columns(
        (pl.col("date") - pl.col("previous_date")).dt.total_days().alias("gap_days"),
        pl.when(valid_ratio)
        .then(pl.col("close") / pl.col("previous_close"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("close_ratio"),
    )


def _ratio_finding(anomalies: pl.DataFrame, code: str) -> str:
    if anomalies.is_empty():
        return ""
    examples = [
        f"{row_date} ({ratio:.4g}x)"
        for row_date, ratio in anomalies.select("date", "close_ratio").head(3).iter_rows()
    ]
    return f"{code}: {anomalies.height} at {', '.join(examples)}"


def _ratio_findings(ordered: pl.DataFrame, quote_currency: str | None) -> list[str]:
    findings: list[str] = []
    if quote_currency == "GBp":
        pence_spike = ((pl.col("close_ratio") >= 50) & (pl.col("close_ratio") <= 200)) | (
            (pl.col("close_ratio") >= 0.005) & (pl.col("close_ratio") <= 0.02)
        )
        anomalies = ordered.filter(pence_spike.fill_null(False))
        finding = _ratio_finding(anomalies, "gbp_100x_spike")
        if finding:
            findings.append(finding)

    split_ratio = pl.any_horizontal(
        [(pl.col("close_ratio") - ratio).abs() <= ratio * 0.03 for ratio in SPLIT_RATIOS]
    )
    action = pl.col("stock_splits").fill_null(0)
    inverse_action = pl.when(action != 0).then(1 / action).otherwise(pl.lit(None))
    unadjusted_action = (
        (action != 0)
        & inverse_action.is_not_null()
        & ((pl.col("close_ratio") - inverse_action).abs() <= inverse_action.abs() * 0.03)
    )
    split_cliffs = ordered.filter(
        pl.col("close_ratio").is_not_null()
        & (((action == 0) & split_ratio.fill_null(False)) | unadjusted_action.fill_null(False))
    )
    finding = _ratio_finding(split_cliffs, "potential_unadjusted_split")
    if finding:
        findings.append(finding)
    return findings


def _gap_finding(ordered: pl.DataFrame, ticker: str) -> str:
    is_fx = ticker.endswith("=X")
    threshold = FX_MAX_GAP_DAYS if is_fx else PRICE_MAX_GAP_DAYS
    gaps = ordered.filter(pl.col("gap_days") > threshold)
    if gaps.is_empty():
        return ""
    code = "fx_gap" if is_fx else "price_gap"
    examples = [
        f"{previous_date}..{row_date} ({gap_days}d)"
        for previous_date, row_date, gap_days in gaps.select("previous_date", "date", "gap_days")
        .head(3)
        .iter_rows()
    ]
    maximum = gaps.get_column("gap_days").max()
    assert isinstance(maximum, int)
    return f"{code}: {gaps.height} over {threshold}d; max {maximum}d at {', '.join(examples)}"


def _currency_findings(quote_currency: str | None, statement_currency: str | None) -> list[str]:
    findings: list[str] = []
    if quote_currency is None:
        findings.append("quote_currency_missing")
    if statement_currency is None:
        findings.append("statement_currency_missing")
    if (
        quote_currency is not None
        and statement_currency is not None
        and quote_currency != statement_currency
        and {quote_currency, statement_currency} != {"GBp", "GBP"}
    ):
        findings.append(
            f"currency_mismatch: quote {quote_currency} vs statement {statement_currency}"
        )
    return findings


def audit_price_history(
    prices: pl.DataFrame,
    *,
    ticker: str,
    quote_currency: str | None,
    statement_currency: str | None,
    as_of: date,
) -> pl.DataFrame:
    """Return one schema-stable summary row, including for an empty price history."""
    findings = _currency_findings(quote_currency, statement_currency)
    if prices.is_empty():
        validate_schema(prices, STOCK_PRICE_SCHEMA)
        findings.append("no_price_history")
        return pl.DataFrame(
            [
                {
                    "ticker": ticker,
                    "status": "REVIEW",
                    "rows": 0,
                    "first_date": None,
                    "last_date": None,
                    "history_years": 0.0,
                    "max_gap_days": 0,
                    "quote_currency": quote_currency,
                    "statement_currency": statement_currency,
                    "findings": "; ".join(findings),
                }
            ],
            schema=HISTORY_AUDIT_SCHEMA,
        )

    ordered = _ordered_prices(prices)
    first_date = ordered.select(pl.col("date").min()).item()
    last_date = ordered.select(pl.col("date").max()).item()
    assert isinstance(first_date, date) and isinstance(last_date, date)
    history_years = (last_date - first_date).days / DAYS_PER_YEAR
    max_gap_value = ordered.select(pl.col("gap_days").max()).item()
    max_gap_days = int(max_gap_value) if max_gap_value is not None else 0

    minimum_start = years_before(last_date, MINIMUM_HISTORY_YEARS) + timedelta(
        days=HISTORY_TOLERANCE_DAYS
    )
    target_start = years_before(last_date, AUDIT_HISTORY_YEARS) + timedelta(
        days=HISTORY_TOLERANCE_DAYS
    )
    if first_date > minimum_start:
        findings.append(
            f"insufficient_history: {history_years:.1f}Y below {MINIMUM_HISTORY_YEARS}Y minimum"
        )
    elif first_date > target_start:
        findings.append(
            f"partial_history: {history_years:.1f}Y below {AUDIT_HISTORY_YEARS}Y target"
        )
    stale_days = (as_of - last_date).days
    if stale_days > MAX_STALE_DAYS:
        findings.append(f"stale_history: last price is {stale_days}d old")
    elif stale_days < 0:
        findings.append(f"future_price_date: last price is {-stale_days}d ahead")
    gap_finding = _gap_finding(ordered, ticker)
    if gap_finding:
        findings.append(gap_finding)
    findings.extend(_ratio_findings(ordered, quote_currency))

    return pl.DataFrame(
        [
            {
                "ticker": ticker,
                "status": "REVIEW" if findings else "OK",
                "rows": ordered.height,
                "first_date": first_date,
                "last_date": last_date,
                "history_years": history_years,
                "max_gap_days": max_gap_days,
                "quote_currency": quote_currency,
                "statement_currency": statement_currency,
                "findings": "; ".join(findings),
            }
        ],
        schema=HISTORY_AUDIT_SCHEMA,
    )


class HistoryAuditor:
    """Fetch independent 20-year provider histories and audit them without persistence."""

    def __init__(self, extractor: DataExtractor | None = None) -> None:
        self.extractor = extractor or DataExtractor()

    def audit(self, tickers: list[str], *, as_of: date | None = None) -> pl.DataFrame:
        as_of = as_of or date.today()
        start_date = years_before(as_of, AUDIT_HISTORY_YEARS)
        rows = [self._audit_ticker(ticker, start_date, as_of) for ticker in dict.fromkeys(tickers)]
        if not rows:
            return pl.DataFrame(schema=HISTORY_AUDIT_SCHEMA)
        return pl.concat(rows, how="vertical")

    def _audit_ticker(self, ticker: str, start_date: date, as_of: date) -> pl.DataFrame:
        try:
            info = self.extractor.get_full_ticker_info(ticker)
            currencies = AuditCurrencies.model_validate(info)
            raw_prices = self.extractor.get_prices(ticker, start_date)
            prices = map_prices_to_df(
                raw_prices,
                ticker,
                currencies.quote_currency or "UNKNOWN",
            )
        except Exception as exc:
            logger.error(f"[{ticker}] History audit failed: {exc}")
            return _error_row(ticker, str(exc))
        return audit_price_history(
            prices,
            ticker=ticker,
            quote_currency=currencies.quote_currency,
            statement_currency=currencies.statement_currency,
            as_of=as_of,
        )
