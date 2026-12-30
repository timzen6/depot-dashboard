"""Read-only 20-year yfinance price, FX, and currency health audits.

Provider payloads are mapped at the ingestion boundary. Anomaly scans use Polars and never
modify the stored price or fundamentals ledgers.
"""

from datetime import date, timedelta

import polars as pl
from loguru import logger
from polars.datatypes import DataTypeClass

from src.core.domain_models import STOCK_PRICE_SCHEMA
from src.core.file_manager import validate_schema
from src.core.mapper import map_prices_to_df
from src.etl.extract import DataExtractor

AUDIT_HISTORY_YEARS = 20
MINIMUM_HISTORY_YEARS = 15
FX_MAX_GAP_DAYS = 7
MAX_STALE_DAYS = 7
PRICE_MAX_GAP_DAYS = 21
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


def _result_row(ticker: str, status: str, findings: str, **values: object) -> pl.DataFrame:
    row: dict[str, object] = dict.fromkeys(HISTORY_AUDIT_SCHEMA)
    row.update(ticker=ticker, status=status, rows=0, history_years=0.0, max_gap_days=0)
    row.update(findings=findings, **values)
    return pl.DataFrame([row], schema=HISTORY_AUDIT_SCHEMA)


def normalize_currency(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("Currency labels must be strings")
    value = value.strip()
    return ("GBp" if value == "GBp" else value.upper()) or None


def years_before(as_of: date, years: int) -> date:
    try:
        return as_of.replace(year=as_of.year - years)
    except ValueError:
        return as_of.replace(year=as_of.year - years, day=28)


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


def _ratio_findings(ordered: pl.DataFrame, ticker: str, quote_currency: str | None) -> list[str]:
    checks: list[tuple[str, pl.DataFrame]] = []
    if quote_currency in {"GBp", "GBP"} or ticker.endswith(".L"):
        ratio = pl.col("close_ratio")
        pence_spike = ratio.is_between(50, 200) | ratio.is_between(0.005, 0.02)
        checks.append(("gbp_100x_spike", ordered.filter(pence_spike.fill_null(False))))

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
    checks.append(("potential_unadjusted_split", split_cliffs))

    return [
        f"{code}: {rows.height} at "
        + ", ".join(
            f"{row_date} ({ratio:.4g}x)"
            for row_date, ratio in rows.select("date", "close_ratio").head(3).iter_rows()
        )
        for code, rows in checks
        if not rows.is_empty()
    ]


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


def audit_price_history(
    prices: pl.DataFrame,
    *,
    ticker: str,
    quote_currency: str | None,
    statement_currency: str | None,
    as_of: date,
) -> pl.DataFrame:
    """Return one schema-stable summary row, including for an empty price history."""
    findings = [
        f"{name}_currency_missing"
        for name, value in (("quote", quote_currency), ("statement", statement_currency))
        if value is None
    ]
    currencies = {quote_currency, statement_currency}
    if None not in currencies and len(currencies) > 1 and currencies != {"GBp", "GBP"}:
        findings.append(
            f"currency_mismatch: quote {quote_currency} vs statement {statement_currency}"
        )
    if prices.is_empty():
        validate_schema(prices, STOCK_PRICE_SCHEMA)
        findings.append("no_price_history")
        return _result_row(
            ticker,
            "REVIEW",
            "; ".join(findings),
            quote_currency=quote_currency,
            statement_currency=statement_currency,
        )

    ordered = _ordered_prices(prices)
    first_date = ordered.select(pl.col("date").min()).item()
    last_date = ordered.select(pl.col("date").max()).item()
    assert isinstance(first_date, date) and isinstance(last_date, date)
    history_years = (last_date - first_date).days / DAYS_PER_YEAR
    max_gap_days = int(ordered.select(pl.col("gap_days").max()).item() or 0)

    for years, code in (
        (MINIMUM_HISTORY_YEARS, "insufficient_history"),
        (AUDIT_HISTORY_YEARS, "partial_history"),
    ):
        start = years_before(last_date, years) + timedelta(days=HISTORY_TOLERANCE_DAYS)
        if first_date > start:
            findings.append(f"{code}: {history_years:.1f}Y below {years}Y")
            break
    stale_days = (as_of - last_date).days
    if stale_days > MAX_STALE_DAYS:
        findings.append(f"stale_history: last price is {stale_days}d old")
    elif stale_days < 0:
        findings.append(f"future_price_date: last price is {-stale_days}d ahead")
    if gap_finding := _gap_finding(ordered, ticker):
        findings.append(gap_finding)
    findings.extend(_ratio_findings(ordered, ticker, quote_currency))

    return _result_row(
        ticker,
        "REVIEW" if findings else "OK",
        "; ".join(findings),
        rows=ordered.height,
        first_date=first_date,
        last_date=last_date,
        history_years=history_years,
        max_gap_days=max_gap_days,
        quote_currency=quote_currency,
        statement_currency=statement_currency,
    )


def audit_history(
    tickers: list[str], *, extractor: DataExtractor | None = None, as_of: date | None = None
) -> pl.DataFrame:
    """Fetch independent provider histories and audit them without persistence."""
    extractor = extractor or DataExtractor()
    as_of = as_of or date.today()
    start_date = years_before(as_of, AUDIT_HISTORY_YEARS)
    rows: list[pl.DataFrame] = []
    for ticker in dict.fromkeys(tickers):
        try:
            info = extractor.get_full_ticker_info(ticker)
            quote_currency = normalize_currency(
                info.get("quote_currency") or info.get("currency") or info.get("quoteCurrency")
            )
            statement_currency = normalize_currency(
                info.get("statement_currency")
                or info.get("financialCurrency")
                or info.get("statementCurrency")
            )
            prices = map_prices_to_df(
                extractor.get_prices(ticker, start_date), ticker, quote_currency or "UNKNOWN"
            )
        except Exception as exc:
            logger.error(f"[{ticker}] History audit failed: {exc}")
            rows.append(_result_row(ticker, "ERROR", f"audit_error: {exc}"))
            continue
        rows.append(
            audit_price_history(
                prices,
                ticker=ticker,
                quote_currency=quote_currency,
                statement_currency=statement_currency,
                as_of=as_of,
            )
        )
    return pl.concat(rows, how="vertical") if rows else pl.DataFrame(schema=HISTORY_AUDIT_SCHEMA)
