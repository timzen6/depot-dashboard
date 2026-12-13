"""Issue #42 — Schema validation tests.

Ensures the Pydantic models in `src/core/domain_models.py` act as the strict
anti-corruption layer of the ETL process, and that the final Parquet schema
is validated against the expected types before saving.
"""

from datetime import date
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
from pydantic import ValidationError

from src.core.domain_models import (
    FINANCIAL_REPORT_SCHEMA,
    STOCK_PRICE_SCHEMA,
    FinancialReport,
    ReportType,
)
from src.core.file_manager import ParquetStorage, validate_schema
from src.core.mapper import map_fundamentals_to_domain, map_prices_to_df

# ---------------------------------------------------------------------------
# Pydantic domain models as strict validation layer
# ---------------------------------------------------------------------------


def test_financial_report_rejects_invalid_types() -> None:
    with pytest.raises(ValidationError):
        FinancialReport(
            ticker="TEST",
            report_date=date(2025, 12, 31),
            period_type="monthly",  # type: ignore[arg-type]  # not a valid ReportType
        )
    with pytest.raises(ValidationError):
        FinancialReport(
            ticker="TEST",
            report_date=date(2025, 12, 31),
            period_type=ReportType.ANNUAL,
            revenue="not-a-number",  # type: ignore[arg-type]
        )


def test_map_fundamentals_to_domain_returns_domain_models() -> None:
    # yfinance layout: metrics as rows, report dates as columns
    pdf = pd.DataFrame(
        {
            pd.Timestamp("2025-12-31"): {
                "Total Revenue": 100.0,
                "EBIT": 20.0,
                "Net Income": 15.0,
                "Total Assets": 200.0,
                "Total Equity": 80.0,
            },
            pd.Timestamp("2025-09-30"): {
                "Total Revenue": 90.0,
                "Net Income": 12.0,
            },
        }
    )
    reports = map_fundamentals_to_domain(pdf, "TEST", ReportType.QUARTERLY, "USD")
    assert len(reports) == 2
    assert all(isinstance(report, FinancialReport) for report in reports)
    assert reports[0].revenue == 100.0
    assert reports[0].ebit == 20.0


def test_financial_report_dump_matches_report_schema() -> None:
    # The ETL converts domain models via model_dump(); after casting, the resulting
    # DataFrame must match the schema derived from the Pydantic model exactly.
    report = FinancialReport(
        ticker="TEST",
        report_date=date(2025, 12, 31),
        period_type=ReportType.QUARTERLY,
        revenue=100.0,
        ebit=20.0,
        total_assets=200.0,
    )
    df = pl.DataFrame([report.model_dump()]).cast(FINANCIAL_REPORT_SCHEMA)
    assert dict(df.schema) == dict(FINANCIAL_REPORT_SCHEMA)


def test_map_prices_to_df_matches_price_schema() -> None:
    pdf = pd.DataFrame(
        [[25.0, 26.0, 24.0, 25.0, 25.0, 1000, 0.0, 0.0]],
        index=pd.DatetimeIndex([pd.Timestamp("2026-01-02")], name="Date"),
        columns=pd.MultiIndex.from_product(
            [
                [
                    "Open",
                    "High",
                    "Low",
                    "Close",
                    "Adj Close",
                    "Volume",
                    "Dividends",
                    "Stock Splits",
                ],
                ["TEST"],
            ]
        ),
    )
    df = map_prices_to_df(pdf, "TEST", "USD")
    validate_schema(df, STOCK_PRICE_SCHEMA)


# ---------------------------------------------------------------------------
# Parquet schema validation before saving
# ---------------------------------------------------------------------------


def make_price_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "ticker": ["TEST"],
            "date": [date(2026, 1, 2)],
            "currency": ["USD"],
            "open": [25.0],
            "high": [26.0],
            "low": [24.0],
            "close": [25.0],
            "adj_close": [25.0],
            "volume": [1000],
            "dividend": [0.0],
            "stock_splits": [0.0],
        }
    )


def test_atomic_write_with_valid_schema_succeeds(tmp_path: Path) -> None:
    storage = ParquetStorage(tmp_path)
    storage.atomic_write(make_price_df(), "prices_TEST", expected_schema=STOCK_PRICE_SCHEMA)
    df = storage.read("prices_TEST")
    assert dict(df.schema) == dict(STOCK_PRICE_SCHEMA)


def test_atomic_write_rejects_wrong_dtype(tmp_path: Path) -> None:
    storage = ParquetStorage(tmp_path)
    df = make_price_df().with_columns(pl.col("volume").cast(pl.Float64))
    with pytest.raises(ValueError, match="volume"):
        storage.atomic_write(df, "prices_TEST", expected_schema=STOCK_PRICE_SCHEMA)
    # Nothing must be written on validation failure
    assert not (tmp_path / "prices_TEST.parquet").exists()
    assert not (tmp_path / "prices_TEST.parquet.tmp").exists()


def test_atomic_write_rejects_missing_column(tmp_path: Path) -> None:
    storage = ParquetStorage(tmp_path)
    df = make_price_df().drop("adj_close")
    with pytest.raises(ValueError, match="adj_close"):
        storage.atomic_write(df, "prices_TEST", expected_schema=STOCK_PRICE_SCHEMA)
    assert not (tmp_path / "prices_TEST.parquet").exists()


def test_atomic_write_allows_extra_columns(tmp_path: Path) -> None:
    # Merged price data carries an extra `is_outdated` flag column
    storage = ParquetStorage(tmp_path)
    df = make_price_df().with_columns(pl.lit(False).alias("is_outdated"))
    storage.atomic_write(df, "prices_TEST", expected_schema=STOCK_PRICE_SCHEMA)
    assert storage.read("prices_TEST").height == 1


def test_atomic_update_validates_fundamentals_schema(tmp_path: Path) -> None:
    storage = ParquetStorage(tmp_path, subdirectories=["quarterly"])
    report = FinancialReport(
        ticker="TEST",
        report_date=date(2025, 12, 31),
        period_type=ReportType.QUARTERLY,
        revenue=100.0,
        ebit=20.0,
        total_assets=200.0,
        total_equity=80.0,
    )
    df = pl.DataFrame([report.model_dump()]).cast(FINANCIAL_REPORT_SCHEMA)
    storage.atomic_update(
        df,
        "quarterly/fundamentals_TEST",
        unique_keys=["ticker", "report_date", "period_type"],
        expected_schema=FINANCIAL_REPORT_SCHEMA,
    )
    back = storage.read("quarterly/fundamentals_TEST")
    for col, dtype in FINANCIAL_REPORT_SCHEMA.items():
        assert back.schema[col] == dtype


def test_atomic_update_rejects_invalid_fundamentals(tmp_path: Path) -> None:
    storage = ParquetStorage(tmp_path, subdirectories=["quarterly"])
    df = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "report_date": date(2025, 12, 31),
                "period_type": "quarterly",
                "revenue": "oops",
            }
        ]
    )
    with pytest.raises(ValueError):
        storage.atomic_update(
            df,
            "quarterly/fundamentals_TEST",
            unique_keys=["ticker", "report_date", "period_type"],
            expected_schema=FINANCIAL_REPORT_SCHEMA,
        )
    assert not (tmp_path / "quarterly" / "fundamentals_TEST.parquet").exists()
