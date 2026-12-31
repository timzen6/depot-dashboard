"""Validated Git-tracked annual reports used to backfill provider history.

Each `<TICKER>.json` file contains a `reports` list. Every report requires the thirteen
canonical primitives (null means not reported), `verified`, `report_date`, and `currency`;
`available_from` is optional publication metadata. Unknown fields fail validation.
"""

import re
from collections.abc import Collection, Mapping
from datetime import date
from pathlib import Path

import polars as pl
from loguru import logger
from polars.datatypes import DataTypeClass
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from src.core.file_manager import write_json_atomic

CURATED_PRIMITIVES = (
    "revenue",
    "ebit",
    "net_income",
    "operating_cash_flow",
    "capital_expenditure",
    "cash_dividends_paid",
    "repurchase_of_capital_stock",
    "diluted_average_shares",
    "total_assets",
    "total_current_liabilities",
    "total_equity",
    "total_debt",
    "cash_and_equivalents",
)

FileStamp = tuple[str, int, int]
CuratedFileStamp = tuple[FileStamp, ...]


def normalize_ticker(ticker: str) -> str:
    """Return an upper-case ticker that is safe to use as one filename component."""
    normalized = ticker.strip().upper()
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9.-]*", normalized):
        raise ValueError(f"Invalid ticker: {ticker!r}")
    return normalized


class CuratedAnnualReport(BaseModel):
    """One raw annual report; required nullable primitives distinguish gaps from zero."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    report_date: date
    currency: str = Field(min_length=1)
    verified: bool
    available_from: date | None = None

    revenue: float | None
    ebit: float | None
    net_income: float | None
    operating_cash_flow: float | None
    capital_expenditure: float | None
    cash_dividends_paid: float | None
    repurchase_of_capital_stock: float | None
    diluted_average_shares: float | None
    total_assets: float | None
    total_current_liabilities: float | None
    total_equity: float | None
    total_debt: float | None
    cash_and_equivalents: float | None

    @field_validator("currency")
    @classmethod
    def strip_currency(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("currency must not be blank")
        return value

    def require_same_currency(self, ticker: str, incoming: "CuratedAnnualReport") -> None:
        if self.currency.upper() != incoming.currency.upper():
            raise ValueError(
                f"[{ticker} FY{self.report_date.year}] "
                f"cannot merge {self.currency} and {incoming.currency} reports"
            )

    def merge_extracted(
        self, ticker: str, incoming: "CuratedAnnualReport", *, overwrite: bool
    ) -> "CuratedAnnualReport":
        """Apply field changes against the original verification state for this year."""
        self.require_same_currency(ticker, incoming)
        context = f"[{ticker} FY{self.report_date.year}]"
        updates = {}
        for field in CURATED_PRIMITIVES:
            old, new = getattr(self, field), getattr(incoming, field)
            if new is None or new == old:
                continue
            if self.verified and old is not None and not overwrite:
                logger.warning(
                    "{} {}: keeping verified {} vs extracted {} (pass --overwrite to replace)",
                    context,
                    field,
                    old,
                    new,
                )
                continue
            if old is not None:
                logger.warning("{} {}: replacing {} -> {}", context, field, old, new)
            elif self.verified:
                logger.warning("{} {}: backfilling {} (verification reset)", context, field, new)
            updates[field] = new
        return self.model_copy(
            update={
                **updates,
                "verified": self.verified and not updates,
                "available_from": self.available_from or incoming.available_from,
            }
        )


class CuratedAnnualFile(BaseModel):
    """Contents of one ticker file, with ticker identity supplied by its filename."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    reports: list[CuratedAnnualReport]

    @model_validator(mode="after")
    def unique_report_dates(self) -> "CuratedAnnualFile":
        dates = [report.report_date for report in self.reports]
        if len(dates) != len(set(dates)):
            raise ValueError("report_date values must be unique within a ticker file")
        return self

    def merge_extracted(
        self, ticker: str, incoming: Mapping[int, CuratedAnnualReport], *, overwrite: bool
    ) -> "CuratedAnnualFile":
        """Preserve ledger dates, preferring an exact match if a year has multiple periods."""
        ledger = {report.report_date: report for report in self.reports}
        for year, report in incoming.items():
            day = report.report_date
            if day not in ledger:
                dates = [existing for existing in ledger if existing.year == year]
                if len(dates) > 1:
                    raise ValueError(f"[{ticker} FY{year}] evidence matches multiple ledger dates")
                day = next(iter(dates), day)
            prior = ledger.get(day)
            ledger[day] = (
                prior.merge_extracted(ticker, report, overwrite=overwrite) if prior else report
            )
        return CuratedAnnualFile(reports=[ledger[day] for day in sorted(ledger)])


def load_curated_file(path: Path) -> CuratedAnnualFile:
    """Load one ticker file, treating a missing file as an empty collection."""
    if not path.exists():
        return CuratedAnnualFile(reports=[])
    return CuratedAnnualFile.model_validate_json(path.read_text(encoding="utf-8"))


def write_curated_file(path: Path, curated_file: CuratedAnnualFile) -> None:
    write_json_atomic(path, curated_file.model_dump(mode="json"))


def promote_curated_reports(path: Path, years: Collection[int] | None = None) -> list[int]:
    current = load_curated_file(path)
    selected = [
        report for report in current.reports if years is None or report.report_date.year in years
    ]
    if not selected:
        raise ValueError("No curated reports match the requested fiscal years")
    dates = {report.report_date for report in selected if not report.verified}
    if dates:
        write_curated_file(
            path,
            CuratedAnnualFile(
                reports=[
                    report.model_copy(update={"verified": True})
                    if report.report_date in dates
                    else report
                    for report in current.reports
                ]
            ),
        )
    return sorted({day.year for day in dates})


CURATED_ANNUAL_SCHEMA: dict[str, DataTypeClass] = {
    "ticker": pl.Utf8,
    "report_date": pl.Date,
    "period_type": pl.Utf8,
    "currency": pl.Utf8,
    "available_from": pl.Date,
    "verified": pl.Boolean,
    **dict.fromkeys(CURATED_PRIMITIVES, pl.Float64),
}


def curated_reports_frame(ticker: str, reports: list[CuratedAnnualReport]) -> pl.DataFrame:
    records = [
        {
            "ticker": ticker,
            "period_type": "annual",
            **report.model_dump(),
        }
        for report in reports
    ]
    return pl.DataFrame(records, schema=CURATED_ANNUAL_SCHEMA)


def load_curated_annual(directory: Path) -> pl.DataFrame:
    """Read and validate every ticker JSON file without writing to the data store."""
    if not directory.exists():
        return pl.DataFrame(schema=CURATED_ANNUAL_SCHEMA)

    frames: list[pl.DataFrame] = []
    for path in sorted(directory.glob("*.json")):
        curated_file = load_curated_file(path)
        frames.append(curated_reports_frame(normalize_ticker(path.stem), curated_file.reports))
    if not frames:
        return pl.DataFrame(schema=CURATED_ANNUAL_SCHEMA)
    return pl.concat(frames, how="vertical")


def curated_file_stamp(directory: Path) -> CuratedFileStamp:
    """Fingerprint names, mtimes, and sizes so additions, edits, and deletions invalidate caches."""
    if not directory.exists():
        return ()
    stamps: list[FileStamp] = []
    for path in sorted(directory.glob("*.json")):
        stat = path.stat()
        stamps.append((str(path), stat.st_mtime_ns, stat.st_size))
    return tuple(stamps)
