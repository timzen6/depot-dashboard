"""Offline Bronze contracts for sliced PDFs and extracted cells.

Validate accounting rules before persisting evidence so the ledger only merges
normalized reports.
"""

import re
from collections.abc import Iterator
from datetime import date
from math import isfinite
from pathlib import Path
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from src.core.curated_models import CURATED_PRIMITIVES, CuratedAnnualReport, normalize_ticker

ReportKind = Literal["annual_report", "multi_year_summary"]
OUTFLOWS = {"capital_expenditure", "cash_dividends_paid", "repurchase_of_capital_stock"}
UNSIGNED_MAGNITUDES = {
    "total_assets",
    "total_current_liabilities",
    "total_debt",
    "cash_and_equivalents",
    "diluted_average_shares",
}
NON_CONTROLLING = r"\b(non[- ]controlling|minority interests?|nci)\b"
EXCLUDED_LABELS = {
    "ebit": r"\b(core|adjusted|underlying|non[- ]gaap)\b",
    "net_income": NON_CONTROLLING,
    "cash_dividends_paid": NON_CONTROLLING,
    "capital_expenditure": r"\bacquisition",
    "total_debt": r"\bnet[-\s]+debt\b",
}


def normalize_currency(value: str) -> str:
    normalized = value.strip().upper()
    if not normalized:
        raise ValueError("currency must not be blank")
    return normalized


class EvidenceCell(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    raw_label: str = Field(min_length=1)
    reported_number: float = Field(ge=0)
    table_sign: Literal[-1, 1]
    original_page: int = Field(gt=0)
    column_currency: str = Field(min_length=1)
    unit_multiplier_override: float | None = Field(gt=0)

    @field_validator("column_currency")
    @classmethod
    def normalize_column_currency(cls, value: str) -> str:
        return normalize_currency(value)


class ReportExtraction(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    report_date: date = Field(
        description="Fiscal period end date in strict YYYY-MM-DD format, e.g. 2021-12-31."
    )
    currency: str = Field(min_length=1)
    unit_multiplier: float = Field(gt=0)
    revenue: EvidenceCell | None
    ebit: EvidenceCell | None
    net_income: EvidenceCell | None
    operating_cash_flow: EvidenceCell | None
    capital_expenditure: list[EvidenceCell] | None = Field(min_length=1, max_length=3)
    cash_dividends_paid: EvidenceCell | None
    repurchase_of_capital_stock: EvidenceCell | None
    diluted_average_shares: EvidenceCell | None
    total_assets: EvidenceCell | None
    total_current_liabilities: EvidenceCell | None
    total_equity: EvidenceCell | None
    total_debt: list[EvidenceCell] | None = Field(min_length=1, max_length=3)
    cash_and_equivalents: EvidenceCell | None

    @model_validator(mode="before")
    @classmethod
    def ignore_legacy_availability(cls, value: Any) -> Any:
        if isinstance(value, dict) and "available_from" in value:
            value = value.copy()
            del value["available_from"]
        return value

    @field_validator("currency")
    @classmethod
    def normalize_statement_currency(cls, value: str) -> str:
        return normalize_currency(value)

    def cells(self) -> Iterator[tuple[str, list[EvidenceCell]]]:
        for name in CURATED_PRIMITIVES:
            raw = getattr(self, name)
            yield name, raw if isinstance(raw, list) else ([raw] if raw is not None else [])

    def _total(self, name: str, cells: list[EvidenceCell]) -> float | None:
        if not cells:
            return None
        total = sum(
            cell.reported_number
            * (cell.unit_multiplier_override or self.unit_multiplier)
            * cell.table_sign
            for cell in cells
        )
        if name in UNSIGNED_MAGNITUDES and name != "total_debt":
            total = abs(total)
        return 0.0 if total == 0 else total

    @model_validator(mode="after")
    def validate_accounting(self) -> Self:
        for name, cells in self.cells():
            for cell in cells:
                label = cell.raw_label
                currencies = (
                    {self.currency, "SHARES"}
                    if name == "diluted_average_shares"
                    else {self.currency}
                )
                if cell.column_currency not in currencies:
                    raise ValueError(f"{name}: statement/column currency mismatch")
                if re.search(
                    r"\b(standalone|non[- ]consolidated|parent company only)\b", label, re.I
                ):
                    raise ValueError(f"{name}: standalone statement {label!r}")
                excluded = EXCLUDED_LABELS.get(name)
                if excluded and re.search(excluded, label, re.I):
                    raise ValueError(f"{name}: excluded line item {label!r}")
                if name == "total_debt" and cell.table_sign != 1:
                    raise ValueError(f"{name}: gross debt components must use table_sign=1")
            total = self._total(name, cells)
            if total is None:
                continue
            if not isfinite(total):
                raise ValueError(f"{name}: normalized total must be finite")
            if name in OUTFLOWS and total > 0:
                raise ValueError(f"{name}: outflow must be non-positive")
            if name == "total_debt" and total < 0:
                raise ValueError(f"{name}: gross debt must not be negative")
        return self

    def to_curated_report(self) -> CuratedAnnualReport:
        totals: dict[str, float | None] = {}
        for name, cells in self.cells():
            total = self._total(name, cells)
            if name in UNSIGNED_MAGNITUDES and name != "total_debt" and total is not None:
                total = abs(total)
            totals[name] = total
        return CuratedAnnualReport(
            report_date=self.report_date,
            currency=self.currency,
            verified=False,
            available_from=None,
            **totals,
        )


class ExtractionBatch(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    reports: list[ReportExtraction] = Field(min_length=1)

    @model_validator(mode="after")
    def unique_report_dates(self) -> Self:
        if len({report.report_date for report in self.reports}) != len(self.reports):
            raise ValueError("report_date values must be unique within an extraction batch")
        return self


class PageSelection(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    income_statement: list[int]
    balance_sheet: list[int]
    cash_flow: list[int]
    diluted_shares_note: list[int]
    multi_year_summary: list[int]


class SliceLink(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore")

    ticker: str
    fy: int
    kind: ReportKind
    slice_sha256: str
    page_map: dict[str, int]

    @field_validator("ticker")
    @classmethod
    def normalize_slice_ticker(cls, value: str) -> str:
        return normalize_ticker(value)


class SliceManifest(SliceLink):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    selection_source: Literal["llm", "manual"]
    source_pdf: str
    source_sha256: str
    page_roles: PageSelection


class EvidenceFile(SliceLink):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    profile: str
    model: str
    mode: Literal["text", "vision", "hybrid"]
    expected_currency: str
    extraction: ExtractionBatch

    @field_validator("expected_currency")
    @classmethod
    def normalize_expected_currency(cls, value: str) -> str:
        return normalize_currency(value)

    @model_validator(mode="after")
    def validate_slice_context(self) -> Self:
        pages = set(self.page_map.values())
        for report in self.extraction.reports:
            if report.currency != self.expected_currency:
                raise ValueError(
                    f"{report.report_date}: expected statement currency {self.expected_currency}, "
                    f"got {report.currency}"
                )
            for name, cells in report.cells():
                for cell in cells:
                    if cell.original_page not in pages:
                        raise ValueError(
                            f"{report.report_date} {name}: page {cell.original_page} "
                            "is outside the slice"
                        )
        return self

    def to_curated_reports(self) -> list[CuratedAnnualReport]:
        """Drop comparative stubs that identify neither revenue nor assets."""
        return [
            report.to_curated_report()
            for report in self.extraction.reports
            if report.revenue is not None or report.total_assets is not None
        ]

    @classmethod
    def load_linked(cls, path: Path) -> Self | None:
        """Ignore orphan evidence and reject artifacts linked to an older slice."""
        manifest_path = path.with_name(path.name.removesuffix(".evidence.json") + ".slice.json")
        if not manifest_path.exists():
            return None
        link = SliceLink.model_validate_json(manifest_path.read_text(encoding="utf-8"))
        evidence = cls.model_validate_json(path.read_text(encoding="utf-8"))
        if link.model_dump() != evidence.model_dump(include=set(SliceLink.model_fields)):
            raise ValueError(f"Stale evidence for {path}; rerun extract-report")
        return evidence
