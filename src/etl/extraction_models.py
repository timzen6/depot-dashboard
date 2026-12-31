"""Offline Bronze contracts for sliced PDFs and extracted cells.

Validate accounting rules before persisting evidence so the ledger only merges
normalized reports.
"""

import re
from collections.abc import Iterator
from datetime import date
from math import isfinite
from pathlib import Path
from typing import Annotated, Any, Literal, NamedTuple, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from src.core.curated_models import CuratedAnnualReport, normalize_ticker

ReportKind = Literal["annual_report", "multi_year_summary"]
SLICE_LINK_FIELDS = ("ticker", "fy", "kind", "slice_sha256", "page_map")
NON_CONTROLLING = r"\b(non[- ]controlling|minority interests?|nci)\b"
Ticker = Annotated[str, AfterValidator(normalize_ticker)]


class PrimitiveRule(NamedTuple):
    """Accounting guards applied to one primitive's extracted cells."""

    sign: Literal["signed", "outflow", "unsigned", "gross_debt"] = "signed"
    multi_row: bool = False
    allow_shares_unit: bool = False
    excluded_pattern: str | None = None


PRIMITIVE_RULES: dict[str, PrimitiveRule] = {
    "revenue": PrimitiveRule(),
    "ebit": PrimitiveRule(excluded_pattern=r"\b(core|adjusted|underlying|non[- ]gaap)\b"),
    "net_income": PrimitiveRule(excluded_pattern=NON_CONTROLLING),
    "operating_cash_flow": PrimitiveRule(),
    "capital_expenditure": PrimitiveRule(
        "outflow",
        multi_row=True,
        excluded_pattern=(
            r"\bacquisitions?\b(?!\s+of:?\s+"
            r"(?:property|plant|equipment|pp&e|tangible|intangible|fixed)\b)"
        ),
    ),
    "cash_dividends_paid": PrimitiveRule(
        "outflow",
        excluded_pattern=(
            r"^(?!.*\bincluding\b).*"
            r"\b(non[- ]controlling|minority interests?|nci)\b"
        ),
    ),
    "repurchase_of_capital_stock": PrimitiveRule("outflow"),
    "diluted_average_shares": PrimitiveRule("unsigned", allow_shares_unit=True),
    "total_assets": PrimitiveRule("unsigned"),
    "total_current_liabilities": PrimitiveRule("unsigned"),
    "total_equity": PrimitiveRule(),
    "total_debt": PrimitiveRule(
        "gross_debt", multi_row=True, excluded_pattern=r"\bnet[-\s]+debt\b"
    ),
    "cash_and_equivalents": PrimitiveRule("unsigned"),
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
        for name, rule in PRIMITIVE_RULES.items():
            raw = getattr(self, name)
            yield name, [] if raw is None else raw if rule.multi_row else [raw]

    def _total(self, name: str, cells: list[EvidenceCell]) -> float | None:
        if not cells:
            return None
        total = sum(
            cell.reported_number
            * (cell.unit_multiplier_override or self.unit_multiplier)
            * cell.table_sign
            for cell in cells
        )
        if PRIMITIVE_RULES[name].sign == "unsigned":
            total = abs(total)
        return 0.0 if total == 0 else total

    @model_validator(mode="after")
    def validate_accounting(self) -> Self:
        for name, cells in self.cells():
            rule = PRIMITIVE_RULES[name]
            currencies = {self.currency, "SHARES"} if rule.allow_shares_unit else {self.currency}
            for cell in cells:
                label = cell.raw_label
                if cell.column_currency not in currencies:
                    raise ValueError(f"{name}: statement/column currency mismatch")
                if re.search(
                    r"\b(standalone|non[- ]consolidated|parent company only)\b", label, re.I
                ):
                    raise ValueError(f"{name}: standalone statement {label!r}")
                if rule.excluded_pattern and re.search(rule.excluded_pattern, label, re.I):
                    raise ValueError(f"{name}: excluded line item {label!r}")
                if rule.sign == "gross_debt" and cell.table_sign != 1:
                    raise ValueError(f"{name}: gross debt components must use table_sign=1")
            total = self._total(name, cells)
            if total is None:
                continue
            if not isfinite(total):
                raise ValueError(f"{name}: normalized total must be finite")
            if rule.sign == "outflow" and total > 0:
                raise ValueError(f"{name}: outflow must be non-positive")
        return self

    def to_curated_report(self) -> CuratedAnnualReport:
        totals: dict[str, Any] = {name: self._total(name, cells) for name, cells in self.cells()}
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


class SliceManifest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    ticker: Ticker
    fy: int
    kind: ReportKind
    slice_sha256: str
    page_map: dict[str, int]
    selection_source: Literal["llm", "manual"]
    source_pdf: str
    source_sha256: str
    page_roles: PageSelection


class EvidenceFile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    ticker: Ticker
    fy: int
    kind: ReportKind
    slice_sha256: str
    page_map: dict[str, int]
    profile: str = "mistral"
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
        manifest = SliceManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
        evidence = cls.model_validate_json(path.read_text(encoding="utf-8"))
        if any(getattr(manifest, name) != getattr(evidence, name) for name in SLICE_LINK_FIELDS):
            raise ValueError(f"Stale evidence for {path}; rerun extract-report")
        return evidence
