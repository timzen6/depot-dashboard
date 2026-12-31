"""Strict persisted extraction contracts, shared without importing PDF/LLM runtimes."""

from datetime import date
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from src.core.curated_models import normalize_ticker


def _currency(value: str) -> str:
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
        return _currency(value)


class ReportExtraction(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    report_date: date
    currency: str = Field(min_length=1)
    available_from: date | None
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

    @field_validator("currency")
    @classmethod
    def normalize_statement_currency(cls, value: str) -> str:
        return _currency(value)


class ExtractionBatch(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    reports: list[ReportExtraction] = Field(min_length=1)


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
    kind: Literal["annual_report", "multi_year_summary"]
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
        return _currency(value)
