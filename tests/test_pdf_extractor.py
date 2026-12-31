"""Offline extraction validation and incremental ledger regressions."""

import os
from argparse import Namespace
from datetime import date
from math import copysign
from pathlib import Path
from typing import Any

import pytest
from loguru import logger
from pydantic import SecretStr, ValidationError

from src.config.settings import AppSettings, ExtractSettings
from src.core.curated_models import (
    CURATED_PRIMITIVES,
    CuratedAnnualFile,
    load_curated_file,
    promote_curated_reports,
)
from src.core.file_manager import write_json_atomic
from src.etl.curated_builder import build_curated
from src.etl.extraction_models import EvidenceFile, ReportExtraction, SliceLink
from src.etl.llm_client import resolve_extract_profile
from src.etl.pdf_slicer import report_metadata
from src.main import cmd_verify_curated


def cell(number: float = 10, **overrides: Any) -> dict[str, Any]:
    row = dict(raw_label="Line item", reported_number=number, table_sign=1, original_page=42)
    return row | dict(column_currency="EUR", unit_multiplier_override=None) | overrides


def report(year: int, **overrides: Any) -> dict[str, Any]:
    metadata = dict(report_date=f"{year}-12-31", currency="EUR")
    values = dict.fromkeys(CURATED_PRIMITIVES) | dict(unit_multiplier=1000, revenue=cell())
    return values | metadata | overrides


def evidence(*rows: dict[str, Any], **overrides: Any) -> EvidenceFile:
    link = dict(ticker="TEST", fy=2022, kind="annual_report", slice_sha256="hash")
    payload = dict(profile="test", model="test", mode="text", expected_currency="EUR")
    return EvidenceFile.model_validate(
        link | payload | dict(page_map={"1": 42}, extraction={"reports": rows}) | overrides
    )


@pytest.mark.parametrize("count", [1, 2, 3])
def test_normalization(count: int) -> None:
    (row,) = evidence(
        report(
            2022,
            total_debt=[cell(2)] * count,
            capital_expenditure=[cell(3, table_sign=-1)] * count,
            diluted_average_shares=cell(4, column_currency="SHARES", unit_multiplier_override=1e6),
            total_current_liabilities=cell(6, table_sign=-1),
            total_equity=cell(5, table_sign=-1),
        ),
        report(2021, revenue=None),
    ).to_curated_reports()
    assert row.revenue == 10000 and row.total_debt == 2000 * count
    assert row.capital_expenditure == -3000 * count
    assert row.total_current_liabilities == 6000
    assert (row.diluted_average_shares, row.total_equity, row.verified) == (4e6, -5000, False)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("expected_currency", "USD"),
        ("revenue", cell(original_page=1)),
        ("revenue", cell(column_currency="SHARES")),
        ("ebit", cell(raw_label="Non-GAAP EBIT")),
        ("total_assets", cell(raw_label="Parent company only")),
        ("net_income", cell(raw_label="Minority interest")),
        ("cash_dividends_paid", cell(raw_label="Dividends to NCI", table_sign=-1)),
        ("capital_expenditure", [cell(raw_label="Acquisition", table_sign=-1)]),
        ("repurchase_of_capital_stock", cell(raw_label="Transactions on treasury shares")),
        ("capital_expenditure", [cell()]),
        ("total_debt", [cell(table_sign=-1)]),
        ("total_debt", [cell(10), cell(4, table_sign=-1)]),
        ("total_debt", [cell(raw_label="Net debt")]),
        ("total_debt", [cell()] * 4),
    ],
)
def test_rejects_bad_evidence(field: str, value: Any) -> None:
    if field == "expected_currency":
        with pytest.raises(ValidationError, match="expected statement currency"):
            evidence(report(2022), expected_currency=value)
    else:
        with pytest.raises(ValidationError, match=field):
            evidence(report(2021), report(2022, **{field: value}))


def test_zero_outflows_normalize_to_positive_zero() -> None:
    zero = cell(0, table_sign=-1)
    (row,) = evidence(
        report(
            2022,
            capital_expenditure=[zero],
            cash_dividends_paid=zero,
            repurchase_of_capital_stock=zero,
        )
    ).to_curated_reports()
    for total in (
        row.capital_expenditure,
        row.cash_dividends_paid,
        row.repurchase_of_capital_stock,
    ):
        assert total == 0.0 and copysign(1.0, total) == 1.0


def test_legacy_available_from_is_ignored() -> None:
    row = ReportExtraction.model_validate(report(2022, available_from="2023-03-01"))
    assert row.to_curated_report().available_from is None
    assert "available_from" not in row.model_dump()
    assert "available_from" not in ReportExtraction.model_json_schema()["properties"]


def test_extraction_batch_rejects_duplicate_report_dates() -> None:
    with pytest.raises(ValidationError, match="report_date values must be unique"):
        evidence(report(2022), report(2022, revenue=cell(20)))


def test_reconciliation_keeps_distinct_period_ends(tmp_path: Path) -> None:
    slices, curated = tmp_path / "slices", tmp_path / "curated"
    summary = evidence(report(2022, total_assets=cell(20)), kind="multi_year_summary")
    anchor = evidence(report(2022, report_date="2022-09-30", ebit=cell(5)))
    comparative = evidence(report(2022, revenue=cell(12)), fy=2023)
    for item in (summary, anchor, comparative):
        base = slices / "TEST" / f"{item.fy}_{item.kind}"
        write_json_atomic(
            base.with_suffix(".slice.json"), item.model_dump(include=set(SliceLink.model_fields))
        )
        write_json_atomic(base.with_suffix(".evidence.json"), item.model_dump(mode="json"))

    build_curated(slices, curated, tmp_path, "TEST")
    anchor_row, comparative_row = load_curated_file(curated / "TEST.json").reports
    assert (anchor_row.report_date, comparative_row.report_date) == (
        date(2022, 9, 30),
        date(2022, 12, 31),
    )
    assert (anchor_row.revenue, anchor_row.ebit, anchor_row.total_assets) == (10000, 5000, None)
    assert (comparative_row.revenue, comparative_row.ebit, comparative_row.total_assets) == (
        12000,
        None,
        20000,
    )


def test_ledger_merge_uses_exact_period_end() -> None:
    original = evidence(
        report(2022, report_date="2022-06-30", revenue=cell(1))
    ).to_curated_reports()[0]
    incoming = evidence(
        report(2022, report_date="2022-12-31", revenue=cell(2))
    ).to_curated_reports()[0]
    merged = CuratedAnnualFile(reports=[original]).merge_extracted(
        "TEST", {incoming.report_date: incoming}, overwrite=False
    )
    assert merged.reports == [original, incoming]


@pytest.mark.parametrize("overwrite", [False, True])
def test_incremental_ledger(tmp_path: Path, overwrite: bool) -> None:
    slices, curated = tmp_path / "slices", tmp_path / "curated"
    path = curated / "TEST.json"
    rows = evidence(report(2018), report(2019), report(2020)).to_curated_reports()
    old = [row.model_copy(update={"verified": index < 2}) for index, row in enumerate(rows)]
    write_json_atomic(path, {"reports": [row.model_dump(mode="json") for row in old]})
    summary = evidence(report(2019, total_assets=cell(3)), fy=2025, kind="multi_year_summary")
    annual = evidence(report(2019, revenue=cell(2)), report(2020, revenue=cell(4)), report(2022))
    for item in (summary, annual):
        base = slices / "TEST" / f"{item.fy}_{item.kind}"
        link = item.model_dump(include=set(SliceLink.model_fields))
        write_json_atomic(base.with_suffix(".slice.json"), link)
        write_json_atomic(base.with_suffix(".evidence.json"), item.model_dump(mode="json"))
    messages: list[str] = []
    sink = logger.add(lambda message: messages.append(str(message)), level="WARNING")
    try:
        build_curated(slices, curated, tmp_path, "TEST", overwrite=overwrite)
    finally:
        logger.remove(sink)
    untouched, reviewed, unverified, appended = load_curated_file(path).reports
    assert untouched == old[0]
    assert reviewed.revenue == (2000 if overwrite else 10000)
    assert reviewed.total_assets == 3000 and not reviewed.verified
    assert unverified.revenue == 4000 and not appended.verified
    warnings = "".join(messages)
    assert "[TEST FY2019] total_assets: backfilling" in warnings
    action = "replacing" if overwrite else "keeping verified"
    assert f"[TEST FY2019] revenue: {action} 10000.0" in warnings
    assert "[TEST FY2020] revenue: replacing 10000.0 -> 4000.0" in warnings
    assert promote_curated_reports(path) == [2019, 2020, 2022]
    assert promote_curated_reports(path) == []


def test_verify_curated_requires_ticker_unless_golden(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = AppSettings(curated_dir=tmp_path)
    monkeypatch.setattr("src.main._report_settings", lambda golden: settings)
    with pytest.raises(ValueError, match="ticker is required unless --golden is set"):
        cmd_verify_curated(Namespace(ticker=None, golden=False, years=None))
    cmd_verify_curated(Namespace(ticker=None, golden=True, years=None))


def test_dotenv_credentials(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MISTRAL_API_KEY", "parent")
    monkeypatch.setenv("OPENAI_API_KEY", "fallback")
    path = tmp_path / ".env"
    path.write_text('export MISTRAL_API_KEY="file#key" # comment\n')
    before = dict(os.environ)
    profile = resolve_extract_profile(ExtractSettings(), env_path=path)
    assert profile.api_key == SecretStr("file#key") and profile.reasoning_effort == "low"
    assert "file#key" not in profile.model_dump_json()
    with pytest.raises(ValueError, match="Unknown extract profile: 'requesty'"):
        resolve_extract_profile(ExtractSettings(), "requesty", env_path=path)
    assert dict(os.environ) == before
    path.write_text("OPENAI_API_KEY=fallback\n")
    with pytest.raises(ValueError, match="MISTRAL_API_KEY"):
        resolve_extract_profile(ExtractSettings(), env_path=path)


@pytest.mark.parametrize(
    ("name", "year"),
    [
        ("220308-Symrise-Report-2021.pdf", 2021),
        ("190314-Report-2018.pdf", 2018),
        ("200310-Report-2019.pdf", 2019),
        ("fb24e.pdf", 2024),
    ],
)
def test_report_metadata(name: str, year: int) -> None:
    assert report_metadata(Path("test") / name) == ("TEST", year, "annual_report")
