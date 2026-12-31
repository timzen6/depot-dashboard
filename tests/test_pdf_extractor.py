"""Offline extraction validation and incremental ledger regressions."""

import os
from argparse import Namespace
from datetime import date
from math import copysign
from pathlib import Path
from typing import Any

import pytest
from loguru import logger
from pydantic import ValidationError

from src.config.settings import AppSettings, ExtractSettings
from src.core.curated_models import (
    CURATED_PRIMITIVES,
    CuratedAnnualFile,
    CuratedAnnualReport,
    load_curated_file,
    promote_curated_reports,
)
from src.core.file_manager import write_json_atomic
from src.etl.curated_builder import build_curated
from src.etl.extraction_models import (
    PRIMITIVE_RULES,
    SLICE_LINK_FIELDS,
    EvidenceFile,
    PageSelection,
    ReportExtraction,
    SliceManifest,
)
from src.etl.llm_client import sha256_file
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


def manifest(item: EvidenceFile) -> SliceManifest:
    roles = PageSelection(**dict.fromkeys(PageSelection.model_fields, []))
    source = dict(selection_source="manual", source_pdf="source.pdf", source_sha256="source")
    return SliceManifest.model_validate(
        item.model_dump(include=set(SLICE_LINK_FIELDS)) | source | dict(page_roles=roles)
    )


def write_artifacts(slices: Path, item: EvidenceFile) -> None:
    base = slices / "TEST" / f"{item.fy}_{item.kind}"
    write_json_atomic(base.with_suffix(".slice.json"), manifest(item).model_dump(mode="json"))
    write_json_atomic(base.with_suffix(".evidence.json"), item.model_dump(mode="json"))


def test_primitive_contract() -> None:
    assert tuple(PRIMITIVE_RULES) == CURATED_PRIMITIVES
    for model in (CuratedAnnualReport, ReportExtraction):
        assert set(CURATED_PRIMITIVES) <= model.model_fields.keys()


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
        (
            "cash_dividends_paid",
            cell(raw_label="Non-controlling interests", table_sign=-1),
        ),
        ("capital_expenditure", [cell(raw_label="Acquisition", table_sign=-1)]),
        (
            "capital_expenditure",
            [cell(raw_label="Acquisition of subsidiaries", table_sign=-1)],
        ),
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


def test_allows_ifrs_capex_and_combined_dividends() -> None:
    (row,) = evidence(
        report(
            2022,
            capital_expenditure=[
                cell(raw_label="Acquisitions of: Property, plant and equipment", table_sign=-1),
                cell(raw_label="Acquisition of intangible assets", table_sign=-1),
            ],
            cash_dividends_paid=cell(
                raw_label="Dividends paid, including to non-controlling interests",
                table_sign=-1,
            ),
        )
    ).to_curated_reports()
    assert row.capital_expenditure == -20000
    assert row.cash_dividends_paid == -10000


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
        write_artifacts(slices, item)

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
        write_artifacts(slices, item)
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
    for name, value in {
        "MODEL": "unrelated-tool-model",
        "BASE_URL": "https://wrong.example",
        "REASONING_EFFORT": "none",
    }.items():
        monkeypatch.setenv(name, value)
    for name in (
        "MISTRAL_API_KEY",
        "MISTRAL_BASE_URL",
        "MISTRAL_MODEL",
        "MISTRAL_REASONING_EFFORT",
    ):
        monkeypatch.delenv(name, raising=False)
    path = tmp_path / ".env"
    path.write_text(
        'export MISTRAL_API_KEY="file#key" # comment\n'
        'MODEL="unrelated-tool-model"\n'
        'BASE_URL="https://wrong.example"\n'
        'REASONING_EFFORT="none"\n'
    )
    before = dict(os.environ)
    settings = ExtractSettings(_env_file=path)
    assert settings.require_api_key() == "file#key"
    assert settings.reasoning_effort == "low"
    assert settings.base_url == "https://api.mistral.ai/v1"
    assert settings.model == "mistral-5-0-flash"
    assert "file#key" not in repr(settings) + settings.model_dump_json()
    assert dict(os.environ) == before
    monkeypatch.setenv("MISTRAL_MODEL", "namespaced-model")
    assert ExtractSettings(_env_file=path).model == "namespaced-model"
    path.write_text('OPENAI_API_KEY=fallback\nMISTRAL_API_KEY=" "\n')
    with pytest.raises(ValueError, match="MISTRAL_API_KEY"):
        ExtractSettings(_env_file=path).require_api_key()


def test_current_evidence_is_invalidated_by_currency_or_model(tmp_path: Path) -> None:
    pytest.importorskip("pymupdf")
    from src.etl.report_extractor import _is_current

    pdf, path = tmp_path / "slice.pdf", tmp_path / "slice.evidence.json"
    pdf.write_bytes(b"pdf")
    item = evidence(report(2022), slice_sha256=sha256_file(pdf))
    write_json_atomic(path, item.model_dump(mode="json"))
    assert _is_current(manifest(item), pdf, path, False, "EUR", "test")
    assert not _is_current(manifest(item), pdf, path, False, "USD", "test")
    assert not _is_current(manifest(item), pdf, path, False, "EUR", "new-model")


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
