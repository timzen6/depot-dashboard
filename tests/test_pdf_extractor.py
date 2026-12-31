"""Offline contracts for decoupled report slicing, extraction, and Silver rebuilds."""

import json
import os
from pathlib import Path
from typing import Any
from zipfile import ZipFile

import polars as pl
import pymupdf
import pytest

from src.config.settings import AppSettings, ExtractSettings, ResolvedExtractProfile
from src.core.curated_models import CURATED_PRIMITIVES, promote_curated_reports
from src.core.report_extraction_models import PageSelection
from src.etl.curated_builder import build_curated_ticker
from src.etl.llm_client import resolve_extract_profile, sha256_file
from src.etl.pdf_slicer import parse_pages, slice_is_current, slice_report
from src.etl.report_extractor import infer_currency
from src.etl.snapshot import make_curated_snapshot


def _cell(
    number: float = 100.0,
    label: str = "Revenue",
    sign: int = 1,
    page: int = 1,
    currency: str = "EUR",
    override: float | None = None,
) -> dict[str, Any]:
    return {
        "raw_label": label,
        "reported_number": number,
        "table_sign": sign,
        "original_page": page,
        "column_currency": currency,
        "unit_multiplier_override": override,
    }


def _report(year: int, **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "report_date": f"{year}-12-31",
        "currency": "EUR",
        "available_from": None,
        "unit_multiplier": 1.0,
        **dict.fromkeys(CURATED_PRIMITIVES),
        "revenue": _cell(),
    }
    row.update(overrides)
    return row


def _evidence(root: Path, fy: int, *reports: dict[str, Any]) -> Path:
    base = root / "slices" / "TEST" / f"{fy}_annual_report"
    base.parent.mkdir(parents=True, exist_ok=True)
    link = {
        "ticker": "TEST",
        "fy": fy,
        "kind": "annual_report",
        "slice_sha256": "a" * 64,
        "page_map": {"1": 1},
    }
    evidence = {
        **link,
        "profile": "test",
        "model": "test-model",
        "mode": "text",
        "expected_currency": "EUR",
        "extraction": {"reports": reports},
    }
    base.with_suffix(".slice.json").write_text(json.dumps(link), encoding="utf-8")
    base.with_suffix(".evidence.json").write_text(json.dumps(evidence), encoding="utf-8")
    return base


def _build(root: Path) -> Any:
    result = build_curated_ticker("TEST", root / "slices", root / "curated", root / "fundamentals")
    assert result is not None
    return result[1]


def test_offline_rebuild_and_verified_invalidation(tmp_path: Path) -> None:
    _evidence(tmp_path, 2021, _report(2021))
    assert not _build(tmp_path).reports[0].verified
    path = tmp_path / "curated" / "TEST.json"
    before = path.read_bytes()
    path.unlink()
    assert not _build(tmp_path).reports[0].verified
    assert path.read_bytes() == before
    assert promote_curated_reports(path, {2021}) == 1
    assert _build(tmp_path).reports[0].verified
    _evidence(tmp_path, 2021, _report(2021, revenue=_cell(101)))
    changed = _build(tmp_path).reports[0]
    assert not changed.verified and changed.revenue == 101


def test_comparative_reconciliation_components_and_share_units(tmp_path: Path) -> None:
    _evidence(
        tmp_path,
        2020,
        _report(
            2020,
            total_assets=_cell(200),
            total_debt=[_cell(60), _cell(40)],
            capital_expenditure=[_cell(30, sign=-1), _cell(20, sign=-1)],
            diluted_average_shares=_cell(10, currency="SHARES", override=1_000_000),
        ),
    )
    _evidence(
        tmp_path,
        2021,
        _report(2022, revenue=None, total_equity=_cell(999)),
        _report(2020, revenue=_cell(120), total_assets=None),
        _report(2021, revenue=_cell(150), total_assets=_cell(300)),
    )
    _evidence(
        tmp_path,
        2022,
        _report(2021, revenue=_cell(160), total_assets=None),
        _report(2022, revenue=_cell(180)),
    )
    reports = {report.report_date.year: report for report in _build(tmp_path).reports}
    assert set(reports) == {2020, 2021, 2022}
    assert (reports[2020].revenue, reports[2020].total_assets) == (120, 200)
    assert (reports[2021].revenue, reports[2021].total_assets) == (160, 300)
    assert reports[2022].total_equity is None
    assert reports[2020].total_debt == 100
    assert reports[2020].capital_expenditure == -50
    assert reports[2020].diluted_average_shares == 10_000_000


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("revenue", _cell(currency="USD")),
        ("ebit", _cell(label="Core operating profit")),
        ("revenue", _cell(label="Standalone revenue")),
        ("net_income", _cell(label="Non-controlling interests")),
        ("capital_expenditure", [_cell(sign=1)]),
        ("capital_expenditure", [_cell(label="Acquisition of subsidiaries", sign=-1)]),
        ("total_debt", [_cell(sign=-1)]),
        ("revenue", _cell(page=2)),
    ],
)
def test_guard_rejections_skip_only_invalid_year(tmp_path: Path, field: str, value: Any) -> None:
    _evidence(
        tmp_path,
        2021,
        _report(2020, revenue=_cell(50)),
        _report(2021, **{field: value}),
    )
    filing = _build(tmp_path)
    assert [report.report_date.year for report in filing.reports] == [2020]


def test_dotenv_profile_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MISTRAL_API_KEY", "parent")
    monkeypatch.setenv("OPENAI_API_KEY", "wrong-fallback")
    env = tmp_path / ".env"
    env.write_text(
        'export MISTRAL_API_KEY="file#key" # comment\nREQUESTY_API_KEY=plain#comment\n',
        encoding="utf-8",
    )
    profile = resolve_extract_profile(ExtractSettings(), model="override", env_path=env)
    assert (profile.api_key, profile.model) == ("file#key", "override")
    assert "file#key" not in repr(profile)
    assert os.environ["MISTRAL_API_KEY"] == "parent"
    requesty = resolve_extract_profile(ExtractSettings(), name="requesty", env_path=env)
    assert requesty.api_key == "plain"
    env.write_text("OPENAI_API_KEY=wrong-fallback\n", encoding="utf-8")
    with pytest.raises(ValueError, match="MISTRAL_API_KEY"):
        resolve_extract_profile(ExtractSettings(), env_path=env)


def test_currency_inference_normalizes_gbp_pence(tmp_path: Path) -> None:
    settings = AppSettings(base_dir=tmp_path)
    settings.fundamentals_dir.joinpath("annual").mkdir(parents=True)
    pl.DataFrame({"currency": ["GBp"]}).write_parquet(
        settings.fundamentals_dir / "annual" / "fundamentals_TEST.parquet"
    )
    assert infer_currency(settings, "TEST") == "GBP"
    assert infer_currency(settings, "TEST", "GBp") == "GBP"


def test_three_page_index_and_slice_round_trip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "raw" / "test" / "2021-annual.pdf"
    raw.parent.mkdir(parents=True)
    document = pymupdf.open()
    for index in range(3):
        page = document.new_page()
        page.insert_text((72, 72), f"Consolidated statement {index + 1} 123 456 789")
    document.set_toc([[1, "Statements", 1]])
    document.save(raw)
    document.close()

    def fake_request(profile: Any, instructions: str, content: str, schema: Any) -> Any:
        assert schema is PageSelection and "outline p.1" in content and "p.3" in content
        return PageSelection(
            income_statement=[1],
            balance_sheet=[2],
            cash_flow=[3],
            diluted_shares_note=[],
            multi_year_summary=[],
        )

    monkeypatch.setattr("src.etl.pdf_slicer.request_json", fake_request)
    profile = ResolvedExtractProfile(
        name="test", base_url="https://example.test", model="test", api_key="secret"
    )
    pdf, manifest = slice_report(raw, tmp_path / "slices", profile=profile)
    assert manifest.page_map == {"1": 1, "2": 2, "3": 3}
    assert manifest.selection_source == "llm"
    with pymupdf.open(pdf) as sliced:
        assert sliced.page_count == 3
    base = tmp_path / "slices" / "TEST" / "2021_annual_report"
    assert slice_is_current(base, sha256_file(raw))
    assert not base.with_suffix(".evidence.json").exists()
    assert parse_pages("59-60,66") == [59, 60, 66]


def test_curated_snapshot_includes_reports_and_excludes_tmp(tmp_path: Path) -> None:
    curated = tmp_path / "curated"
    slices = tmp_path / "slices"
    curated.mkdir()
    slices.mkdir()
    (curated / "TEST.json").write_text("{}", encoding="utf-8")
    (slices / "TEST.pdf").write_bytes(b"pdf")
    (slices / "ignored.tmp").write_text("tmp", encoding="utf-8")
    snapshot = make_curated_snapshot(curated, slices, tmp_path / "archive")
    assert snapshot is not None
    with ZipFile(snapshot) as archive:
        assert set(archive.namelist()) == {
            "data/curated/annual/TEST.json",
            "data/report_slices/TEST.pdf",
        }
