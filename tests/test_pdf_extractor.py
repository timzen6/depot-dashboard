"""Offline contracts for decoupled report slicing, extraction, and Silver rebuilds."""

import json
import os
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from zipfile import ZipFile

import polars as pl
import pymupdf
import pytest

from src.config.settings import AppSettings, ExtractSettings, ResolvedExtractProfile
from src.core.curated_models import CURATED_PRIMITIVES, promote_curated_reports
from src.core.report_extraction_models import PageSelection, SliceManifest
from src.etl import llm_client
from src.etl.curated_builder import build_curated_ticker
from src.etl.llm_client import resolve_extract_profile, sha256_file
from src.etl.pdf_slicer import parse_pages, report_metadata, slice_is_current, slice_report
from src.etl.report_extractor import infer_currency, page_inputs
from src.etl.snapshot import make_curated_snapshot

_PROFILE = ResolvedExtractProfile(name="t", base_url="https://test", model="t", api_key="s")


def _cell(number: float = 100.0, **overrides: Any) -> dict[str, Any]:
    row = dict(raw_label="Revenue", reported_number=number, table_sign=1, original_page=1)
    row.update(dict(column_currency="EUR", unit_multiplier_override=None) | overrides)
    return row


def _report(year: int, **overrides: Any) -> dict[str, Any]:
    row = dict(report_date=f"{year}-12-31", currency="EUR", available_from=None)
    row.update(unit_multiplier=1.0)
    row.update(dict.fromkeys(CURATED_PRIMITIVES) | {"revenue": _cell()} | overrides)
    return row


def _evidence(root: Path, fy: int, *reports: dict[str, Any]) -> Path:
    base = root / "slices" / "TEST" / f"{fy}_annual_report"
    base.parent.mkdir(parents=True, exist_ok=True)
    link = dict(ticker="TEST", fy=fy, kind="annual_report", slice_sha256="a" * 64)
    link["page_map"] = {"1": 1}
    evidence = link | dict(profile="test", model="test-model", mode="text")
    evidence.update(expected_currency="EUR", extraction={"reports": reports})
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
            capital_expenditure=[_cell(30, table_sign=-1), _cell(20, table_sign=-1)],
            diluted_average_shares=_cell(
                10, column_currency="SHARES", unit_multiplier_override=1_000_000
            ),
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
        ("revenue", _cell(column_currency="USD")),
        ("ebit", _cell(raw_label="Core operating profit")),
        ("revenue", _cell(raw_label="Standalone revenue")),
        ("net_income", _cell(raw_label="Non-controlling interests")),
        ("capital_expenditure", [_cell(table_sign=1)]),
        ("capital_expenditure", [_cell(raw_label="Acquisition of subsidiaries", table_sign=-1)]),
        ("total_debt", [_cell(table_sign=-1)]),
        ("revenue", _cell(original_page=2)),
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


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("220308-Symrise-Report-2021.pdf", 2021),
        ("190314-Report-2018.pdf", 2018),
        ("200310-Report-2019.pdf", 2019),
    ],
)
def test_report_metadata_uses_trailing_report_year(filename: str, expected: int) -> None:
    assert report_metadata(Path(filename), "TEST")[1] == expected


def test_dotenv_profile_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MISTRAL_API_KEY", "parent")
    monkeypatch.setenv("OPENAI_API_KEY", "wrong-fallback")
    env = tmp_path / ".env"
    env.write_text(
        'export MISTRAL_API_KEY="file#key" # comment\nREQUESTY_API_KEY=plain#comment\n',
        encoding="utf-8",
    )
    profile = resolve_extract_profile(ExtractSettings(), model="override", env_path=env)
    assert (profile.api_key, profile.model, profile.reasoning_effort) == (
        "file#key",
        "override",
        "low",
    )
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


def test_router_round_trip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    raw = tmp_path / "raw" / "test" / "2021-annual.pdf"
    raw.parent.mkdir(parents=True)
    document = pymupdf.open()
    for index in range(14):
        page = document.new_page()
        text = "Narrative only" if index == 2 else f"Consolidated statement {index + 1} 123 456 789"
        page.insert_text((72, 72), text)
    document[3].insert_text((72, 300), "DILUTED SHARE NOTE")
    document.set_toc([[1, "Statements", 1]])
    document.save(raw)
    document.close()

    def fake_request(profile: Any, instructions: str, content: str, schema: Any) -> Any:
        assert schema is PageSelection and "outline p.1" in content and "p.4" in content
        assert "p.3 [" not in content and "DILUTED SHARE NOTE" in content
        assert "<= 12" in instructions
        return PageSelection(
            income_statement=[1],
            balance_sheet=[2],
            cash_flow=[4],
            diluted_shares_note=[],
            multi_year_summary=list(range(4, 15)),
        )

    monkeypatch.setattr("src.etl.pdf_slicer.request_json", fake_request)
    digest = sha256_file(raw)
    pdf, manifest = slice_report(raw, tmp_path / "slices", profile=_PROFILE, source_sha256=digest)
    expected = [1, 2, *range(4, 14)]
    assert manifest.page_map == {str(i): p for i, p in enumerate(expected, 1)}
    assert manifest.page_roles.multi_year_summary == list(range(4, 14))
    assert manifest.selection_source == "llm"
    with pymupdf.open(pdf) as sliced:
        assert sliced.page_count == len(expected) == 12
    base = tmp_path / "slices" / "TEST" / "2021_annual_report"
    assert slice_is_current(base, digest)
    assert not base.with_suffix(".evidence.json").exists()
    assert parse_pages("59-60,66") == [59, 60, 66]


def test_page_inputs_reports_actual_mode(tmp_path: Path) -> None:
    pdf = tmp_path / "modes.pdf"
    document = pymupdf.open()
    page = document.new_page()
    page.insert_text((72, 72), "Consolidated 1 2 3 4 5\n" * 30)
    document.new_page()
    document.save(pdf)
    document.close()
    manifest = SliceManifest.model_construct(page_map={"1": 1, "2": 2})
    inputs, mode = page_inputs(pdf, manifest, False)
    assert mode == "hybrid" and sum(i["type"] == "image_url" for i in inputs) == 1
    assert page_inputs(pdf, manifest, False, render_images=False)[1] == "hybrid"
    assert page_inputs(pdf, manifest, True)[1] == "vision"


def test_client_reuse_and_reasoning_effort(monkeypatch: pytest.MonkeyPatch) -> None:
    content = PageSelection(**dict.fromkeys(PageSelection.model_fields, [])).model_dump_json()
    payload = MagicMock()
    payload.choices[0].message.content = content
    client = MagicMock()
    client.chat.completions.create.return_value = payload
    factory = MagicMock(return_value=client)
    monkeypatch.setattr("openai.OpenAI", factory)
    llm_client._openai_client.cache_clear()
    try:
        llm_client.request_json(_PROFILE, "", "", PageSelection)
        llm_client.request_json(_PROFILE, "", "", PageSelection)
        reasoning = _PROFILE.model_copy(update={"reasoning_effort": "low"})
        llm_client.request_json(reasoning, "", "", PageSelection)
        assert factory.call_count == 1
        calls = client.chat.completions.create.call_args_list
        assert all("temperature" not in call.kwargs for call in calls)
        assert all("reasoning_effort" not in call.kwargs for call in calls[:2])
        assert calls[2].kwargs["reasoning_effort"] == "low"
    finally:
        llm_client._openai_client.cache_clear()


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
