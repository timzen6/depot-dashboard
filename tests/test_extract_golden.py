"""Compare golden evidence and fresh PDF extractions with reviewed ledgers.

Both benchmarks write their rebuilt ledgers only to pytest's temporary directory.
"""

from pathlib import Path

import pytest

from src.config.settings import AppSettings, load_config
from src.core.curated_models import CURATED_PRIMITIVES, CuratedAnnualReport, load_curated_file
from src.etl.curated_builder import build_curated
from src.etl.extraction_models import SliceManifest
from src.etl.llm_client import sha256_file
from src.etl.pdf_slicer import SliceOptions, report_metadata, slice_reports


@pytest.fixture
def golden_settings() -> AppSettings:
    return load_config().settings


@pytest.fixture
def expected(golden_settings: AppSettings) -> dict[str, list[CuratedAnnualReport]]:
    directory = golden_settings.golden_reports_dir / "expected"
    paths = sorted(directory.glob("*.json"))
    if not paths:
        pytest.fail(f"No expected golden reports in {directory}; install a reviewed golden bundle")
    ledgers = {}
    for path in paths:
        reports = load_curated_file(path).reports
        assert reports and all(row.verified for row in reports), f"{path}: review all golden rows"
        ledgers[path.stem] = reports
    return ledgers


def assert_primitives(
    actual: CuratedAnnualReport, expected: CuratedAnnualReport, context: str, *, rel: float
) -> None:
    for field in CURATED_PRIMITIVES:
        value, reference = getattr(actual, field), getattr(expected, field)
        assert (value is None) == (reference is None), f"{context}: {field} null mismatch"
        if reference is not None:
            assert value == pytest.approx(reference, rel=rel), f"{context}: {field}"


@pytest.mark.golden
def test_golden_offline(
    golden_settings: AppSettings, expected: dict[str, list[CuratedAnnualReport]], tmp_path: Path
) -> None:
    slices = golden_settings.golden_reports_dir / "slices"
    for ticker, reports in expected.items():
        manifests = sorted((slices / ticker).glob("*.slice.json"))
        assert manifests, f"No saved golden slices for {ticker} in {slices}"
        evidence = set((slices / ticker).glob("*.evidence.json"))
        for path in manifests:
            manifest = SliceManifest.model_validate_json(path.read_bytes())
            assert manifest.ticker == ticker, path
            base = path.with_name(path.name.removesuffix(".slice.json"))
            assert sha256_file(base.with_suffix(".pdf")) == manifest.slice_sha256, path
            linked = base.with_suffix(".evidence.json")
            assert linked in evidence, f"Missing evidence for {path}"
            evidence.remove(linked)
        assert not evidence, f"Golden evidence without a slice manifest: {sorted(evidence)}"
        build_curated(slices, tmp_path, golden_settings.fundamentals_dir / "annual", ticker)
        actual = {
            row.report_date: row for row in load_curated_file(tmp_path / f"{ticker}.json").reports
        }
        assert actual.keys() == {row.report_date for row in reports}, ticker
        for row in reports:
            context = f"{ticker} {row.report_date}"
            rebuilt = actual[row.report_date]
            assert rebuilt.currency == row.currency, context
            assert_primitives(rebuilt, row, context, rel=1e-4)


@pytest.mark.golden_live
def test_golden_live(
    golden_settings: AppSettings, expected: dict[str, list[CuratedAnnualReport]], tmp_path: Path
) -> None:
    from src.etl.report_extractor import ExtractOptions, extract_reports

    raw = golden_settings.golden_reports_dir / "raw"
    pdfs = sorted(raw.glob("*/*.pdf"))
    assert pdfs, f"No golden PDFs in {raw}"
    targets = [report_metadata(pdf) for pdf in pdfs]
    assert len(set(targets)) == len(targets), "Golden PDFs must have distinct ticker/year/kind keys"
    assert {ticker for ticker, _, _ in targets} == expected.keys(), "Golden PDF ticker set differs"
    settings = golden_settings.model_copy(
        update={"raw_reports_dir": raw, "report_slices_dir": tmp_path / "slices"}
    )
    assert slice_reports(settings, SliceOptions()), "Golden PDF slicing failed"
    evidence = extract_reports(settings, ExtractOptions())
    assert len(evidence) == len(pdfs), "Missing golden extraction results"
    assert not (failed := [path for path in evidence if path.name.endswith(".failed.json")]), failed
    rebuilt = build_curated(
        settings.report_slices_dir, tmp_path / "curated", settings.fundamentals_dir / "annual"
    )
    actual = {ticker: {row.report_date: row for row in data.reports} for ticker, data, _ in rebuilt}
    assert actual.keys() == expected.keys(), "Rebuilt golden ticker set differs"
    for ticker, reports in expected.items():
        rebuilt_rows = actual[ticker]
        assert rebuilt_rows.keys() == {row.report_date for row in reports}, ticker
        for row in reports:
            context = f"{ticker} {row.report_date}"
            rebuilt_row = rebuilt_rows[row.report_date]
            assert rebuilt_row.currency == row.currency, context
            assert_primitives(rebuilt_row, row, context, rel=1e-3)
