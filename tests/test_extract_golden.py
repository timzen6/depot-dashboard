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


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    if "golden_ticker" not in metafunc.fixturenames:
        return
    directory = load_config().settings.golden_reports_dir / "expected"
    paths = sorted(directory.glob("*.json"))
    if not paths:
        metafunc.parametrize("golden_ticker", [pytest.param(None, id="missing-golden-bundle")])
        return

    parameters = []
    for path in paths:
        years = sorted({row.report_date.year for row in load_curated_file(path).reports})
        if years:
            span = f"FY{years[0]}" if len(years) == 1 else f"FY{years[0]}..{years[-1]}"
        else:
            span = "FYempty"
        parameters.append(pytest.param(path.stem, id=f"{path.stem}-{span}"))
    metafunc.parametrize("golden_ticker", parameters)


@pytest.fixture
def golden_settings() -> AppSettings:
    return load_config().settings


def _load_expected(
    golden_settings: AppSettings, golden_ticker: str | None
) -> tuple[str, list[CuratedAnnualReport]]:
    directory = golden_settings.golden_reports_dir / "expected"
    if golden_ticker is None:
        pytest.fail(f"No expected golden reports in {directory}; install a reviewed golden bundle")
    path = directory / f"{golden_ticker}.json"
    reports = load_curated_file(path).reports
    assert reports and all(row.verified for row in reports), f"{path}: review all golden rows"
    return golden_ticker, reports


def assert_primitives(
    actual: CuratedAnnualReport, expected: CuratedAnnualReport, context: str, *, rel: float
) -> None:
    for field in CURATED_PRIMITIVES:
        value, reference = getattr(actual, field), getattr(expected, field)
        assert (value is None) == (reference is None), f"{context}: {field} null mismatch"
        if reference is not None:
            assert value == pytest.approx(reference, rel=rel), f"{context}: {field}"


@pytest.mark.golden
def test_golden_bundle_integrity(golden_settings: AppSettings) -> None:
    root = golden_settings.golden_reports_dir
    expected_paths = sorted((root / "expected").glob("*.json"))
    assert expected_paths, f"No expected golden reports in {root / 'expected'}"
    expected = {path.stem: load_curated_file(path).reports for path in expected_paths}
    for ticker, reports in expected.items():
        assert reports, f"No expected rows for {ticker}"
        assert all(row.verified for row in reports), f"{ticker}: review all golden rows"

    raw = root / "raw"
    pdfs = sorted(raw.glob("*/*.pdf"))
    assert pdfs, f"No golden PDFs in {raw}"
    targets = [report_metadata(pdf) for pdf in pdfs]
    assert len(set(targets)) == len(targets), "Golden PDFs must have distinct ticker/year/kind keys"
    raw_tickers = {ticker for ticker, _, _ in targets}

    slices = root / "slices"
    manifest_paths = sorted(slices.glob("*/*.slice.json"))
    evidence_paths = sorted(slices.glob("*/*.evidence.json"))
    manifests = [SliceManifest.model_validate_json(path.read_bytes()) for path in manifest_paths]
    manifest_tickers = {manifest.ticker for manifest in manifests}
    evidence_tickers = {path.parent.name for path in evidence_paths}
    assert raw_tickers == manifest_tickers == evidence_tickers == expected.keys()


@pytest.mark.golden
def test_golden_offline(
    golden_settings: AppSettings, golden_ticker: str | None, tmp_path: Path
) -> None:
    ticker, reports = _load_expected(golden_settings, golden_ticker)
    slices = golden_settings.golden_reports_dir / "slices"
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
    golden_settings: AppSettings, golden_ticker: str | None, tmp_path: Path
) -> None:
    from src.etl.report_extractor import ExtractOptions, extract_reports

    ticker, reports = _load_expected(golden_settings, golden_ticker)
    raw = golden_settings.golden_reports_dir / "raw"
    pdfs = sorted((raw / ticker).glob("*.pdf"))
    assert pdfs, f"No golden PDFs for {ticker} in {raw}"
    settings = golden_settings.model_copy(
        update={"raw_reports_dir": raw, "report_slices_dir": tmp_path / "slices"}
    )
    assert slice_reports(settings, SliceOptions(ticker=ticker)), "Golden PDF slicing failed"
    evidence = extract_reports(settings, ExtractOptions(ticker=ticker))
    assert len(evidence) == len(pdfs), "Missing golden extraction results"
    assert not (failed := [path for path in evidence if path.name.endswith(".failed.json")]), failed
    rebuilt = build_curated(
        settings.report_slices_dir,
        tmp_path / "curated",
        settings.fundamentals_dir / "annual",
        ticker,
    )
    assert len(rebuilt) == 1 and rebuilt[0][0] == ticker, "Rebuilt golden ticker set differs"
    actual = {row.report_date: row for row in rebuilt[0][1].reports}
    assert actual.keys() == {row.report_date for row in reports}, ticker
    for row in reports:
        context = f"{ticker} {row.report_date}"
        rebuilt_row = actual[row.report_date]
        assert rebuilt_row.currency == row.currency, context
        assert_primitives(rebuilt_row, row, context, rel=1e-3)
