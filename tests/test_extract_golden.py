"""Validate the local benchmark cohort from saved slices and evidence.

The suite uses no credentials and builds its curated output in a temporary directory.
"""

from pathlib import Path

import pytest

from src.config.settings import AppSettings
from src.core.curated_models import CuratedAnnualFile
from src.core.file_manager import write_json_atomic
from src.etl.curated_builder import build_curated
from src.etl.extraction_models import EvidenceFile, SliceManifest
from src.etl.llm_client import sha256_file

pytestmark = pytest.mark.golden


@pytest.mark.parametrize(
    ("ticker", "year", "currency"),
    [
        ("V", 2026, "USD"),
        ("SU.PA", 2021, "EUR"),
        ("RO.SW", 2024, "CHF"),
        ("RO.SW", 2025, "CHF"),
        ("6861.T", None, "JPY"),
        ("SY1.DE", 2022, "EUR"),
        ("MTD", 2024, "USD"),
    ],
)
def test_local_report(ticker: str, year: int | None, currency: str, tmp_path: Path) -> None:
    directory = AppSettings().report_slices_dir / ticker
    manifests = sorted(directory.glob(f"{year or '*'}_annual_report.slice.json"))
    if not manifests:
        pytest.skip(f"No local annual slice manifest for {ticker} FY{year or 'latest'}")
    manifest_path = manifests[-1]
    stem = manifest_path.name.removesuffix(".slice.json")
    pdf = directory / f"{stem}.pdf"
    evidence_path = directory / f"{stem}.evidence.json"
    for path in (pdf, evidence_path):
        if not path.is_file():
            pytest.skip(f"Missing local {path}")

    manifest = SliceManifest.model_validate_json(manifest_path.read_bytes())
    assert manifest.ticker == ticker and (year is None or manifest.fy == year)
    assert manifest.slice_sha256 == sha256_file(pdf)
    evidence = EvidenceFile.load_linked(evidence_path)
    assert evidence is not None and evidence.expected_currency == currency

    # Isolate the selected filing from other evidence on the machine.
    slices, curated = tmp_path / "slices", tmp_path / "curated"
    write_json_atomic(slices / ticker / manifest_path.name, manifest.model_dump(mode="json"))
    write_json_atomic(slices / ticker / evidence_path.name, evidence.model_dump(mode="json"))
    build_curated(slices, curated, tmp_path / "fundamentals", ticker)
    ledger = CuratedAnnualFile.model_validate_json((curated / f"{ticker}.json").read_bytes())
    (report,) = [item for item in ledger.reports if item.report_date.year == manifest.fy]
    assert report.currency == currency and not report.verified
    assert report.total_debt is not None and report.total_debt >= 0
    assert report.capital_expenditure is not None and report.capital_expenditure < 0
    assert report.diluted_average_shares is not None and report.diluted_average_shares > 0
    for outflow in (report.cash_dividends_paid, report.repurchase_of_capital_stock):
        assert outflow is None or outflow < 0
    if ticker == "MTD":
        assert report.total_equity is not None and report.total_equity < 0
