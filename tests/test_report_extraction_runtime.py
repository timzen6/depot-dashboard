"""Thread-boundary and cache-invalidation regressions for report extraction."""

from pathlib import Path
from threading import get_ident
from typing import Any

import pytest
from pydantic import SecretStr

from src.config.settings import (
    AppSettings,
    ExtractProfile,
    ExtractSettings,
    ResolvedExtractProfile,
)
from src.core.curated_models import CURATED_PRIMITIVES
from src.core.file_manager import write_json_atomic
from src.etl.extraction_models import (
    EvidenceFile,
    ExtractionBatch,
    PageSelection,
    SliceManifest,
)
from src.etl.llm_client import sha256_file
from src.etl.pdf_slicer import SliceOptions, report_metadata, slice_reports


def _profile(name: str = "mistral", model: str = "model") -> ResolvedExtractProfile:
    return ResolvedExtractProfile(
        name=name,
        base_url="https://test",
        model=model,
        api_key=SecretStr("secret"),
    )


def _page_selection() -> PageSelection:
    return PageSelection(
        income_statement=[],
        balance_sheet=[],
        cash_flow=[],
        diluted_shares_note=[],
        multi_year_summary=[],
    )


def _cell(currency: str) -> dict[str, Any]:
    return {
        "raw_label": "Revenue",
        "reported_number": 10,
        "table_sign": 1,
        "original_page": 42,
        "column_currency": currency,
        "unit_multiplier_override": None,
    }


def _report(currency: str) -> dict[str, Any]:
    values = dict.fromkeys(CURATED_PRIMITIVES)
    values["revenue"] = _cell(currency)
    return {
        "report_date": "2022-12-31",
        "currency": currency,
        "unit_multiplier": 1000,
        **values,
    }


def test_slicer_only_routes_llm_calls_in_workers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "raw"
    slices = tmp_path / "slices"
    for year in (2021, 2022):
        path = raw / "TEST" / f"{year}_annual.pdf"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(f"pdf-{year}".encode())
    settings = AppSettings(raw_reports_dir=raw, report_slices_dir=slices)
    main_thread = get_ident()
    pdf_threads: list[int] = []
    llm_threads: list[int] = []
    selection = _page_selection()

    monkeypatch.setattr(
        "src.etl.pdf_slicer.resolve_extract_profile", lambda *_args, **_kwargs: _profile()
    )

    def fake_page_index(path: Path) -> str:
        pdf_threads.append(get_ident())
        return f"index-{path.stem}"

    def fake_request(profile: Any, instructions: str, content: str, schema: Any) -> Any:
        llm_threads.append(get_ident())
        assert schema is PageSelection
        return selection

    def fake_slice_report(
        path: Path,
        output_dir: Path,
        *,
        ticker: str | None = None,
        pages: str | None = None,
        profile: Any = None,
        source_sha256: str | None = None,
        _selection: PageSelection | None = None,
    ) -> tuple[Path, SliceManifest]:
        pdf_threads.append(get_ident())
        assert _selection is selection
        normalized, fy, kind = report_metadata(path, ticker)
        manifest = SliceManifest(
            ticker=normalized,
            fy=fy,
            kind=kind,
            selection_source="llm",
            source_pdf=str(path),
            source_sha256=source_sha256 or "",
            slice_sha256="slice",
            page_roles=selection,
            page_map={"1": 1},
        )
        return output_dir / f"{normalized}_{fy}.pdf", manifest

    monkeypatch.setattr("src.etl.pdf_slicer._page_index", fake_page_index)
    monkeypatch.setattr("src.etl.pdf_slicer.request_json", fake_request)
    monkeypatch.setattr("src.etl.pdf_slicer.slice_report", fake_slice_report)

    assert slice_reports(settings, SliceOptions(workers=2))
    assert len(llm_threads) == 2
    assert main_thread not in llm_threads
    assert len(pdf_threads) == 4
    assert set(pdf_threads) == {main_thread}


@pytest.mark.parametrize(
    "overrides",
    [
        {"currency": "USD"},
        {"profile": "other"},
        {"model": "new-model"},
    ],
)
def test_extract_cache_settings_and_thread_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overrides: dict[str, str]
) -> None:
    pytest.importorskip("pymupdf")
    from src.etl import report_extractor

    slices = tmp_path / "slices"
    base = slices / "TEST" / "2022_annual_report"
    pdf = base.with_suffix(".pdf")
    pdf.parent.mkdir(parents=True)
    pdf.write_bytes(b"pdf")
    digest = sha256_file(pdf)
    manifest = SliceManifest(
        ticker="TEST",
        fy=2022,
        kind="annual_report",
        slice_sha256=digest,
        page_map={"1": 42},
        selection_source="manual",
        source_pdf="source.pdf",
        source_sha256="source",
        page_roles=_page_selection(),
    )
    existing = EvidenceFile.model_validate(
        {
            "ticker": "TEST",
            "fy": 2022,
            "kind": "annual_report",
            "slice_sha256": digest,
            "page_map": {"1": 42},
            "profile": "mistral",
            "model": "model",
            "mode": "text",
            "expected_currency": "EUR",
            "extraction": {"reports": [_report("EUR")]},
        }
    )
    write_json_atomic(base.with_suffix(".slice.json"), manifest.model_dump(mode="json"))
    write_json_atomic(base.with_suffix(".evidence.json"), existing.model_dump(mode="json"))
    extract = ExtractSettings(
        default_profile="mistral",
        profiles={
            "mistral": ExtractProfile(
                base_url="https://test", api_key_env="TEST_KEY", model="model"
            ),
            "other": ExtractProfile(
                base_url="https://other", api_key_env="OTHER_KEY", model="other-model"
            ),
        },
    )
    settings = AppSettings(base_dir=tmp_path, report_slices_dir=slices, extract=extract)
    main_thread = get_ident()
    current_currency = "EUR"
    pdf_threads: list[int] = []
    llm_threads: list[int] = []
    resolve_calls: list[tuple[str, str]] = []

    def fake_infer(settings: AppSettings, ticker: str, override: str | None = None) -> str:
        nonlocal current_currency
        current_currency = override or "EUR"
        return current_currency

    def fake_resolve(
        settings: ExtractSettings, name: str | None = None, model: str | None = None
    ) -> ResolvedExtractProfile:
        selected = name or settings.default_profile
        resolved_model = model or settings.profiles[selected].model
        resolve_calls.append((selected, resolved_model))
        return _profile(selected, resolved_model)

    def fake_page_inputs(
        pdf: Path,
        manifest: SliceManifest,
        force_vision: bool,
        render_images: bool = True,
    ) -> tuple[list[dict[str, Any]], str]:
        pdf_threads.append(get_ident())
        return [{"type": "text", "text": "statement"}], "text"

    def fake_request(profile: Any, instructions: str, content: Any, schema: Any) -> Any:
        llm_threads.append(get_ident())
        assert schema is ExtractionBatch
        return ExtractionBatch.model_validate({"reports": [_report(current_currency)]})

    monkeypatch.setattr(report_extractor, "infer_currency", fake_infer)
    monkeypatch.setattr(report_extractor, "resolve_extract_profile", fake_resolve)
    monkeypatch.setattr(report_extractor, "page_inputs", fake_page_inputs)
    monkeypatch.setattr(report_extractor, "request_json", fake_request)

    baseline = report_extractor.ExtractOptions(currency="EUR")
    assert report_extractor.extract_reports(settings, baseline) == []
    assert not pdf_threads and not llm_threads and not resolve_calls

    options = report_extractor.ExtractOptions.model_validate(
        {"currency": "EUR", "workers": 2, **overrides}
    )
    paths = report_extractor.extract_reports(settings, options)
    assert len(paths) == 1 and paths[0].name.endswith(".evidence.json")
    assert len(resolve_calls) == 1
    assert pdf_threads == [main_thread]
    assert len(llm_threads) == 1 and llm_threads[0] != main_thread

    saved = EvidenceFile.model_validate_json(paths[0].read_text(encoding="utf-8"))
    expected_profile = overrides.get("profile", "mistral")
    expected_model = overrides.get("model", extract.profiles[expected_profile].model)
    assert (saved.expected_currency, saved.profile, saved.model) == (
        overrides.get("currency", "EUR"),
        expected_profile,
        expected_model,
    )
