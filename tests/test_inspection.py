import json
import sys
from pathlib import Path

import polars as pl
import pytest

from src.config.models import Portfolio, PortfoliosConfig, PortfolioType, Position
from src.config.settings import AppSettings, Config, UniverseConfig
from src.inspection import inspect_currency, inspect_portfolio, inspect_schema, main


def make_config(settings: AppSettings) -> Config:
    portfolio = Portfolio(
        name="qc_internal",
        display_name="Quality Core",
        type=PortfolioType.ABSOLUTE,
        positions=[Position(ticker="TEST", shares=1.0)],
    )
    return Config(
        universe=UniverseConfig(stocks=["TEST"], price_only=["EURUSD=X"]),
        settings=settings,
        portfolios=PortfoliosConfig(portfolios={"qc_internal": portfolio}),
    )


def test_inspections_read_parquet_without_creating_or_modifying_files(tmp_path: Path) -> None:
    settings = AppSettings(base_dir=tmp_path / "data", curated_dir=tmp_path / "curated" / "annual")
    settings.metadata_dir.mkdir(parents=True)
    settings.prices_dir.mkdir(parents=True)
    settings.fundamentals_dir.mkdir(parents=True)
    pl.DataFrame({"ticker": ["TEST"], "currency": ["USD"]}).write_parquet(
        settings.metadata_dir / "asset_metadata.parquet"
    )
    pl.DataFrame({"ticker": ["TEST"], "currency": ["USD"]}).write_parquet(
        settings.prices_dir / "TEST.parquet"
    )
    pl.DataFrame({"ticker": ["TEST"], "currency": ["EUR"]}).write_parquet(
        settings.fundamentals_dir / "TEST.parquet"
    )
    config = make_config(settings)
    before = sorted(tmp_path.rglob("*"))

    schema = inspect_schema(settings)
    currency = inspect_currency(config)

    assert schema["parquet"]["prices"]["file_count"] == 1
    assert schema["parquet"]["prices"]["schemas"][0]["columns"] == {
        "ticker": "String",
        "currency": "String",
    }
    assert currency["configured_exchange_rate_tickers"] == ["EURUSD=X"]
    assert currency["observed_currencies"] == {
        "metadata": ["USD"],
        "prices": ["USD"],
        "fundamentals": ["EUR"],
    }
    assert sorted(tmp_path.rglob("*")) == before


def test_missing_data_directories_are_not_created(tmp_path: Path) -> None:
    settings = AppSettings(
        base_dir=tmp_path / "missing", curated_dir=tmp_path / "curated" / "annual"
    )

    result = inspect_schema(settings)

    assert result["parquet"]["prices"]["file_count"] == 0
    assert not settings.base_dir.exists()


def test_portfolio_defaults_are_matched_against_display_names() -> None:
    config = make_config(
        AppSettings(
            default_portfolio="Quality Core",
            default_portfolio_filter=["Quality Core"],
        )
    )

    result = inspect_portfolio(config)

    assert result["missing_defaults"] == []
    assert result["portfolios"]["qc_internal"]["display_name"] == "Quality Core"
    assert result["portfolios"]["qc_internal"]["tickers"] == ["TEST"]

    config.settings.default_portfolio_filter.append("Missing")
    assert inspect_portfolio(config)["missing_defaults"] == ["Missing"]


def test_portfolio_cli_prints_json_before_exiting_nonzero_for_missing_defaults(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    config = make_config(AppSettings(default_portfolio="Missing"))
    monkeypatch.setattr("src.inspection.load_config", lambda: config)
    monkeypatch.setattr(sys, "argv", ["src.inspection", "portfolio"])

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 1
    output = json.loads(capsys.readouterr().out)
    assert output["missing_defaults"] == ["Missing"]
