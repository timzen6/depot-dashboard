"""Exercise MCP handlers with synthetic local research snapshots."""

import asyncio
import json
import math
import os
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest

import src.mcp_server.reader as reader_module
from src.analysis.fx import FXEngine
from src.config.landing_page import LandingPageConfig
from src.mcp_server import server
from src.mcp_server.models import NamedDcfScenarioInput
from src.mcp_server.reader import ResearchReader, ResearchSnapshot
from src.research.dataset import MarketDataset

LATEST = date(2026, 12, 22)


class StaticReader:
    def __init__(self, snapshot: ResearchSnapshot) -> None:
        self._snapshot = snapshot

    def snapshot(self) -> ResearchSnapshot:
        return self._snapshot


def _snapshot() -> ResearchSnapshot:
    currencies = {"ONE": "EUR", "TWO": "USD", "KRW": "KRW", "UK": "GBp"}
    statement_currencies = {**currencies, "UK": "GBP"}
    metadata = pl.DataFrame(
        [
            {
                "ticker": ticker,
                "name": name,
                "short_name": short_name,
                "asset_type": "stock",
                "currency": currencies[ticker],
                "exchange": "TEST",
                "sector": sector,
                "industry": "Testing",
                "country": country,
            }
            for ticker, name, short_name, sector, country in [
                ("ONE", "Alpha Incorporation", "Alpha [Group]", "Technology", "Germany"),
                ("TWO", "Beta", "Beta", "Technology", "US"),
                ("KRW", "Korean Won Co", "Korean", "Technology", "Korea"),
                ("UK", "British Co", "British", "Financials", "UK"),
            ]
        ]
    )
    start = LATEST - timedelta(days=309)
    prices = pl.DataFrame(
        [
            {
                "ticker": ticker,
                "date": start + timedelta(days=day),
                "close": float(100 + day),
                "currency": currency,
                "pe_ratio": 25.0,
                "fcf_yield": 0.02,
                "dividend_yield": 0.01,
                "forward_pe": 20.0,
                "fcf": 120.0,
                "fcf_shares": 100.0,
                "fcf_currency": statement_currencies[ticker],
                "fcf_source": "TTM",
                "fcf_metric_date": date(2026, 12, 15),
            }
            for ticker, currency in currencies.items()
            for day in range(310)
        ]
    )
    fx_prices = pl.DataFrame(
        {
            "ticker": ["EURUSD=X", "EURGBP=X"],
            "date": [LATEST, LATEST],
            "close": [1.25, 0.85],
        }
    )
    prices = pl.concat([prices, fx_prices], how="diagonal_relaxed")
    fundamentals = pl.DataFrame(
        [
            {
                "ticker": ticker,
                "date": date(year, 12, 15),
                "report_date": date(year, 12, 31),
                "period_type": "annual",
                "currency": statement_currencies[ticker],
                "revenue": revenue,
                "net_income": revenue * 0.10,
                "free_cash_flow": revenue * 0.09,
                "diluted_average_shares": 100.0,
                "net_profit_margin": 0.10,
                "revenue_growth": 0.05,
                "revenue_growth_5y_avg": 0.04,
                "diluted_eps": revenue * 0.10 / 100.0,
                "cash_conversion_ratio": 0.90,
            }
            for ticker in currencies
            for year in range(2022, 2027)
            for revenue in [1000.0 * 1.05 ** (year - 2022)]
        ]
    )
    dataset = MarketDataset(prices, fundamentals, metadata)
    landing_config = LandingPageConfig(watchlist_tickers=["TWO", "NEW", "ONE"])
    return ResearchSnapshot(dataset, landing_config, FXEngine(prices))


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(server, "reader", StaticReader(_snapshot()))


def _rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    return [dict(zip(payload["columns"], row, strict=True)) for row in payload["data"]]


def _scenario(name: str, **overrides: Any) -> NamedDcfScenarioInput:
    values: dict[str, Any] = {
        "projected_margin_5y": 0.12,
        "projected_margin_10y": 0.12,
        "projected_growth_5y": 0.08,
        "projected_growth_10y": 0.05,
        "discount_rate": 0.10,
        "terminal_pe": 20.0,
        "constant_cc": 0.90,
    }
    values.update(overrides)
    return NamedDcfScenarioInput(name=name, **values)


def test_list_universe_filters_and_preserves_watchlist_order(client: None) -> None:
    assert [row["ticker"] for row in _rows(server.list_universe())] == [
        "KRW",
        "ONE",
        "TWO",
        "UK",
    ]
    filtered = server.list_universe(sector="technology", country="GERMANY", query="[group]")
    assert [row["ticker"] for row in _rows(filtered)] == ["ONE"]

    watchlist = _rows(server.list_universe(watchlist="core"))
    assert [row["ticker"] for row in watchlist] == ["TWO", "NEW", "ONE"]
    assert watchlist[1]["name"] is None
    assert "cost_basis" not in watchlist[0]


def test_stock_context_supports_multiple_tickers_and_category_subsets(client: None) -> None:
    result = server.get_stock_context(["TWO", "ONE"], ["fundamentals", "valuation"], annual_years=2)

    assert set(result) == {"fundamentals", "valuation"}
    fundamental_rows = _rows(result["fundamentals"])
    assert [row["ticker"] for row in fundamental_rows] == ["ONE", "ONE", "TWO", "TWO"]
    assert {row["report_date"] for row in fundamental_rows} == {"2025-12-31", "2026-12-31"}
    assert [row["ticker"] for row in _rows(result["valuation"])] == ["ONE", "TWO"]
    json.dumps(result, allow_nan=False)


def test_two_step_named_bear_base_bull_reverse_dcf(client: None) -> None:
    baseline = server.get_dcf_baseline("TWO")
    assert baseline["ticker"] == "TWO"
    assert baseline["base_year_date"] == "2026-12-31"
    assert baseline["revenue_growth"] == 0.05
    assert baseline["revenue_growth_5y_avg"] == 0.04
    assert {key for key in baseline if "revenue_growth" in key} == {
        "revenue_growth",
        "revenue_growth_5y_avg",
    }
    assert len(baseline["annual_history"]) == 5
    assert baseline["current_price_eur"] == pytest.approx(baseline["current_price"] / 1.25)
    assert {"current_pe", "model_p50", "sector_pe"} <= set(baseline)

    result = server.run_reverse_dcf(
        "TWO",
        [
            _scenario(
                "Bear",
                projected_margin_5y=0.08,
                projected_margin_10y=0.08,
                projected_growth_5y=0.03,
                projected_growth_10y=0.02,
                terminal_pe=12.0,
            ),
            _scenario("Base"),
            _scenario(
                "Bull",
                projected_margin_5y=0.16,
                projected_margin_10y=0.16,
                projected_growth_5y=0.12,
                projected_growth_10y=0.06,
                terminal_pe=24.0,
            ),
        ],
    )

    assert result["base_year_date"] == baseline["base_year_date"]
    assert result["current_price"] == baseline["current_price"]
    assert result["current_price_date"] == baseline["current_price_date"]
    assert result["current_price_eur"] == baseline["current_price_eur"]
    assert result["current_price_eur_fx_reason"] is None

    scenarios = result["scenarios"]
    assert [scenario["name"] for scenario in scenarios] == ["Bear", "Base", "Bull"]
    native_values = []
    for scenario in scenarios:
        native = scenario["result"]["total_value_per_share"]
        native_values.append(native)
        assert scenario["value_per_share_eur"] == pytest.approx(native / 1.25)
        premium = scenario["value_premium_pct"]
        assert math.isfinite(premium)
        assert premium == pytest.approx(native / result["current_price"] - 1)
        assert scenario["result"]["implied_fcf_yield_y1"] is not None
        assert scenario["result"]["forward_fcf_yield_y1"] is not None
        assert scenario["result"]["tv_share"] is not None
        assert "implied_g" in scenario["result"]["terminal_pe_check"]
    assert native_values == sorted(native_values)
    json.dumps(result, allow_nan=False)


def test_krw_strict_eur_failure_preserves_native_scenario(client: None) -> None:
    baseline = server.get_dcf_baseline("KRW")
    assert baseline["current_price_eur"] is None
    assert "unsupported currency KRW" in baseline["current_price_eur_fx_reason"]

    result = server.run_reverse_dcf("KRW", [_scenario("Base")])
    scenario = result["scenarios"][0]
    assert scenario["result"]["total_value_per_share"] is not None
    assert scenario["value_per_share_eur"] is None
    assert "unsupported currency KRW" in scenario["value_eur_fx_reason"]


def test_gbp_pence_guard_disables_cross_currency_yields_only(client: None) -> None:
    baseline = server.get_dcf_baseline("UK")
    assert baseline["currency"] == "GBP"
    assert baseline["price_currency"] == "GBp"
    assert baseline["current_price"] == 409.0
    assert baseline["observed_fcf_yield"] is None
    assert baseline["annual_fcf_yield"] is None

    result = server.run_reverse_dcf("UK", [_scenario("Base")])
    assert result["current_price"] == baseline["current_price"]
    assert result["current_price_eur"] == baseline["current_price_eur"]
    scenario = result["scenarios"][0]
    assert scenario["value_premium_pct"] is None
    assert scenario["result"]["forward_fcf_yield_y1"] is None
    assert scenario["result"]["implied_fcf_yield_y1"] is not None
    assert scenario["result"]["total_value_per_share"] is not None
    assert scenario["value_per_share_eur"] == pytest.approx(
        scenario["result"]["total_value_per_share"] / 0.85
    )


def test_unknown_tickers_and_invalid_scenarios_are_structured(client: None) -> None:
    calls = [
        lambda: server.get_stock_context(["ONE", "MISSING"], ["timing"]),
        lambda: server.get_dcf_baseline("MISSING"),
        lambda: server.run_reverse_dcf("MISSING", [_scenario("Base")]),
    ]
    for call in calls:
        result = call()
        assert result["error"]["code"] == "unknown_ticker"
        assert result["error"]["details"]["tickers"] == ["MISSING"]
        assert "list_universe" in result["error"]["message"]

    invalid = server.run_reverse_dcf("ONE", [_scenario("Bad", discount_rate=-1.0)])
    assert invalid["error"]["code"] == "invalid_scenario"
    assert "decimal ratios" in invalid["error"]["message"]


def test_lazy_reader_refreshes_on_parquet_curated_json_and_landing_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config_dir = tmp_path / "config"
    data_dir = tmp_path / "market" / "prices"
    config_dir.mkdir(parents=True)
    data_dir.mkdir(parents=True)
    (config_dir / "config.yaml").write_text(
        "settings: {base_dir: market, curated_dir: curated}\n", encoding="utf-8"
    )
    landing_path = config_dir / "landing_page.yaml"
    landing_path.write_text("watchlist_tickers: [ONE]\n", encoding="utf-8")
    parquet_path = data_dir / "ONE.parquet"
    pl.DataFrame({"ticker": ["ONE"]}).write_parquet(parquet_path)
    calls: list[int] = []

    def fake_load(settings: Any, landing: LandingPageConfig) -> MarketDataset:
        calls.append(len(calls) + 1)
        return MarketDataset(
            pl.DataFrame({"ticker": ["ONE"], "date": [LATEST], "close": [float(len(calls))]}),
            pl.DataFrame(),
            pl.DataFrame(),
        )

    monkeypatch.setattr(reader_module, "load_market_dataset", fake_load)
    reader = ResearchReader(tmp_path)
    first = reader.snapshot()
    assert reader.snapshot() is first
    assert len(calls) == 1

    stat = parquet_path.stat()
    os.utime(parquet_path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
    assert reader.snapshot().dataset.prices["close"].item() == 2.0

    landing_path.write_text("watchlist_tickers: [TWO, ONE]\n", encoding="utf-8")
    refreshed = reader.snapshot()
    assert refreshed.dataset.prices["close"].item() == 3.0
    assert refreshed.landing_config.watchlist_tickers == ["TWO", "ONE"]
    assert len(calls) == 3

    curated_path = tmp_path / "curated" / "ONE.json"
    curated_path.parent.mkdir()
    curated_path.write_text('{"reports": []}\n', encoding="utf-8")
    assert reader.snapshot().dataset.prices["close"].item() == 4.0
    assert len(calls) == 4


def test_invalid_landing_config_maps_to_data_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir(parents=True)
    (config_dir / "config.yaml").write_text(
        "settings: {base_dir: market, curated_dir: curated}\n", encoding="utf-8"
    )
    (config_dir / "landing_page.yaml").write_text("invalid_key: true\n", encoding="utf-8")
    monkeypatch.setattr(server, "reader", ResearchReader(tmp_path))

    result = server.list_universe()

    assert result["error"]["code"] == "data_error"
    assert "landing_page.yaml" in result["error"]["message"]


def test_reader_loads_real_parquet_relative_to_root_from_another_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "root"
    config_dir = root / "config"
    metadata_dir = root / "market" / "metadata"
    prices_dir = root / "market" / "prices"
    config_dir.mkdir(parents=True)
    metadata_dir.mkdir(parents=True)
    prices_dir.mkdir(parents=True)
    (config_dir / "config.yaml").write_text(
        "settings: {base_dir: market, curated_dir: curated, archive_dir: archive, "
        "etf_config_dir: etfs}\n",
        encoding="utf-8",
    )
    (config_dir / "landing_page.yaml").write_text("watchlist_tickers: [ONE]\n", encoding="utf-8")
    pl.DataFrame({"ticker": ["ONE"], "name": ["Alpha"]}).write_parquet(
        metadata_dir / "asset_metadata.parquet"
    )
    pl.DataFrame(
        {"ticker": ["ONE"], "date": [LATEST], "close": [10.0], "currency": ["EUR"]}
    ).write_parquet(prices_dir / "ONE.parquet")
    other_cwd = tmp_path / "other"
    other_cwd.mkdir()
    monkeypatch.chdir(other_cwd)

    snapshot = ResearchReader(root).snapshot()

    assert snapshot.dataset.metadata["ticker"].to_list() == ["ONE"]
    assert snapshot.dataset.prices["close"].to_list() == [10.0]
    assert snapshot.landing_config.watchlist_tickers == ["ONE"]


def test_fastmcp_protocol_schemas_and_result_serialization(client: None) -> None:
    tools = asyncio.run(server.mcp.list_tools())
    by_name = {tool.name: tool for tool in tools}
    assert set(by_name) == {
        "list_universe",
        "get_stock_context",
        "get_dcf_baseline",
        "run_reverse_dcf",
    }
    category_schema = by_name["get_stock_context"].inputSchema["properties"]["categories"]
    assert category_schema["items"]["enum"] == ["fundamentals", "valuation", "timing"]
    scenario_schema = by_name["run_reverse_dcf"].inputSchema["$defs"]["NamedDcfScenarioInput"]
    assert scenario_schema["properties"]["name"]["type"] == "string"
    assert "decimal ratio" in scenario_schema["properties"]["discount_rate"]["description"]

    context_content, context_payload = asyncio.run(
        server.mcp.call_tool("get_stock_context", {"tickers": ["ONE"], "categories": ["valuation"]})
    )
    assert context_content
    assert set(context_payload) == {"valuation"}
    json.dumps(context_payload, allow_nan=False)

    content, payload = asyncio.run(
        server.mcp.call_tool(
            "run_reverse_dcf",
            {"ticker": "TWO", "scenarios": [_scenario("Base").model_dump()]},
        )
    )
    assert content
    assert payload["ticker"] == "TWO"
    assert payload["scenarios"][0]["name"] == "Base"
    assert math.isfinite(payload["scenarios"][0]["value_premium_pct"])
    json.dumps(payload, allow_nan=False)
