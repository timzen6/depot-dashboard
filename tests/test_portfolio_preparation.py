from datetime import date

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.portfolio import PortfolioEngine
from src.app.logic.portfolio import (
    COUNTRY_EXPOSURE_SCHEMA,
    SECTOR_EXPOSURE_SCHEMA,
    PortfolioKPIs,
    PreparedPortfolio,
    prepare_portfolio,
)
from src.app.logic.startpage import calculate_multiple_portfolio_metrics
from src.config.models import Portfolio, PortfolioType, Position
from src.core.domain_models import ETF_ALLOCATION_SCHEMA, Transaction, TransactionType
from src.research.dataset import MarketDataset

_DATES = (date(2026, 1, 1), date(2026, 1, 2))
_PRICE_SCHEMA = {
    "ticker": pl.String,
    "date": pl.Date,
    "close": pl.Float64,
    "currency": pl.String,
    "dividend": pl.Float64,
    "stock_splits": pl.Float64,
}
_METADATA_SCHEMA = {
    "ticker": pl.String,
    "asset_type": pl.String,
    "sector": pl.String,
    "country": pl.String,
    "short_name": pl.String,
}
_SUMMARY_COLUMNS = [
    "portfolio_name",
    "current",
    "current_yoy_dividend",
    "latest",
    "yoy_return",
    "usa_percentage",
    "europe_percentage",
    "stock_percentage",
]


def _prices(closes: dict[str, float]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "ticker": ticker,
                "date": day,
                "close": close,
                "currency": "EUR",
                "dividend": 0.0,
                "stock_splits": 0.0,
            }
            for ticker, close in closes.items()
            for day in _DATES
        ],
        schema=_PRICE_SCHEMA,
    )


def _metadata(*assets: tuple[str, str, str | None, str | None]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "ticker": ticker,
                "asset_type": asset_type,
                "sector": sector,
                "country": country,
                "short_name": ticker,
            }
            for ticker, asset_type, sector, country in assets
        ],
        schema=_METADATA_SCHEMA,
    )


def _allocations(rows: list[tuple[str, str, float]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=ETF_ALLOCATION_SCHEMA, orient="row")


def _portfolio(
    positions: list[Position],
    *,
    portfolio_type: PortfolioType = PortfolioType.ABSOLUTE,
    start_date: str | None = "2026-01-01",
    transactions: list[Transaction] | None = None,
) -> Portfolio:
    return Portfolio(
        name="test",
        display_name="Test Portfolio",
        type=portfolio_type,
        start_date=start_date,
        positions=positions,
        transactions=transactions or [],
    )


def _prepare(
    portfolio: Portfolio,
    prices: pl.DataFrame,
    metadata: pl.DataFrame,
    sector_weights: pl.DataFrame | None = None,
    country_weights: pl.DataFrame | None = None,
) -> PreparedPortfolio | None:
    return prepare_portfolio(
        portfolio,
        prices,
        metadata,
        FXEngine(prices),
        PortfolioEngine(),
        _allocations([]) if sector_weights is None else sector_weights,
        _allocations([]) if country_weights is None else country_weights,
    )


def _latest(ticker: str, asset_type: str, value: float) -> dict[str, object]:
    return {"ticker": ticker, "asset_type": asset_type, "position_value_EUR": value}


def _country(
    ticker: str,
    asset_type: str,
    country: str,
    region: str,
    value: float,
) -> dict[str, object]:
    return {
        "ticker": ticker,
        "group": "Core",
        "position_value_EUR": value,
        "country": country,
        "region": region,
        "asset_type": asset_type,
    }


def _prepared(
    latest_rows: list[dict[str, object]],
    country_rows: list[dict[str, object]],
) -> PreparedPortfolio:
    return PreparedPortfolio(
        history=pl.DataFrame(),
        kpis=PortfolioKPIs(1.0, 0.0, 1.0, 0.0, 0.0, "2026-01-01", "2026-01-02"),
        latest=pl.DataFrame(
            latest_rows,
            schema={
                "ticker": pl.String,
                "asset_type": pl.String,
                "position_value_EUR": pl.Float64,
            },
        ),
        sector_exposures=pl.DataFrame(schema=SECTOR_EXPOSURE_SCHEMA),
        country_exposures=pl.DataFrame(country_rows, schema=COUNTRY_EXPOSURE_SCHEMA),
    )


def _summarize(
    monkeypatch: pytest.MonkeyPatch,
    prepared: PreparedPortfolio,
) -> dict[str, object]:
    prices = _prices({"STOCK": 100.0})
    data = MarketDataset(
        prices=prices,
        fundamentals=pl.DataFrame(),
        metadata=_metadata(("STOCK", "stock", "Technology", "United States")),
    )
    monkeypatch.setattr("src.app.logic.startpage.prepare_portfolio", lambda *_: prepared)
    result = calculate_multiple_portfolio_metrics(
        data,
        [_portfolio([Position(ticker="STOCK", shares=1.0, group="Core")])],
        FXEngine(prices),
        PortfolioEngine(),
        _allocations([]),
        _allocations([]),
    )
    return result.row(0, named=True)


def test_prepare_portfolio_preserves_partial_and_zero_etf_weights() -> None:
    prices = _prices({"STOCK": 100.0, "ETF": 200.0})
    portfolio = _portfolio(
        [
            Position(ticker="STOCK", shares=2.0, group="Core"),
            Position(ticker="ETF", shares=1.0, group="Core"),
        ]
    )
    metadata = _metadata(
        ("STOCK", "stock", "Technology", "United States"),
        ("ETF", "etf", None, None),
    )

    prepared = _prepare(
        portfolio,
        prices,
        metadata,
        _allocations([("ETF", "Technology", 0.25), ("ETF", "Healthcare", 0.0)]),
        _allocations([("ETF", "United States", 0.25), ("ETF", "Germany", 0.0)]),
    )

    assert prepared is not None
    assert prepared.history.height == 4
    assert prepared.latest.filter(pl.col("ticker") == "STOCK")["short_name"].item() == "STOCK"
    assert prepared.sector_exposures.schema == SECTOR_EXPOSURE_SCHEMA
    assert prepared.country_exposures.schema == COUNTRY_EXPOSURE_SCHEMA
    assert prepared.sector_exposures.filter(pl.col("ticker") == "ETF").sort("sector").select(
        "sector", "position_value_EUR"
    ).to_dicts() == [
        {"sector": "Healthcare", "position_value_EUR": 0.0},
        {"sector": "Technology", "position_value_EUR": 50.0},
    ]
    assert prepared.country_exposures.filter(pl.col("ticker") == "ETF").sort("country").select(
        "country", "region", "position_value_EUR"
    ).to_dicts() == [
        {"country": "Germany", "region": "Europe", "position_value_EUR": 0.0},
        {"country": "United States", "region": "USA", "position_value_EUR": 50.0},
    ]
    assert prepared.country_exposures["position_value_EUR"].sum() == 250.0


def test_missing_etf_composition_is_full_value_unknown() -> None:
    prices = _prices({"ETF": 200.0})
    prepared = _prepare(
        _portfolio([Position(ticker="ETF", shares=1.0, group="Core")]),
        prices,
        _metadata(("ETF", "etf", None, None)),
    )

    assert prepared is not None
    assert prepared.sector_exposures.select("sector", "position_value_EUR").to_dicts() == [
        {"sector": "Unknown", "position_value_EUR": 200.0}
    ]
    assert prepared.country_exposures.select(
        "country", "region", "position_value_EUR"
    ).to_dicts() == [{"country": "Unknown", "region": "Unknown", "position_value_EUR": 200.0}]


def test_prepare_portfolio_returns_typed_empty_exposures() -> None:
    prices = _prices({"FX": 100.0})
    prepared = _prepare(
        _portfolio([Position(ticker="FX", shares=1.0, group="Core")]),
        prices,
        _metadata(("FX", "fx", None, None)),
    )

    assert prepared is not None
    assert prepared.sector_exposures.is_empty()
    assert prepared.country_exposures.is_empty()
    assert prepared.sector_exposures.schema == SECTOR_EXPOSURE_SCHEMA
    assert prepared.country_exposures.schema == COUNTRY_EXPOSURE_SCHEMA


@pytest.mark.parametrize(
    ("region", "expected_usa", "expected_europe"),
    [("USA", 100.0, 0.0), ("Europe", 0.0, 100.0)],
)
def test_startpage_summary_distinguishes_zero_from_missing_regions(
    monkeypatch: pytest.MonkeyPatch,
    region: str,
    expected_usa: float,
    expected_europe: float,
) -> None:
    prepared = _prepared(
        [_latest("STOCK", "stock", 100.0)],
        [_country("STOCK", "STOCK", region, region, 100.0)],
    )

    row = _summarize(monkeypatch, prepared)

    assert row["usa_percentage"] == expected_usa
    assert row["europe_percentage"] == expected_europe
    assert row["stock_percentage"] == 100.0


@pytest.mark.parametrize("value", [0.0, -100.0, float("nan"), float("inf"), float("-inf")])
def test_startpage_summary_marks_invalid_exposure_totals_unavailable(
    monkeypatch: pytest.MonkeyPatch,
    value: float,
) -> None:
    prepared = _prepared(
        [_latest("STOCK", "stock", value)],
        [_country("STOCK", "STOCK", "United States", "USA", value)],
    )

    row = _summarize(monkeypatch, prepared)

    assert row["usa_percentage"] is None
    assert row["europe_percentage"] is None
    assert row["stock_percentage"] is None


def test_startpage_summary_uses_distinct_stock_and_regional_denominators(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prepared = _prepared(
        [_latest("STOCK", "stock", 100.0), _latest("ETF", "etf", 200.0)],
        [
            _country("STOCK", "STOCK", "United States", "USA", 100.0),
            _country("ETF", "ETF", "United States", "USA", 50.0),
            _country("ETF", "ETF", "Germany", "Europe", 50.0),
        ],
    )

    row = _summarize(monkeypatch, prepared)

    assert row["usa_percentage"] == pytest.approx(150 / 200 * 100)
    assert row["europe_percentage"] == pytest.approx(50 / 200 * 100)
    assert row["stock_percentage"] == pytest.approx(100 / 300 * 100)


def test_startpage_no_history_is_explicitly_unavailable() -> None:
    prices = _prices({"OTHER": 100.0})
    data = MarketDataset(prices=prices, fundamentals=pl.DataFrame(), metadata=pl.DataFrame())

    result = calculate_multiple_portfolio_metrics(
        data,
        [_portfolio([Position(ticker="STOCK", shares=1.0, group="Core")])],
        FXEngine(prices),
        PortfolioEngine(),
        _allocations([]),
        _allocations([]),
    )

    assert result.columns == _SUMMARY_COLUMNS
    row = result.row(0, named=True)
    assert row["portfolio_name"] == "Test Portfolio"
    assert all(row[column] is None for column in _SUMMARY_COLUMNS[1:])


def test_startpage_missing_start_date_is_explicitly_unavailable() -> None:
    prices = _prices({"STOCK": 100.0})
    data = MarketDataset(prices=prices, fundamentals=pl.DataFrame(), metadata=pl.DataFrame())

    result = calculate_multiple_portfolio_metrics(
        data,
        [
            _portfolio(
                [Position(ticker="STOCK", shares=1.0, group="Core")],
                start_date=None,
            )
        ],
        FXEngine(prices),
        PortfolioEngine(),
        _allocations([]),
        _allocations([]),
    )

    assert result.columns == _SUMMARY_COLUMNS
    assert all(result.row(0, named=True)[column] is None for column in _SUMMARY_COLUMNS[1:])


def test_startpage_unexpected_preparation_errors_surface(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*_: object) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr("src.app.logic.startpage.prepare_portfolio", fail)
    prices = _prices({"STOCK": 100.0})
    data = MarketDataset(
        prices=prices,
        fundamentals=pl.DataFrame(),
        metadata=_metadata(("STOCK", "stock", "Technology", "United States")),
    )

    with pytest.raises(RuntimeError, match="boom"):
        calculate_multiple_portfolio_metrics(
            data,
            [_portfolio([Position(ticker="STOCK", shares=1.0, group="Core")])],
            FXEngine(prices),
            PortfolioEngine(),
            _allocations([]),
            _allocations([]),
        )


def test_sold_holding_remains_in_history_but_not_open_tickers() -> None:
    prices = _prices({"KEEP": 100.0, "SOLD": 50.0})
    portfolio = _portfolio(
        [
            Position(ticker="KEEP", shares=1.0, group="Core"),
            Position(ticker="SOLD", shares=1.0, group="Core"),
        ],
        portfolio_type=PortfolioType.TRANSACTIONAL,
        transactions=[
            Transaction(
                date=_DATES[1],
                ticker="SOLD",
                type=TransactionType.SELL,
                shares=1.0,
            )
        ],
    )
    metadata = _metadata(
        ("KEEP", "stock", "Technology", "United States"),
        ("SOLD", "stock", "Healthcare", "Germany"),
    )

    prepared = _prepare(portfolio, prices, metadata)

    assert prepared is not None
    assert prepared.history.filter(pl.col("ticker") == "SOLD").height == 2
    assert prepared.latest.filter(pl.col("ticker") == "SOLD")["shares"].item() == 0.0
    assert PortfolioEngine().get_open_tickers(portfolio, prices) == ["KEEP"]
