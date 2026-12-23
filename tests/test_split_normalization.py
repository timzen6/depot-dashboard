"""Split, price-basis, and currency-label regression tests.

All data is synthetic. Economic P/E is fixed at 50 in every split scenario, so any step in
the computed P/E around the split date is an artefact of a share-basis mismatch. Price
reload tests also preserve a single consistent currency basis across incremental updates.
"""

import math
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest
from loguru import logger

from src.analysis.metrics import MetricsEngine
from src.analysis.split_normalization import normalize_fundamentals_for_splits
from src.analysis.ttm import TTMEngine
from src.analysis.valuation_baseline import ValuationBaselineEngine, reliable_model_references
from src.core.domain_models import STOCK_PRICE_SCHEMA, AssetMetadata
from src.core.file_manager import ParquetStorage
from src.core.mapper import map_prices_to_df, map_ticker_info_to_asset_metadata
from src.etl.extract import DataExtractor
from src.etl.pipeline import ETLPipeline

TICKER = "TEST"
SPLIT_DATE = date(2024, 6, 3)
QUARTER_ENDS = [
    date(2023, 6, 30),
    date(2023, 9, 30),
    date(2023, 12, 31),
    date(2024, 3, 31),  # last pre-split report
    date(2024, 6, 30),
    date(2024, 9, 30),
]
PRICE_DATES = [date(2024, 4, 15), date(2024, 5, 31), SPLIT_DATE, date(2024, 10, 15)]
ECONOMIC_PE = 50.0
SHARES_PRE = 100.0
EPS_PRE = 25.0  # per quarter on the pre-split basis -> annual 100
NET_INCOME_Q = EPS_PRE * SHARES_PRE


# ---------------------------------------------------------------------------
# Builders
# ---------------------------------------------------------------------------


def make_prices(factor: float) -> pl.DataFrame:
    """Split-only close: the raw pre-split price of 5000 divided by the split factor."""
    close = ECONOMIC_PE * EPS_PRE * 4 / factor
    n = len(PRICE_DATES)
    return pl.DataFrame(
        {
            "ticker": [TICKER] * n,
            "date": PRICE_DATES,
            "currency": ["USD"] * n,
            "open": [close] * n,
            "high": [close] * n,
            "low": [close] * n,
            "close": [close] * n,
            "adj_close": [close * 0.9] * n,  # deliberately different: must not be used
            "dividend": [0.0] * n,
            "stock_splits": [factor if d == SPLIT_DATE else 0.0 for d in PRICE_DATES],
        }
    )


def make_metadata(shares_outstanding: float | None, factor: float | None = None) -> pl.DataFrame:
    shares = shares_outstanding if factor is None else SHARES_PRE * factor
    return pl.DataFrame(
        {
            "ticker": [TICKER],
            "shares_outstanding": [shares],
            "forward_pe": [None],
            "forward_eps": [None],
            "trailing_eps": [999.0],  # must never override the calculated EPS
            "trailing_pe": [None],
            "trailing_peg_ratio": [None],
            "revenue_growth": [None],
        },
        schema_overrides={
            "shares_outstanding": pl.Float64,
            "forward_pe": pl.Float64,
            "forward_eps": pl.Float64,
            "trailing_pe": pl.Float64,
            "trailing_peg_ratio": pl.Float64,
            "revenue_growth": pl.Float64,
        },
    )


def make_quarterly(factor: float, provider_adjusted: bool = False) -> pl.DataFrame:
    """Six quarters, the first four reported before the split."""
    rows: list[dict[str, Any]] = []
    for report_date in QUARTER_ENDS:
        post_split = report_date > SPLIT_DATE
        on_new_basis = post_split or provider_adjusted
        rows.append(
            {
                "ticker": TICKER,
                "report_date": report_date,
                "currency": "USD",
                "period_type": "quarterly",
                "revenue": 10_000.0,
                "net_income": NET_INCOME_Q,
                "free_cash_flow": 2_000.0,
                "diluted_eps": EPS_PRE / factor if on_new_basis else EPS_PRE,
                "basic_eps": EPS_PRE / factor if on_new_basis else EPS_PRE,
                "share_issued": SHARES_PRE * factor if on_new_basis else SHARES_PRE,
                "diluted_average_shares": SHARES_PRE * factor if on_new_basis else SHARES_PRE,
                "basic_average_shares": SHARES_PRE * factor if on_new_basis else SHARES_PRE,
            }
        )
    return pl.DataFrame(rows)


def valuation(factor: float, quarterly: pl.DataFrame, metadata: pl.DataFrame) -> pl.DataFrame:
    return MetricsEngine().calculate_valuation_metrics(
        metadata=metadata,
        df_prices=make_prices(factor),
        df_annual=pl.DataFrame(),
        df_quarterly=quarterly,
    )


SPLIT_CASES = [
    pytest.param(5.0, id="keyence_5_to_1"),
    pytest.param(1.1, id="air_liquide_1.1_to_1"),
    pytest.param(0.5, id="reverse_split"),
]


# ---------------------------------------------------------------------------
# Economic continuity across the split date
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("factor", SPLIT_CASES)
def test_pe_is_continuous_across_split(factor: float) -> None:
    result = valuation(factor, make_quarterly(factor), make_metadata(None, factor))
    assert result.height == len(PRICE_DATES)
    assert result["pe_ratio"].to_list() == pytest.approx([ECONOMIC_PE] * len(PRICE_DATES))


@pytest.mark.parametrize("factor", SPLIT_CASES)
def test_market_cap_is_continuous_across_split(factor: float) -> None:
    result = valuation(factor, make_quarterly(factor), make_metadata(None, factor))
    expected = ECONOMIC_PE * EPS_PRE * 4 * SHARES_PRE  # price(raw) * pre-split shares
    assert result["market_cap"].to_list() == pytest.approx([expected] * len(PRICE_DATES))


@pytest.mark.parametrize("factor", SPLIT_CASES)
def test_ps_and_fcf_yield_use_normalized_shares(factor: float) -> None:
    result = valuation(factor, make_quarterly(factor), make_metadata(None, factor))
    raw_price = ECONOMIC_PE * EPS_PRE * 4
    assert result["ps_ratio"].to_list() == pytest.approx(
        [raw_price * SHARES_PRE / 40_000.0] * len(PRICE_DATES)
    )
    assert result["fcf_yield"].to_list() == pytest.approx(
        [8_000.0 / SHARES_PRE / raw_price] * len(PRICE_DATES)
    )


def test_calculated_eps_is_not_overridden_by_metadata_trailing_eps() -> None:
    result = valuation(5.0, make_quarterly(5.0), make_metadata(None, 5.0))
    assert result["trailing_eps"].to_list() == pytest.approx([EPS_PRE * 4 / 5.0] * len(PRICE_DATES))


def test_shared_model_median_uses_split_normalized_pe_history() -> None:
    result = valuation(5.0, make_quarterly(5.0), make_metadata(None, 5.0))
    assert {"median_pe", "implied_eps", "fair_value"}.isdisjoint(result.columns)

    template = result.head(1).row(0, named=True)
    month_ends = [
        date(2024, 1, 31),
        date(2024, 2, 29),
        date(2024, 3, 31),
        date(2024, 4, 30),
        date(2024, 5, 31),
        SPLIT_DATE,
        date(2024, 7, 31),
        date(2024, 8, 31),
        date(2024, 9, 30),
        date(2024, 10, 31),
        date(2024, 11, 30),
        date(2024, 12, 31),
    ]
    pe_values = [48.0, 49.0, 50.0, 51.0, 52.0, 53.0, 54.0, 55.0, 56.0, 57.0, 58.0, 59.0]
    rows = []
    for index, (observation_date, pe_ratio) in enumerate(zip(month_ends, pe_values, strict=True)):
        row = template.copy()
        report_date = (
            date(2023, 12, 31) if observation_date < date(2024, 3, 31) else date(2024, 3, 31)
        )
        if index == len(month_ends) - 1:
            report_date = date(2024, 12, 15)
        row.update(
            {
                "date": observation_date,
                "close": pe_ratio * 5.0,
                "pe_ratio": pe_ratio,
                "eps": 5.0,
                "metric_date": report_date,
                "fcf_metric_date": report_date,
            }
        )
        rows.append(row)

    baselines = ValuationBaselineEngine().calculate(pl.DataFrame(rows, schema=result.schema))
    reference = reliable_model_references(baselines, "pe_ratio")

    assert reference.height == 1
    assert reference["model_p50"].item() == pytest.approx(53.5)
    assert reference["observation_count"].item() == 12


def test_without_normalization_pe_would_step_at_split() -> None:
    """Sanity check of the scenario: raw mixed-basis data really is broken."""
    ttm = TTMEngine().calculate_ttm_history(make_quarterly(5.0))
    # 3 pre-split quarters at 25 + 1 post-split quarter at 5 (last 4 reports)
    assert ttm["diluted_eps_ttm"].to_list()[-1] == pytest.approx(5.0 * 2 + 25.0 * 2)


# ---------------------------------------------------------------------------
# Row-level normalization
# ---------------------------------------------------------------------------


def test_mixed_basis_ttm_window_two_pre_two_post() -> None:
    quarters = pl.DataFrame(
        {
            "ticker": [TICKER] * 4,
            "report_date": [
                date(2024, 1, 31),
                date(2024, 4, 30),
                date(2024, 7, 31),
                date(2024, 10, 31),
            ],
            "currency": ["USD"] * 4,
            "period_type": ["quarterly"] * 4,
            "revenue": [1.0] * 4,
            "net_income": [2000.0] * 4,
            "diluted_eps": [20.0, 20.0, 10.0, 10.0],
            "diluted_average_shares": [100.0, 100.0, 200.0, 200.0],
            "basic_average_shares": [100.0, 100.0, 200.0, 200.0],
        }
    )
    prices = pl.DataFrame({"ticker": [TICKER], "date": [date(2024, 6, 3)], "stock_splits": [2.0]})
    normalized = normalize_fundamentals_for_splits(quarters, prices, make_metadata(200.0))
    assert normalized["diluted_eps"].to_list() == [10.0, 10.0, 10.0, 10.0]
    assert normalized["diluted_average_shares"].to_list() == [200.0] * 4
    assert normalized["net_income"].to_list() == [2000.0] * 4  # totals untouched
    assert TTMEngine().calculate_ttm_history(normalized)["diluted_eps_ttm"].item() == 40.0


def test_provider_adjusted_rows_are_not_double_adjusted() -> None:
    quarterly = make_quarterly(5.0, provider_adjusted=True)
    result = normalize_fundamentals_for_splits(
        quarterly, make_prices(5.0), make_metadata(None, 5.0)
    )
    assert result.equals(quarterly)


def test_mixed_provider_adjustment_is_detected_per_row() -> None:
    """Old rows restated by the provider, newer pre-split row still raw."""
    quarterly = make_quarterly(5.0)
    restated = quarterly.with_columns(
        pl.when(pl.col("report_date") == QUARTER_ENDS[0])
        .then(EPS_PRE / 5.0)
        .otherwise(pl.col("diluted_eps"))
        .alias("diluted_eps"),
        pl.when(pl.col("report_date") == QUARTER_ENDS[0])
        .then(SHARES_PRE * 5.0)
        .otherwise(pl.col("share_issued"))
        .alias("share_issued"),
    )
    result = normalize_fundamentals_for_splits(restated, make_prices(5.0), make_metadata(None, 5.0))
    assert result["diluted_eps"].to_list() == pytest.approx([EPS_PRE / 5.0] * len(QUARTER_ENDS))
    assert result["share_issued"].to_list() == pytest.approx([SHARES_PRE * 5.0] * len(QUARTER_ENDS))


def test_share_count_preference_falls_back_to_average_shares() -> None:
    quarterly = make_quarterly(5.0).with_columns(pl.lit(None, pl.Float64).alias("share_issued"))
    result = normalize_fundamentals_for_splits(
        quarterly, make_prices(5.0), make_metadata(None, 5.0)
    )
    assert result["diluted_eps"].to_list() == pytest.approx([EPS_PRE / 5.0] * len(QUARTER_ENDS))


def test_raw_input_frame_is_not_mutated() -> None:
    quarterly = make_quarterly(5.0)
    snapshot = quarterly.clone()
    normalize_fundamentals_for_splits(quarterly, make_prices(5.0), make_metadata(None, 5.0))
    assert quarterly.equals(snapshot)


def test_no_splits_returns_input_unchanged() -> None:
    quarterly = make_quarterly(1.0)
    prices = make_prices(1.0).with_columns(pl.lit(0.0).alias("stock_splits"))
    assert normalize_fundamentals_for_splits(quarterly, prices, None).equals(quarterly)


# ---------------------------------------------------------------------------
# Safe fallbacks
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("shares_outstanding", [None, 0.0, -5.0])
def test_missing_or_invalid_shares_outstanding_applies_split_factor(
    shares_outstanding: float | None,
) -> None:
    quarterly = make_quarterly(5.0)
    result = normalize_fundamentals_for_splits(
        quarterly, make_prices(5.0), make_metadata(shares_outstanding)
    )
    # Pre-split rows are normalized, post-split rows (F == 1) are untouched
    assert result["diluted_eps"].to_list() == pytest.approx([EPS_PRE / 5.0] * 6)
    assert result["share_issued"].to_list() == pytest.approx([SHARES_PRE * 5.0] * 6)


def test_missing_metadata_does_not_crash() -> None:
    result = normalize_fundamentals_for_splits(make_quarterly(5.0), make_prices(5.0), None)
    assert result["diluted_eps"].to_list() == pytest.approx([EPS_PRE / 5.0] * 6)


def test_zero_and_missing_share_counts_never_divide_by_zero() -> None:
    quarterly = make_quarterly(5.0).with_columns(
        pl.lit(0.0).alias("share_issued"),
        pl.lit(None, pl.Float64).alias("diluted_average_shares"),
        pl.lit(-1.0).alias("basic_average_shares"),
    )
    result = normalize_fundamentals_for_splits(
        quarterly, make_prices(5.0), make_metadata(None, 5.0)
    )
    assert result["diluted_eps"].to_list() == pytest.approx([EPS_PRE / 5.0] * 6)
    assert result["share_issued"].to_list() == [0.0] * 6


def test_missing_eps_falls_back_to_net_income_over_normalized_shares() -> None:
    quarterly = make_quarterly(5.0).with_columns(
        pl.lit(None, pl.Float64).alias("diluted_eps"),
        pl.lit(None, pl.Float64).alias("basic_eps"),
    )
    result = valuation(5.0, quarterly, make_metadata(None, 5.0))
    # TTM EPS = 4 * 2500 / 500 shares = 20 -> P/E 50 on the split-adjusted close of 1000
    assert result["pe_ratio"].to_list() == pytest.approx([ECONOMIC_PE] * len(PRICE_DATES))


def test_missing_eps_and_shares_never_fabricates_a_finite_pe() -> None:
    quarterly = make_quarterly(5.0).with_columns(
        pl.lit(None, pl.Float64).alias("diluted_eps"),
        pl.lit(None, pl.Float64).alias("share_issued"),
        pl.lit(None, pl.Float64).alias("diluted_average_shares"),
        pl.lit(None, pl.Float64).alias("basic_average_shares"),
    )
    result = valuation(5.0, quarterly, make_metadata(None, 5.0))
    # Pre-existing TTM behaviour: an all-null EPS sum is 0 -> P/E is inf (not a real value)
    assert not any(pe is not None and math.isfinite(pe) for pe in result["pe_ratio"].to_list())


# ---------------------------------------------------------------------------
# Implied-shares cross-check warning
# ---------------------------------------------------------------------------


@pytest.fixture
def log_messages() -> Iterator[list[str]]:
    messages: list[str] = []
    handler_id = logger.add(lambda m: messages.append(str(m)), level="WARNING")
    yield messages
    logger.remove(handler_id)


def test_implied_shares_disagreement_logs_warning(log_messages: list[str]) -> None:
    # Share count is pre-split (100) but EPS is already post-split (implied 500 shares)
    quarterly = make_quarterly(5.0).with_columns(pl.lit(EPS_PRE / 5.0).alias("diluted_eps"))
    normalize_fundamentals_for_splits(quarterly, make_prices(5.0), make_metadata(None, 5.0))
    warnings = [m for m in log_messages if "disagreement" in m]
    assert warnings
    assert all(TICKER in m and "S_implied" in m and "F=5.0" in m for m in warnings)
    assert any("2023-06-30" in m for m in warnings)


def test_consistent_rows_log_no_disagreement(log_messages: list[str]) -> None:
    normalize_fundamentals_for_splits(
        make_quarterly(5.0), make_prices(5.0), make_metadata(None, 5.0)
    )
    assert not [m for m in log_messages if "disagreement" in m]


# ---------------------------------------------------------------------------
# Ingestion: price bases, shares_outstanding, reload trigger
# ---------------------------------------------------------------------------


def make_raw_prices(
    close: float = 100.0,
    adj_close: float = 90.0,
    dividend: float = 0.0,
    split: float = 0.0,
    day: str = "2026-01-02",
) -> pd.DataFrame:
    fields = ["Open", "High", "Low", "Close", "Adj Close", "Volume", "Dividends", "Stock Splits"]
    return pd.DataFrame(
        [[close, close, close, close, adj_close, 1000, dividend, split]],
        index=pd.DatetimeIndex([pd.Timestamp(day)], name="Date"),
        columns=pd.MultiIndex.from_product([fields, [TICKER]]),
    )


def test_close_and_adj_close_stay_distinct() -> None:
    df = map_prices_to_df(make_raw_prices(close=100.0, adj_close=90.0), TICKER, "USD")
    assert df.schema == pl.Schema(STOCK_PRICE_SCHEMA)
    assert df["close"].item() == 100.0
    assert df["open"].item() == 100.0
    assert df["adj_close"].item() == 90.0


def test_get_prices_downloads_with_auto_adjust_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_download(*args: Any, **kwargs: Any) -> pd.DataFrame:
        captured.update(kwargs)
        return make_raw_prices()

    monkeypatch.setattr("src.etl.extract.yf.download", fake_download)
    DataExtractor().get_prices(TICKER, date(2021, 1, 1))
    assert captured["auto_adjust"] is False
    assert captured["actions"] is True


def test_shares_outstanding_is_mapped_from_info() -> None:
    info = {"symbol": TICKER, "longName": "Test", "quoteType": "EQUITY", "sharesOutstanding": 1.5e9}
    assert map_ticker_info_to_asset_metadata(info).shares_outstanding == 1.5e9
    assert map_ticker_info_to_asset_metadata({"symbol": TICKER}).shares_outstanding is None
    assert AssetMetadata.model_fields["shares_outstanding"].default is None


class FakeExtractor:
    def __init__(self, incremental: pd.DataFrame, full: pd.DataFrame) -> None:
        self.incremental, self.full = incremental, full
        self.calls: list[date] = []

    def get_prices(self, ticker: str, start_date: date) -> pd.DataFrame:
        self.calls.append(start_date)
        return self.full if start_date == ETLPipeline.INITIAL_START_DATE else self.incremental


def run_incremental_update(tmp_path: Path, incremental: pd.DataFrame) -> FakeExtractor:
    storage = ParquetStorage(tmp_path)
    existing = map_prices_to_df(make_raw_prices(day="2026-01-02"), TICKER, "USD")
    storage.atomic_write(existing, f"prices_{TICKER}", expected_schema=STOCK_PRICE_SCHEMA)
    extractor = FakeExtractor(incremental, make_raw_prices(day="2026-01-05"))
    metadata = pl.DataFrame({"ticker": [TICKER], "currency": ["USD"]})
    ETLPipeline(storage, extractor).run_price_update([TICKER], metadata)  # type: ignore[arg-type]
    return extractor


@pytest.mark.parametrize(
    ("dividend", "split", "expect_reload"),
    [(0.0, 0.0, False), (0.5, 0.0, True), (0.0, 2.0, True), (0.0, 0.5, True)],
    ids=["nothing", "dividend", "forward_split", "reverse_split"],
)
def test_full_reload_triggers_on_dividend_or_split(
    tmp_path: Path, dividend: float, split: float, expect_reload: bool
) -> None:
    incremental = make_raw_prices(dividend=dividend, split=split, day="2026-01-05")
    extractor = run_incremental_update(tmp_path, incremental)
    assert (ETLPipeline.INITIAL_START_DATE in extractor.calls) is expect_reload


@pytest.mark.parametrize(
    "existing_currencies",
    [["USD"], ["USD", "EUR"]],
    ids=["currency_change", "mixed_history"],
)
def test_currency_change_or_mixed_labels_trigger_full_reload(
    tmp_path: Path, existing_currencies: list[str]
) -> None:
    storage = ParquetStorage(tmp_path)
    days = ["2026-01-02", "2026-01-03"][: len(existing_currencies)]
    existing = pl.concat(
        [
            map_prices_to_df(make_raw_prices(day=day), TICKER, currency)
            for day, currency in zip(days, existing_currencies, strict=True)
        ]
    )
    storage.atomic_write(existing, f"prices_{TICKER}", expected_schema=STOCK_PRICE_SCHEMA)
    full = pd.concat([make_raw_prices(day=day) for day in [*days, "2026-01-05"]])
    extractor = FakeExtractor(make_raw_prices(day="2026-01-05"), full)
    metadata = pl.DataFrame({"ticker": [TICKER], "currency": ["EUR"]})

    ETLPipeline(storage, extractor).run_price_update([TICKER], metadata)  # type: ignore[arg-type]

    assert extractor.calls == [ETLPipeline.INITIAL_START_DATE]
    stored = storage.read(f"prices_{TICKER}")
    assert set(stored["currency"].unique().to_list()) == {"EUR"}
    assert stored.height == len(days) + 1


def test_multi_split_cumulative_factors_air_liquide_pattern() -> None:
    """Two consecutive 1.1 splits: rows are adjusted by 1.21, 1.1 and 1.0 respectively."""
    split_1, split_2 = date(2024, 6, 3), date(2025, 6, 2)
    pre = [date(2023, 6, 30), date(2023, 9, 30), date(2023, 12, 31), date(2024, 3, 31)]
    between = [date(2024, 6, 30), date(2024, 9, 30), date(2024, 12, 31), date(2025, 3, 31)]
    post = [date(2025, 6, 30), date(2025, 9, 30)]
    # Raw (provider) basis of each row: pre-split rows still raw, later rows on their own basis
    basis = {**dict.fromkeys(pre, 1.0), **dict.fromkeys(between, 1.1), **dict.fromkeys(post, 1.21)}
    reports = sorted(basis)
    quarterly = pl.DataFrame(
        {
            "ticker": [TICKER] * len(reports),
            "report_date": reports,
            "currency": ["USD"] * len(reports),
            "period_type": ["quarterly"] * len(reports),
            "revenue": [10_000.0] * len(reports),
            "net_income": [NET_INCOME_Q] * len(reports),
            "diluted_eps": [EPS_PRE / basis[d] for d in reports],
            "basic_eps": [EPS_PRE / basis[d] for d in reports],
            "share_issued": [SHARES_PRE * basis[d] for d in reports],
            "diluted_average_shares": [SHARES_PRE * basis[d] for d in reports],
            "basic_average_shares": [SHARES_PRE * basis[d] for d in reports],
        }
    )
    price_dates = [date(2024, 4, 15), split_1, date(2025, 4, 15), split_2, date(2025, 10, 15)]
    n = len(price_dates)
    close = ECONOMIC_PE * EPS_PRE * 4 / 1.21  # split-only close on the current basis
    prices = pl.DataFrame(
        {
            "ticker": [TICKER] * n,
            "date": price_dates,
            "currency": ["USD"] * n,
            "open": [close] * n,
            "high": [close] * n,
            "low": [close] * n,
            "close": [close] * n,
            "adj_close": [close * 0.9] * n,
            "dividend": [0.0] * n,
            "stock_splits": [1.1 if d in (split_1, split_2) else 0.0 for d in price_dates],
        }
    )
    metadata = make_metadata(SHARES_PRE * 1.21)

    normalized = normalize_fundamentals_for_splits(quarterly, prices, metadata)
    applied = [
        raw / new
        for raw, new in zip(quarterly["diluted_eps"], normalized["diluted_eps"], strict=True)
    ]
    assert applied == pytest.approx([1.21] * 4 + [1.1] * 4 + [1.0] * 2)
    share_factor = [
        new / raw
        for raw, new in zip(quarterly["share_issued"], normalized["share_issued"], strict=True)
    ]
    assert share_factor == pytest.approx([1.21] * 4 + [1.1] * 4 + [1.0] * 2)

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=metadata, df_prices=prices, df_annual=pl.DataFrame(), df_quarterly=quarterly
    )
    assert result["pe_ratio"].to_list() == pytest.approx([ECONOMIC_PE] * n)


@pytest.mark.parametrize(
    ("missing_columns", "split", "expect_reload"),
    [
        (["Dividends", "Stock Splits"], 0.0, False),
        (["Dividends"], 2.0, True),
    ],
    ids=["no_action_columns", "only_splits_column"],
)
def test_missing_action_columns_do_not_crash_or_force_reload(
    tmp_path: Path, missing_columns: list[str], split: float, expect_reload: bool
) -> None:
    incremental = make_raw_prices(split=split, day="2026-01-05").drop(
        columns=missing_columns, level=0
    )
    extractor = run_incremental_update(tmp_path, incremental)
    assert (ETLPipeline.INITIAL_START_DATE in extractor.calls) is expect_reload
    assert len(ParquetStorage(tmp_path).read(f"prices_{TICKER}")) >= 1


def test_partial_provider_restatement_itochu_case(log_messages: list[str]) -> None:
    """EPS already restated to post-split while share_issued is still pre-split."""
    factor = 5.0
    quarterly = make_quarterly(factor).with_columns(
        pl.when(pl.col("report_date") <= SPLIT_DATE)
        .then(EPS_PRE / factor)  # 5.0 -> implied shares 2500 / 5 = 500 (post-split)
        .otherwise(pl.col("diluted_eps"))
        .alias("diluted_eps"),
        pl.when(pl.col("report_date") <= SPLIT_DATE)
        .then(EPS_PRE / factor)
        .otherwise(pl.col("basic_eps"))
        .alias("basic_eps"),
    )
    metadata = make_metadata(None, factor)  # S_now = 500

    normalized = normalize_fundamentals_for_splits(quarterly, make_prices(factor), metadata)

    # Share counts (still 100) are multiplied by 5; EPS (already 5.0) is NOT divided again
    assert normalized["share_issued"].to_list() == pytest.approx([SHARES_PRE * factor] * 6)
    assert normalized["diluted_eps"].to_list() == pytest.approx([EPS_PRE / factor] * 6)
    assert normalized["basic_eps"].to_list() == pytest.approx([EPS_PRE / factor] * 6)
    assert normalized["net_income"].to_list() == quarterly["net_income"].to_list()

    warnings = [m for m in log_messages if "disagreement" in m]
    assert len(warnings) == 4  # the four pre-split reports
    assert all(TICKER in m and "per-share factor 1.0" in m for m in warnings)

    result = valuation(factor, quarterly, metadata)
    assert result["pe_ratio"].to_list() == pytest.approx([ECONOMIC_PE] * len(PRICE_DATES))


def test_ttm_flow_sums_are_null_without_four_non_null_quarters() -> None:
    quarterly = (
        make_quarterly(1.0)
        .head(4)
        .with_columns(
            pl.lit(None, pl.Float64).alias("free_cash_flow"),
            pl.Series("revenue", [None, 110.0, 120.0, 130.0], dtype=pl.Float64),
        )
    )
    ttm = TTMEngine().calculate_ttm_history(quarterly)
    assert ttm.height == 1
    row = ttm.row(0, named=True)
    assert row["free_cash_flow_ttm"] is None  # all quarters missing, never 0.0
    assert row["revenue_ttm"] is None  # only 3 of 4 quarters present
    assert row["net_income_ttm"] == pytest.approx(4 * NET_INCOME_Q)


def test_all_null_quarterly_fcf_falls_back_to_annual_keyence_case() -> None:
    quarterly = make_quarterly(1.0).with_columns(pl.lit(None, pl.Float64).alias("free_cash_flow"))
    assert TTMEngine().calculate_ttm_history(quarterly)["free_cash_flow_ttm"].null_count() == 3

    annual = pl.DataFrame(
        {
            "ticker": [TICKER],
            "report_date": [date(2023, 12, 31)],
            "currency": ["USD"],
            "diluted_eps": [EPS_PRE * 4],
            "diluted_average_shares": [SHARES_PRE],
            "basic_average_shares": [SHARES_PRE],
            "revenue": [40_000.0],
            "free_cash_flow": [8_000.0],
            "cash_dividends_paid": [-100.0],
        }
    )
    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata(None, 1.0),
        df_prices=make_prices(1.0),
        df_annual=annual,
        df_quarterly=quarterly,
    )
    # annual FCF 8000 / 100 shares = 80 per share; close = 5000 -> 1.6 %
    expected = 8_000.0 / SHARES_PRE / (ECONOMIC_PE * EPS_PRE * 4)
    assert expected > 0
    assert result["fcf_yield"].to_list() == pytest.approx([expected] * len(PRICE_DATES))
