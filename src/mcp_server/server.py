"""FastMCP tools for local, read-only stock research and reverse DCF scenarios.

Success payloads contain only JSON values. Expected failures return
``{"error": {"code": ..., "message": ...}}`` instead of tracebacks. No tool reads
portfolio holdings, accesses the network, or writes to the filesystem.
"""

from __future__ import annotations

import math
from dataclasses import asdict
from datetime import date, datetime
from functools import wraps
from typing import TYPE_CHECKING, Any, Literal, ParamSpec, cast

import polars as pl
from loguru import logger
from mcp.server.fastmcp import FastMCP

# FastMCP resolves tool type annotations when building its schema.
from src.mcp_server.models import NamedDcfScenarioInput  # noqa: TC001
from src.mcp_server.reader import ResearchDataError, ResearchReader, ResearchSnapshot
from src.research.context import build_stock_context, split_json
from src.research.dcf import (
    DCFInputs,
    NamedDcfScenario,
    currencies_comparable,
    run_dcf_scenarios,
)
from src.research.dcf import (
    get_dcf_baseline as research_dcf_baseline,
)
from src.research.universe import list_universe as research_list_universe
from src.research.universe import list_watchlists

if TYPE_CHECKING:
    from collections.abc import Callable

    from src.research.dcf import DcfBaseline

P = ParamSpec("P")

mcp = FastMCP("depot-research")
reader = ResearchReader()


class ToolError(Exception):
    """An actionable tool failure safe to return to an MCP caller."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details


def _json_safe(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    return str(value)


def _json_object(value: Any) -> dict[str, Any]:
    return cast("dict[str, Any]", _json_safe(value))


def _error(code: str, message: str, details: dict[str, Any] | None = None) -> dict[str, Any]:
    error: dict[str, Any] = {"code": code, "message": message}
    if details:
        error["details"] = _json_safe(details)
    return {"error": error}


def _structured_errors(func: Callable[P, dict[str, Any]]) -> Callable[P, dict[str, Any]]:
    @wraps(func)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> dict[str, Any]:
        try:
            return func(*args, **kwargs)
        except ToolError as error:
            return _error(error.code, error.message, error.details)
        except ValueError as error:
            return _error("invalid_request", str(error))
        except (ResearchDataError, OSError, pl.exceptions.PolarsError) as error:
            return _error(
                "data_error",
                f"Local research data is unavailable: {error}. "
                "Check config/config.yaml and refresh the local Parquet data.",
            )
        except Exception as error:
            logger.exception(f"Unhandled error in MCP tool {func.__name__}")
            return _error("internal_error", f"{func.__name__} failed: {error}")

    return wrapper


def _normalize_tickers(tickers: list[str]) -> list[str]:
    if not tickers or any(not ticker.strip() for ticker in tickers):
        raise ToolError("invalid_ticker", "Provide at least one non-empty ticker.")
    return list(dict.fromkeys(ticker.strip().upper() for ticker in tickers))


def _require_known_tickers(snapshot: ResearchSnapshot, tickers: list[str]) -> None:
    known: set[str] = set()
    for frame in (
        snapshot.dataset.metadata,
        snapshot.dataset.fundamentals,
        snapshot.dataset.prices,
    ):
        if "ticker" in frame.columns:
            known.update(frame.get_column("ticker").drop_nulls().cast(pl.String).to_list())
    unknown = sorted(set(tickers) - known)
    if unknown:
        raise ToolError(
            "unknown_ticker",
            f"Unknown ticker(s): {', '.join(unknown)}. "
            "Call list_universe to inspect locally available tickers.",
            {"tickers": unknown},
        )


def _get_baseline(snapshot: ResearchSnapshot, ticker: str) -> DcfBaseline:
    try:
        return research_dcf_baseline(snapshot.dataset, snapshot.fx_engine, ticker)
    except ValueError as error:
        raise ToolError(
            "data_unavailable", f"Cannot build a DCF baseline for {ticker}: {error}"
        ) from error


def _value_premium_pct(baseline: DcfBaseline, total_value_per_share: float | None) -> float | None:
    if not currencies_comparable(baseline.currency, baseline.price_currency):
        return None
    current_price = baseline.current_price
    if (
        current_price is None
        or not math.isfinite(current_price)
        or current_price <= 0
        or total_value_per_share is None
        or not math.isfinite(total_value_per_share)
    ):
        return None
    premium = total_value_per_share / current_price - 1
    return premium if math.isfinite(premium) else None


@mcp.tool()
@_structured_errors
def list_universe(
    watchlist: str | None = None,
    sector: str | None = None,
    country: str | None = None,
    query: str | None = None,
) -> dict[str, Any]:
    """List local ticker metadata, optionally filtered or in configured watchlist order.

    ``watchlist="core"`` preserves config/landing_page.yaml priority, including
    configured tickers not yet present in metadata. Sector/country matches are
    case-insensitive and exact; query is a literal ticker/name substring match.
    """
    snapshot = reader.snapshot()
    if watchlist is None:
        frame = research_list_universe(
            snapshot.dataset, sector=sector, country=country, query=query
        )
    else:
        name = watchlist.strip().lower()
        if name != "core":
            raise ToolError(
                "unknown_watchlist",
                f"Unknown watchlist '{watchlist}'. Available watchlists: core.",
                {"available": ["core"]},
            )
        frame = list_watchlists(snapshot.dataset, snapshot.landing_config)[name]
        if any(value and value.strip() for value in (sector, country, query)):
            filtered = research_list_universe(
                snapshot.dataset, sector=sector, country=country, query=query
            )
            frame = frame.select("ticker").join(
                filtered, on="ticker", how="inner", maintain_order="left"
            )
    return _json_object(split_json(frame))


@mcp.tool()
@_structured_errors
def get_stock_context(
    tickers: list[str],
    categories: list[Literal["fundamentals", "valuation", "timing"]],
    annual_years: int = 5,
) -> dict[str, Any]:
    """Return selected local research categories for multiple tickers.

    Growth, margin, yield, payout, and cash-conversion values are decimal ratios
    (0.12 = 12%); unavailable or non-finite values are JSON null. ``annual_years``
    caps annual fundamental history per ticker and must be positive.
    """
    normalized = _normalize_tickers(tickers)
    if not categories:
        raise ToolError(
            "invalid_category",
            "Select at least one category: fundamentals, valuation, or timing.",
        )
    if annual_years < 1:
        raise ToolError("invalid_request", "annual_years must be positive.")
    snapshot = reader.snapshot()
    _require_known_tickers(snapshot, normalized)
    try:
        context = build_stock_context(
            snapshot.dataset, snapshot.fx_engine, normalized, categories, annual_years
        )
    except KeyError as error:
        raise ToolError(
            "invalid_category",
            f"Unknown category {error}; choose fundamentals, valuation, or timing.",
        ) from error
    return _json_object(context)


@mcp.tool()
@_structured_errors
def get_dcf_baseline(ticker: str) -> dict[str, Any]:
    """Return Step 1 of reverse DCF: base-year data, five-year history, and anchors.

    ``revenue_growth`` is single-year YoY and ``revenue_growth_5y_avg`` is the
    contiguous 3–5Y geometric CAGR; both are decimal ratios. Margins, cash conversion,
    and FCF yields are also decimal ratios. ``current_price_eur`` is strict-EUR only;
    when conversion fails it is null and
    ``current_price_eur_fx_reason`` explains why. Native values remain unchanged.
    """
    normalized = _normalize_tickers([ticker])[0]
    snapshot = reader.snapshot()
    _require_known_tickers(snapshot, [normalized])
    return _json_object(asdict(_get_baseline(snapshot, normalized)))


@mcp.tool()
@_structured_errors
def run_reverse_dcf(ticker: str, scenarios: list[NamedDcfScenarioInput]) -> dict[str, Any]:
    """Run Step 2 named ADR-005 scenarios and preserve their input order.

    All growth, margin, discount-rate, FCF-yield, TV-share, and cash-conversion
    ratios are decimals (0.10 = 10%); ``terminal_pe`` is an x multiple. Each result
    contains native value/target fields under ``result``, a strict-EUR target at
    ``value_per_share_eur`` with any failure reason, both Year-1 FCF yields,
    ``tv_share``, and the Reverse Gordon Growth ``terminal_pe_check``.
    ``value_premium_pct`` is a decimal ratio against the current price; it is null
    when statement/price currencies differ or either value is invalid.
    """
    normalized = _normalize_tickers([ticker])[0]
    if not scenarios:
        raise ToolError("invalid_scenario", "Provide at least one named DCF scenario.")
    names = [scenario.name.strip() for scenario in scenarios]
    if any(not name for name in names):
        raise ToolError("invalid_scenario", "Scenario names must not be blank.")
    if len(set(names)) != len(names):
        raise ToolError("invalid_scenario", "Scenario names must be unique.")

    snapshot = reader.snapshot()
    _require_known_tickers(snapshot, [normalized])
    baseline = _get_baseline(snapshot, normalized)
    named_scenarios = [
        NamedDcfScenario(
            name=name,
            inputs=DCFInputs(**scenario.model_dump(exclude={"name"})),
        )
        for name, scenario in zip(names, scenarios, strict=True)
    ]
    try:
        results = run_dcf_scenarios(baseline, snapshot.fx_engine, named_scenarios)
    except (ValueError, OverflowError) as error:
        raise ToolError(
            "invalid_scenario",
            f"Invalid scenario parameters: {error}. "
            "Use finite decimal ratios (0.10 = 10%) and a discount_rate greater than -1.",
            {"ticker": normalized},
        ) from error
    serialized_scenarios: list[dict[str, Any]] = []
    for scenario in results:
        payload = asdict(scenario)
        payload["value_premium_pct"] = _value_premium_pct(
            baseline, scenario.result.total_value_per_share
        )
        serialized_scenarios.append(payload)
    return _json_object(
        {
            "ticker": normalized,
            "native_currency": baseline.currency,
            "price_currency": baseline.price_currency,
            "base_year_date": baseline.base_year_date,
            "current_price": baseline.current_price,
            "current_price_date": baseline.current_price_date,
            "current_price_eur": baseline.current_price_eur,
            "current_price_eur_fx_reason": baseline.current_price_eur_fx_reason,
            "scenarios": serialized_scenarios,
        }
    )


def main() -> None:
    """Serve the four read/compute tools over the MCP stdio transport."""
    mcp.run(transport="stdio")
