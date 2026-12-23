"""Fixed, read-only inspections for local configuration and Parquet data."""

import argparse
import json
from pathlib import Path
from typing import Any

import polars as pl

from src.analysis.fx import FXEngine
from src.config.settings import AppSettings, Config, load_config
from src.core.domain_models import FINANCIAL_REPORT_SCHEMA, STOCK_PRICE_SCHEMA


def _parquet_files(directory: Path) -> list[Path]:
    if not directory.is_dir():
        return []
    return sorted(path for path in directory.rglob("*.parquet") if path.is_file())


def _schema_summary(directory: Path) -> dict[str, Any]:
    files = _parquet_files(directory)
    schemas: dict[tuple[tuple[str, str], ...], dict[str, Any]] = {}
    for path in files:
        schema = tuple((name, str(dtype)) for name, dtype in pl.read_parquet_schema(path).items())
        summary = schemas.setdefault(
            schema,
            {"columns": dict(schema), "file_count": 0, "example": str(path)},
        )
        summary["file_count"] += 1
    return {
        "path": str(directory),
        "file_count": len(files),
        "schemas": list(schemas.values()),
    }


def inspect_schema(settings: AppSettings) -> dict[str, Any]:
    return {
        "canonical": {
            "stock_price": {name: str(dtype) for name, dtype in STOCK_PRICE_SCHEMA.items()},
            "financial_report": {
                name: str(dtype) for name, dtype in FINANCIAL_REPORT_SCHEMA.items()
            },
        },
        "parquet": {
            "metadata": _schema_summary(settings.metadata_dir),
            "prices": _schema_summary(settings.prices_dir),
            "fundamentals": _schema_summary(settings.fundamentals_dir),
        },
    }


def _observed_currencies(directory: Path) -> list[str | None]:
    currencies: set[str | None] = set()
    for path in _parquet_files(directory):
        if "currency" not in pl.read_parquet_schema(path):
            continue
        frame = pl.read_parquet(path, columns=["currency"])
        currencies.update(frame.get_column("currency").unique().to_list())
    return sorted(currencies, key=lambda value: (value is not None, value or ""))


def inspect_currency(config: Config) -> dict[str, Any]:
    settings = config.settings
    return {
        "configured_exchange_rate_tickers": config.exchange_rate_tickers,
        "supported_fx_currencies": sorted(FXEngine.SUPPORTED_CURRENCY_TICKER),
        "observed_currencies": {
            "metadata": _observed_currencies(settings.metadata_dir),
            "prices": _observed_currencies(settings.prices_dir),
            "fundamentals": _observed_currencies(settings.fundamentals_dir),
        },
    }


def inspect_portfolio(config: Config) -> dict[str, Any]:
    portfolios = config.portfolios.portfolios if config.portfolios else {}
    default_portfolio = config.settings.default_portfolio
    default_filter = config.settings.default_portfolio_filter
    portfolio_names = {portfolio.ui_name for portfolio in portfolios.values()}
    return {
        "default_portfolio": default_portfolio,
        "default_portfolio_filter": default_filter,
        "missing_defaults": sorted(
            (({default_portfolio} if default_portfolio else set()) | set(default_filter))
            - portfolio_names
        ),
        "portfolios": {
            name: {
                "display_name": portfolio.ui_name,
                "type": portfolio.type.value,
                "positions": len(portfolio.positions),
                "transactions": len(portfolio.transactions),
                "tickers": sorted(portfolio.tickers),
            }
            for name, portfolio in sorted(portfolios.items())
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["schema", "currency", "portfolio"])
    args = parser.parse_args()
    config = load_config()

    result: dict[str, Any]
    if args.command == "schema":
        result = inspect_schema(config.settings)
    elif args.command == "currency":
        result = inspect_currency(config)
    else:
        result = inspect_portfolio(config)
    print(json.dumps(result, indent=2, sort_keys=True))
    if args.command == "portfolio" and result["missing_defaults"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
