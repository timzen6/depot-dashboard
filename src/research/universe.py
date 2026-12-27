"""Browse local ticker metadata and the configured Core watchlist.

An explicit projection keeps portfolio and valuation fields out of the service.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from src.config.landing_page import LandingPageConfig
    from src.research.dataset import MarketDataset

TICKER_METADATA = (
    "ticker",
    "name",
    "display_name",
    "asset_type",
    "currency",
    "exchange",
    "sector",
    "industry",
    "country",
)


def list_universe(
    dataset: MarketDataset,
    *,
    sector: str | None = None,
    country: str | None = None,
    query: str | None = None,
) -> pl.DataFrame:
    """Match sector and country exactly, and ticker/name by literal substring (case-insensitive)."""
    metadata = dataset.metadata.select(
        pl.col(column).cast(pl.String)
        if column in dataset.metadata.columns
        else pl.lit(None, dtype=pl.String).alias(column)
        for column in TICKER_METADATA
    ).drop_nulls("ticker")
    for column, value in (("sector", sector), ("country", country)):
        if value and value.strip():
            metadata = metadata.filter(pl.col(column).str.to_lowercase() == value.strip().lower())
    if query and query.strip():
        metadata = metadata.filter(
            pl.any_horizontal(
                pl.col(column).str.to_lowercase().str.contains(query.strip().lower(), literal=True)
                for column in ("ticker", "name", "display_name")
            )
        )
    return metadata.unique(subset="ticker", keep="first").sort("ticker")


def list_watchlists(
    dataset: MarketDataset, landing_config: LandingPageConfig
) -> dict[str, pl.DataFrame]:
    """Keep YAML priority and retain configured tickers pending local metadata."""
    priority = pl.DataFrame(
        {"ticker": list(dict.fromkeys(landing_config.watchlist_tickers))},
        schema={"ticker": pl.String},
    )
    return {
        "core": priority.join(
            list_universe(dataset), on="ticker", how="left", maintain_order="left"
        )
    }
