"""Shared write-side orchestration for CLI and Admin ingestion.

The storage pipelines own provider access and atomic writes; this module only coordinates
requested scopes, metadata dependencies, and the different CLI/Admin price-selection policies.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl
from loguru import logger

from src.core.domain_models import AssetType
from src.core.file_manager import ParquetStorage
from src.etl.extract import DataExtractor
from src.etl.pipeline import ETLPipeline

if TYPE_CHECKING:
    from src.config.settings import Config

_EMPTY_METADATA_SCHEMA = {
    "ticker": pl.String,
    "asset_type": pl.String,
    "currency": pl.String,
}


def _deduplicate(tickers: list[str]) -> list[str]:
    return list(dict.fromkeys(tickers))


def _metadata_backed_tickers(tickers: list[str], metadata: pl.DataFrame) -> list[str]:
    """Select requested tickers with metadata and report every unavailable request once."""
    requested = _deduplicate(tickers)
    known = set() if metadata.is_empty() else set(metadata.get_column("ticker").to_list())
    selected = [ticker for ticker in requested if ticker in known]
    missing = [ticker for ticker in requested if ticker not in known]
    if missing:
        logger.warning(f"Metadata missing for {len(missing)} tickers: {set(missing)}")
    return selected


def _stock_tickers(tickers: list[str], metadata: pl.DataFrame, excluded: set[str]) -> list[str]:
    if metadata.is_empty():
        return []
    stocks = set(
        metadata.filter(pl.col("ticker").is_in(tickers) & (pl.col("asset_type") == AssetType.STOCK))
        .get_column("ticker")
        .to_list()
    )
    return [
        ticker for ticker in _deduplicate(tickers) if ticker in stocks and ticker not in excluded
    ]


class ETLOrchestrator:
    """Coordinate ingestion while callers retain control of their requested ticker scope."""

    def __init__(self, config: Config, extractor: DataExtractor | None = None) -> None:
        self.config = config
        self.extractor = extractor or DataExtractor()
        self.metadata_storage = ParquetStorage(config.settings.metadata_dir)
        self.prices_storage = ParquetStorage(config.settings.prices_dir)
        self.fundamentals_storage = ParquetStorage(
            config.settings.fundamentals_dir, subdirectories=["annual", "quarterly"]
        )
        self.metadata_pipeline = ETLPipeline(self.metadata_storage, self.extractor)
        self.prices_pipeline = ETLPipeline(self.prices_storage, self.extractor)
        self.fundamentals_pipeline = ETLPipeline(self.fundamentals_storage, self.extractor)

    def _read_metadata(self) -> pl.DataFrame:
        try:
            return self.metadata_storage.read("asset_metadata")
        except FileNotFoundError:
            return pl.DataFrame(schema=_EMPTY_METADATA_SCHEMA)

    def update_metadata(self, tickers: list[str], *, missing_only: bool = False) -> pl.DataFrame:
        """Run the requested metadata policy and return one post-update frame to all stages."""
        requested = _deduplicate(tickers)
        if missing_only:
            existing = self._read_metadata()
            known = set() if existing.is_empty() else set(existing.get_column("ticker").to_list())
            requested = [ticker for ticker in requested if ticker not in known]
            logger.info(f"Loading ticker metadata for {len(requested)} tickers")
        else:
            logger.info(f"Updating ticker metadata for {len(requested)} tickers")
        self.metadata_pipeline.run_metadata_update(requested)
        return self._read_metadata()

    def run_cli(
        self,
        *,
        full: bool = False,
        fundamentals_only: bool = False,
        reset_tickers: set[str] | None = None,
    ) -> None:
        """Run CLI ingestion with missing-only bootstrap and metadata-backed price selection."""
        configured_scope = self.config.all_tickers if full else self.config.portfolio_tickers
        price_only = set(self.config.price_only_tickers)
        fundamental_scope = [ticker for ticker in configured_scope if ticker not in price_only]
        reset_tickers = reset_tickers or set()
        invalid_resets = sorted(reset_tickers - set(fundamental_scope))
        if invalid_resets:
            raise ValueError(
                f"Reset tickers outside the selected fundamentals scope: {invalid_resets}. "
                "Include them in the portfolio or rerun with --full."
            )

        metadata_scope = configured_scope
        if not full and not fundamentals_only:
            metadata_scope = _deduplicate([*configured_scope, *self.config.price_only_tickers])

        metadata = self.update_metadata(metadata_scope, missing_only=True)
        metadata_backed = _metadata_backed_tickers(metadata_scope, metadata)

        if not fundamentals_only:
            logger.info(f"Updating prices for {len(metadata_backed)} tickers")
            self.prices_pipeline.run_price_update(metadata_backed, metadata)

        stock_tickers = _stock_tickers(fundamental_scope, metadata, price_only)
        logger.info(f"Updating fundamentals for {len(stock_tickers)} stocks")
        self.fundamentals_pipeline.run_fundamental_update(
            stock_tickers,
            metadata,
            reset_tickers=reset_tickers,
        )

    def run_admin(self, tickers: list[str]) -> None:
        """Preserve Admin's requested-price fallback when only partial metadata is available."""
        requested = _deduplicate(tickers)
        metadata = self.update_metadata(requested)
        if metadata.is_empty():
            logger.warning("No metadata available after update. Skipping price/fundamental update.")
            return

        _metadata_backed_tickers(requested, metadata)
        logger.info(f"Updating prices for {len(requested)} tickers")
        self.prices_pipeline.run_price_update(requested, metadata)

        price_only = set(self.config.price_only_tickers)
        stock_tickers = _stock_tickers(requested, metadata, price_only)
        logger.info(f"Updating fundamentals for {len(stock_tickers)} stocks")
        self.fundamentals_pipeline.run_fundamental_update(stock_tickers, metadata)
