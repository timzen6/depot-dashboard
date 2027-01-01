"""ETL Pipeline orchestration with gap detection and atomic writes.

Coordinates extraction, transformation, and loading of stock market data.
Prices load incrementally; fundamentals upsert by period unless an explicit reset is requested.
"""

from datetime import date, timedelta

import polars as pl
from loguru import logger
from tqdm import tqdm

from src.core.domain_models import (
    FINANCIAL_REPORT_SCHEMA,
    STOCK_PRICE_SCHEMA,
    ReportType,
)
from src.core.file_manager import ParquetStorage
from src.core.mapper import (
    map_fundamentals_to_domain,
    map_prices_to_df,
    map_ticker_info_to_asset_metadata,
)
from src.etl.extract import DataExtractor


class ETLPipeline:
    """Orchestrates ETL operations with dependency injection for testability."""

    # Hard constraint for initial price data fetch
    INITIAL_START_DATE = date(2010, 1, 1)
    CURRENCY_OVERRIDE = {
        "WSRI.PA": "EUR",
    }

    def get_currency(self, ticker: str, metadata: pl.DataFrame | None) -> str:
        """Determine the currency for a given ticker."""
        if ticker in self.CURRENCY_OVERRIDE:
            return self.CURRENCY_OVERRIDE[ticker]

        if (metadata is not None) and (not metadata.is_empty()):
            # return currency from provided metadata
            currency_row = metadata.filter(pl.col("ticker") == ticker).select("currency")
            if not currency_row.is_empty():
                currency_value: str = currency_row.item()
                return currency_value

        currency_dict = self.extractor.get_ticker_info(ticker)
        currency: str = currency_dict.get("currency", "USD")
        return currency

    def __init__(self, storage: ParquetStorage, extractor: DataExtractor) -> None:
        """
        Initialize pipeline with storage and extraction dependencies.

        Args:
            storage: ParquetStorage instance for reading/writing data
            extractor: DataExtractor instance for fetching from yfinance
        """
        self.storage = storage
        self.extractor = extractor
        logger.info("ETLPipeline initialized")

    def run_metadata_update(self, tickers: list[str]) -> None:
        """
        Update metadata for multiple tickers.

        Fetches full ticker info and maps to AssetMetadata domain model.
        Overwrites existing metadata files.

        Args:
            tickers: List of stock ticker symbols to update
        """
        logger.info(f"Starting metadata update for {len(tickers)} tickers")

        all_metadata = []
        try:
            old_metadata_df = self.storage.read("asset_metadata")
        except FileNotFoundError:
            old_metadata_df = pl.DataFrame()

        for ticker in tqdm(tickers):
            try:
                if (
                    not old_metadata_df.is_empty()
                    and ticker in old_metadata_df["ticker"].to_list()
                    and "last_updated" in old_metadata_df.columns
                ):
                    last_update = (
                        old_metadata_df.filter(pl.col("ticker") == ticker)
                        .select("last_updated")
                        .item()
                    )
                    if last_update == date.today():
                        logger.info(f"[{ticker}] Metadata is up-to-date, skipping")
                        continue
                # Fetch full ticker info from yfinance
                info = self.extractor.get_full_ticker_info(ticker)
                try:
                    calendar = self.extractor.get_full_ticker_calendar(ticker)
                except Exception as e:
                    logger.warning(f"[{ticker}] Failed to fetch calendar: {e}")
                    calendar = None

                # Transform to domain model
                asset_metadata = map_ticker_info_to_asset_metadata(info, calendar)
                updates: dict[str, str | date] = {"last_updated": date.today()}
                if ticker in self.CURRENCY_OVERRIDE:
                    updates["currency"] = self.CURRENCY_OVERRIDE[ticker]
                asset_metadata = asset_metadata.model_copy(update=updates)

                all_metadata.append(asset_metadata)
                logger.success(f"[{ticker}] Metadata update complete")

            except Exception as e:
                # Unexpected error - log but don't crash entire pipeline
                logger.error(f"[{ticker}] Metadata update failed: {e}")
                continue
        if all_metadata:
            # Convert to Polars DataFrame for storage
            records = [metadata.to_dict() for metadata in all_metadata]
            new_metadata_df = pl.DataFrame(records)
            self.storage.atomic_update(new_metadata_df, "asset_metadata")
            logger.info(f"Metadata update complete for {len(all_metadata)} assets")

    def run_price_update(self, tickers: list[str], metadata: pl.DataFrame | None = None) -> None:
        """
        Update price data for multiple tickers with gap detection.

        Implements incremental load strategy:
        - If data exists: Fetch only from last known date + 1 day
        - If new ticker: Fetch from 2021-01-01 (hard constraint)

        Merges new data with existing data, removes duplicates, and writes atomically.

        Args:
            tickers: List of stock ticker symbols to update
        """
        logger.info(f"Starting price update for {len(tickers)} tickers")

        for ticker in tqdm(tickers):
            try:
                # Gap Detection: Check if we already have data for this ticker
                filename = f"prices_{ticker}"
                start_date = self._detect_price_gap(filename)
                currency = self.get_currency(ticker, metadata)
                currency_reload = self._currency_reload_required(filename, currency)
                if start_date > date.today() and not currency_reload:
                    logger.info(f"[{ticker}] No new data to fetch (up-to-date)")
                    continue
                if currency_reload:
                    logger.warning(
                        f"[{ticker}] Currency label change or mixed history detected "
                        "— reloading full history for a consistent currency basis."
                    )
                    start_date = self.INITIAL_START_DATE

                # Fetch new data from yfinance
                raw_pdf = self.extractor.get_prices(ticker, start_date)

                # Splits restate OHLC and dividends restate adj_close of all earlier rows.
                # A fresh ticker already fetched the full history, so no second reload.
                # Non-equity tickers (FX, indices, crypto) may omit the action columns
                has_stock_splits = "Stock Splits" in raw_pdf.columns and bool(
                    (raw_pdf["Stock Splits"] != 0).to_numpy().any()
                )
                has_dividends = "Dividends" in raw_pdf.columns and bool(
                    (raw_pdf["Dividends"] > 0).to_numpy().any()
                )
                needs_full_reload = bool(
                    (has_stock_splits or has_dividends) and start_date > self.INITIAL_START_DATE
                )
                if needs_full_reload:
                    logger.warning(
                        f"[{ticker}] Stock split or dividend detected "
                        "— reloading full history for consistent adjusted prices."
                    )
                    raw_pdf = self.extractor.get_prices(ticker, self.INITIAL_START_DATE)

                # Transform to domain model
                new_df = map_prices_to_df(raw_pdf, ticker, currency)

                # Merge with existing data if available
                merged_df = self._merge_price_data(
                    filename,
                    new_df,
                    needs_full_reload or currency_reload,
                )

                # Atomic write back to storage (validated against the price schema)
                self.storage.atomic_write(merged_df, filename, expected_schema=STOCK_PRICE_SCHEMA)

                logger.success(f"[{ticker}] Price update complete ({len(merged_df)} total rows)")

            except ValueError as e:
                # No data found - log warning but continue with other tickers
                logger.warning(f"[{ticker}] Skipped: {e}")
                continue

            except Exception as e:
                # Unexpected error - log but don't crash entire pipeline
                logger.error(f"[{ticker}] Price update failed: {e}")
                continue

    def run_fundamental_update(
        self,
        tickers: list[str],
        metadata: pl.DataFrame | None = None,
        *,
        reset_tickers: set[str] | None = None,
    ) -> None:
        """Upsert fetched periods, atomically replacing only explicitly reset tickers.

        A reset replaces a period file only after its replacement was fetched and mapped
        successfully, so a failed refresh cannot destroy the previously stored history.
        """
        reset_tickers = reset_tickers or set()
        logger.info(f"Starting fundamental update for {len(tickers)} tickers")

        for ticker in tqdm(tickers):
            for report_type in [ReportType.ANNUAL, ReportType.QUARTERLY]:
                try:
                    # Fetch complete financial statements from yfinance
                    raw_pdf = self.extractor.get_financials(ticker, report_type=report_type)
                    currency = self.get_currency(ticker, metadata)

                    # Transform to domain model (list of FinancialReport objects)
                    reports = map_fundamentals_to_domain(raw_pdf, ticker, report_type, currency)

                    if not reports:
                        logger.warning(f"[{ticker}] Mapping produced no reports")
                        continue

                    # Convert to Polars DataFrame for storage, constructed directly
                    # with the schema derived from the FinancialReport domain model
                    records = [report.model_dump() for report in reports]
                    fundamentals_df = pl.DataFrame(records, schema=FINANCIAL_REPORT_SCHEMA)

                    filename = f"{report_type.value.lower()}/fundamentals_{ticker}"
                    if ticker in reset_tickers:
                        self.storage.atomic_write(
                            fundamentals_df,
                            filename,
                            expected_schema=FINANCIAL_REPORT_SCHEMA,
                        )
                    else:
                        self.storage.atomic_update(
                            fundamentals_df,
                            filename,
                            unique_keys=["ticker", "report_date", "period_type"],
                            expected_schema=FINANCIAL_REPORT_SCHEMA,
                        )

                    logger.success(
                        f"[{ticker}] Fundamental update complete ({len(reports)} reports)"
                    )

                except ValueError as e:
                    # No data found - log warning but continue with other tickers
                    logger.warning(f"[{ticker}] Skipped: {e}")
                    continue

                except Exception as e:
                    # Unexpected error - log but don't crash entire pipeline
                    logger.error(f"[{ticker}] Fundamental update failed: {e}")
                    continue

    def _currency_reload_required(self, filename: str, currency: str) -> bool:
        """Return whether stored labels differ from the current ticker currency."""
        try:
            existing_df = self.storage.read(filename)
        except FileNotFoundError:
            return False
        if "currency" not in existing_df.columns:
            return False
        observed = set(existing_df.get_column("currency").unique().to_list())
        return observed != {currency}

    def _detect_price_gap(self, filename: str) -> date:
        """
        Determine the start date for incremental price data fetch.

        Logic:
        - If file exists: Return max(date) + 1 day (fetch only new data)
        - If file doesn't exist: Return INITIAL_START_DATE (full history)

        Args:
            filename: Parquet filename (without .parquet extension)

        Returns:
            Date to start fetching from
        """
        try:
            existing_df = self.storage.read(filename)

            # Find the most recent date in existing data
            max_date_value = existing_df.select(pl.col("date").max()).item()
            assert isinstance(max_date_value, date), "Expected date type from max(date)"

            # Start from the next day
            start_date = max_date_value + timedelta(days=1)

            logger.info(f"[{filename}] Gap detected: fetching from {start_date}")
            return start_date

        except FileNotFoundError:
            # No existing data - start from hard constraint date
            logger.info(f"[{filename}] New ticker: fetching from {self.INITIAL_START_DATE}")
            return self.INITIAL_START_DATE

    def _merge_price_data(
        self, filename: str, new_df: pl.DataFrame, flag_old_data: bool = False
    ) -> pl.DataFrame:
        """
        Merge new price data with existing data, removing duplicates.

        Strategy:
        - If file exists: vstack old + new, deduplicate by date, sort
        - If file doesn't exist: return new data as-is

        Args:
            filename: Parquet filename (without .parquet extension)
            new_df: New price data to merge
            flag_old_data: If True, mark old data as outdated (optional)

        Returns:
            Merged and deduplicated DataFrame
        """
        try:
            existing_df = self.storage.read(filename).with_columns(
                pl.lit(flag_old_data).alias("is_outdated")
            )
            new_df = new_df.with_columns(pl.lit(False).alias("is_outdated"))

            # Stack old and new data vertically
            merged = (
                pl.concat([existing_df, new_df])
                .unique(subset=["date"], maintain_order=False, keep="last")
                .sort("date")
            )

            logger.debug(
                f"[{filename}] Merged {len(existing_df)} + {len(new_df)} "
                f"→ {len(merged)} rows (after dedup)"
            )
            return merged

        except FileNotFoundError:
            # No existing data - just return new data
            logger.debug(f"[{filename}] No existing data, using new data as-is")
            return new_df
