"""Coordinate dashboard mutations and provider updates.

Portfolio mutations reuse the read-only merge so system names remain reserved.
"""

from pathlib import Path
from tempfile import NamedTemporaryFile

import polars as pl
import yaml
from loguru import logger

from src.config.models import Portfolio, PortfoliosConfig, PortfolioType, Position
from src.config.settings import Config, load_config
from src.core.domain_models import AssetType
from src.core.file_manager import ParquetStorage
from src.core.portfolio_reader import PortfolioReader
from src.etl.extract import DataExtractor
from src.etl.pipeline import ETLPipeline
from src.etl.snapshot import make_snapshot


class UserPortfolioManager(PortfolioReader):
    def _dump_portfolios(self, portfolios: dict[str, Portfolio]) -> None:
        system_portfolios = self.get_system_portfolios()
        user_portfolios = {
            name: pmodel for name, pmodel in portfolios.items() if name not in system_portfolios
        }

        config = PortfoliosConfig(portfolios=user_portfolios)
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=self.file_path.parent, suffix=".tmp", delete=False
        ) as file:
            temp_path = Path(file.name)
            try:
                yaml.safe_dump(config.model_dump(mode="json"), file)
                # Close before replacing so the atomic write also works on Windows.
                file.close()
                temp_path.replace(self.file_path)
            finally:
                file.close()
                temp_path.unlink(missing_ok=True)

    def create_portfolio(
        self,
        name: str,
        display_name: str | None = None,
        start_date: str = "2024-01-01",
    ) -> None:
        """Create a new user portfolio with the given name."""
        all_portfolios = self.get_all_portfolios()
        if name in all_portfolios:
            logger.error(f"Portfolio with name '{name}' already exists.")
            return
        new_portfolio = Portfolio(
            name=name,
            display_name=display_name,
            positions=[],
            type=PortfolioType.ABSOLUTE,
            is_editable=True,
            start_date=start_date,
        )
        all_portfolios[name] = new_portfolio
        self._dump_portfolios(all_portfolios)

    def delete_portfolio(self, portfolio_name: str) -> str:
        all_portfolios = self.get_all_portfolios()
        if portfolio_name not in all_portfolios:
            logger.error(f"Portfolio '{portfolio_name}' does not exist.")
            return "Error: Portfolio does not exist."
        portfolio = all_portfolios.get(portfolio_name)
        if portfolio is None:
            logger.error(f"Portfolio '{portfolio_name}' does not exist.")
            return "Error: Portfolio does not exist."
        if not getattr(portfolio, "is_editable", False):
            logger.error(f"Portfolio '{portfolio_name}' is not editable and cannot be deleted.")
            return "Error: Portfolio is not editable and cannot be deleted."
        del all_portfolios[portfolio_name]
        self._dump_portfolios(all_portfolios)
        return "Success: Portfolio deleted successfully."

    def add_ticker_to_portfolio(
        self, portfolio_name: str, ticker: str, quantity: float = 1
    ) -> None:
        all_portfolios = self.get_all_portfolios()
        if portfolio_name not in all_portfolios:
            logger.error(f"Portfolio '{portfolio_name}' does not exist.")
            return
        portfolio = all_portfolios[portfolio_name]
        if not portfolio.is_editable:
            logger.error(f"Portfolio '{portfolio_name}' is not editable.")
            return
        # Check if ticker already exists
        for position in portfolio.positions:
            if position.ticker == ticker:
                # Ticker already exists
                # Warning and add quantity to position
                logger.warning(f"Ticker '{ticker}' already exists in portfolio '{portfolio_name}'.")
                position.shares = (position.shares or 0) + quantity
                self._dump_portfolios(all_portfolios)
                return

        # position does not exist, add new
        portfolio.positions.append(
            Position(
                ticker=ticker,
                shares=quantity,
            )
        )
        self._dump_portfolios(all_portfolios)

    def remove_ticker_from_portfolio(self, portfolio_name: str, ticker: str) -> None:
        all_portfolios = self.get_all_portfolios()
        if portfolio_name not in all_portfolios:
            logger.error(f"Portfolio '{portfolio_name}' does not exist.")
            return
        portfolio = all_portfolios[portfolio_name]
        original_count = len(portfolio.positions)
        portfolio.positions = [
            position for position in portfolio.positions if position.ticker != ticker
        ]
        if len(portfolio.positions) == original_count:
            logger.warning(f"Ticker '{ticker}' not found in portfolio '{portfolio_name}'.")
        self._dump_portfolios(all_portfolios)

    def update_position_share_count(
        self, portfolio_name: str, ticker: str, new_shares: float
    ) -> None:
        """Sets the absolute share count for a position."""
        if new_shares <= 0:
            logger.info(f"Shares for '{ticker}' set to {new_shares}. Removing position.")
            self.remove_ticker_from_portfolio(portfolio_name, ticker)
            return
        all_portfolios = self.get_all_portfolios()
        if portfolio_name not in all_portfolios:
            return

        portfolio = all_portfolios[portfolio_name]
        if not portfolio.is_editable:
            logger.error(f"Portfolio '{portfolio_name}' is read-only.")
            return

        found = False
        for pos in portfolio.positions:
            if pos.ticker == ticker:
                pos.shares = new_shares
                found = True
                break

        if found:
            self._dump_portfolios(all_portfolios)
            logger.info(f"Updated '{ticker}' in '{portfolio_name}' to {new_shares} shares.")


class AdminEngine:
    def __init__(self, config_path: Path | None = None) -> None:
        self.config: Config = load_config()

        self.metadata_storage = ParquetStorage(self.config.settings.metadata_dir)
        self.prices_storage = ParquetStorage(self.config.settings.prices_dir)
        self.fundamentals_storage = ParquetStorage(self.config.settings.fundamentals_dir)

        self.extractor = DataExtractor()
        self.metadata_pipeline = ETLPipeline(self.metadata_storage, self.extractor)
        self.prices_pipeline = ETLPipeline(self.prices_storage, self.extractor)
        self.fundamentals_pipeline = ETLPipeline(self.fundamentals_storage, self.extractor)

        config_dir = config_path if config_path else Path("config")
        self.portfolio_manager = UserPortfolioManager(config_dir, self.config)

    def _update_tickers(self, tickers: list[str]) -> None:
        """Update data for the given tickers."""
        try:
            self.metadata_pipeline.run_metadata_update(tickers=tickers)

            metadata_df = self.metadata_storage.read("asset_metadata")
            if metadata_df is None or metadata_df.is_empty():
                logger.warning(
                    "No metadata available after update. Skipping price/fundamental update."
                )
                return

            self.prices_pipeline.run_price_update(tickers=tickers, metadata=metadata_df)
            stock_tickers = set(
                metadata_df.filter(
                    (pl.col("asset_type") == AssetType.STOCK) & (pl.col("ticker").is_in(tickers))
                )["ticker"].to_list()
            )
            self.fundamentals_pipeline.run_fundamental_update(
                tickers=list(stock_tickers), metadata=metadata_df
            )
        except Exception as e:
            logger.error(f"Error updating tickers {tickers}: {e}")
            raise e

    def _update_basic_tickers(self) -> None:
        """Updates, exchange rates, bonds yields and commodity prices."""
        tickers = self.config.exchange_rate_tickers + [
            "^TNX",
            "^FVX",  # US 10Y and 5Y Treasury yields
            "GC=F",  # Gold
            "SI=F",  # Silver
        ]

        self._update_tickers(tickers=tickers)

    def get_known_tickers(self) -> list[str]:
        """Get all known tickers from metadata storage."""
        df_meta = self.metadata_storage.read("asset_metadata")
        if df_meta is None or df_meta.is_empty():
            return []
        tickers = set(df_meta["ticker"].to_list())
        return sorted(tickers)

    def is_ticker_known(self, ticker: str) -> bool:
        """Check if a ticker is known in the metadata storage."""
        known_tickers = self.get_known_tickers()
        return ticker in known_tickers

    def init_new_ticker(self, ticker: str, force_reload: bool = False) -> None:
        """Initialize data for a new ticker by running the ETL pipeline."""
        if not force_reload and self.is_ticker_known(ticker):
            logger.info(f"Ticker '{ticker}' is already known. Skipping initialization.")
            return
        logger.info(f"Initializing data for new ticker '{ticker}'.")
        self._update_tickers(tickers=[ticker])

    def update_portfolio_data(self, portfolio_name: str) -> None:
        """Update data for all tickers in the given portfolio."""
        portfolios = self.portfolio_manager.get_all_portfolios()
        if portfolio_name not in portfolios:
            logger.error(f"Portfolio '{portfolio_name}' does not exist.")
            return
        portfolio = portfolios[portfolio_name]
        tickers = portfolio.tickers
        logger.info(f"Updating data for portfolio '{portfolio_name}' with tickers: {tickers}")
        self._update_basic_tickers()
        self._update_tickers(tickers=tickers)
        logger.info(f"Data update for portfolio '{portfolio_name}' completed.")

    def make_snapshot(self) -> None:
        """Create a snapshot of the current data state."""
        make_snapshot()
