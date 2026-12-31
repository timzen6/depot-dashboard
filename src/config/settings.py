"""Configuration management for Quality Core.

Centralizes all application settings and ticker universe definitions.
"""

from pathlib import Path
from typing import Any, Literal

import yaml
from loguru import logger
from pydantic import BaseModel, Field, SecretStr
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

from src.config.models import PortfoliosConfig


class UniverseConfig(BaseModel):
    """Ticker universe configuration."""

    stocks: list[str] = Field(description="Tickers with fundamental data")
    price_only: list[str] = Field(description="Tickers with price data only (FX, ETFs, indices)")

    @property
    def all_tickers(self) -> list[str]:
        """Return all tickers (stocks + price-only assets)."""
        return self.stocks + self.price_only


class ExtractProfile(BaseModel):
    """OpenAI-compatible endpoint and its dedicated credential key."""

    base_url: str
    api_key_env: str
    model: str
    reasoning_effort: Literal["low", "medium", "high", "max"] | None = None


class ExtractCredentials(BaseSettings):
    """Read only the selected dotenv file; profile keys are configurable in YAML."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="allow",
        hide_input_in_errors=True,
    )
    __pydantic_extra__: dict[str, SecretStr] = Field(init=False)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (dotenv_settings,)


class ResolvedExtractProfile(BaseModel):
    """Runtime profile; the credential is never included in representations."""

    name: str
    base_url: str
    model: str
    api_key: SecretStr
    reasoning_effort: Literal["low", "medium", "high", "max"] | None = None


def _default_extract_profiles() -> dict[str, ExtractProfile]:
    return {
        "mistral": ExtractProfile(
            base_url="https://api.mistral.ai/v1",
            api_key_env="MISTRAL_API_KEY",
            model="mistral-5-0-flash",
            reasoning_effort="low",
        ),
        "requesty": ExtractProfile(
            base_url="https://router.requesty.ai/v1",
            api_key_env="REQUESTY_API_KEY",
            model="google/gemini-2.5-flash",
        ),
    }


class ExtractSettings(BaseModel):
    """Provider profiles for optional annual-report extraction."""

    default_profile: str = "mistral"
    profiles: dict[str, ExtractProfile] = Field(default_factory=_default_extract_profiles)


class AppSettings(BaseModel):
    """Application-level settings."""

    base_dir: Path = Field(default=Path("data/prod"))
    archive_dir: Path = Field(default=Path("data/archive"))
    curated_dir: Path = Field(default=Path("data/curated/annual"))
    raw_reports_dir: Path = Field(default=Path("data/raw/reports"))
    report_slices_dir: Path = Field(default=Path("data/report_slices"))
    golden_reports_dir: Path = Field(default=Path("data/golden_reports"))
    extract: ExtractSettings = Field(default_factory=ExtractSettings)
    initial_price_start_date: str = Field(default="2021-01-01")

    etf_config_dir: Path = Field(default=Path("config/etfs"))

    default_portfolio_filter: list[str] = Field(
        default_factory=list,
        description="Portfolios pre-selected in multi-select portfolio filters",
    )
    default_portfolio: str | None = Field(
        default=None,
        description="Portfolio pre-selected in single-select portfolio dropdowns",
    )

    @property
    def prices_dir(self) -> Path:
        """Directory for price data."""
        return self.base_dir / "prices"

    @property
    def fundamentals_dir(self) -> Path:
        """Directory for fundamental data."""
        return self.base_dir / "fundamentals"

    @property
    def metadata_dir(self) -> Path:
        """Directory for asset metadata."""
        return self.base_dir / "metadata"


class Config(BaseModel):
    """Root configuration model."""

    universe: UniverseConfig
    settings: AppSettings
    portfolios: PortfoliosConfig | None = Field(
        default=None, description="Portfolio configurations"
    )

    @property
    def all_tickers(self) -> list[str]:
        """Merged ticker list: universe + portfolios.

        Automatically includes tickers from portfolio definitions to ensure
        ETL pipeline fetches all necessary data.
        """
        # Start with universe tickers
        tickers = set(self.universe.all_tickers)

        # Add portfolio tickers if portfolios config exists
        if self.portfolios:
            tickers.update(self.portfolios.all_tickers)

        return sorted(list(tickers))

    @property
    def exchange_rate_tickers(self) -> list[str]:
        """Return all exchange rate tickers defined in universe only."""
        rates = [ticker for ticker in self.universe.price_only if ticker.endswith("=X")]
        return sorted(rates)

    @property
    def price_only_tickers(self) -> list[str]:
        """Return all price-only tickers defined in universe only."""
        return sorted(self.universe.price_only)

    @property
    def portfolio_tickers(self) -> list[str]:
        """Return all tickers defined in portfolios only."""
        if not self.portfolios:
            return []
        return sorted(self.portfolios.all_tickers)


def load_portfolios_config(
    config_path: Path = Path("config/config.yaml"),
) -> PortfoliosConfig | None:
    """Load portfolio definitions from all YAML sources, merged into one config.

    Sources, merged in this order (later duplicates are skipped):
    1. Legacy single file ``<config_dir>/portfolios.yaml`` (if present).
    2. All ``*.yaml`` / ``*.yml`` files under ``<config_dir>/portfolios/``
       (recursive, sorted by path for determinism).

    Every file must use the same ``portfolios:`` root key as ``portfolios.yaml``.

    Args:
        config_path: Path to the main config.yaml; portfolio sources are resolved
            relative to its directory.

    Returns:
        Merged PortfoliosConfig, or None if no portfolio definitions were found.
    """
    config_dir = config_path.parent
    sources: list[Path] = []

    legacy_path = config_dir / "portfolios.yaml"
    if legacy_path.exists():
        sources.append(legacy_path)

    portfolios_dir = config_dir / "portfolios"
    if portfolios_dir.is_dir():
        sources.extend(
            sorted(
                p
                for p in portfolios_dir.rglob("*")
                if p.is_file() and p.suffix in {".yaml", ".yml"}
            )
        )

    if not sources:
        return None

    merged: dict[str, Any] = {}
    loaded_files = 0
    for source in sources:
        logger.info(f"Loading portfolios from {source}")
        with source.open("r") as f:
            raw_data = yaml.safe_load(f)
        if not isinstance(raw_data, dict):
            logger.error(f"File {source} has a non-mapping YAML root. Skipping.")
            continue
        portfolios_raw = raw_data.get("portfolios", {})
        if not isinstance(portfolios_raw, dict):
            logger.error(f"File {source} has no valid 'portfolios:' mapping. Skipping.")
            continue
        loaded_files += 1
        for name, portfolio_data in portfolios_raw.items():
            if name in merged:
                logger.error(
                    f"Duplicate portfolio name '{name}' in {source}; already defined in an"
                    " earlier file. Skipping."
                )
                continue
            merged[name] = portfolio_data

    if not merged:
        logger.warning("No portfolio definitions found in any source file.")
        return None

    portfolios_config = PortfoliosConfig(portfolios=merged)
    logger.debug(
        f"Loaded {len(portfolios_config.portfolios)} portfolios from {loaded_files} file(s)"
    )
    return portfolios_config


def load_config(config_path: Path = Path("config/config.yaml")) -> Config:
    """Load configuration from YAML file.

    Args:
        config_path: Path to config.yaml file

    Returns:
        Parsed configuration object

    Raises:
        FileNotFoundError: If config file doesn't exist
        yaml.YAMLError: If config file is malformed
    """
    if not config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    logger.info(f"Loading configuration from {config_path}")

    with config_path.open("r") as f:
        raw_config: dict[str, Any] = yaml.safe_load(f)

    # Load portfolios config from <config_dir>/portfolios/ and legacy portfolios.yaml
    portfolios_config = load_portfolios_config(config_path)

    # Merge into main config
    raw_config["portfolios"] = portfolios_config

    config = Config(**raw_config)
    logger.debug(f"Total tickers (universe + portfolios): {len(config.all_tickers)}")

    return config
