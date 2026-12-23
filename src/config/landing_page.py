"""Landing-page watchlist, valuation anchors, and legacy strategy configuration.

Existing strategy/factor definitions remain parseable so local YAML keeps loading.
Legacy alert/alarm payloads are discarded before validation; the Startpage exposes
one deprecation warning without rendering strategy definitions or acting on them.
"""

from datetime import date
from pathlib import Path
from typing import Any, Literal, Self

import yaml
from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator


# --- Factor Models ---
class FactorDefinition(BaseModel):
    """Defines the philosophy behind a strategy factor."""

    model_config = ConfigDict(frozen=True)

    title: str = Field(..., description="Display title (e.g. 'Stabilität & Wiederkehr')")
    icon: str = Field(default="ℹ️")
    description: str
    test_question: str = Field(..., description="The litmus test question")
    indicators: str = Field(..., description="Key metrics to check")
    examples: str = Field(..., description="Example stocks that fit the factor")


# --- Strategy Models ---
class StrategyComponent(BaseModel):
    """A sub-component of a strategy (e.g., 'Global Base ETF')."""

    model_config = ConfigDict(frozen=True)
    name: str
    detail: str


class ETFStrategy(BaseModel):
    """The ETF / Foundation strategy definition."""

    model_config = ConfigDict(frozen=True)
    name: str
    allocation_target: str
    description: str
    components: list[StrategyComponent] = Field(default_factory=list)


class StockStrategy(BaseModel):
    """The Stock / Quality Core strategy definition."""

    model_config = ConfigDict(frozen=True)
    name: str
    allocation_target: str
    description: str
    pillars: list[StrategyComponent] = Field(default_factory=list)


class StrategyConfig(BaseModel):
    """Wrapper for the two main strategy arms."""

    model_config = ConfigDict(frozen=True)
    foundation: ETFStrategy
    quality_core: StockStrategy


# --- Execution Models ---
class ExecutionRule(BaseModel):
    """A general rule for buying/selling."""

    model_config = ConfigDict(frozen=True)
    title: str
    text: str


# --- Valuation baseline ---
class ValuationBaselineConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    pe_good_quantile: float = Field(default=0.20, gt=0, lt=1)
    pe_fair_quantile: float = Field(default=0.50, gt=0, lt=1)
    fcf_good_quantile: float = Field(default=0.80, gt=0, lt=1)
    fcf_fair_quantile: float = Field(default=0.50, gt=0, lt=1)

    @model_validator(mode="after")
    def validate_quantile_ordering(self) -> Self:
        if self.pe_good_quantile >= self.pe_fair_quantile:
            raise ValueError("pe_good_quantile must be less than pe_fair_quantile")
        if self.fcf_good_quantile <= self.fcf_fair_quantile:
            raise ValueError("fcf_good_quantile must be greater than fcf_fair_quantile")
        return self


# --- Curated valuation anchors ---
class ValuationOverrideBase(BaseModel):
    model_config = ConfigDict(frozen=True)

    good: float = Field(gt=0)
    fair: float = Field(gt=0)
    rationale: str = Field(min_length=1)
    review_date: date
    expiry_date: date

    @model_validator(mode="after")
    def validate_review_dates(self) -> Self:
        if self.review_date > self.expiry_date:
            raise ValueError("review_date must be on or before expiry_date")
        return self


class PeValuationOverride(ValuationOverrideBase):
    @model_validator(mode="after")
    def validate_ordering(self) -> Self:
        if self.good > self.fair:
            raise ValueError("P/E good threshold must be less than or equal to fair")
        return self


class FcfYieldValuationOverride(ValuationOverrideBase):
    # YAML percentages are converted to ratios before they reach the analysis engine.
    unit: Literal["ratio", "percent"]

    @model_validator(mode="after")
    def validate_ordering(self) -> Self:
        if self.good < self.fair:
            raise ValueError("FCF yield good threshold must be greater than or equal to fair")
        return self

    @property
    def good_ratio(self) -> float:
        return self.good / 100 if self.unit == "percent" else self.good

    @property
    def fair_ratio(self) -> float:
        return self.fair / 100 if self.unit == "percent" else self.fair


class TickerValuationOverrides(BaseModel):
    model_config = ConfigDict(frozen=True)

    pe_ratio: PeValuationOverride | None = None
    fcf_yield: FcfYieldValuationOverride | None = None


# --- ROOT CONFIG ---
class LandingPageConfig(BaseModel):
    """
    Root configuration model for the Dashboard Start Page.
    """

    model_config = ConfigDict(frozen=True)

    factors: dict[str, FactorDefinition] = Field(default_factory=dict)
    strategy: StrategyConfig | None = None  # Optional to avoid crash if YAML part missing
    execution: list[ExecutionRule] = Field(default_factory=list)

    watchlist_tickers: list[str] = Field(default_factory=list)
    legacy_alerts_ignored: bool = Field(default=False, exclude=True, repr=False)
    valuation_baseline: ValuationBaselineConfig = Field(default_factory=ValuationBaselineConfig)
    valuation_overrides: dict[str, TickerValuationOverrides] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def ignore_legacy_alert_keys(cls, raw_data: Any) -> Any:
        """Drop obsolete alert/alarm payloads before they can invalidate other settings."""
        if not isinstance(raw_data, dict):
            return raw_data
        legacy_keys = {"alerts", "price_alarms"}
        if not legacy_keys.intersection(raw_data):
            return raw_data
        filtered = {key: value for key, value in raw_data.items() if key not in legacy_keys}
        filtered["legacy_alerts_ignored"] = True
        return filtered

    @property
    def has_legacy_alerts(self) -> bool:
        """Whether deprecated threshold-alert or price-alarm keys were supplied."""
        return self.legacy_alerts_ignored

    @model_validator(mode="after")
    def validate_override_tickers(self) -> Self:
        unknown_tickers = set(self.valuation_overrides) - set(self.watchlist_tickers)
        if unknown_tickers:
            raise ValueError(
                "Valuation overrides require configured watchlist tickers: "
                + ", ".join(sorted(unknown_tickers))
            )
        return self


def load_landing_page_config(
    config_path: Path = Path("config/landing_page.yaml"),
) -> LandingPageConfig:
    if not config_path.exists():
        logger.warning(f"Landing page config not found at {config_path}. Using defaults.")
        return LandingPageConfig()

    try:
        with open(config_path, encoding="utf-8") as f:
            raw_data = yaml.safe_load(f) or {}
        return LandingPageConfig(**raw_data)

    except ValidationError as e:
        logger.error(f"Invalid landing page config: {e}")
        raise
    except Exception as e:
        logger.error(f"Failed to load landing page config: {e}")
        return LandingPageConfig()
