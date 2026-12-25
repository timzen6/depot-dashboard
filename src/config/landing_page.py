"""Landing-page watchlist and valuation-anchor configuration."""

from datetime import date
from pathlib import Path
from typing import Literal, Self

import yaml
from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator


# --- Valuation baseline ---
class ValuationBaselineConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    pe_good_quantile: float = Field(default=0.20, gt=0, lt=1)
    pe_fair_quantile: float = Field(default=0.50, gt=0, lt=1)
    pe_elevated_quantile: float = Field(default=0.65, gt=0, lt=1)
    fcf_good_quantile: float = Field(default=0.80, gt=0, lt=1)
    fcf_fair_quantile: float = Field(default=0.50, gt=0, lt=1)
    fcf_elevated_quantile: float = Field(default=0.35, gt=0, lt=1)

    @model_validator(mode="after")
    def validate_quantile_ordering(self) -> Self:
        if not self.pe_good_quantile < self.pe_fair_quantile <= self.pe_elevated_quantile:
            raise ValueError("P/E quantiles must satisfy good < fair <= elevated")
        if not self.fcf_good_quantile > self.fcf_fair_quantile >= self.fcf_elevated_quantile:
            raise ValueError("FCF-yield quantiles must satisfy good > fair >= elevated")
        return self


# --- Curated valuation anchors ---
class ValuationOverrideBase(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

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
    model_config = ConfigDict(frozen=True, extra="forbid")

    pe_ratio: PeValuationOverride | None = None
    fcf_yield: FcfYieldValuationOverride | None = None


# --- ROOT CONFIG ---
class LandingPageConfig(BaseModel):
    """
    Root configuration model for the Dashboard Start Page.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    watchlist_tickers: list[str] = Field(default_factory=list)
    valuation_baseline: ValuationBaselineConfig = Field(default_factory=ValuationBaselineConfig)
    valuation_overrides: dict[str, TickerValuationOverrides] = Field(default_factory=dict)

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
