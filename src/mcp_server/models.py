"""Pydantic inputs for the read-only research MCP tools.

All growth, margin, discount-rate, yield, and cash-conversion inputs use decimal
ratios: 0.12 means 12%, not 12 percentage points.
"""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class DcfScenarioInput(BaseModel):
    """ADR-005 assumptions; ratios are decimals and terminal_pe is a multiple."""

    model_config = ConfigDict(extra="forbid")

    projected_margin_5y: float = Field(
        description="Year-5 net profit margin as a decimal ratio; 0.12 means 12%."
    )
    projected_margin_10y: float = Field(
        description="Year-10 net profit margin as a decimal ratio; 0.15 means 15%."
    )
    projected_growth_5y: float = Field(
        description="Annual revenue growth in Years 1-5 as a decimal ratio; 0.08 means 8%."
    )
    projected_growth_10y: float = Field(
        description="Annual revenue growth in Year 10 as a decimal ratio; 0.05 means 5%."
    )
    discount_rate: float = Field(
        description="Cost-of-equity hurdle rate as a decimal ratio; 0.10 means 10%; must exceed -1."
    )
    terminal_pe: float = Field(
        description="Terminal price/earnings multiple in x units (for example 20), not a ratio."
    )
    cc_mode: Literal["constant", "linear"] = Field(
        default="constant", description="Cash-conversion interpolation mode for projected FCF."
    )
    constant_cc: float = Field(
        default=1.0,
        description="Constant FCF/net-income cash conversion as a decimal ratio; 1.0 means 100%.",
    )
    projected_cc_5y: float = Field(
        default=1.0,
        description="Year-5 cash conversion for linear mode as a decimal ratio; 0.9 means 90%.",
    )
    projected_cc_10y: float = Field(
        default=1.0,
        description="Year-10 cash conversion for linear mode as a decimal ratio; 1.0 means 100%.",
    )


class NamedDcfScenarioInput(DcfScenarioInput):
    """One uniquely named scenario in a multi-scenario reverse-DCF request."""

    name: str = Field(
        min_length=1, description="Unique scenario label, such as Bear, Base, or Bull."
    )
