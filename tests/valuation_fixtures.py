"""Shared synthetic valuation baselines for DCF and export tests."""

from datetime import date
from typing import Any

import polars as pl

from src.analysis.valuation_baseline import BASELINE_SCHEMA


def make_baseline(**overrides: Any) -> pl.DataFrame:
    row: dict[str, Any] = {column: None for column in BASELINE_SCHEMA}
    row.update(
        {
            "ticker": "TEST",
            "metric": "pe_ratio",
            "as_of_date": date(2026, 12, 22),
            "p20": 18.0,
            "p35": 20.0,
            "p50": 23.0,
            "p65": 26.0,
            "p80": 29.0,
            "observation_count": 60,
            "first_observation_date": date(2021, 12, 31),
            "last_observation_date": date(2026, 11, 30),
            "report_count": 5,
            "model_good": 18.0,
            "model_fair": 23.0,
            "model_reliable": True,
            "curated_good": 7.0,
            "curated_fair": 9.0,
            "curated_rationale": "Synthetic curated anchor",
            "curated_review_date": date(2026, 12, 1),
            "curated_expiry_date": date(2027, 12, 1),
            "curated_active": True,
            "good": 7.0,
            "fair": 9.0,
            "anchor_source": "curated",
        }
    )
    row.update(overrides)
    return pl.DataFrame([row], schema=BASELINE_SCHEMA)
