"""Merge configured and user portfolios for callers that only need to read them.

System definitions take precedence, and returned models can be edited independently.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import yaml
from loguru import logger
from pydantic import ValidationError

from src.config.models import Portfolio

if TYPE_CHECKING:
    from pathlib import Path

    from src.config.settings import Config


class PortfolioReader:
    def __init__(self, portfolio_dir: Path, config: Config) -> None:
        self.config = config
        self.file_path = portfolio_dir / "user_portfolios.yaml"

    def get_system_portfolios(self) -> dict[str, Portfolio]:
        if self.config.portfolios is None:
            return {}
        return {
            name: p.model_copy(deep=True) for name, p in self.config.portfolios.portfolios.items()
        }

    def get_all_portfolios(self) -> dict[str, Portfolio]:
        portfolios = self.get_system_portfolios()
        if not self.file_path.exists():
            return portfolios

        logger.info(f"Loading user portfolios from {self.file_path}")
        with self.file_path.open(encoding="utf-8") as file:
            raw_data = yaml.safe_load(file) or {}

        for name, data in raw_data.get("portfolios", {}).items():
            if name in portfolios:
                logger.warning(
                    f"User portfolio '{name}' conflicts with a system portfolio. Skipping."
                )
                continue
            if not isinstance(data, dict):
                logger.error(f"User portfolio '{name}' must be a mapping. Skipping.")
                continue
            try:
                portfolios[name] = Portfolio.model_validate(
                    data | {"name": name, "is_editable": True}
                )
            except ValidationError as error:
                logger.error(f"Error loading user portfolio '{name}': {error}. Skipping.")
        return portfolios
