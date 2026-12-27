"""Lazy, read-only access to local research data with mtime-based refresh.

Only the configured market-data directory and landing-page YAML participate in
cache invalidation. Portfolio files and holdings are never read.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from src.analysis.fx import FXEngine
from src.config.landing_page import LandingPageConfig, load_landing_page_config
from src.config.settings import AppSettings
from src.research.dataset import MarketDataset, load_market_dataset

FileStamp = tuple[str, int, int]
SnapshotStamp = tuple[FileStamp | None, tuple[FileStamp, ...]]


class ResearchDataError(RuntimeError):
    """Local configuration needed by the research reader is missing or invalid."""


@dataclass(frozen=True)
class ResearchSnapshot:
    """One internally consistent generation of local research inputs."""

    dataset: MarketDataset
    landing_config: LandingPageConfig
    fx_engine: FXEngine


class ResearchReader:
    """Reload changed Parquet/YAML inputs on demand, without threads or writes."""

    def __init__(self, root: Path | None = None) -> None:
        self.root = (root or Path(__file__).resolve().parents[2]).resolve()
        self.config_path = self.root / "config" / "config.yaml"
        self.landing_config_path = self.root / "config" / "landing_page.yaml"
        self._settings: AppSettings | None = None
        self._snapshot: ResearchSnapshot | None = None
        self._snapshot_stamp: SnapshotStamp | None = None

    def snapshot(self) -> ResearchSnapshot:
        """Return the cached generation, reloading it when any input stamp changed."""
        settings = self._get_settings()
        stamp = self._fingerprint(settings)
        if self._snapshot is not None and stamp == self._snapshot_stamp:
            return self._snapshot

        landing_config = load_landing_page_config(self.landing_config_path)
        dataset = load_market_dataset(settings, landing_config)
        snapshot = ResearchSnapshot(dataset, landing_config, FXEngine(dataset.prices))
        self._snapshot = snapshot
        self._snapshot_stamp = stamp
        return snapshot

    def _get_settings(self) -> AppSettings:
        if self._settings is not None:
            return self._settings
        try:
            raw: Any = yaml.safe_load(self.config_path.read_text(encoding="utf-8")) or {}
            if not isinstance(raw, dict):
                raise ResearchDataError(f"Expected a mapping in {self.config_path}")
            settings = AppSettings.model_validate(raw.get("settings", {}))
        except ResearchDataError:
            raise
        except Exception as error:
            raise ResearchDataError(
                f"Cannot load research settings from {self.config_path}: {error}"
            ) from error

        base_dir = settings.base_dir
        if not base_dir.is_absolute():
            base_dir = self.root / base_dir
        self._settings = settings.model_copy(update={"base_dir": base_dir})
        return self._settings

    def _fingerprint(self, settings: AppSettings) -> SnapshotStamp:
        parquet_stamps = tuple(
            stamp
            for path in sorted(settings.base_dir.rglob("*.parquet"))
            if (stamp := self._file_stamp(path)) is not None
        )
        return self._file_stamp(self.landing_config_path), parquet_stamps

    @staticmethod
    def _file_stamp(path: Path) -> FileStamp | None:
        try:
            stat = path.stat()
        except FileNotFoundError:
            return None
        return str(path), stat.st_mtime_ns, stat.st_size
