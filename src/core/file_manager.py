"""Parquet and JSON file storage with atomic write guarantees.

Atomic writes prevent data corruption by writing to temporary files first.
"""

import json
from collections.abc import Mapping
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import polars as pl
from loguru import logger
from polars.datatypes import DataTypeClass


def write_json_atomic(path: Path, payload: Any) -> None:
    """Publish deterministic JSON without sharing temporary files between writers."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, suffix=".tmp", delete=False
    ) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(payload, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.close()
            temporary.replace(path)
        finally:
            stream.close()
            temporary.unlink(missing_ok=True)


def validate_schema(df: pl.DataFrame, expected_schema: Mapping[str, DataTypeClass]) -> None:
    """Validate that a DataFrame matches an expected schema before saving.

    All expected columns must be present with exactly the expected dtype.
    Additional columns are allowed (e.g. the ``is_outdated`` flag on merged prices).

    Raises:
        ValueError: If columns are missing or dtypes mismatch.
    """
    errors = []
    for col, dtype in expected_schema.items():
        if col not in df.columns:
            errors.append(f"missing column '{col}'")
        elif df.schema[col] != dtype:
            errors.append(f"column '{col}' has dtype {df.schema[col]}, expected {dtype}")
    if errors:
        raise ValueError(f"Schema validation failed: {'; '.join(errors)}")


class ParquetStorage:
    """Manages atomic read/write operations for Parquet files."""

    def __init__(self, base_path: Path, subdirectories: list[str] | None = None) -> None:
        """Initialize storage with a base directory.

        Args:
            base_path: Root directory for all parquet files
            subdirectories: Optional list of subdirectories within the base path
        """
        self.base_path = Path(base_path)
        if subdirectories:
            for subdirectory in subdirectories:
                (self.base_path / subdirectory).mkdir(parents=True, exist_ok=True)
        else:
            self.base_path.mkdir(parents=True, exist_ok=True)
        logger.info(f"ParquetStorage initialized at {self.base_path}")

    def atomic_update(
        self,
        df: pl.DataFrame,
        filename: str,
        unique_keys: list[str] | None = None,
        expected_schema: Mapping[str, DataTypeClass] | None = None,
    ) -> None:
        """Update existing parquet file atomically.

        Reads existing data, merges with new data, and writes back atomically.
        Ensures no duplicates based on 'ticker' column.

        Args:
            df: New data to merge
            filename: Target parquet filename
            unique_keys: Columns to deduplicate on
            expected_schema: If given, validate the merged DataFrame against this
                schema before writing (see `validate_schema`)
        """
        if not filename.endswith(".parquet"):
            filename += ".parquet"
        unique_keys = unique_keys or ["ticker"]

        target_path = self.base_path / filename

        if target_path.exists():
            # Read existing data
            existing_df = pl.read_parquet(target_path)
            history_to_keep = existing_df.join(
                df.select(unique_keys),
                on=unique_keys,
                how="anti",
            )
            # Combine and deduplicate
            combined_df = pl.concat([df, history_to_keep], how="diagonal_relaxed").sort(unique_keys)
        else:
            combined_df = df.sort(unique_keys)

        # Write combined data atomically
        self.atomic_write(combined_df, filename, expected_schema=expected_schema)

    def atomic_write(
        self,
        df: pl.DataFrame,
        filename: str,
        expected_schema: Mapping[str, DataTypeClass] | None = None,
    ) -> None:
        """Write DataFrame to parquet with atomic guarantees.

        Writes to a temporary file first, then renames to the target filename.
        This ensures the target file is never left in a partially written state.

        Args:
            df: DataFrame to write
            filename: Target parquet filename
            expected_schema: If given, validate the DataFrame against this schema
                before writing and raise ValueError on mismatch
        """
        if expected_schema is not None:
            validate_schema(df, expected_schema)

        if not filename.endswith(".parquet"):
            filename += ".parquet"

        target_path = self.base_path / filename
        tmp_path = self.base_path / f"{filename}.tmp"

        try:
            # Write to temporary file
            df.write_parquet(tmp_path)
            logger.debug(f"Wrote temporary file: {tmp_path}")

            # Atomic rename (overwrites target if it exists)
            tmp_path.replace(target_path)
            logger.info(f"Atomically wrote {len(df)} rows to {target_path}")

        except Exception as e:
            # Clean up temporary file on failure
            if tmp_path.exists():
                tmp_path.unlink()
            logger.error(f"Failed to write {filename}: {e}")
            raise

    def read(self, filename: str) -> pl.DataFrame:
        """Read parquet file into a Polars DataFrame."""
        if not filename.endswith(".parquet"):
            filename += ".parquet"
        target_path = self.base_path / filename

        if not target_path.exists():
            logger.warning(f"File not found: {target_path}")
            raise FileNotFoundError(f"No parquet file found: {filename}")
        data = pl.read_parquet(target_path)

        logger.info(f"Read {len(data)} rows from {filename}")

        return data
