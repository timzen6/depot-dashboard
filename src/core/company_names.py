"""Company-name cleanup shared by metadata ingestion and dashboard loading.

Some providers append a standalone share-class marker after many spaces. Cleaning it at
both boundaries keeps existing Parquet data and newly ingested metadata equally compact.
"""

import re

import polars as pl

_COMPANY_SUFFIX_PATTERN = r"\s{2,}[NI]$"
_NAME_COLUMNS = ("name", "short_name", "display_name")


def clean_company_name(value: str | None) -> str | None:
    """Remove provider share-class suffixes such as the German Namensaktien `N`."""
    if value is None:
        return None
    return re.sub(_COMPANY_SUFFIX_PATTERN, "", value.strip()).strip()


def normalize_company_names(metadata: pl.DataFrame) -> pl.DataFrame:
    """Normalize all available provider name fields without adding or removing columns."""
    return metadata.with_columns(
        pl.col(column)
        .cast(pl.String)
        .str.strip_chars()
        .str.replace_all(_COMPANY_SUFFIX_PATTERN, "")
        .str.strip_chars()
        .alias(column)
        for column in _NAME_COLUMNS
        if column in metadata.columns
    )
