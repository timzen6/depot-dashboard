"""Regressions for compact provider company names at ingestion and data loading."""

import polars as pl
import pytest

from src.core.company_names import clean_company_name, normalize_company_names
from src.core.domain_models import AssetMetadata, AssetType
from src.core.mapper import map_ticker_info_to_asset_metadata


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Brenntag SE                   N", "Brenntag SE"),
        ("Brenntag SE   N   ", "Brenntag SE"),
        ("SIEMENS AG                    N", "SIEMENS AG"),
        ("Provider Name   I", "Provider Name"),
        ("Provider Name   I ", "Provider Name"),
        ("Company N", "Company N"),
        ("N", "N"),
        (None, None),
    ],
)
def test_clean_company_name_removes_only_spaced_provider_suffixes(
    raw: str | None,
    expected: str | None,
) -> None:
    assert clean_company_name(raw) == expected


def test_normalize_company_names_handles_existing_null_only_columns() -> None:
    metadata = pl.DataFrame(
        {
            "ticker": ["BNR.DE"],
            "name": ["Brenntag SE   N   "],
            "short_name": ["Brenntag SE                   N"],
            "display_name": [None],
        }
    )

    result = normalize_company_names(metadata)

    assert result.columns == metadata.columns
    assert result.row(0, named=True) == {
        "ticker": "BNR.DE",
        "name": "Brenntag SE",
        "short_name": "Brenntag SE",
        "display_name": None,
    }


def test_metadata_validation_and_mapper_clean_every_name_variant() -> None:
    metadata = AssetMetadata(
        ticker="BNR.DE",
        name="Brenntag SE                N",
        short_name="Brenntag SE                   N",
        display_name="Brenntag SE              N   ",
        asset_type=AssetType.STOCK,
    )
    mapped = map_ticker_info_to_asset_metadata(
        {
            "symbol": "BNR.DE",
            "longName": "Brenntag SE                N",
            "shortName": "Brenntag SE                   N",
            "displayName": "Brenntag SE              N   ",
        }
    )

    for result in (metadata, mapped):
        assert result.name == "Brenntag SE"
        assert result.short_name == "Brenntag SE"
        assert result.display_name == "Brenntag SE"
