"""Shared emoji mappings and compact display-column helpers for financial tables."""

import polars as pl

from src.core.domain_models import AssetType, Sector


def get_sector_emoji_from_str(sector_str: str) -> str:
    """Get the emoji representation for a given sector string."""
    # use ghost for unknown sectors
    default_emoji = "👻"
    try:
        sector = Sector(sector_str)
        return SECTOR_EMOJI.get(sector, default_emoji)
    except ValueError:
        return default_emoji


SECTOR_EMOJI = {
    Sector.TECHNOLOGY: "💻",
    Sector.HEALTHCARE: "💊",
    Sector.FINANCIALS: "💰",
    Sector.CONSUMER_DISCRETIONARY: "🛍️",
    Sector.CONSUMER_STAPLES: "🧼",
    Sector.ENERGY: "🛢️",
    Sector.INDUSTRIALS: "🏭",
    Sector.MATERIALS: "🧪️",
    Sector.UTILITIES: "🔌",
    Sector.REAL_ESTATE: "🏠",
    Sector.COMMUNICATION: "📡",
}

CURRENCY_SYMBOLS = {
    "USD": "$",
    "EUR": "€",
    "GBP": "£",
    "GBp": "£",
    "JPY": "¥",
}

COUNTRY_FLAGS = {
    "United States": "🇺🇸",
    "Germany": "🇩🇪",
    "France": "🇫🇷",
    "United Kingdom": "🇬🇧",
    "Japan": "🇯🇵",
    "Canada": "🇨🇦",
    "Switzerland": "🇨🇭",
    "Netherlands": "🇳🇱",
    "Italy": "🇮🇹",
    "Spain": "🇪🇸",
    "Sweden": "🇸🇪",
    "Denmark": "🇩🇰",
    "Finland": "🇫🇮",
    "Taiwan": "🇹🇼",
    "South Korea": "🇰🇷",
    # Add more countries as needed
    "China": "🇨🇳",
    "India": "🇮🇳",
    "Brazil": "🇧🇷",
    "Saudi Arabia": "🇸🇦",
    "Ireland": "🇮🇪",
    "Mexico": "🇲🇽",
    "Hong Kong": "🇭🇰",
    "Australia": "🇦🇺",
    "Norway": "🇳🇴",
    "Belgium": "🇧🇪",
}

# Selected companies get a custom emoji
COMPANY_EMOJIS = {
    "AAPL": "🍎",
    "MSFT": "🪟",
    "AMZN": "📦",
    "GOOG": "🔎",
    "GOOGL": "🔎",
    "INGR": "🌽",
    "MTD": "⚖️",
    "TMO": "🧪",
    "8001.T": "🚢",
    "ASSA-B.ST": "🔒",
    "GEBN.SW": "🚽",
    "HEN3.DE": "🧺",
    "ASML.AS": "🔬",
    "AI.PA": "💧",
    "SU.PA": "⚡",
    "MC.PA": "👜",
    "OR.PA": "💄",
    "RMS.PA": "🐎",
    "V": "💳",
    "MA": "💸",
    "SPGI": "📊",
    "NOVO-B.CO": "💉",
    "ATCO-A.ST": "💨",
    "ATCO-B.ST": "💨",
    "LISP.SW": "🍫",
    "RO.SW": "💊",
    "SY1.DE": "🌸",
    "UNA.AS": "🧴",
    "MUV2.DE": "☂️",
    "EL.PA": "🕶️",
}


def get_valid_portfolios(portfolio_dict: dict[str, list[str]], names: list[str]) -> list[str]:
    """Filter names down to those that actually exist as portfolios.

    Used to sanitize configured default selections (e.g. default_portfolio_filter)
    so Streamlit widgets never receive defaults outside their options.
    """
    return [name for name in names if name in portfolio_dict]


def assign_info_emojis(
    df_data: pl.DataFrame,
    sector_col: str = "sector",
    country_col: str = "country",
    asset_col: str = "asset_type",
    name_col: str = "name",
) -> pl.DataFrame:
    """Assign compact company and country/sector icons, preserving unknown metadata."""
    country_flag = (
        pl.col(country_col)
        .cast(pl.String)
        .replace_strict(COUNTRY_FLAGS, default="🏳️")
        .fill_null("🏳️")
    )
    sector_emoji = (
        pl.col(sector_col)
        .cast(pl.String)
        .replace_strict(SECTOR_EMOJI, default="👻")
        .fill_null("👻")
    )
    stock_info = country_flag + sector_emoji

    if asset_col and asset_col in df_data.columns:
        asset_type = pl.col(asset_col).cast(pl.String)
        etf_info = pl.lit("📑") + pl.when(
            pl.col(name_col).cast(pl.String).str.to_lowercase().str.contains("europe")
        ).then(pl.lit("🇪🇺")).otherwise(pl.lit("🌍"))
        info = (
            pl.when(asset_type.is_null())
            .then(pl.lit("🏳️👻"))
            .when(asset_type == AssetType.STOCK)
            .then(stock_info)
            .otherwise(etf_info)
        )
    else:
        info = stock_info

    return df_data.with_columns(
        info.alias("info"),
        pl.col("ticker")
        .cast(pl.String)
        .replace_strict(COMPANY_EMOJIS, default="🏢")
        .alias("ticker_emoji"),
    )
