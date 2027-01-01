"""Foreign exchange conversion engine.

Handles multi-currency portfolio conversions using historical FX rates.
"""

import math
from datetime import date
from typing import Literal, overload

import polars as pl
from loguru import logger

MAX_FX_RATE_AGE_DAYS = 7
VALUATION_FX_RATE_AGE_DAYS = 14


class FXEngine:
    """Convert asset values between currencies using historical rates."""

    SUPPORTED_CURRENCY_TICKER = {
        "USD": "EURUSD=X",
        "CHF": "EURCHF=X",
        "GBP": "EURGBP=X",
        "JPY": "EURJPY=X",
        "DKK": "EURDKK=X",
        "SEK": "EURSEK=X",
        "CAD": "EURCAD=X",
        "NOK": "EURNOK=X",
    }

    def __init__(self, df_prices: pl.DataFrame, target_currency: str = "EUR"):
        """Initialize FX engine with available exchange rates.

        Args:
            df_prices: Price data including FX rate tickers (e.g., EURUSD=X)
            target_currency: Reporting currency for conversions
        """
        self.target_currency = target_currency
        self.fx_rates = self._extract_rates(df_prices)

    def _extract_rates(self, df_prices: pl.DataFrame) -> dict[str, pl.DataFrame]:
        """Extract FX rate time series from price data.

        Returns:
            Dict mapping currency codes to rate DataFrames [date, rate]
        """
        if self.target_currency != "EUR":
            raise NotImplementedError("Only EUR target currency is implemented.")

        rates = {}

        for currency, ticker in self.SUPPORTED_CURRENCY_TICKER.items():
            df_rate = (
                df_prices.filter(pl.col("ticker") == ticker)
                .select(["date", "close"])
                .rename({"close": "rate"})
                .sort("date")
            )
            if not df_rate.is_empty():
                rates[currency] = df_rate

        return rates

    def convert_multiple_to_target(
        self,
        df: pl.DataFrame,
        amount_cols: list[str],
        source_currency_col: str,
        strict: bool = False,
        *,
        max_staleness_days: int = MAX_FX_RATE_AGE_DAYS,
    ) -> pl.DataFrame:
        """Convert multiple amount columns, optionally rejecting unusable FX rates."""
        df_converted = df
        for amount_col in amount_cols:
            df_converted = self.convert_to_target(
                df_converted,
                amount_col,
                source_currency_col,
                strict=strict,
                max_staleness_days=max_staleness_days,
            )
        return df_converted

    def convert_to_target(
        self,
        df: pl.DataFrame,
        amount_col: str,
        source_currency_col: str,
        strict: bool = False,
        *,
        max_staleness_days: int = MAX_FX_RATE_AGE_DAYS,
    ) -> pl.DataFrame:
        """Convert amount column to target currency using historical rates.

        Adds new column: {amount_col}_{target_currency}. Strict mode also adds
        {amount_col}_{target_currency}_reason and never copies native values into
        the target column after a conversion failure.

        Args:
            df: DataFrame with date, amount, and currency columns
            amount_col: Column name containing values to convert
            source_currency_col: Column name containing currency codes
            strict: Return null target values and reasons instead of native fallback
            max_staleness_days: Maximum backward-as-of FX age in strict mode

        Returns:
            DataFrame with converted amount column added
        """
        if strict:
            return self._convert_to_target_strict(
                df,
                amount_col,
                source_currency_col,
                max_staleness_days=max_staleness_days,
            )

        target_col = f"{amount_col}_{self.target_currency}"

        # Split into home currency (no conversion) and foreign
        df_home = df.filter(pl.col(source_currency_col) == self.target_currency).with_columns(
            pl.col(amount_col).alias(target_col)
        )

        df_foreign = df.filter(pl.col(source_currency_col) != self.target_currency)

        # Log currencies needing conversion
        foreign_currencies = (
            df_foreign.select(pl.col(source_currency_col).unique()).to_series().to_list()
        )
        if foreign_currencies:
            logger.info(f"Converting currencies: {foreign_currencies}")

        # Warn about unsupported currencies
        for currency in foreign_currencies:
            if currency.upper() not in self.fx_rates:
                logger.warning(
                    f"No FX rate available for {currency} → {self.target_currency}, "
                    "values will be kept in original currency"
                )
        # Convert supported currencies
        converted_chunks = []
        for currency, df_rate in self.fx_rates.items():
            df_currency = df_foreign.filter(
                pl.col(source_currency_col).str.to_uppercase() == currency
            )

            if not df_currency.is_empty():
                # Join with FX rates using asof strategy to get last available rate
                df_converted = (
                    df_currency.sort("date")
                    .join_asof(df_rate, on="date", strategy="backward")
                    .with_columns(
                        # Division: 100 USD / 1.10 EUR/USD = 90.91 EUR
                        (pl.col(amount_col) / pl.col("rate")).alias(target_col)
                    )
                    .drop("rate")
                )
                converted_chunks.append(df_converted)

        # Handle unsupported currencies: keep original values
        unsupported_currencies = [c for c in foreign_currencies if c.upper() not in self.fx_rates]
        if unsupported_currencies:
            df_unsupported = df_foreign.filter(
                pl.col(source_currency_col).is_in(unsupported_currencies)
            ).with_columns(pl.col(amount_col).alias(target_col))
            converted_chunks.append(df_unsupported)

        # Combine all chunks
        return pl.concat([df_home] + converted_chunks, how="vertical_relaxed").sort("date")

    def _strict_failure(
        self,
        df: pl.DataFrame,
        target_col: str,
        reason_col: str,
        reason: str | pl.Expr,
    ) -> pl.DataFrame:
        reason_expr = pl.lit(reason) if isinstance(reason, str) else reason
        return df.with_columns(
            pl.lit(None, dtype=pl.Float64).alias(target_col),
            reason_expr.alias(reason_col),
        )

    def _convert_to_target_strict(
        self,
        df: pl.DataFrame,
        amount_col: str,
        source_currency_col: str,
        *,
        max_staleness_days: int,
    ) -> pl.DataFrame:
        """Convert without native fallback while retaining rows and failure reasons."""
        if max_staleness_days < 0:
            raise ValueError("max_staleness_days must be non-negative")
        target_col = f"{amount_col}_{self.target_currency}"
        reason_col = f"{target_col}_reason"
        if df.is_empty():
            return df.with_columns(
                pl.lit(None, dtype=pl.Float64).alias(target_col),
                pl.lit(None, dtype=pl.String).alias(reason_col),
            )

        normalized = df.with_columns(
            pl.int_range(0, pl.len()).alias("_fx_row_nr"),
            pl.col(source_currency_col)
            .cast(pl.String)
            .str.strip_chars()
            .str.to_uppercase()
            .alias("_fx_currency"),
        )
        chunks = [
            self._strict_failure(
                normalized.filter(pl.col("date").is_null()),
                target_col,
                reason_col,
                "missing date for FX conversion",
            )
        ]
        valid_dates = normalized.filter(pl.col("date").is_not_null())
        chunks.append(
            self._strict_failure(
                valid_dates.filter(
                    pl.col("_fx_currency").is_null() | (pl.col("_fx_currency") == "")
                ),
                target_col,
                reason_col,
                "missing source currency",
            )
        )
        chunks.append(
            valid_dates.filter(pl.col("_fx_currency") == self.target_currency).with_columns(
                pl.col(amount_col).cast(pl.Float64).alias(target_col),
                pl.lit(None, dtype=pl.String).alias(reason_col),
            )
        )

        foreign = valid_dates.filter(
            pl.col("_fx_currency").is_not_null()
            & (pl.col("_fx_currency") != "")
            & (pl.col("_fx_currency") != self.target_currency)
        )
        for currency in self.SUPPORTED_CURRENCY_TICKER:
            df_currency = foreign.filter(pl.col("_fx_currency") == currency)
            if df_currency.is_empty():
                continue
            if currency not in self.fx_rates:
                chunks.append(
                    self._strict_failure(
                        df_currency,
                        target_col,
                        reason_col,
                        f"missing FX rate series for {currency}/{self.target_currency}",
                    )
                )
                continue

            df_rate = self.fx_rates[currency].select(
                pl.col("date"),
                pl.col("rate").alias("_fx_rate"),
                pl.col("date").alias("_fx_rate_date"),
            )
            converted = df_currency.sort("date").join_asof(df_rate, on="date", strategy="backward")
            rate_age = (pl.col("date") - pl.col("_fx_rate_date")).dt.total_days()
            reason = (
                pl.when(pl.col("_fx_rate_date").is_null() | pl.col("_fx_rate").is_null())
                .then(
                    pl.lit(
                        f"missing FX rate for {currency}/{self.target_currency} "
                        "on or before the row date"
                    )
                )
                .when(~pl.col("_fx_rate").is_finite() | (pl.col("_fx_rate") <= 0))
                .then(pl.lit(f"invalid FX rate for {currency}/{self.target_currency}"))
                .when(rate_age > max_staleness_days)
                .then(
                    pl.lit(
                        f"stale FX rate for {currency}/{self.target_currency}; "
                        f"maximum age is {max_staleness_days} calendar days"
                    )
                )
                .otherwise(pl.lit(None, dtype=pl.String))
            )
            converted = converted.with_columns(reason.alias(reason_col)).with_columns(
                pl.when(pl.col(reason_col).is_null())
                .then(pl.col(amount_col) / pl.col("_fx_rate"))
                .otherwise(pl.lit(None, dtype=pl.Float64))
                .alias(target_col)
            )
            chunks.append(converted)

        unsupported = foreign.filter(~pl.col("_fx_currency").is_in(self.SUPPORTED_CURRENCY_TICKER))
        chunks.append(
            self._strict_failure(
                unsupported,
                target_col,
                reason_col,
                pl.format(
                    "unsupported currency {} for {} conversion",
                    pl.col("_fx_currency"),
                    pl.lit(self.target_currency),
                ),
            )
        )

        return (
            pl.concat(chunks, how="diagonal_relaxed")
            .sort("_fx_row_nr")
            .drop(
                "_fx_row_nr",
                "_fx_currency",
                "_fx_rate",
                "_fx_rate_date",
                strict=False,
            )
        )

    def rate_as_of(
        self,
        on_date: date | None,
        source_currency: str | None,
        *,
        max_staleness_days: int = MAX_FX_RATE_AGE_DAYS,
    ) -> tuple[float | None, date | None, str | None]:
        """Return native currency units per EUR, its quote date, and any failure reason."""
        if max_staleness_days < 0:
            raise ValueError("max_staleness_days must be non-negative")
        if on_date is None:
            return None, None, "missing date for FX conversion"

        normalized_currency = (source_currency or "").strip().upper()
        if not normalized_currency:
            return None, None, "missing source currency"
        if normalized_currency == self.target_currency:
            return 1.0, on_date, None
        if normalized_currency not in self.SUPPORTED_CURRENCY_TICKER:
            return (
                None,
                None,
                f"unsupported currency {normalized_currency} for {self.target_currency} conversion",
            )
        if normalized_currency not in self.fx_rates:
            return (
                None,
                None,
                f"missing FX rate series for {normalized_currency}/{self.target_currency}",
            )

        rate_row = (
            self.fx_rates[normalized_currency]
            .filter(pl.col("date") <= on_date)
            .sort("date", descending=True)
            .head(1)
        )
        if rate_row.is_empty():
            return (
                None,
                None,
                f"missing FX rate for {normalized_currency}/{self.target_currency} "
                "on or before the row date",
            )

        rate = rate_row.select(pl.col("rate")).item()
        if rate is None:
            return (
                None,
                None,
                f"missing FX rate for {normalized_currency}/{self.target_currency} "
                "on or before the row date",
            )
        if not math.isfinite(rate) or rate <= 0:
            return (
                None,
                None,
                f"invalid FX rate for {normalized_currency}/{self.target_currency}",
            )

        rate_date = rate_row.select(pl.col("date")).item()
        rate_age = (on_date - rate_date).days
        if rate_age > max_staleness_days:
            return (
                None,
                rate_date,
                f"stale FX rate for {normalized_currency}/{self.target_currency}; "
                f"maximum age is {max_staleness_days} calendar days",
            )
        return float(rate), rate_date, None

    @overload
    def convert_amount(
        self,
        amount: float,
        date: date,
        source_currency: str,
        strict: Literal[False] = False,
        *,
        max_staleness_days: int = MAX_FX_RATE_AGE_DAYS,
    ) -> float: ...

    @overload
    def convert_amount(
        self,
        amount: float,
        date: date | None,
        source_currency: str | None,
        strict: Literal[True],
        *,
        max_staleness_days: int = MAX_FX_RATE_AGE_DAYS,
    ) -> tuple[float | None, str | None]: ...

    @overload
    def convert_amount(
        self,
        amount: float,
        date: date,
        source_currency: str,
        strict: bool,
        *,
        max_staleness_days: int = MAX_FX_RATE_AGE_DAYS,
    ) -> float | tuple[float | None, str | None]: ...

    def convert_amount(
        self,
        amount: float,
        date: date | None,
        source_currency: str | None,
        strict: bool = False,
        *,
        max_staleness_days: int = MAX_FX_RATE_AGE_DAYS,
    ) -> float | tuple[float | None, str | None]:
        """Convert one amount, returning ``(value, reason)`` in strict mode.

        The legacy non-strict path keeps its original native-amount fallback.
        Strict mode uses backward-as-of rates within the configured staleness window.
        """
        if strict:
            return self._convert_amount_strict(
                amount,
                date,
                source_currency,
                max_staleness_days=max_staleness_days,
            )

        if source_currency is None:
            raise ValueError("source_currency is required for non-strict FX conversion")
        source_currency = source_currency.upper()
        if source_currency == self.target_currency:
            return amount

        if source_currency not in self.fx_rates:
            logger.warning(
                f"No FX rate available for {source_currency} → {self.target_currency}, "
                "returning original amount"
            )
            return amount

        if date is None:
            raise ValueError("date is required for FX conversion")
        df_rate = self.fx_rates[source_currency]
        rate_row = df_rate.filter(pl.col("date") <= date).sort("date", descending=True).head(1)

        if rate_row.is_empty():
            logger.warning(
                f"No FX rate found for {source_currency} on or before {date}, "
                "returning original amount"
            )
            return amount

        rate = rate_row.select(pl.col("rate")).item()
        converted_amount = amount / rate
        return float(converted_amount)

    def _convert_amount_strict(
        self,
        amount: float,
        on_date: date | None,
        source_currency: str | None,
        *,
        max_staleness_days: int,
    ) -> tuple[float | None, str | None]:
        rate, _, reason = self.rate_as_of(
            on_date,
            source_currency,
            max_staleness_days=max_staleness_days,
        )
        if rate is None or reason is not None:
            return None, reason
        return float(amount / rate), None
