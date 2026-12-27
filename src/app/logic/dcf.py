"""Prepare dashboard-specific DCF chart data.

The historical charts use all annual statements, independently of the scenario baseline.
"""

import polars as pl


def prepare_annual_charts(
    fundamentals: pl.DataFrame, ticker: str
) -> tuple[pl.DataFrame, pl.DataFrame]:
    date_column = "report_date" if "report_date" in fundamentals.columns else "date"
    annual = fundamentals.filter(
        (pl.col("ticker") == ticker)
        & (pl.col("period_type") == "annual")
        & pl.col(date_column).is_not_null()
    ).select(
        pl.col(date_column).alias("date"),
        "net_profit_margin",
        "revenue_growth",
        "cash_conversion_ratio",
    )
    margins = (
        annual.select(
            "date",
            pl.col("net_profit_margin").alias("Net Profit Margin"),
            pl.col("revenue_growth").alias("Revenue Growth"),
        )
        .unpivot(index="date", variable_name="metric", value_name="value")
        .filter(pl.col("value").is_finite())
        .with_columns(pl.col("value") * 100)
        .sort(["metric", "date"])
    )
    cash_conversion = (
        annual.filter(pl.col("cash_conversion_ratio").is_finite())
        .select("date", (pl.col("cash_conversion_ratio") * 100).alias("Cash Conversion (%)"))
        .sort("date")
    )
    return margins, cash_conversion


def stack_value_distribution(distribution: pl.DataFrame) -> pl.DataFrame:
    """Group FCF bars into two buckets while retaining each year's segment."""
    return distribution.select(
        pl.when(pl.col("is_terminal"))
        .then(pl.lit("Terminal Value"))
        .when(pl.col("year") <= 5)
        .then(pl.lit("Years 1-5"))
        .otherwise(pl.lit("Years 6-10"))
        .alias("bucket"),
        pl.col("label").alias("segment"),
        "value_per_share",
        "is_terminal",
    )
