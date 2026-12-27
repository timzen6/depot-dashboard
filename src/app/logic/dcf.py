"""Shape the shared DCF value distribution for dashboard charts."""

import polars as pl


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
