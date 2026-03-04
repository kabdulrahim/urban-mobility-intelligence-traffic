"""
Data cleaning and quality enforcement for GPS point data.

Handles coordinate filtering, deduplication, timestamp bounds,
and altitude cleaning for the Bronze -> Silver transition.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.config import IngestionConfig
from src.utils.logging import get_logger

logger = get_logger(__name__)


def filter_coordinate_bounds(df: DataFrame, config: IngestionConfig) -> DataFrame:
    """Remove GPS points with coordinates outside valid geographic bounds."""
    before = df.count()
    filtered = df.filter(
        (F.col("latitude").between(config.lat_min, config.lat_max))
        & (F.col("longitude").between(config.lon_min, config.lon_max))
        & (F.col("latitude") != 0.0)
        & (F.col("longitude") != 0.0)
    )
    after = filtered.count()
    logger.info(f"Coordinate filter: {before} -> {after} rows ({before - after} removed)")
    return filtered


def filter_timestamp_bounds(df: DataFrame, config: IngestionConfig) -> DataFrame:
    """Remove rows with timestamps outside the expected date range."""
    before = df.count()
    filtered = df.filter(
        (F.col("timestamp") >= config.min_timestamp)
        & (F.col("timestamp") < config.max_timestamp)
    )
    after = filtered.count()
    logger.info(f"Timestamp filter: {before} -> {after} rows ({before - after} removed)")
    return filtered


def deduplicate(df: DataFrame, config: IngestionConfig) -> DataFrame:
    """
    Remove duplicate GPS points within a short time window per user.
    Uses a window function to detect rows with identical lat/lon within
    dedup_window_seconds of each other.
    """
    window = Window.partitionBy("user_id").orderBy("timestamp")

    deduped = (
        df
        .withColumn("prev_lat", F.lag("latitude").over(window))
        .withColumn("prev_lon", F.lag("longitude").over(window))
        .withColumn("prev_ts", F.lag("timestamp").over(window))
        .withColumn(
            "time_diff_s",
            F.unix_timestamp("timestamp") - F.unix_timestamp("prev_ts")
        )
        .filter(
            F.col("prev_lat").isNull()  # keep first row
            | (F.col("latitude") != F.col("prev_lat"))
            | (F.col("longitude") != F.col("prev_lon"))
            | (F.col("time_diff_s") > config.dedup_window_seconds)
        )
        .drop("prev_lat", "prev_lon", "prev_ts", "time_diff_s")
    )
    return deduped


def clean_altitude(df: DataFrame) -> DataFrame:
    """Replace invalid altitude values (-777 in GeoLife means unknown) with null."""
    return df.withColumn(
        "altitude",
        F.when(F.col("altitude") == -777, F.lit(None)).otherwise(F.col("altitude"))
    )


def clean_gps_data(df: DataFrame, config: IngestionConfig) -> DataFrame:
    """Full cleaning pipeline: bounds -> timestamps -> dedup -> altitude."""
    logger.info("Starting GPS data cleaning pipeline")
    df = df.filter(F.col("timestamp").isNotNull())
    df = filter_coordinate_bounds(df, config)
    df = filter_timestamp_bounds(df, config)
    df = deduplicate(df, config)
    df = clean_altitude(df)
    logger.info("GPS data cleaning complete")
    return df
