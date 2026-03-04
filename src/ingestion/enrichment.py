"""
Data enrichment: add derived columns used by downstream analytics.

Computes per-point speed, bearing, time deltas, and spatial grid assignment.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.geo import haversine_udf, speed_kmh, assign_grid_cell
from src.utils.config import CongestionConfig
from src.utils.logging import get_logger

logger = get_logger(__name__)


def add_movement_features(df: DataFrame) -> DataFrame:
    """
    Add per-point movement features: time delta, distance, and speed
    relative to the previous point within each user's trajectory.
    """
    user_window = Window.partitionBy("user_id").orderBy("timestamp")

    df = (
        df
        .withColumn("prev_latitude", F.lag("latitude").over(user_window))
        .withColumn("prev_longitude", F.lag("longitude").over(user_window))
        .withColumn("prev_timestamp", F.lag("timestamp").over(user_window))
        .withColumn(
            "time_delta_s",
            F.unix_timestamp("timestamp") - F.unix_timestamp("prev_timestamp")
        )
        .withColumn(
            "distance_km",
            F.when(
                F.col("prev_latitude").isNotNull(),
                haversine_udf(
                    F.col("prev_latitude"), F.col("prev_longitude"),
                    F.col("latitude"), F.col("longitude")
                )
            ).otherwise(0.0)
        )
        .withColumn(
            "speed_kmh",
            speed_kmh(F.col("distance_km"), F.col("time_delta_s"))
        )
        .drop("prev_latitude", "prev_longitude", "prev_timestamp")
    )

    logger.info("Movement features (time_delta, distance, speed) added")
    return df


def add_grid_assignment(df: DataFrame, config: CongestionConfig) -> DataFrame:
    """Assign each GPS point to a spatial grid cell for congestion analysis."""
    grid_lat, grid_lon = assign_grid_cell(
        F.col("latitude"), F.col("longitude"), config.grid_resolution_degrees
    )
    df = (
        df
        .withColumn("grid_lat", grid_lat)
        .withColumn("grid_lon", grid_lon)
        .withColumn(
            "grid_id",
            F.concat_ws("_", F.col("grid_lat").cast("string"), F.col("grid_lon").cast("string"))
        )
    )
    logger.info(f"Grid assignment added (resolution={config.grid_resolution_degrees} deg)")
    return df


def add_temporal_features(df: DataFrame) -> DataFrame:
    """Add time-based features: hour of day, day of week, date."""
    df = (
        df
        .withColumn("hour", F.hour("timestamp"))
        .withColumn("day_of_week", F.dayofweek("timestamp"))
        .withColumn("date", F.to_date("timestamp"))
    )
    logger.info("Temporal features (hour, day_of_week, date) added")
    return df


def add_region_label(df: DataFrame, regions: list) -> DataFrame:
    """Label each point with the region it falls into, based on bounding boxes."""
    region_expr = F.lit(None).cast("string")
    for r in reversed(regions):
        region_expr = F.when(
            (F.col("latitude").between(r.lat_min, r.lat_max))
            & (F.col("longitude").between(r.lon_min, r.lon_max)),
            F.lit(r.name)
        ).otherwise(region_expr)

    df = df.withColumn("region", region_expr)
    logger.info(f"Region labels added ({len(regions)} regions)")
    return df


def enrich_gps_data(
    df: DataFrame,
    congestion_config: CongestionConfig,
    regions: list
) -> DataFrame:
    """Full enrichment pipeline."""
    logger.info("Starting GPS data enrichment")
    df = add_movement_features(df)
    df = add_temporal_features(df)
    df = add_grid_assignment(df, congestion_config)
    df = add_region_label(df, regions)
    logger.info("GPS data enrichment complete")
    return df
