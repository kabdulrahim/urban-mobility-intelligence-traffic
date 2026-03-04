"""
Trip Sessionization Engine.

Segments continuous GPS traces into discrete trips based on inactivity
thresholds. Each trip is assigned a unique trip_id with summary statistics
(duration, distance, mean speed, bounding box).

This is the most shuffle-intensive operation in the pipeline because it
requires a global sort per user to detect gaps.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.config import SessionizationConfig
from src.utils.geo import haversine_udf
from src.utils.logging import get_logger

logger = get_logger(__name__)


def sessionize_trips(df: DataFrame, config: SessionizationConfig) -> DataFrame:
    """
    Assign trip_id to each GPS point by detecting inactivity gaps.

    Algorithm:
    1. Order points per user by timestamp
    2. Compute time gap to previous point
    3. Flag a new trip when gap > inactivity_threshold
    4. Cumulative sum of flags = trip session number per user
    5. Build globally unique trip_id = user_id + session number

    Args:
        df: Silver-layer DataFrame with columns [user_id, latitude, longitude,
            timestamp, speed_kmh, time_delta_s, distance_km, ...]
        config: Sessionization parameters

    Returns:
        DataFrame with added trip_id column
    """
    threshold_seconds = config.inactivity_threshold_minutes * 60
    user_window = Window.partitionBy("user_id").orderBy("timestamp")

    sessionized = (
        df
        .withColumn("prev_timestamp", F.lag("timestamp").over(user_window))
        .withColumn(
            "gap_seconds",
            F.unix_timestamp("timestamp") - F.unix_timestamp("prev_timestamp")
        )
        .withColumn(
            "new_trip_flag",
            F.when(
                (F.col("gap_seconds") > threshold_seconds)
                | F.col("prev_timestamp").isNull(),
                1
            ).otherwise(0)
        )
        .withColumn(
            "trip_session",
            F.sum("new_trip_flag").over(user_window)
        )
        .withColumn(
            "trip_id",
            F.concat_ws("_", F.col("user_id"), F.col("trip_session").cast("string"))
        )
        .drop("prev_timestamp", "gap_seconds", "new_trip_flag", "trip_session")
    )

    logger.info(
        f"Sessionization complete (threshold={config.inactivity_threshold_minutes} min)"
    )
    return sessionized


def filter_valid_trips(df: DataFrame, config: SessionizationConfig) -> DataFrame:
    """
    Remove trips that are too short, too brief, or implausibly fast.
    Operates on the sessionized point-level DataFrame.
    """
    trip_stats = compute_trip_summaries(df)

    valid_trips = trip_stats.filter(
        (F.col("point_count") >= config.min_trip_points)
        & (F.col("duration_seconds") >= config.min_trip_duration_seconds)
        & (F.col("duration_seconds") <= config.max_trip_duration_hours * 3600)
        & (F.col("mean_speed_kmh") <= config.max_speed_kmh)
    ).select("trip_id")

    before = df.select("trip_id").distinct().count()
    filtered = df.join(F.broadcast(valid_trips), on="trip_id", how="inner")
    after = filtered.select("trip_id").distinct().count()

    logger.info(f"Trip filtering: {before} -> {after} trips ({before - after} removed)")
    return filtered


def compute_trip_summaries(df: DataFrame) -> DataFrame:
    """
    Compute summary statistics per trip.

    Returns: DataFrame with one row per trip containing:
    - user_id, trip_id
    - start_time, end_time, duration_seconds
    - total_distance_km, mean_speed_kmh, max_speed_kmh
    - point_count
    - bounding box (min/max lat/lon)
    - start/end region
    """
    first_region = F.first("region", ignorenulls=True)

    trip_window = Window.partitionBy("trip_id").orderBy("timestamp")
    last_window = Window.partitionBy("trip_id").orderBy(F.desc("timestamp"))

    trip_df = df.withColumn("rn_first", F.row_number().over(trip_window))
    trip_df = trip_df.withColumn("rn_last", F.row_number().over(last_window))

    start_points = (
        trip_df.filter(F.col("rn_first") == 1)
        .select(
            "trip_id",
            F.col("latitude").alias("start_lat"),
            F.col("longitude").alias("start_lon"),
            F.col("region").alias("start_region"),
        )
    )
    end_points = (
        trip_df.filter(F.col("rn_last") == 1)
        .select(
            "trip_id",
            F.col("latitude").alias("end_lat"),
            F.col("longitude").alias("end_lon"),
            F.col("region").alias("end_region"),
        )
    )

    summaries = (
        df.groupBy("trip_id", "user_id")
        .agg(
            F.min("timestamp").alias("start_time"),
            F.max("timestamp").alias("end_time"),
            F.count("*").alias("point_count"),
            F.sum("distance_km").alias("total_distance_km"),
            F.mean("speed_kmh").alias("mean_speed_kmh"),
            F.max("speed_kmh").alias("max_speed_kmh"),
            F.min("latitude").alias("min_lat"),
            F.max("latitude").alias("max_lat"),
            F.min("longitude").alias("min_lon"),
            F.max("longitude").alias("max_lon"),
        )
        .withColumn(
            "duration_seconds",
            F.unix_timestamp("end_time") - F.unix_timestamp("start_time")
        )
        .withColumn("date", F.to_date("start_time"))
        .withColumn("start_hour", F.hour("start_time"))
    )

    summaries = (
        summaries
        .join(start_points, on="trip_id", how="left")
        .join(end_points, on="trip_id", how="left")
    )

    # Straight-line displacement
    summaries = summaries.withColumn(
        "displacement_km",
        haversine_udf(
            F.col("start_lat"), F.col("start_lon"),
            F.col("end_lat"), F.col("end_lon"),
        )
    )

    logger.info("Trip summaries computed")
    return summaries


def build_trip_funnel(trip_summaries: DataFrame) -> DataFrame:
    """
    Build a funnel analysis showing how many trips pass through each quality gate.
    Uses pure Spark SQL aggregations to avoid Python worker serialization.

    Funnel stages:
    1. All trips
    2. Trips with >= min points
    3. Trips with valid duration
    4. Trips with plausible speed
    """
    counts = trip_summaries.select(
        F.count("*").alias("all_trips"),
        F.sum((F.col("point_count") >= 5).cast("long")).alias("min_5_points"),
        F.sum(
            ((F.col("duration_seconds") >= 60) & (F.col("duration_seconds") <= 86400)).cast("long")
        ).alias("valid_duration"),
        F.sum((F.col("mean_speed_kmh") <= 250).cast("long")).alias("plausible_speed"),
    )

    funnel_df = (
        counts
        .selectExpr(
            "stack(4, "
            "'1_all_trips', all_trips, "
            "'2_min_5_points', min_5_points, "
            "'3_valid_duration', valid_duration, "
            "'4_plausible_speed', plausible_speed"
            ") as (funnel_stage, trip_count)"
        )
        .withColumn(
            "pct_of_total",
            F.when(
                F.first("trip_count").over(Window.orderBy(F.lit(1))) > 0,
                (F.col("trip_count") / F.first("trip_count").over(Window.orderBy(F.lit(1))) * 100)
            ).otherwise(0.0).cast("double")
        )
    )

    logger.info("Trip funnel built")
    return funnel_df
