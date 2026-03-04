"""
Attribution Analysis Engine.

Links detected congestion and anomaly events to external causal signals
(weather conditions, public events, construction, incidents) through
time-constrained and spatial joins.
"""

from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType, IntegerType
)

from src.utils.config import AttributionConfig
from src.utils.logging import get_logger

logger = get_logger(__name__)

# ─── Schema definitions for external event data ──────────────────────────────

WEATHER_SCHEMA = StructType([
    StructField("timestamp", TimestampType(), False),
    StructField("date", StringType(), False),
    StructField("hour", IntegerType(), False),
    StructField("temperature_c", DoubleType(), True),
    StructField("precipitation_mm", DoubleType(), True),
    StructField("visibility_km", DoubleType(), True),
    StructField("wind_speed_kmh", DoubleType(), True),
    StructField("weather_condition", StringType(), True),
])

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("event_name", StringType(), True),
    StructField("start_time", TimestampType(), False),
    StructField("end_time", TimestampType(), False),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("radius_km", DoubleType(), True),
])


def _to_spark_path(path: str) -> str:
    """Convert an OS path to a Spark-compatible absolute path with forward slashes."""
    return str(Path(path).resolve()).replace("\\", "/")


def load_weather_data(spark: SparkSession, path: str) -> DataFrame:
    """Load weather data from CSV or Parquet."""
    sp = _to_spark_path(path)
    if path.endswith(".csv"):
        return spark.read.option("header", "true").schema(WEATHER_SCHEMA).csv(sp)
    return spark.read.parquet(sp)


def load_event_data(spark: SparkSession, path: str) -> DataFrame:
    """Load external event data from CSV or Parquet."""
    sp = _to_spark_path(path)
    if path.endswith(".csv"):
        return spark.read.option("header", "true").schema(EVENT_SCHEMA).csv(sp)
    return spark.read.parquet(sp)


def attribute_weather(
    congestion_df: DataFrame,
    weather_df: DataFrame,
    config: AttributionConfig,
) -> DataFrame:
    """
    Join congestion events with weather data using temporal proximity.

    Weather observations are joined to congestion grid-buckets when they
    fall within temporal_join_window_minutes of each other.
    Uses broadcast join since weather data is typically small.
    """
    window_seconds = config.temporal_join_window_minutes * 60

    weather_bc = F.broadcast(
        weather_df.select(
            F.col("timestamp").alias("weather_ts"),
            "temperature_c", "precipitation_mm", "visibility_km",
            "wind_speed_kmh", "weather_condition",
        )
    )

    attributed = (
        congestion_df
        .join(
            weather_bc,
            F.abs(
                F.unix_timestamp(congestion_df["time_bucket"])
                - F.unix_timestamp(weather_bc["weather_ts"])
            ) <= window_seconds,
            how="left"
        )
        .drop("weather_ts")
    )

    matched = attributed.filter(F.col("weather_condition").isNotNull()).count()
    total = attributed.count()
    logger.info(f"Weather attribution: {matched}/{total} congestion events matched")

    return attributed


def attribute_events(
    congestion_df: DataFrame,
    events_df: DataFrame,
    config: AttributionConfig,
) -> DataFrame:
    """
    Join congestion events with external events using temporal and spatial proximity.

    An event is matched when:
    1. The congestion time_bucket falls within [event.start_time, event.end_time]
    2. The grid cell centroid is within spatial_join_radius_km of the event location
    """
    events_bc = F.broadcast(events_df)

    # Approximate spatial check using degree-based bounding box
    degree_approx = config.spatial_join_radius_km / 111.0

    attributed = (
        congestion_df
        .join(
            events_bc,
            (congestion_df["time_bucket"].between(events_bc["start_time"], events_bc["end_time"]))
            & (F.abs(congestion_df["grid_lat"] - events_bc["latitude"]) <= degree_approx)
            & (F.abs(congestion_df["grid_lon"] - events_bc["longitude"]) <= degree_approx),
            how="left"
        )
        .withColumn(
            "event_matched",
            F.when(F.col("event_id").isNotNull(), True).otherwise(False)
        )
    )

    matched = attributed.filter(F.col("event_matched")).count()
    total = attributed.count()
    logger.info(f"Event attribution: {matched}/{total} congestion events matched")

    return attributed


def compute_attribution_summary(attributed_df: DataFrame) -> DataFrame:
    """
    Summarize attribution results using pure Spark SQL aggregations.
    No Python workers are needed -- everything runs on the JVM.
    """
    adverse_weather_cond = F.col("weather_condition").isin(
        "Rain", "Snow", "Fog", "Storm", "Heavy Rain"
    )

    congested = attributed_df.filter(F.col("is_congested")).cache()
    total = congested.count()

    if total == 0:
        logger.warning("No congested cells to attribute")
        return congested.select(
            F.lit("none").alias("factor"),
            F.lit(0).cast("long").alias("count"),
            F.lit(0.0).alias("fraction"),
        ).limit(0)

    summary = congested.select(
        F.sum(adverse_weather_cond.cast("long")).alias("adverse_weather"),
        F.sum(F.col("event_matched").cast("long")).alias("external_event"),
        F.sum(
            (~adverse_weather_cond & ~F.col("event_matched")).cast("long")
        ).alias("unexplained"),
    )

    summary = (
        summary
        .selectExpr(
            "stack(3, "
            "'adverse_weather', adverse_weather, "
            "'external_event', external_event, "
            "'unexplained', unexplained"
            ") as (factor, count)"
        )
        .withColumn("fraction", F.col("count") / F.lit(total))
    )

    congested.unpersist()
    logger.info("Attribution summary computed")
    return summary
