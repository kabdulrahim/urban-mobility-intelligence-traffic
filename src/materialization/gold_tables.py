"""
Gold Table Materialization.

Transforms analytics outputs into queryable gold-layer tables optimized
for dashboards, reporting, and downstream consumption.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.storage.parquet_store import write_gold
from src.utils.logging import get_logger

logger = get_logger(__name__)


def materialize_trip_summaries(trip_summaries: DataFrame, gold_path: str) -> None:
    """Write trip-level analytics to gold layer, partitioned by date."""
    write_gold(trip_summaries, gold_path, "trip_summaries", partition_by=["date"])
    logger.info("Materialized: trip_summaries")


def materialize_congestion_events(congestion_df: DataFrame, gold_path: str) -> None:
    """Write congestion events to gold layer."""
    congested_only = congestion_df.filter(F.col("is_congested"))
    write_gold(congested_only, gold_path, "congestion_events", partition_by=["date"])
    logger.info("Materialized: congestion_events")


def materialize_anomalies(anomaly_df: DataFrame, gold_path: str) -> None:
    """Write detected anomalies to gold layer."""
    anomalies_only = anomaly_df.filter(F.col("is_anomaly"))
    write_gold(anomalies_only, gold_path, "anomalies", partition_by=["date"])
    logger.info("Materialized: anomalies")


def materialize_congestion_hourly(congestion_summary: DataFrame, gold_path: str) -> None:
    """Write hourly congestion summary for time-series dashboards."""
    write_gold(congestion_summary, gold_path, "congestion_hourly")
    logger.info("Materialized: congestion_hourly")


def materialize_trip_funnel(funnel_df: DataFrame, gold_path: str) -> None:
    """Write trip quality funnel metrics."""
    write_gold(funnel_df, gold_path, "trip_funnel")
    logger.info("Materialized: trip_funnel")


def materialize_attribution(attribution_summary: DataFrame, gold_path: str) -> None:
    """Write attribution analysis results."""
    write_gold(attribution_summary, gold_path, "attribution_summary")
    logger.info("Materialized: attribution_summary")


def materialize_user_mobility_profiles(trip_summaries: DataFrame, gold_path: str) -> None:
    """
    Compute per-user mobility profiles from trip summaries.
    Useful for understanding user-level patterns.
    """
    profiles = (
        trip_summaries
        .groupBy("user_id")
        .agg(
            F.count("*").alias("total_trips"),
            F.sum("total_distance_km").alias("total_distance_km"),
            F.sum("duration_seconds").alias("total_travel_seconds"),
            F.mean("total_distance_km").alias("avg_trip_distance_km"),
            F.mean("duration_seconds").alias("avg_trip_duration_s"),
            F.mean("mean_speed_kmh").alias("avg_speed_kmh"),
            F.min("start_time").alias("first_trip"),
            F.max("start_time").alias("last_trip"),
            F.countDistinct("date").alias("active_days"),
            F.countDistinct("start_region").alias("unique_start_regions"),
        )
        .withColumn(
            "trips_per_active_day",
            F.col("total_trips") / F.greatest(F.col("active_days"), F.lit(1))
        )
        .orderBy(F.desc("total_trips"))
    )

    write_gold(profiles, gold_path, "user_mobility_profiles")
    logger.info("Materialized: user_mobility_profiles")


def materialize_spatial_heatmap(df: DataFrame, gold_path: str) -> None:
    """
    Pre-compute spatial density heatmap data from silver-layer GPS points.
    Aggregates point counts and mean speed per grid cell.
    """
    heatmap = (
        df
        .groupBy("grid_id", "grid_lat", "grid_lon")
        .agg(
            F.count("*").alias("point_count"),
            F.mean("speed_kmh").alias("mean_speed"),
            F.countDistinct("user_id").alias("unique_users"),
            F.countDistinct("date").alias("active_days"),
        )
        .orderBy(F.desc("point_count"))
    )

    write_gold(heatmap, gold_path, "spatial_heatmap")
    logger.info("Materialized: spatial_heatmap")


def materialize_all(
    trip_summaries: DataFrame,
    trip_funnel: DataFrame,
    congestion_df: DataFrame,
    congestion_summary: DataFrame,
    anomaly_df: DataFrame,
    silver_df: DataFrame,
    gold_path: str,
    attribution_summary: DataFrame = None,
) -> None:
    """Run all materializations."""
    logger.info("Starting gold table materialization")
    materialize_trip_summaries(trip_summaries, gold_path)
    materialize_trip_funnel(trip_funnel, gold_path)
    materialize_congestion_events(congestion_df, gold_path)
    materialize_congestion_hourly(congestion_summary, gold_path)
    materialize_anomalies(anomaly_df, gold_path)
    materialize_user_mobility_profiles(trip_summaries, gold_path)
    materialize_spatial_heatmap(silver_df, gold_path)
    if attribution_summary is not None:
        materialize_attribution(attribution_summary, gold_path)
    logger.info("All gold tables materialized")
