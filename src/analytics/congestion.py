"""
Congestion Detection and Anomaly Detection Engine.

Detects congestion by analyzing speed distributions within spatial grid cells
and temporal windows. Anomalies are identified by comparing current speeds
against rolling historical baselines using z-score thresholds.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.config import CongestionConfig
from src.utils.logging import get_logger

logger = get_logger(__name__)


def compute_grid_speed_stats(df: DataFrame, config: CongestionConfig) -> DataFrame:
    """
    Aggregate speed statistics per spatial grid cell and time bucket.

    Each GPS point is assigned to a grid cell (from enrichment) and a
    time bucket (floor to N-minute intervals). We then compute distribution
    statistics of speed within each cell-bucket.

    Returns: DataFrame with columns:
        grid_id, grid_lat, grid_lon, time_bucket,
        observation_count, mean_speed, median_speed, p25_speed,
        std_speed, min_speed, max_speed
    """
    bucket_seconds = config.time_bucket_minutes * 60

    bucketed = df.withColumn(
        "time_bucket",
        F.from_unixtime(
            (F.floor(F.unix_timestamp("timestamp") / bucket_seconds) * bucket_seconds)
        ).cast("timestamp")
    )

    stats = (
        bucketed
        .groupBy("grid_id", "grid_lat", "grid_lon", "time_bucket", "date")
        .agg(
            F.count("*").alias("observation_count"),
            F.mean("speed_kmh").alias("mean_speed"),
            F.expr("percentile_approx(speed_kmh, 0.5)").alias("median_speed"),
            F.expr("percentile_approx(speed_kmh, 0.25)").alias("p25_speed"),
            F.stddev("speed_kmh").alias("std_speed"),
            F.min("speed_kmh").alias("min_speed"),
            F.max("speed_kmh").alias("max_speed"),
            F.countDistinct("user_id").alias("unique_users"),
        )
        .filter(F.col("observation_count") >= config.min_observations)
    )

    logger.info(
        f"Grid speed stats computed ({config.grid_resolution_degrees} deg, "
        f"{config.time_bucket_minutes} min buckets)"
    )
    return stats


def detect_congestion(grid_stats: DataFrame, config: CongestionConfig) -> DataFrame:
    """
    Flag grid-cell-time-buckets as congested based on speed thresholds.

    A cell is congested when the 25th percentile of speed falls below
    the overall speed_percentile_threshold * median baseline speed for that cell.
    """
    cell_window = Window.partitionBy("grid_id")

    baseline = grid_stats.withColumn(
        "cell_median_speed",
        F.expr("percentile_approx(mean_speed, 0.5)").over(cell_window)
    )

    congestion = baseline.withColumn(
        "is_congested",
        F.when(
            F.col("p25_speed") < (F.col("cell_median_speed") * config.speed_percentile_threshold),
            True
        ).otherwise(False)
    ).withColumn(
        "congestion_severity",
        F.when(F.col("is_congested"),
            1.0 - (F.col("mean_speed") / F.greatest(F.col("cell_median_speed"), F.lit(0.1)))
        ).otherwise(0.0)
    ).withColumn(
        "congestion_severity",
        F.greatest(F.col("congestion_severity"), F.lit(0.0))
    )

    congested_count = congestion.filter(F.col("is_congested")).count()
    total = congestion.count()
    logger.info(f"Congestion detection: {congested_count}/{total} cell-buckets flagged")

    return congestion


def compute_rolling_baseline(grid_stats: DataFrame, config: CongestionConfig) -> DataFrame:
    """
    Compute rolling historical baseline speed per grid cell.

    For each cell-bucket, computes the mean and std of speeds over the
    preceding N days, enabling z-score-based anomaly detection.
    """
    days = config.rolling_baseline_days
    seconds_per_day = 86400
    window_range = days * seconds_per_day

    rolling_window = (
        Window
        .partitionBy("grid_id")
        .orderBy(F.unix_timestamp("time_bucket"))
        .rangeBetween(-window_range, -1)
    )

    baseline = (
        grid_stats
        .withColumn("baseline_mean_speed", F.avg("mean_speed").over(rolling_window))
        .withColumn("baseline_std_speed", F.stddev("mean_speed").over(rolling_window))
        .withColumn("baseline_count", F.count("*").over(rolling_window))
    )

    logger.info(f"Rolling baseline computed ({days}-day window)")
    return baseline


def detect_anomalies(baseline_df: DataFrame, config: CongestionConfig) -> DataFrame:
    """
    Detect speed anomalies using z-score against rolling baseline.

    An anomaly is flagged when the current mean speed deviates more than
    anomaly_z_threshold standard deviations from the rolling baseline.
    """
    threshold = config.anomaly_z_threshold

    anomalies = (
        baseline_df
        .filter(
            (F.col("baseline_std_speed").isNotNull())
            & (F.col("baseline_std_speed") > 0)
            & (F.col("baseline_count") >= 3)
        )
        .withColumn(
            "z_score",
            (F.col("mean_speed") - F.col("baseline_mean_speed")) / F.col("baseline_std_speed")
        )
        .withColumn(
            "is_anomaly",
            F.abs(F.col("z_score")) > threshold
        )
        .withColumn(
            "anomaly_type",
            F.when(F.col("z_score") < -threshold, "unexpected_slowdown")
            .when(F.col("z_score") > threshold, "unexpected_speedup")
            .otherwise("normal")
        )
    )

    anomaly_count = anomalies.filter(F.col("is_anomaly")).count()
    logger.info(
        f"Anomaly detection: {anomaly_count} anomalies found "
        f"(z_threshold={threshold})"
    )
    return anomalies


def compute_congestion_summary(congestion_df: DataFrame) -> DataFrame:
    """
    Aggregate congestion metrics by date, hour, and region for dashboards.
    """
    summary = (
        congestion_df
        .withColumn("hour", F.hour("time_bucket"))
        .groupBy("date", "hour")
        .agg(
            F.count("*").alias("total_cells"),
            F.sum(F.when(F.col("is_congested"), 1).otherwise(0)).alias("congested_cells"),
            F.mean("mean_speed").alias("avg_speed"),
            F.mean("congestion_severity").alias("avg_severity"),
            F.sum("observation_count").alias("total_observations"),
        )
        .withColumn(
            "congestion_rate",
            F.col("congested_cells") / F.col("total_cells")
        )
        .orderBy("date", "hour")
    )

    logger.info("Congestion summary computed")
    return summary
