"""
Integration tests for the Urban Mobility Intelligence pipeline.

Uses a small synthetic dataset to validate each pipeline stage end-to-end.
"""

import os
import sys
import shutil
import pytest
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("UMI_Tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def sample_gps_data(spark):
    schema = StructType([
        StructField("user_id", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("altitude", DoubleType(), True),
        StructField("timestamp", TimestampType(), False),
    ])
    data = []
    base = datetime(2008, 10, 15, 8, 0, 0)
    # User 000: two trips with a gap
    for i in range(30):
        ts = datetime(2008, 10, 15, 8, 0, i * 10)
        data.append(("000", 39.92 + i * 0.001, 116.40 + i * 0.001, 50.0, ts))
    for i in range(25):
        ts = datetime(2008, 10, 15, 10, 0, i * 12)
        data.append(("000", 39.95 + i * 0.0008, 116.45 + i * 0.0008, 55.0, ts))
    # User 001: one trip
    for i in range(20):
        ts = datetime(2008, 10, 15, 9, 0, i * 15)
        data.append(("001", 40.00 + i * 0.0005, 116.30 + i * 0.0005, 40.0, ts))
    # Invalid point
    data.append(("002", 0.0, 0.0, -777.0, datetime(2008, 10, 15, 12, 0, 0)))
    return spark.createDataFrame(data, schema)


class TestCleaning:
    def test_filter_invalid_coordinates(self, spark, sample_gps_data):
        from src.utils.config import IngestionConfig
        from src.ingestion.cleaner import filter_coordinate_bounds

        config = IngestionConfig()
        result = filter_coordinate_bounds(sample_gps_data, config)
        assert result.filter(
            (F.col("latitude") == 0.0) & (F.col("longitude") == 0.0)
        ).count() == 0

    def test_clean_altitude(self, spark, sample_gps_data):
        from src.ingestion.cleaner import clean_altitude

        result = clean_altitude(sample_gps_data)
        assert result.filter(F.col("altitude") == -777).count() == 0

    def test_full_cleaning(self, spark, sample_gps_data):
        from src.utils.config import IngestionConfig
        from src.ingestion.cleaner import clean_gps_data

        config = IngestionConfig()
        result = clean_gps_data(sample_gps_data, config)
        assert result.count() > 0
        assert result.filter(F.col("latitude") == 0.0).count() == 0


class TestEnrichment:
    def test_movement_features(self, spark, sample_gps_data):
        from src.ingestion.enrichment import add_movement_features

        result = add_movement_features(sample_gps_data)
        assert "speed_kmh" in result.columns
        assert "distance_km" in result.columns
        assert "time_delta_s" in result.columns

    def test_temporal_features(self, spark, sample_gps_data):
        from src.ingestion.enrichment import add_temporal_features

        result = add_temporal_features(sample_gps_data)
        assert "hour" in result.columns
        assert "day_of_week" in result.columns
        assert "date" in result.columns

    def test_grid_assignment(self, spark, sample_gps_data):
        from src.utils.config import CongestionConfig
        from src.ingestion.enrichment import add_grid_assignment

        config = CongestionConfig()
        result = add_grid_assignment(sample_gps_data, config)
        assert "grid_id" in result.columns
        assert result.filter(F.col("grid_id").isNull()).count() == 0


class TestSessionization:
    def test_sessionize_trips(self, spark, sample_gps_data):
        from src.utils.config import SessionizationConfig
        from src.ingestion.enrichment import add_movement_features, add_temporal_features
        from src.analytics.sessionization import sessionize_trips

        enriched = add_temporal_features(add_movement_features(sample_gps_data))
        config = SessionizationConfig()
        result = sessionize_trips(enriched, config)

        assert "trip_id" in result.columns
        trip_count = result.select("trip_id").distinct().count()
        assert trip_count >= 2, "User 000 should have at least 2 trips"

    def test_trip_summaries(self, spark, sample_gps_data):
        from src.utils.config import SessionizationConfig, CongestionConfig
        from src.ingestion.enrichment import enrich_gps_data
        from src.analytics.sessionization import sessionize_trips, compute_trip_summaries

        enriched = enrich_gps_data(sample_gps_data, CongestionConfig(), [])
        sessionized = sessionize_trips(enriched, SessionizationConfig())
        summaries = compute_trip_summaries(sessionized)

        assert "duration_seconds" in summaries.columns
        assert "total_distance_km" in summaries.columns
        assert summaries.count() > 0


class TestCongestion:
    def test_grid_speed_stats(self, spark, sample_gps_data):
        from src.utils.config import CongestionConfig
        from src.ingestion.enrichment import enrich_gps_data
        from src.analytics.congestion import compute_grid_speed_stats

        config = CongestionConfig(min_observations=1)
        enriched = enrich_gps_data(sample_gps_data, config, [])
        stats = compute_grid_speed_stats(enriched, config)

        assert "mean_speed" in stats.columns
        assert "observation_count" in stats.columns

    def test_congestion_detection(self, spark, sample_gps_data):
        from src.utils.config import CongestionConfig
        from src.ingestion.enrichment import enrich_gps_data
        from src.analytics.congestion import compute_grid_speed_stats, detect_congestion

        config = CongestionConfig(min_observations=1)
        enriched = enrich_gps_data(sample_gps_data, config, [])
        stats = compute_grid_speed_stats(enriched, config)
        result = detect_congestion(stats, config)

        assert "is_congested" in result.columns
        assert "congestion_severity" in result.columns


class TestConfig:
    def test_load_config(self):
        from src.utils.config import load_config
        config = load_config()
        assert config.spark.app_name == "UrbanMobilityIntelligence"
        assert len(config.regions) > 0

    def test_config_defaults(self):
        from src.utils.config import SessionizationConfig
        config = SessionizationConfig()
        assert config.inactivity_threshold_minutes == 20
        assert config.min_trip_points == 5


class TestGeo:
    def test_haversine(self, spark):
        from src.utils.geo import haversine_udf
        df = spark.createDataFrame(
            [(39.9, 116.4, 40.0, 116.5)],
            ["lat1", "lon1", "lat2", "lon2"]
        )
        result = df.withColumn(
            "dist",
            haversine_udf(F.col("lat1"), F.col("lon1"), F.col("lat2"), F.col("lon2"))
        ).first()["dist"]
        assert 10 < result < 15, f"Beijing distance should be ~13km, got {result}"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
