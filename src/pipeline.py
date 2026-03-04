"""
Main Pipeline Orchestrator.

Coordinates the end-to-end flow from raw GeoLife data to gold tables
and visualizations, following the medallion architecture:

  Raw .plt -> Bronze (parsed) -> Silver (cleaned + enriched) -> Gold (analytics)

Each stage is metered for performance evaluation.
"""

import os
import time
import uuid

from pyspark.sql import SparkSession, DataFrame

from src.utils.config import PipelineConfig, load_config
from src.utils.spark_session import get_spark_session, stop_spark_session
from src.utils.metrics import MetricsCollector
from src.utils.logging import get_logger

from src.ingestion.geolife_parser import parse_plt_files_batch
from src.ingestion.cleaner import clean_gps_data
from src.ingestion.enrichment import enrich_gps_data

from src.storage.parquet_store import write_bronze, write_silver, read_parquet

from src.analytics.sessionization import (
    sessionize_trips,
    filter_valid_trips,
    compute_trip_summaries,
    build_trip_funnel,
)
from src.analytics.congestion import (
    compute_grid_speed_stats,
    detect_congestion,
    compute_rolling_baseline,
    detect_anomalies,
    compute_congestion_summary,
)
from src.analytics.attribution import (
    load_weather_data,
    load_event_data,
    attribute_weather,
    attribute_events,
    compute_attribution_summary,
)

from src.materialization.gold_tables import materialize_all
from src.visualization.dashboard import generate_all_plots, generate_html_report

logger = get_logger(__name__)


class MobilityPipeline:
    """End-to-end distributed mobility analytics pipeline."""

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.run_id = str(uuid.uuid4())[:8]
        self.metrics = MetricsCollector(
            run_id=self.run_id,
            output_dir=config.paths.reports,
        )
        self.spark: SparkSession = None

    def initialize(self) -> None:
        """Create Spark session."""
        logger.info(f"Initializing pipeline (run_id={self.run_id})")
        self.spark = get_spark_session(self.config.spark)
        self.spark.sparkContext.setJobGroup(self.run_id, "Urban Mobility Intelligence Pipeline")
        logger.info(
            f"Spark session created: {self.spark.sparkContext.master}, "
            f"{self.spark.sparkContext.defaultParallelism} default parallelism"
        )

    def run_ingestion(self) -> DataFrame:
        """Stage 1: Parse raw .plt files into Bronze layer."""
        self.metrics.start_stage("ingestion")

        bronze_df = parse_plt_files_batch(self.spark, self.config.ingestion)
        write_bronze(bronze_df, self.config.paths.bronze)
        row_count = bronze_df.count()

        self.metrics.end_stage(output_rows=row_count)
        logger.info(f"Bronze layer: {row_count:,} GPS points")
        return bronze_df

    def run_cleaning(self, bronze_df: DataFrame) -> DataFrame:
        """Stage 2: Clean and validate GPS data."""
        self.metrics.start_stage("cleaning", input_rows=bronze_df.count())

        silver_df = clean_gps_data(bronze_df, self.config.ingestion)
        row_count = silver_df.count()

        self.metrics.end_stage(output_rows=row_count)
        logger.info(f"Cleaned data: {row_count:,} GPS points")
        return silver_df

    def run_enrichment(self, clean_df: DataFrame) -> DataFrame:
        """Stage 3: Enrich with movement features, grid assignment, regions."""
        self.metrics.start_stage("enrichment", input_rows=clean_df.count())

        silver_df = enrich_gps_data(
            clean_df,
            self.config.congestion,
            self.config.regions,
        )
        write_silver(silver_df, self.config.paths.silver)

        # Cache silver layer for reuse across analytics
        silver_df.cache()
        row_count = silver_df.count()

        self.metrics.end_stage(output_rows=row_count)
        logger.info(f"Silver layer: {row_count:,} enriched GPS points")
        return silver_df

    def run_sessionization(self, silver_df: DataFrame) -> tuple:
        """Stage 4: Trip sessionization and quality filtering."""
        self.metrics.start_stage("sessionization", input_rows=silver_df.count())

        sessionized = sessionize_trips(silver_df, self.config.sessionization)
        filtered = filter_valid_trips(sessionized, self.config.sessionization)
        trip_summaries = compute_trip_summaries(filtered)
        trip_funnel = build_trip_funnel(compute_trip_summaries(sessionized))

        trip_count = trip_summaries.count()
        self.metrics.end_stage(output_rows=trip_count)
        logger.info(f"Sessionization: {trip_count:,} valid trips")
        return filtered, trip_summaries, trip_funnel

    def run_congestion_detection(self, silver_df: DataFrame) -> tuple:
        """Stage 5: Grid-based congestion and anomaly detection."""
        self.metrics.start_stage("congestion_detection")

        grid_stats = compute_grid_speed_stats(silver_df, self.config.congestion)
        congestion_df = detect_congestion(grid_stats, self.config.congestion)

        baseline_df = compute_rolling_baseline(grid_stats, self.config.congestion)
        anomaly_df = detect_anomalies(baseline_df, self.config.congestion)

        congestion_summary = compute_congestion_summary(congestion_df)

        cell_count = congestion_df.count()
        self.metrics.end_stage(output_rows=cell_count)
        return congestion_df, anomaly_df, congestion_summary

    def run_attribution(self, congestion_df: DataFrame) -> DataFrame:
        """Stage 6: Attribution analysis (optional, needs external data)."""
        weather_path = os.path.join(self.config.paths.raw_data, "weather.csv")
        events_path = os.path.join(self.config.paths.raw_data, "events.csv")

        has_weather = os.path.exists(weather_path)
        has_events = os.path.exists(events_path)

        if not has_weather and not has_events:
            logger.info("No external data found, skipping attribution")
            return None

        self.metrics.start_stage("attribution")

        attributed = congestion_df

        if has_weather:
            weather_df = load_weather_data(self.spark, weather_path)
            attributed = attribute_weather(
                attributed, weather_df, self.config.attribution
            )

        if has_events:
            events_df = load_event_data(self.spark, events_path)
            attributed = attribute_events(
                attributed, events_df, self.config.attribution
            )

        attribution_summary = compute_attribution_summary(attributed)
        self.metrics.end_stage(output_rows=attribution_summary.count())
        return attribution_summary

    def run_materialization(
        self,
        trip_summaries: DataFrame,
        trip_funnel: DataFrame,
        congestion_df: DataFrame,
        congestion_summary: DataFrame,
        anomaly_df: DataFrame,
        silver_df: DataFrame,
        attribution_summary: DataFrame = None,
    ) -> None:
        """Stage 7: Write gold tables."""
        self.metrics.start_stage("materialization")

        materialize_all(
            trip_summaries=trip_summaries,
            trip_funnel=trip_funnel,
            congestion_df=congestion_df,
            congestion_summary=congestion_summary,
            anomaly_df=anomaly_df,
            silver_df=silver_df,
            gold_path=self.config.paths.gold,
            attribution_summary=attribution_summary,
        )

        self.metrics.end_stage()

    def run_visualization(
        self,
        trip_summaries: DataFrame,
        trip_funnel: DataFrame,
        congestion_summary: DataFrame,
        anomaly_df: DataFrame,
    ) -> str:
        """Stage 8: Generate dashboards and HTML report."""
        self.metrics.start_stage("visualization")

        plot_paths = generate_all_plots(
            trip_summaries=trip_summaries,
            trip_funnel=trip_funnel,
            congestion_summary=congestion_summary,
            anomaly_df=anomaly_df,
            output_dir=self.config.paths.dashboards,
        )

        report_path = generate_html_report(
            plot_paths=plot_paths,
            metrics_summary=self.metrics.get_summary(),
            output_dir=self.config.paths.reports,
        )

        self.metrics.end_stage()
        return report_path

    def run(self) -> dict:
        """Execute the full pipeline end-to-end."""
        logger.info("=" * 60)
        logger.info("URBAN MOBILITY INTELLIGENCE PIPELINE")
        logger.info("=" * 60)
        pipeline_start = time.time()

        try:
            self.initialize()

            # ETL
            bronze_df = self.run_ingestion()
            clean_df = self.run_cleaning(bronze_df)
            silver_df = self.run_enrichment(clean_df)

            # Analytics
            sessionized_df, trip_summaries, trip_funnel = self.run_sessionization(silver_df)
            congestion_df, anomaly_df, congestion_summary = self.run_congestion_detection(silver_df)
            attribution_summary = self.run_attribution(congestion_df)

            # Materialization
            self.run_materialization(
                trip_summaries, trip_funnel,
                congestion_df, congestion_summary,
                anomaly_df, silver_df,
                attribution_summary,
            )

            # Visualization
            report_path = self.run_visualization(
                trip_summaries, trip_funnel,
                congestion_summary, anomaly_df,
            )

            # Save metrics
            metrics_path = self.metrics.save()

            total_time = time.time() - pipeline_start
            logger.info("=" * 60)
            logger.info(f"PIPELINE COMPLETE in {total_time:.2f}s")
            logger.info(f"Report: {report_path}")
            logger.info(f"Metrics: {metrics_path}")
            logger.info("=" * 60)

            return {
                "run_id": self.run_id,
                "total_duration_seconds": total_time,
                "report_path": report_path,
                "metrics_path": metrics_path,
                "summary": self.metrics.get_summary(),
            }

        except Exception as e:
            logger.error(f"Pipeline failed: {e}", exc_info=True)
            raise
        finally:
            if self.spark:
                silver_path = self.config.paths.silver
                stop_spark_session(self.spark)


def run_pipeline(config_path: str = None) -> dict:
    """Convenience function to run the full pipeline."""
    config = load_config(config_path)
    pipeline = MobilityPipeline(config)
    return pipeline.run()
