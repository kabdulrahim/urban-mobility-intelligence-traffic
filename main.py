"""
Urban Mobility Intelligence -- CLI Entry Point.

Usage:
    python main.py run                    # Run full pipeline
    python main.py generate [--users N]   # Generate synthetic data
    python main.py benchmark              # Run performance benchmarks
    python main.py run --config path.yaml # Run with custom config
"""

import sys
import os
import click

sys.path.insert(0, os.path.dirname(__file__))


@click.group()
def cli():
    """Urban Mobility Intelligence: Distributed Mobility Analytics Pipeline."""
    pass


@cli.command()
@click.option("--config", default=None, help="Path to pipeline config YAML")
def run(config):
    """Run the full analytics pipeline."""
    from src.pipeline import run_pipeline
    result = run_pipeline(config_path=config)
    click.echo(f"\nPipeline completed in {result['total_duration_seconds']:.2f}s")
    click.echo(f"Report: {result['report_path']}")


@cli.command()
@click.option("--users", default=20, help="Number of simulated users")
@click.option("--days", default=30, help="Number of days to simulate")
@click.option("--output", default=None, help="Output directory")
def generate(users, days, output):
    """Generate synthetic GeoLife-format test data."""
    from scripts.generate_sample_data import (
        generate_geolife_data,
        generate_weather_data,
        generate_event_data,
    )
    from src.utils.config import load_config

    config = load_config()
    out_root = output or config.ingestion.geolife_root

    generate_geolife_data(out_root, num_users=users, days=days)
    generate_weather_data(os.path.join(config.paths.raw_data, "weather.csv"), days=days)
    generate_event_data(os.path.join(config.paths.raw_data, "events.csv"), days=days)
    click.echo("Data generation complete.")


@cli.command()
@click.option("--config", default=None, help="Path to pipeline config YAML")
def benchmark(config):
    """Run performance benchmarks across data sizes and partition counts."""
    from src.utils.config import load_config
    from src.utils.spark_session import get_spark_session, stop_spark_session
    from src.storage.parquet_store import read_parquet
    from src.evaluation.benchmark import (
        benchmark_data_scaling,
        benchmark_partitioning,
        analyze_data_skew,
        save_benchmark_results,
    )
    from src.analytics.sessionization import sessionize_trips, compute_trip_summaries
    from src.analytics.congestion import compute_grid_speed_stats, detect_congestion

    cfg = load_config(config)
    spark = get_spark_session(cfg.spark)

    silver_df = read_parquet(spark, cfg.paths.silver)
    silver_df.cache()
    silver_df.count()

    def run_analytics(df):
        sess = sessionize_trips(df, cfg.sessionization)
        trips = compute_trip_summaries(sess)
        trip_count = trips.count()
        grid = compute_grid_speed_stats(df, cfg.congestion)
        cong = detect_congestion(grid, cfg.congestion)
        cong_count = cong.filter("is_congested").count()
        return {"trips": trip_count, "congested_cells": cong_count}

    click.echo("Running data scaling benchmarks...")
    scaling_results = benchmark_data_scaling(spark, silver_df, cfg.evaluation, run_analytics)

    click.echo("Running partition benchmarks...")
    partition_results = benchmark_partitioning(spark, silver_df, cfg.evaluation, run_analytics)

    click.echo("Analyzing data skew...")
    skew_analysis = analyze_data_skew(silver_df)

    all_results = {
        "scaling": scaling_results,
        "partitioning": partition_results,
        "skew_analysis": skew_analysis,
    }
    path = save_benchmark_results(all_results, cfg.paths.reports)
    click.echo(f"Benchmark results saved to {path}")

    stop_spark_session(spark)


@cli.command()
def info():
    """Show pipeline configuration and data status."""
    from src.utils.config import load_config

    config = load_config()
    click.echo("Urban Mobility Intelligence Pipeline")
    click.echo("=" * 40)
    click.echo(f"Spark master:  {config.spark.master}")
    click.echo(f"GeoLife root:  {config.ingestion.geolife_root}")
    click.echo(f"Bronze path:   {config.paths.bronze}")
    click.echo(f"Silver path:   {config.paths.silver}")
    click.echo(f"Gold path:     {config.paths.gold}")
    click.echo(f"Regions:       {len(config.regions)}")

    for layer, path in [("Raw", config.paths.raw_data), ("Bronze", config.paths.bronze),
                         ("Silver", config.paths.silver), ("Gold", config.paths.gold)]:
        exists = os.path.exists(path) and os.listdir(path) if os.path.exists(path) else False
        status = "populated" if exists else "empty"
        click.echo(f"  {layer:10s}: {status}")


if __name__ == "__main__":
    cli()
