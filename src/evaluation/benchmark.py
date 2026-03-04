"""
Performance Evaluation and Benchmarking Module.

Measures runtime, shuffle cost, and task-level variance across varying
data sizes and Spark configurations. Evaluates the effects of data skew
and mitigation techniques (repartitioning, broadcast joins, caching).
"""

import time
import json
import os
from typing import Dict, List, Any, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from src.utils.config import PipelineConfig, EvaluationConfig
from src.utils.logging import get_logger

logger = get_logger(__name__)


def _get_stage_metrics(spark: SparkSession) -> List[Dict[str, Any]]:
    """Extract stage-level metrics from the Spark status tracker."""
    tracker = spark.sparkContext.statusTracker()
    job_ids = tracker.getJobIdsForGroup()
    metrics = []
    for jid in job_ids:
        job_info = tracker.getJobInfo(jid)
        if job_info:
            for sid in job_info.stageIds:
                stage_info = tracker.getStageInfo(sid)
                if stage_info:
                    metrics.append({
                        "job_id": jid,
                        "stage_id": sid,
                        "num_tasks": stage_info.numTasks,
                        "num_active_tasks": stage_info.numActiveTasks,
                        "num_completed_tasks": stage_info.numCompletedTasks,
                        "num_failed_tasks": stage_info.numFailedTasks,
                    })
    return metrics


def benchmark_data_scaling(
    spark: SparkSession,
    silver_df: DataFrame,
    config: EvaluationConfig,
    run_pipeline_fn,
) -> List[Dict[str, Any]]:
    """
    Benchmark pipeline at different data fractions to measure scalability.

    Args:
        spark: Active SparkSession
        silver_df: Full silver-layer DataFrame
        config: Evaluation configuration
        run_pipeline_fn: callable(df) -> metrics dict

    Returns:
        List of benchmark results
    """
    results = []
    total_rows = silver_df.count()

    for fraction in config.data_fractions:
        for run in range(config.repeat_runs):
            logger.info(f"Benchmark: fraction={fraction}, run={run+1}/{config.repeat_runs}")

            if fraction < 1.0:
                sample_df = silver_df.sample(fraction=fraction, seed=42 + run)
            else:
                sample_df = silver_df

            sample_count = sample_df.count()
            start = time.time()
            pipeline_metrics = run_pipeline_fn(sample_df)
            elapsed = time.time() - start

            result = {
                "fraction": fraction,
                "run": run + 1,
                "input_rows": sample_count,
                "total_rows": total_rows,
                "elapsed_seconds": elapsed,
                "rows_per_second": sample_count / max(elapsed, 0.001),
                "spark_metrics": _get_stage_metrics(spark),
                "pipeline_metrics": pipeline_metrics,
            }
            results.append(result)
            logger.info(
                f"  Completed in {elapsed:.2f}s ({sample_count} rows, "
                f"{result['rows_per_second']:.0f} rows/s)"
            )

    return results


def benchmark_partitioning(
    spark: SparkSession,
    silver_df: DataFrame,
    config: EvaluationConfig,
    run_pipeline_fn,
) -> List[Dict[str, Any]]:
    """
    Benchmark pipeline with different partition counts to evaluate
    the effect of partitioning on shuffle cost and task variance.
    """
    results = []

    for nparts in config.partition_counts:
        for run in range(config.repeat_runs):
            logger.info(f"Partition benchmark: partitions={nparts}, run={run+1}")

            repartitioned = silver_df.repartition(nparts)
            repartitioned.cache()
            row_count = repartitioned.count()  # force cache

            start = time.time()
            pipeline_metrics = run_pipeline_fn(repartitioned)
            elapsed = time.time() - start

            result = {
                "partition_count": nparts,
                "run": run + 1,
                "input_rows": row_count,
                "elapsed_seconds": elapsed,
                "rows_per_second": row_count / max(elapsed, 0.001),
                "actual_partitions": repartitioned.rdd.getNumPartitions(),
                "pipeline_metrics": pipeline_metrics,
            }
            results.append(result)
            repartitioned.unpersist()

            logger.info(f"  Completed in {elapsed:.2f}s ({nparts} partitions)")

    return results


def analyze_data_skew(silver_df: DataFrame) -> Dict[str, Any]:
    """
    Analyze data skew characteristics of the dataset.

    Measures:
    - Per-user row distribution (Gini-like)
    - Spatial distribution (grid cell density)
    - Temporal distribution (hourly density)
    """
    user_counts = (
        silver_df.groupBy("user_id")
        .count()
        .orderBy(F.desc("count"))
        .toPandas()
    )
    total = user_counts["count"].sum()
    user_counts["cumulative_frac"] = user_counts["count"].cumsum() / total

    top_10_pct_users = max(1, len(user_counts) // 10)
    top_10_pct_share = user_counts.iloc[:top_10_pct_users]["count"].sum() / total

    grid_counts = (
        silver_df.groupBy("grid_id")
        .count()
        .orderBy(F.desc("count"))
        .toPandas()
    )
    grid_total = grid_counts["count"].sum()
    top_10_pct_grids = max(1, len(grid_counts) // 10)
    top_10_grid_share = grid_counts.iloc[:top_10_pct_grids]["count"].sum() / grid_total

    hourly = (
        silver_df.groupBy("hour")
        .count()
        .orderBy("hour")
        .toPandas()
    )

    skew_report = {
        "user_skew": {
            "total_users": len(user_counts),
            "top_10pct_users_data_share": round(top_10_pct_share, 4),
            "max_user_rows": int(user_counts.iloc[0]["count"]),
            "min_user_rows": int(user_counts.iloc[-1]["count"]),
            "median_user_rows": int(user_counts["count"].median()),
        },
        "spatial_skew": {
            "total_grid_cells": len(grid_counts),
            "top_10pct_grids_data_share": round(top_10_grid_share, 4),
            "max_grid_rows": int(grid_counts.iloc[0]["count"]),
            "median_grid_rows": int(grid_counts["count"].median()),
        },
        "temporal_distribution": hourly.set_index("hour")["count"].to_dict(),
    }

    logger.info(
        f"Skew analysis: top 10% users hold {top_10_pct_share:.1%} of data, "
        f"top 10% grids hold {top_10_grid_share:.1%} of points"
    )
    return skew_report


def save_benchmark_results(
    results: Dict[str, Any],
    output_dir: str,
    name: str = "benchmark_results",
) -> str:
    """Save benchmark results to JSON."""
    os.makedirs(output_dir, exist_ok=True)
    path = os.path.join(output_dir, f"{name}.json")

    # Convert non-serializable types
    def clean(obj):
        if isinstance(obj, (int, float, str, bool, type(None))):
            return obj
        if isinstance(obj, dict):
            return {k: clean(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [clean(i) for i in obj]
        return str(obj)

    with open(path, "w") as f:
        json.dump(clean(results), f, indent=2)

    logger.info(f"Benchmark results saved to {path}")
    return path
