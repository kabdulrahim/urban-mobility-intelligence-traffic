"""
Partitioned Parquet storage layer.

Handles reading and writing of DataFrames to the medallion architecture
(bronze/silver/gold) with configurable partitioning strategies.
"""

import os
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from typing import List, Optional

from src.utils.logging import get_logger

logger = get_logger(__name__)


def _to_spark_path(path: str) -> str:
    """Convert an OS path to a Spark-compatible absolute path with forward slashes."""
    return str(Path(path).resolve()).replace("\\", "/")


def write_parquet(
    df: DataFrame,
    path: str,
    partition_by: Optional[List[str]] = None,
    mode: str = "overwrite",
    repartition: Optional[int] = None,
) -> None:
    """
    Write a DataFrame to Parquet with optional partitioning.

    Args:
        df: DataFrame to write
        path: Output path
        partition_by: Columns to partition by (e.g., ["user_id"], ["date", "region"])
        mode: Write mode (overwrite, append, error, ignore)
        repartition: Number of output partitions (for controlling file count / skew)
    """
    if repartition is not None:
        df = df.repartition(repartition)

    writer = df.write.mode(mode)

    if partition_by:
        writer = writer.partitionBy(*partition_by)

    spark_path = _to_spark_path(path)
    writer.parquet(spark_path)
    logger.info(f"Written Parquet to {path} (partitioned by {partition_by}, mode={mode})")


def read_parquet(
    spark: SparkSession,
    path: str,
) -> DataFrame:
    """Read a Parquet dataset."""
    spark_path = _to_spark_path(path)
    df = spark.read.parquet(spark_path)
    logger.info(f"Read Parquet from {path} ({df.rdd.getNumPartitions()} partitions)")
    return df


def write_bronze(df: DataFrame, bronze_path: str) -> None:
    """Write raw parsed data to Bronze layer, partitioned by user_id."""
    write_parquet(df, bronze_path, partition_by=["user_id"])


def write_silver(df: DataFrame, silver_path: str) -> None:
    """Write cleaned + enriched data to Silver layer, partitioned by date and user_id."""
    write_parquet(df, silver_path, partition_by=["date", "user_id"])


def write_gold(df: DataFrame, gold_path: str, name: str, partition_by: Optional[List[str]] = None) -> None:
    """Write analytics output to Gold layer."""
    full_path = f"{gold_path}/{name}"
    write_parquet(df, full_path, partition_by=partition_by)
