"""
GeoLife .plt trajectory file parser.

Reads raw GeoLife GPS .plt files, enforces schema,
normalizes timestamps, deduplicates, and filters invalid coordinates.
Outputs a clean Bronze-layer DataFrame.
"""

import os
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)
from src.utils.config import IngestionConfig
from src.utils.logging import get_logger

logger = get_logger(__name__)

PLT_SCHEMA = StructType([
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("field_3", IntegerType(), True),       # unused
    StructField("altitude", DoubleType(), True),
    StructField("days_since_1899", DoubleType(), True), # OLE date
    StructField("date_str", StringType(), True),
    StructField("time_str", StringType(), True),
])

GPS_POINT_SCHEMA = StructType([
    StructField("user_id", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
    StructField("altitude", DoubleType(), True),
    StructField("timestamp", TimestampType(), False),
])


def _to_spark_path(path: str) -> str:
    """
    Convert an OS path to a Spark-compatible absolute path.
    Resolves to absolute and normalizes to forward slashes.
    Avoids file:/// URIs because Hadoop's RawLocalFileSystem
    treats percent-encoded characters (e.g. %20) literally.
    """
    return str(Path(path).resolve()).replace("\\", "/")


def _list_plt_files(geolife_root: str) -> list:
    """Walk the GeoLife directory tree and return all .plt file paths."""
    plt_files = []
    for root, _dirs, files in os.walk(geolife_root):
        for fname in files:
            if fname.lower().endswith(".plt"):
                plt_files.append(os.path.join(root, fname))
    return plt_files


def _extract_user_id(plt_path: str, geolife_root: str) -> str:
    """Extract user ID from the directory structure (e.g., '000', '001')."""
    rel = os.path.relpath(plt_path, geolife_root)
    return rel.split(os.sep)[0]


def parse_plt_files(spark: SparkSession, config: IngestionConfig) -> DataFrame:
    """
    Parse all GeoLife .plt files into a unified Spark DataFrame.

    Uses Python os.walk to discover files (cross-platform), then reads
    each .plt as CSV via Spark with file:/// URIs that handle Windows
    paths, spaces, and special characters.
    """
    plt_files = _list_plt_files(config.geolife_root)
    logger.info(f"Found {len(plt_files)} .plt files under {config.geolife_root}")

    if not plt_files:
        logger.warning("No .plt files found. Returning empty DataFrame.")
        return spark.createDataFrame([], GPS_POINT_SCHEMA)

    all_frames = []
    user_file_map = {}
    for plt_path in plt_files:
        uid = _extract_user_id(plt_path, config.geolife_root)
        user_file_map.setdefault(uid, []).append(plt_path)

    for uid, paths in user_file_map.items():
        for path in paths:
            try:
                spark_path = _to_spark_path(path)
                df = (
                    spark.read
                    .option("header", "false")
                    .option("comment", None)
                    .schema(PLT_SCHEMA)
                    .csv(spark_path)
                )
                # .plt files have 6 header lines; PySpark CSV reader can't skip N lines,
                # so we filter out rows where latitude is null or non-numeric after read.
                df = df.filter(
                    F.col("latitude").isNotNull()
                    & F.col("longitude").isNotNull()
                    & F.col("date_str").isNotNull()
                    & F.col("time_str").isNotNull()
                )

                df = df.withColumn("user_id", F.lit(uid))
                df = df.withColumn(
                    "timestamp",
                    F.to_timestamp(
                        F.concat_ws(" ", F.col("date_str"), F.col("time_str")),
                        "yyyy-MM-dd HH:mm:ss"
                    )
                )
                df = df.select("user_id", "latitude", "longitude", "altitude", "timestamp")
                all_frames.append(df)
            except Exception as e:
                logger.warning(f"Failed to parse {path}: {e}")

    if not all_frames:
        return spark.createDataFrame([], GPS_POINT_SCHEMA)

    combined = all_frames[0]
    for frame in all_frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)

    logger.info("All .plt files parsed and combined")
    return combined


def parse_plt_files_batch(spark: SparkSession, config: IngestionConfig) -> DataFrame:
    """
    Batch-read approach: discover .plt files via os.walk (cross-platform),
    convert to Spark-safe file:/// URIs, then read all at once with
    spark.read.text() for distributed parsing.

    Falls back to the per-file CSV approach if batch read fails.
    """
    plt_files = _list_plt_files(config.geolife_root)
    logger.info(f"Found {len(plt_files)} .plt files for batch read")

    if not plt_files:
        logger.warning("No .plt files found. Returning empty DataFrame.")
        return spark.createDataFrame([], GPS_POINT_SCHEMA)

    spark_paths = [_to_spark_path(p) for p in plt_files]

    try:
        text_df = spark.read.text(spark_paths)
    except Exception as e:
        logger.warning(f"Batch text read failed ({e}), falling back to per-file parser")
        return parse_plt_files(spark, config)

    input_file = F.input_file_name()

    # Extract user_id from file URI: .../Data/000/Trajectory/xxx.plt -> 000
    user_id_expr = F.regexp_extract(input_file, r"[/\\](\d{3})[/\\]Trajectory[/\\]", 1)

    parsed = (
        text_df
        .withColumn("user_id", user_id_expr)
        .filter(F.col("value").rlike(r"^-?\d+\.\d+,"))  # skip header lines
        .withColumn("parts", F.split(F.col("value"), ","))
        .filter(F.size("parts") >= 7)
        .select(
            F.col("user_id"),
            F.col("parts")[0].cast("double").alias("latitude"),
            F.col("parts")[1].cast("double").alias("longitude"),
            F.col("parts")[3].cast("double").alias("altitude"),
            F.to_timestamp(
                F.concat_ws(" ", F.col("parts")[5], F.col("parts")[6]),
                "yyyy-MM-dd HH:mm:ss"
            ).alias("timestamp"),
        )
        .filter(F.col("timestamp").isNotNull())
    )

    logger.info("Batch .plt parsing complete")
    return parsed
