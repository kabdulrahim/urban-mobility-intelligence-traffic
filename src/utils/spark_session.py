"""Spark session factory for the Urban Mobility Intelligence pipeline."""

import logging
import os
import platform
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from src.utils.config import SparkConfig

logger = logging.getLogger(__name__)


def _configure_python_env() -> None:
    """Ensure PySpark driver and workers use the same Python interpreter."""
    python_exe = sys.executable
    os.environ.setdefault("PYSPARK_PYTHON", python_exe)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", python_exe)
    logger.info(f"PySpark Python: {python_exe}")


def _configure_hadoop_home() -> None:
    """
    On Windows, set HADOOP_HOME to the bundled hadoop/ directory so that
    Hadoop can find winutils.exe for local filesystem operations.
    """
    if platform.system() != "Windows":
        return
    if os.environ.get("HADOOP_HOME"):
        return

    project_root = Path(__file__).resolve().parent.parent.parent
    hadoop_dir = project_root / "hadoop"
    winutils = hadoop_dir / "bin" / "winutils.exe"

    if winutils.exists():
        os.environ["HADOOP_HOME"] = str(hadoop_dir)
        logger.info(f"Set HADOOP_HOME to {hadoop_dir}")
    else:
        logger.warning(
            "winutils.exe not found. Parquet writes may fail on Windows. "
            "Run: python scripts/download_geolife.py or place winutils.exe in hadoop/bin/"
        )


def get_spark_session(config: SparkConfig) -> SparkSession:
    """
    Create or retrieve a SparkSession with the given configuration.

    Supports local multi-worker mode (e.g. local[3] for 3 worker threads)
    as well as cluster deployments (spark://, yarn, k8s://).
    """
    _configure_python_env()
    _configure_hadoop_home()

    builder = SparkSession.builder \
        .appName(config.app_name) \
        .master(config.master)

    for key, value in config.config.items():
        builder = builder.config(key, value)

    if platform.system() == "Windows":
        builder = (
            builder
            .config("spark.driver.extraJavaOptions", "-Dio.nativeio.enabled=false")
            .config("spark.executor.extraJavaOptions", "-Dio.nativeio.enabled=false")
        )

    session = builder.getOrCreate()

    worker_count = _extract_worker_count(config.master)
    logger.info(
        f"Spark session ready: master={config.master}, "
        f"workers={worker_count}, "
        f"parallelism={session.sparkContext.defaultParallelism}"
    )
    return session


def _extract_worker_count(master: str) -> str:
    """Parse worker count from master URL for logging."""
    if master.startswith("local["):
        cores = master.replace("local[", "").replace("]", "")
        return f"{cores} local thread(s)"
    if master.startswith("spark://"):
        return "standalone cluster"
    if master == "yarn":
        return "YARN cluster"
    return master


def stop_spark_session(spark: SparkSession) -> None:
    """Gracefully stop a SparkSession. Silently handles an already-dead JVM."""
    try:
        spark.stop()
    except Exception:
        logger.debug("SparkSession.stop() raised (JVM may already be down)", exc_info=True)
