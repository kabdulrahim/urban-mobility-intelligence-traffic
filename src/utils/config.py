"""Configuration loader for the Urban Mobility Intelligence pipeline."""

import os
import yaml
from dataclasses import dataclass, field
from typing import Dict, List, Any, Optional


@dataclass
class SparkConfig:
    app_name: str = "UrbanMobilityIntelligence"
    master: str = "local[*]"
    config: Dict[str, str] = field(default_factory=dict)


@dataclass
class PathConfig:
    raw_data: str = "data/raw"
    bronze: str = "data/bronze"
    silver: str = "data/silver"
    gold: str = "data/gold"
    output: str = "output"
    reports: str = "output/reports"
    dashboards: str = "output/dashboards"


@dataclass
class IngestionConfig:
    geolife_root: str = "data/raw/Geolife Trajectories 1.3/Data"
    lat_min: float = -90.0
    lat_max: float = 90.0
    lon_min: float = -180.0
    lon_max: float = 180.0
    dedup_window_seconds: int = 1
    min_timestamp: str = "2007-01-01"
    max_timestamp: str = "2013-01-01"


@dataclass
class SessionizationConfig:
    inactivity_threshold_minutes: int = 20
    min_trip_points: int = 5
    min_trip_duration_seconds: int = 60
    max_trip_duration_hours: int = 24
    max_speed_kmh: float = 250.0


@dataclass
class CongestionConfig:
    grid_resolution_degrees: float = 0.005
    time_bucket_minutes: int = 15
    min_observations: int = 3
    speed_percentile_threshold: float = 0.25
    rolling_baseline_days: int = 7
    anomaly_z_threshold: float = 2.0


@dataclass
class AttributionConfig:
    temporal_join_window_minutes: int = 30
    spatial_join_radius_km: float = 5.0


@dataclass
class RegionConfig:
    name: str = ""
    lat_min: float = 0.0
    lat_max: float = 0.0
    lon_min: float = 0.0
    lon_max: float = 0.0


@dataclass
class EvaluationConfig:
    data_fractions: List[float] = field(default_factory=lambda: [0.25, 0.5, 0.75, 1.0])
    partition_counts: List[int] = field(default_factory=lambda: [50, 100, 200, 400])
    repeat_runs: int = 3


@dataclass
class PipelineConfig:
    spark: SparkConfig = field(default_factory=SparkConfig)
    paths: PathConfig = field(default_factory=PathConfig)
    ingestion: IngestionConfig = field(default_factory=IngestionConfig)
    sessionization: SessionizationConfig = field(default_factory=SessionizationConfig)
    congestion: CongestionConfig = field(default_factory=CongestionConfig)
    attribution: AttributionConfig = field(default_factory=AttributionConfig)
    regions: List[RegionConfig] = field(default_factory=list)
    evaluation: EvaluationConfig = field(default_factory=EvaluationConfig)


def load_config(config_path: Optional[str] = None) -> PipelineConfig:
    """Load pipeline configuration from YAML file."""
    if config_path is None:
        config_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
            "config", "pipeline_config.yaml"
        )

    with open(config_path, "r") as f:
        raw = yaml.safe_load(f)

    spark_raw = raw.get("spark", {})
    spark_cfg = SparkConfig(
        app_name=spark_raw.get("app_name", "UrbanMobilityIntelligence"),
        master=spark_raw.get("master", "local[*]"),
        config=spark_raw.get("config", {}),
    )

    paths_raw = raw.get("paths", {})
    paths_cfg = PathConfig(**paths_raw)

    ing_raw = raw.get("ingestion", {})
    bounds = ing_raw.pop("coordinate_bounds", {})
    ing_cfg = IngestionConfig(
        geolife_root=ing_raw.get("geolife_root", IngestionConfig.geolife_root),
        lat_min=bounds.get("lat_min", -90.0),
        lat_max=bounds.get("lat_max", 90.0),
        lon_min=bounds.get("lon_min", -180.0),
        lon_max=bounds.get("lon_max", 180.0),
        dedup_window_seconds=ing_raw.get("dedup_window_seconds", 1),
        min_timestamp=ing_raw.get("min_timestamp", "2007-01-01"),
        max_timestamp=ing_raw.get("max_timestamp", "2013-01-01"),
    )

    sess_raw = raw.get("sessionization", {})
    sess_cfg = SessionizationConfig(**sess_raw)

    cong_raw = raw.get("congestion", {})
    cong_cfg = CongestionConfig(**cong_raw)

    attr_raw = raw.get("attribution", {})
    attr_cfg = AttributionConfig(**attr_raw)

    regions_raw = raw.get("regions", [])
    regions_cfg = [RegionConfig(**r) for r in regions_raw]

    eval_raw = raw.get("evaluation", {})
    eval_cfg = EvaluationConfig(**eval_raw)

    return PipelineConfig(
        spark=spark_cfg,
        paths=paths_cfg,
        ingestion=ing_cfg,
        sessionization=sess_cfg,
        congestion=cong_cfg,
        attribution=attr_cfg,
        regions=regions_cfg,
        evaluation=eval_cfg,
    )
