"""Geospatial utility functions for distance and grid computations."""

import math
from pyspark.sql import functions as F
from pyspark.sql import Column

EARTH_RADIUS_KM = 6371.0


def haversine_udf(lat1: Column, lon1: Column, lat2: Column, lon2: Column) -> Column:
    """
    Compute Haversine distance in km between two lat/lon pairs using Spark SQL expressions.
    All arguments are Spark Column references in degrees.
    """
    lat1_r = F.radians(lat1)
    lat2_r = F.radians(lat2)
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)

    a = (
        F.pow(F.sin(dlat / 2), 2)
        + F.cos(lat1_r) * F.cos(lat2_r) * F.pow(F.sin(dlon / 2), 2)
    )
    c = 2 * F.atan2(F.sqrt(a), F.sqrt(1 - a))
    return F.lit(EARTH_RADIUS_KM) * c


def assign_grid_cell(lat_col: Column, lon_col: Column, resolution: float) -> tuple:
    """
    Assign a spatial grid cell ID based on lat/lon and resolution in degrees.
    Returns (grid_lat, grid_lon) as floored values.
    """
    grid_lat = F.floor(lat_col / resolution) * resolution
    grid_lon = F.floor(lon_col / resolution) * resolution
    return grid_lat, grid_lon


def speed_kmh(distance_km: Column, duration_seconds: Column) -> Column:
    """Compute speed in km/h from distance (km) and duration (seconds)."""
    return F.when(
        duration_seconds > 0,
        (distance_km / duration_seconds) * 3600
    ).otherwise(0.0)
