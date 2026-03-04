"""
Synthetic GeoLife-format Data Generator.

Generates realistic GPS trajectory data in the .plt format used by
Microsoft GeoLife, enabling development and testing without needing
the full 1.5 GB dataset.

Simulates:
- Multiple users with different mobility patterns
- Urban-dense and sparse areas (to test skew handling)
- Variable sampling rates and gaps (to test sessionization)
- Different transportation modes
"""

import os
import random
import math
from datetime import datetime, timedelta
from typing import List, Tuple


# Beijing-area center coordinates
BEIJING_CENTER = (39.9042, 116.4074)

# Regions with different densities
REGIONS = {
    "central": {"center": (39.92, 116.40), "radius": 0.05, "weight": 0.5},
    "north": {"center": (40.05, 116.35), "radius": 0.08, "weight": 0.25},
    "east": {"center": (39.95, 116.60), "radius": 0.06, "weight": 0.15},
    "suburban": {"center": (39.80, 116.20), "radius": 0.12, "weight": 0.10},
}

TRANSPORT_MODES = {
    "walk": {"speed_range": (3, 6), "sample_interval": (1, 5)},
    "bike": {"speed_range": (10, 25), "sample_interval": (2, 8)},
    "bus": {"speed_range": (15, 40), "sample_interval": (3, 10)},
    "car": {"speed_range": (20, 80), "sample_interval": (2, 6)},
    "subway": {"speed_range": (30, 90), "sample_interval": (10, 30)},
}


def _random_point_in_region(region: dict) -> Tuple[float, float]:
    center = region["center"]
    r = region["radius"] * math.sqrt(random.random())
    theta = random.uniform(0, 2 * math.pi)
    return (
        center[0] + r * math.cos(theta),
        center[1] + r * math.sin(theta),
    )


def _select_region() -> dict:
    r = random.random()
    cumulative = 0
    for region in REGIONS.values():
        cumulative += region["weight"]
        if r <= cumulative:
            return region
    return list(REGIONS.values())[-1]


def _generate_trajectory(
    start_lat: float,
    start_lon: float,
    mode: str,
    duration_minutes: int,
    start_time: datetime,
) -> List[Tuple]:
    """Generate a single trajectory segment."""
    points = []
    mode_config = TRANSPORT_MODES[mode]
    speed_kmh = random.uniform(*mode_config["speed_range"])
    speed_deg_per_sec = speed_kmh / 111.0 / 3600

    lat, lon = start_lat, start_lon
    current_time = start_time
    end_time = start_time + timedelta(minutes=duration_minutes)

    bearing = random.uniform(0, 2 * math.pi)

    while current_time < end_time:
        altitude = random.choice([-777, random.randint(30, 200)])
        days_since_1899 = (current_time - datetime(1899, 12, 30)).days + \
                          current_time.hour / 24 + current_time.minute / 1440

        points.append((
            lat, lon, 0, altitude, days_since_1899,
            current_time.strftime("%Y-%m-%d"),
            current_time.strftime("%H:%M:%S"),
        ))

        interval = random.randint(*mode_config["sample_interval"])
        current_time += timedelta(seconds=interval)

        # Random walk with drift
        bearing += random.gauss(0, 0.3)
        noise = random.gauss(0, 0.00005)
        lat += speed_deg_per_sec * interval * math.cos(bearing) + noise
        lon += speed_deg_per_sec * interval * math.sin(bearing) + noise

    return points


def _write_plt_file(points: List[Tuple], filepath: str) -> None:
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    with open(filepath, "w") as f:
        f.write("Geolife trajectory\n")
        f.write("WGS 84\n")
        f.write("Altitude is in Feet\n")
        f.write("Reserved 3\n")
        f.write("0,2,255,My Track,0,0,2,8421376\n")
        f.write("0\n")
        for p in points:
            f.write(f"{p[0]:.6f},{p[1]:.6f},{p[2]},{p[3]},{p[4]:.10f},{p[5]},{p[6]}\n")


def generate_geolife_data(
    output_root: str,
    num_users: int = 20,
    days: int = 30,
    trips_per_day_range: Tuple[int, int] = (1, 5),
    seed: int = 42,
) -> dict:
    """
    Generate synthetic GeoLife-format data.

    Args:
        output_root: Root directory (mimics GeoLife Data/ structure)
        num_users: Number of simulated users
        days: Number of days to simulate
        trips_per_day_range: Min/max trips per user per day
        seed: Random seed for reproducibility

    Returns:
        Summary statistics
    """
    random.seed(seed)
    total_files = 0
    total_points = 0
    start_date = datetime(2008, 10, 1)

    print(f"Generating synthetic GeoLife data for {num_users} users over {days} days...")

    for user_idx in range(num_users):
        user_id = f"{user_idx:03d}"
        traj_dir = os.path.join(output_root, user_id, "Trajectory")

        is_heavy_user = user_idx < num_users // 5  # 20% are heavy users (creates skew)

        for day_offset in range(days):
            current_date = start_date + timedelta(days=day_offset)
            num_trips = random.randint(*trips_per_day_range)
            if is_heavy_user:
                num_trips *= 3  # heavy users generate 3x more trips

            for trip_idx in range(num_trips):
                region = _select_region()
                start_lat, start_lon = _random_point_in_region(region)
                mode = random.choice(list(TRANSPORT_MODES.keys()))
                duration = random.randint(5, 120)

                hour = random.choices(
                    range(24),
                    weights=[1,1,1,1,1,2,4,8,10,8,6,5,5,5,5,6,8,10,8,6,4,3,2,1],
                    k=1,
                )[0]
                start_time = current_date.replace(
                    hour=hour,
                    minute=random.randint(0, 59),
                    second=random.randint(0, 59),
                )

                points = _generate_trajectory(
                    start_lat, start_lon, mode, duration, start_time
                )

                filename = start_time.strftime("%Y%m%d%H%M%S") + f"_{trip_idx}.plt"
                filepath = os.path.join(traj_dir, filename)
                _write_plt_file(points, filepath)

                total_files += 1
                total_points += len(points)

        if (user_idx + 1) % 5 == 0:
            print(f"  Generated data for {user_idx + 1}/{num_users} users...")

    summary = {
        "users": num_users,
        "days": days,
        "total_files": total_files,
        "total_points": total_points,
        "output_root": output_root,
    }

    print(f"\nGeneration complete:")
    print(f"  Users: {num_users}")
    print(f"  Files: {total_files}")
    print(f"  Total GPS points: {total_points:,}")
    print(f"  Output: {output_root}")

    return summary


def generate_weather_data(output_path: str, start_date: str = "2008-10-01", days: int = 30) -> None:
    """Generate synthetic weather data CSV for attribution analysis."""
    random.seed(42)
    conditions = ["Clear", "Cloudy", "Rain", "Heavy Rain", "Fog", "Snow", "Storm"]
    condition_weights = [0.35, 0.25, 0.15, 0.05, 0.08, 0.07, 0.05]

    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    with open(output_path, "w") as f:
        f.write("timestamp,date,hour,temperature_c,precipitation_mm,visibility_km,wind_speed_kmh,weather_condition\n")
        base = datetime.strptime(start_date, "%Y-%m-%d")
        for d in range(days):
            for h in range(24):
                ts = base + timedelta(days=d, hours=h)
                temp = 15 + 10 * math.sin(2 * math.pi * h / 24) + random.gauss(0, 3)
                condition = random.choices(conditions, weights=condition_weights, k=1)[0]
                precip = 0.0
                if condition in ("Rain", "Heavy Rain", "Storm"):
                    precip = random.uniform(0.5, 15.0)
                visibility = random.uniform(2, 20) if condition not in ("Fog", "Storm") else random.uniform(0.1, 3)
                wind = random.uniform(0, 30) if condition != "Storm" else random.uniform(30, 80)
                f.write(
                    f"{ts.strftime('%Y-%m-%d %H:%M:%S')},{ts.strftime('%Y-%m-%d')},"
                    f"{h},{temp:.1f},{precip:.1f},{visibility:.1f},{wind:.1f},{condition}\n"
                )

    print(f"Weather data saved to {output_path}")


def generate_event_data(output_path: str, start_date: str = "2008-10-01", days: int = 30) -> None:
    """Generate synthetic public event data CSV for attribution analysis."""
    random.seed(123)
    event_types = ["concert", "sports", "festival", "construction", "accident"]

    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    with open(output_path, "w") as f:
        f.write("event_id,event_type,event_name,start_time,end_time,latitude,longitude,radius_km\n")
        base = datetime.strptime(start_date, "%Y-%m-%d")
        event_id = 0
        for d in range(days):
            num_events = random.randint(0, 3)
            for _ in range(num_events):
                event_id += 1
                etype = random.choice(event_types)
                region = _select_region()
                lat, lon = _random_point_in_region(region)
                start_hour = random.randint(6, 22)
                duration_hours = random.randint(1, 6)
                start = base + timedelta(days=d, hours=start_hour)
                end = start + timedelta(hours=duration_hours)
                radius = random.uniform(0.5, 5.0)
                f.write(
                    f"EVT_{event_id:04d},{etype},{etype}_{event_id},"
                    f"{start.strftime('%Y-%m-%d %H:%M:%S')},"
                    f"{end.strftime('%Y-%m-%d %H:%M:%S')},"
                    f"{lat:.6f},{lon:.6f},{radius:.1f}\n"
                )

    print(f"Event data saved to {output_path}")


if __name__ == "__main__":
    import sys

    output_root = sys.argv[1] if len(sys.argv) > 1 else "data/raw/Geolife Trajectories 1.3/Data"
    num_users = int(sys.argv[2]) if len(sys.argv) > 2 else 20
    num_days = int(sys.argv[3]) if len(sys.argv) > 3 else 30

    generate_geolife_data(output_root, num_users=num_users, days=num_days)
    generate_weather_data("data/raw/weather.csv", days=num_days)
    generate_event_data("data/raw/events.csv", days=num_days)
