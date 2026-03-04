"""
Visualization and Dashboard Generation.

Produces static HTML reports and matplotlib/plotly charts from gold-layer data.
Designed to work without a running web server -- outputs self-contained files.
"""

import os
from typing import Optional

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import seaborn as sns
import numpy as np
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logging import get_logger

logger = get_logger(__name__)

sns.set_theme(style="whitegrid", palette="muted")
FIGURE_DPI = 150


def _save_fig(fig, output_dir: str, name: str) -> str:
    os.makedirs(output_dir, exist_ok=True)
    path = os.path.join(output_dir, f"{name}.png")
    fig.savefig(path, dpi=FIGURE_DPI, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    logger.info(f"Saved figure: {path}")
    return path


def plot_trip_duration_distribution(trip_summaries: DataFrame, output_dir: str) -> str:
    """Histogram of trip durations."""
    pdf = (
        trip_summaries
        .withColumn("duration_min", F.col("duration_seconds") / 60)
        .filter(F.col("duration_min") < 180)
        .select("duration_min")
        .toPandas()
    )

    fig, ax = plt.subplots(figsize=(10, 5))
    ax.hist(pdf["duration_min"], bins=60, color="#4C72B0", edgecolor="white", alpha=0.85)
    ax.set_xlabel("Trip Duration (minutes)")
    ax.set_ylabel("Number of Trips")
    ax.set_title("Distribution of Trip Durations")
    ax.axvline(pdf["duration_min"].median(), color="#C44E52", linestyle="--",
               label=f'Median: {pdf["duration_min"].median():.1f} min')
    ax.legend()
    return _save_fig(fig, output_dir, "trip_duration_distribution")


def plot_trip_distance_distribution(trip_summaries: DataFrame, output_dir: str) -> str:
    """Histogram of trip distances."""
    pdf = (
        trip_summaries
        .filter(F.col("total_distance_km") < 50)
        .select("total_distance_km")
        .toPandas()
    )

    fig, ax = plt.subplots(figsize=(10, 5))
    ax.hist(pdf["total_distance_km"], bins=50, color="#55A868", edgecolor="white", alpha=0.85)
    ax.set_xlabel("Trip Distance (km)")
    ax.set_ylabel("Number of Trips")
    ax.set_title("Distribution of Trip Distances")
    ax.axvline(pdf["total_distance_km"].median(), color="#C44E52", linestyle="--",
               label=f'Median: {pdf["total_distance_km"].median():.1f} km')
    ax.legend()
    return _save_fig(fig, output_dir, "trip_distance_distribution")


def plot_trips_per_hour(trip_summaries: DataFrame, output_dir: str) -> str:
    """Bar chart of trips by hour of day."""
    pdf = (
        trip_summaries
        .groupBy("start_hour")
        .count()
        .orderBy("start_hour")
        .toPandas()
    )

    fig, ax = plt.subplots(figsize=(10, 5))
    ax.bar(pdf["start_hour"], pdf["count"], color="#4C72B0", edgecolor="white")
    ax.set_xlabel("Hour of Day")
    ax.set_ylabel("Number of Trips")
    ax.set_title("Trip Starts by Hour of Day")
    ax.set_xticks(range(0, 24))
    return _save_fig(fig, output_dir, "trips_per_hour")


def plot_congestion_heatmap(congestion_summary: DataFrame, output_dir: str) -> str:
    """Heatmap of congestion rate by day and hour."""
    pdf = congestion_summary.select("date", "hour", "congestion_rate").toPandas()
    if pdf.empty:
        logger.warning("No congestion data for heatmap")
        return ""

    pdf["date"] = pdf["date"].astype(str)
    pivot = pdf.pivot_table(index="date", columns="hour", values="congestion_rate", aggfunc="mean")

    fig, ax = plt.subplots(figsize=(14, max(6, len(pivot) * 0.3)))
    sns.heatmap(
        pivot, ax=ax, cmap="YlOrRd", vmin=0, vmax=1,
        cbar_kws={"label": "Congestion Rate"}, linewidths=0.5
    )
    ax.set_xlabel("Hour of Day")
    ax.set_ylabel("Date")
    ax.set_title("Congestion Rate by Date and Hour")
    return _save_fig(fig, output_dir, "congestion_heatmap")


def plot_speed_time_series(congestion_summary: DataFrame, output_dir: str) -> str:
    """Line chart of average speed over time."""
    pdf = congestion_summary.orderBy("date", "hour").toPandas()
    if pdf.empty:
        return ""

    import pandas as pd
    pdf["datetime"] = pd.to_datetime(pdf["date"].astype(str)) + pd.to_timedelta(pdf["hour"], unit="h")

    fig, ax = plt.subplots(figsize=(14, 5))
    ax.plot(pdf["datetime"], pdf["avg_speed"], color="#4C72B0", linewidth=0.8, alpha=0.7)
    ax.set_xlabel("Time")
    ax.set_ylabel("Average Speed (km/h)")
    ax.set_title("Average Speed Over Time")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
    fig.autofmt_xdate()
    return _save_fig(fig, output_dir, "speed_time_series")


def plot_trip_funnel(funnel_df: DataFrame, output_dir: str) -> str:
    """Horizontal bar chart showing trip quality funnel."""
    pdf = funnel_df.toPandas()

    fig, ax = plt.subplots(figsize=(10, 4))
    colors = ["#4C72B0", "#55A868", "#C44E52", "#8172B2"]
    bars = ax.barh(pdf["funnel_stage"], pdf["trip_count"], color=colors[:len(pdf)])
    ax.set_xlabel("Number of Trips")
    ax.set_title("Trip Quality Funnel")

    for bar, pct in zip(bars, pdf["pct_of_total"]):
        ax.text(bar.get_width() + 50, bar.get_y() + bar.get_height() / 2,
                f"{pct:.1f}%", va="center", fontsize=10)

    ax.invert_yaxis()
    return _save_fig(fig, output_dir, "trip_funnel")


def plot_user_activity(trip_summaries: DataFrame, output_dir: str) -> str:
    """Distribution of trips per user."""
    pdf = (
        trip_summaries
        .groupBy("user_id")
        .count()
        .orderBy(F.desc("count"))
        .toPandas()
    )

    fig, ax = plt.subplots(figsize=(10, 5))
    ax.bar(range(len(pdf)), pdf["count"], color="#4C72B0", edgecolor="none", width=1.0)
    ax.set_xlabel("User (ranked by activity)")
    ax.set_ylabel("Number of Trips")
    ax.set_title("Trips per User (Sorted)")
    return _save_fig(fig, output_dir, "user_activity")


def plot_anomaly_timeline(anomaly_df: DataFrame, output_dir: str) -> str:
    """Timeline of detected anomalies."""
    anomalies_only = anomaly_df.filter(F.col("is_anomaly"))
    pdf = (
        anomalies_only
        .withColumn("hour", F.hour("time_bucket"))
        .groupBy("date", "hour", "anomaly_type")
        .count()
        .orderBy("date", "hour")
        .toPandas()
    )
    if pdf.empty:
        logger.warning("No anomalies to plot")
        return ""

    import pandas as pd
    pdf["datetime"] = pd.to_datetime(pdf["date"].astype(str)) + pd.to_timedelta(pdf["hour"], unit="h")

    fig, ax = plt.subplots(figsize=(14, 5))
    for atype, group in pdf.groupby("anomaly_type"):
        marker = "v" if atype == "unexpected_slowdown" else "^"
        color = "#C44E52" if atype == "unexpected_slowdown" else "#55A868"
        ax.scatter(group["datetime"], group["count"], label=atype,
                   marker=marker, color=color, alpha=0.7, s=30)
    ax.set_xlabel("Time")
    ax.set_ylabel("Anomaly Count")
    ax.set_title("Detected Anomalies Over Time")
    ax.legend()
    fig.autofmt_xdate()
    return _save_fig(fig, output_dir, "anomaly_timeline")


def generate_all_plots(
    trip_summaries: DataFrame,
    trip_funnel: DataFrame,
    congestion_summary: DataFrame,
    anomaly_df: DataFrame,
    output_dir: str,
) -> list:
    """Generate all dashboard visualizations and return list of file paths."""
    logger.info("Generating dashboard visualizations")
    paths = []
    paths.append(plot_trip_duration_distribution(trip_summaries, output_dir))
    paths.append(plot_trip_distance_distribution(trip_summaries, output_dir))
    paths.append(plot_trips_per_hour(trip_summaries, output_dir))
    paths.append(plot_trip_funnel(trip_funnel, output_dir))
    paths.append(plot_user_activity(trip_summaries, output_dir))
    paths.append(plot_congestion_heatmap(congestion_summary, output_dir))
    paths.append(plot_speed_time_series(congestion_summary, output_dir))
    paths.append(plot_anomaly_timeline(anomaly_df, output_dir))
    paths = [p for p in paths if p]
    logger.info(f"Generated {len(paths)} visualizations")
    return paths


def generate_html_report(
    plot_paths: list,
    metrics_summary: dict,
    output_dir: str,
) -> str:
    """Generate a self-contained HTML report with embedded images and metrics."""
    import base64
    os.makedirs(output_dir, exist_ok=True)

    img_tags = []
    for path in plot_paths:
        if not path or not os.path.exists(path):
            continue
        with open(path, "rb") as f:
            encoded = base64.b64encode(f.read()).decode("utf-8")
        name = os.path.splitext(os.path.basename(path))[0].replace("_", " ").title()
        img_tags.append(
            f'<div class="chart"><h3>{name}</h3>'
            f'<img src="data:image/png;base64,{encoded}" /></div>'
        )

    stages_html = ""
    if "stages" in metrics_summary:
        rows = "".join(
            f'<tr><td>{s["stage_name"]}</td>'
            f'<td>{s["duration_seconds"]:.2f}s</td>'
            f'<td>{s.get("output_rows", "N/A")}</td></tr>'
            for s in metrics_summary["stages"]
        )
        stages_html = f"""
        <h2>Pipeline Execution Metrics</h2>
        <table>
            <tr><th>Stage</th><th>Duration</th><th>Output Rows</th></tr>
            {rows}
        </table>
        <p><strong>Total Duration:</strong> {metrics_summary.get('total_duration_seconds', 0):.2f}s</p>
        """

    html = f"""<!DOCTYPE html>
<html>
<head>
    <title>Urban Mobility Intelligence Report</title>
    <style>
        body {{ font-family: 'Segoe UI', Arial, sans-serif; margin: 40px; background: #f5f5f5; }}
        h1 {{ color: #2c3e50; border-bottom: 3px solid #3498db; padding-bottom: 10px; }}
        h2 {{ color: #34495e; margin-top: 30px; }}
        .chart {{ background: white; padding: 20px; margin: 20px 0; border-radius: 8px;
                  box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
        .chart img {{ max-width: 100%; height: auto; }}
        .chart h3 {{ color: #2c3e50; margin-top: 0; }}
        table {{ border-collapse: collapse; width: 100%; margin: 15px 0; background: white;
                 border-radius: 8px; overflow: hidden; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
        th, td {{ padding: 10px 15px; text-align: left; border-bottom: 1px solid #eee; }}
        th {{ background: #3498db; color: white; }}
        tr:hover {{ background: #f8f9fa; }}
    </style>
</head>
<body>
    <h1>Urban Mobility Intelligence Report</h1>
    {stages_html}
    <h2>Analytics Dashboards</h2>
    {''.join(img_tags)}
    <footer><p>Generated by Urban Mobility Intelligence Pipeline</p></footer>
</body>
</html>"""

    report_path = os.path.join(output_dir, "report.html")
    with open(report_path, "w") as f:
        f.write(html)

    logger.info(f"HTML report saved to {report_path}")
    return report_path
