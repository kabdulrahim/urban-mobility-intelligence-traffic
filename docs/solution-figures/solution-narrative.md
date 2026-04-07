# Proposed solution — narrative (for slide notes or report)

Use this text as a starting point; adapt to your voice and page limits.

## How the problem is addressed

Urban mobility analysis needs scalable processing of noisy GPS trajectories. The solution is a **batch PySpark pipeline** that ingests GeoLife-format `.plt` files (and optional weather and event CSVs), refines data through a **medallion architecture** (Bronze → Silver → Gold), and computes **trips**, **grid-based congestion and anomalies**, and **optional attribution**. Results are **materialized** as partitioned Parquet tables and summarized in a **self-contained HTML report** with execution **metrics** for performance evaluation.

## System architecture (figure 1)

- **Inputs:** Raw trajectories under `data/raw`, optional `weather.csv` and `events.csv`, and `pipeline_config.yaml` for Spark, paths, regions, and thresholds.
- **ETL:** Ingestion parses points to a DataFrame; **Bronze** stores parsed Parquet partitioned by `user_id`. Cleaning and enrichment produce **Silver** (partitioned by `date` and `user_id`), which is **cached** for downstream analytics.
- **Analytics:** From Silver, **sessionization** builds trips and a quality funnel; **congestion** aggregates speed by grid and time, detects congestion and anomalies. **Attribution** (dashed) joins congestion with weather/events when files exist.
- **Outputs:** **Gold** tables under `data/gold/`, PNG dashboards, `report.html`, and `metrics_*.json`.
- **Runtime:** Spark coordinates in-memory DataFrames between stages; persistent layers are Parquet on disk.

## Implementation (figure 2)

- **Entry:** `main.py` invokes `run_pipeline()`, which constructs `MobilityPipeline` and calls `run()`.
- **Control flow:** `initialize()` → ingestion → cleaning → enrichment → parallel **sessionization** and **congestion** paths → optional **attribution** → **materialization** (`materialize_all` and `write_gold`) → **visualization** → `metrics.save()`.
- **Modules:** Ingestion, analytics, materialization, visualization, and storage are separate packages; `evaluation/benchmark.py` is a **separate CLI path** (`main.py benchmark`) that benchmarks analytics on an existing Silver dataset.

## Strengths

- Clear separation of raw, cleaned, and curated data (medallion).
- Reuse of Silver via caching; broadcast-friendly attribution for small dimension tables.
- Configurable thresholds and paths; optional external data.
- Measurable stages via `MetricsCollector`.

## Limitations

- Default **local[*]** execution (single machine); cluster deployment needs URI and resource config.
- **Visualization** uses driver-side plotting for charts (acceptable for project scale; heavy at very large row counts).
- **Attribution** uses simplified spatial proximity (bounding box), not full geodesic joins everywhere.
