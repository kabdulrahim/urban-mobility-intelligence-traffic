# Urban Mobility Intelligence

A distributed Apache Spark pipeline for analyzing large-scale GPS trajectory data from the Microsoft GeoLife dataset. Focuses on system design, scalable analytics, and empirical performance evaluation of distributed computing concepts.

## System Architecture

```
Data Sources (.plt, regions, weather/events)
        │
        ▼
    Ingestion (batch loading, schema, normalization)
        │
        ▼
    Bronze Layer (partitioned Parquet)
        │
        ▼
    Cleaning & Enrichment (Silver layer)
        │
        ▼
    ┌───────────────────┐
    │   Spark Analytics  │
    ├───────────────────┤
    │ • Sessionization   │
    │ • Congestion       │
    │ • Anomaly Detection│
    │ • Attribution      │
    └───────────────────┘
        │
        ▼
    Gold Tables + Dashboards
```

## Project Structure

```
urban-mobility-intelligence/
├── main.py                        # CLI entry point
├── config/
│   └── pipeline_config.yaml       # Pipeline configuration
├── src/
│   ├── pipeline.py                # Main pipeline orchestrator
│   ├── ingestion/
│   │   ├── geolife_parser.py      # GeoLife .plt file parsing
│   │   ├── cleaner.py             # Data cleaning & deduplication
│   │   └── enrichment.py          # Feature engineering
│   ├── storage/
│   │   └── parquet_store.py       # Partitioned Parquet I/O
│   ├── analytics/
│   │   ├── sessionization.py      # Trip segmentation
│   │   ├── congestion.py          # Congestion & anomaly detection
│   │   └── attribution.py         # Causal attribution analysis
│   ├── materialization/
│   │   └── gold_tables.py         # Gold-layer table generation
│   ├── visualization/
│   │   └── dashboard.py           # Charts and HTML reports
│   ├── evaluation/
│   │   └── benchmark.py           # Performance benchmarking
│   └── utils/
│       ├── config.py              # Configuration loader
│       ├── spark_session.py       # Spark session factory
│       ├── geo.py                 # Geospatial utilities
│       ├── metrics.py             # Execution metrics collector
│       └── logging.py             # Logging setup
├── scripts/
│   ├── generate_sample_data.py    # Synthetic data generator
│   └── download_geolife.py        # GeoLife dataset downloader
├── tests/
│   └── test_pipeline.py           # Integration tests
├── data/
│   ├── raw/                       # Raw input data
│   ├── bronze/                    # Parsed, unprocessed
│   ├── silver/                    # Cleaned + enriched
│   └── gold/                      # Analytics outputs
└── output/
    ├── reports/                   # Metrics & HTML reports
    └── dashboards/                # Visualization assets
```

## Quick Start

### Prerequisites

- Python 3.9+
- Java 8 or 11 (required by Spark)
- Apache Spark 3.5+

### Installation

```bash
pip install -r requirements.txt
```

### Option 1: Run with Synthetic Data (Recommended for Development)

```bash
# Generate synthetic GeoLife-format data (20 users, 30 days)
python main.py generate --users 20 --days 30

# Run the full pipeline
python main.py run

# View the generated report at output/reports/report.html
```

### Option 2: Run with Real GeoLife Data

```bash
# Download the GeoLife dataset (~300 MB)
python scripts/download_geolife.py

# Run the pipeline
python main.py run
```

### Run Performance Benchmarks

```bash
# First, ensure silver layer exists (run pipeline at least once)
python main.py run

# Run benchmarks across data sizes and partition configurations
python main.py benchmark
```

### Run Tests

```bash
pytest tests/ -v
```

## Pipeline Stages

### 1. Ingestion (Raw → Bronze)
- Parses GeoLife `.plt` files using batch text reading for scalability
- Extracts user ID from directory structure
- Enforces schema with `latitude`, `longitude`, `altitude`, `timestamp`
- Writes partitioned Parquet (Bronze layer)

### 2. Cleaning (Bronze → Silver)
- Filters invalid coordinates and out-of-range timestamps
- Deduplicates near-identical consecutive points per user
- Replaces GeoLife's `-777` altitude sentinel with null

### 3. Enrichment (Silver layer additions)
- Computes per-point movement features: time delta, distance (Haversine), speed
- Assigns spatial grid cells for congestion aggregation
- Adds temporal features (hour, day of week, date)
- Labels points with named geographic regions

### 4. Trip Sessionization
- Detects inactivity gaps (configurable threshold, default 20 min)
- Assigns unique `trip_id` via cumulative sum of gap flags
- Filters invalid trips (too short, too fast, too brief)
- Computes trip summaries: duration, distance, speed, bounding box
- Builds quality funnel showing data attrition per filter stage

### 5. Congestion Detection
- Aggregates speed by grid cell and time bucket (default 15 min)
- Flags congestion when 25th percentile speed drops below threshold
- Computes rolling N-day baseline per cell for anomaly detection
- Detects anomalies via z-score (unexpected slowdowns/speedups)

### 6. Attribution Analysis
- Joins congestion events with weather data (temporal proximity)
- Joins with public events (temporal + spatial proximity)
- Uses broadcast joins for small external datasets
- Computes attribution summary (% explained by each factor)

### 7. Materialization (Gold Tables)
- Trip summaries, congestion events, anomalies
- Hourly congestion time series
- User mobility profiles
- Spatial density heatmap data
- Trip quality funnel metrics

### 8. Visualization
- Trip duration/distance distributions
- Hourly trip patterns
- Congestion heatmaps (date × hour)
- Speed time series
- Anomaly timeline
- Trip quality funnel
- Self-contained HTML report with embedded charts

## Distributed Computing Concepts

| Concept | Where Applied |
|---|---|
| **Window Functions** | Sessionization (gap detection), movement features (lag), deduplication |
| **Shuffle Operations** | User-level sorting for sessionization, grid aggregations |
| **Broadcast Joins** | Weather/event attribution (small dimension tables) |
| **Partitioning Strategy** | Bronze by user_id, Silver by date+user_id, Gold by date |
| **Caching** | Silver layer cached for reuse across analytics stages |
| **Skew Mitigation** | Repartitioning, AQE skew join, configurable partition counts |
| **Adaptive Query Execution** | Enabled for coalescing, skew handling |
| **Medallion Architecture** | Bronze → Silver → Gold data layers |

## Performance Evaluation

The benchmark module measures:
- **Data scaling**: Pipeline runtime at 25%, 50%, 75%, 100% of data
- **Partition sensitivity**: Effect of partition count on shuffle cost
- **Data skew analysis**: User, spatial, and temporal distribution metrics
- **Stage-level metrics**: Duration, row counts per pipeline stage

## Configuration

Edit `config/pipeline_config.yaml` to adjust:
- Spark settings (memory, parallelism, AQE)
- Sessionization thresholds
- Grid resolution and congestion parameters
- Anomaly detection sensitivity
- Region definitions
- Benchmark parameters

## Pipeline Stages Explanation

The pipeline follows a **medallion architecture** (Bronze → Silver → Gold) to progressively refine raw GPS traces into actionable mobility intelligence. Each stage has a clear purpose and rationale.

---

### 1. Ingestion (Raw → Bronze)

**What it does:** Parses GeoLife `.plt` trajectory files into a structured, partitioned Parquet dataset. Extracts user ID from the directory hierarchy (`Data/000/Trajectory/*.plt`), enforces a consistent schema (`latitude`, `longitude`, `altitude`, `timestamp`), and normalizes timestamps from GeoLife's OLE date format.

**Rationale:** Raw `.plt` files are plain text with no schema. Ingestion converts them into a queryable, columnar format that Spark can process efficiently. Partitioning by `user_id` aligns with downstream analytics that operate per user (sessionization, trip summaries). Bronze is the immutable raw layer—we never overwrite it, so we can always reprocess from source.

---

### 2. Cleaning (Bronze → Silver)

**What it does:** Removes invalid or unusable data: out-of-bounds coordinates, timestamps outside the configured date range, and near-duplicate consecutive points (within a 1-second deduplication window). Replaces GeoLife's `-777` altitude sentinel with null.

**Rationale:** GPS data is noisy. Invalid coordinates and duplicates distort distance/speed calculations and sessionization. Cleaning ensures downstream analytics work on trustworthy data without propagating garbage through the pipeline. This stage reduces data volume and improves accuracy.

---

### 3. Enrichment (Silver layer)

**What it does:** Adds derived features to each GPS point: time delta and Haversine distance to the previous point, speed (km/h), spatial grid cell ID for congestion aggregation, and temporal features (hour, day of week, date). Optionally labels points with named geographic regions from config.

**Rationale:** Raw points alone are not enough for mobility analytics. Speed and distance are required for congestion detection; grid cells enable spatial aggregation; temporal features support time-based analysis and partitioning. Enrichment happens once and is cached—the silver layer is reused across all analytics stages to avoid redundant computation.

---

### 4. Trip Sessionization

**What it does:** Segments continuous GPS traces into discrete trips using an inactivity threshold (default 20 minutes). Assigns a unique `trip_id` per segment via window functions (lag + cumulative sum). Filters out invalid trips: too few points, too short duration, or implausibly high speed. Computes trip summaries (duration, distance, mean speed, bounding box) and builds a quality funnel showing attrition at each filter stage.

**Rationale:** GPS traces are continuous; real-world mobility is trip-based. Sessionization turns point-level data into trip-level units that match how people think about travel (e.g., "commute," "errand"). The quality funnel documents data loss from filtering so we can tune thresholds and understand coverage. This is the most shuffle-intensive stage because it requires a global sort per user to detect gaps.

---

### 5. Congestion Detection

**What it does:** Aggregates speed by grid cell and time bucket (default 15 min). Flags congestion when the 25th percentile speed in a cell drops below a threshold. Builds a rolling N-day baseline per cell and detects anomalies via z-score (unexpected slowdowns or speedups).

**Rationale:** Congestion is a spatial and temporal phenomenon—it occurs in specific places at specific times. Grid aggregation makes it tractable at scale. The percentile-based approach is robust to outliers (e.g., stopped vehicles). Anomaly detection surfaces unusual patterns (e.g., a sudden slowdown not explained by typical rush-hour behavior) for further investigation or attribution.

---

### 6. Attribution Analysis

**What it does:** Joins congestion events with external datasets (weather, public events) using temporal and spatial proximity. Uses broadcast joins for small dimension tables. Produces an attribution summary showing what fraction of congestion can be associated with weather or events.

**Rationale:** Knowing *that* congestion occurred is useful; knowing *why* (rain, concert, accident) supports better decision-making. Attribution answers causal questions: "Was this slowdown due to weather or something else?" The pipeline skips this stage if `weather.csv` and `events.csv` are not present.

---

### 7. Materialization (Gold Tables)

**What it does:** Writes analytics outputs to the gold layer as partitioned Parquet tables: trip summaries, congestion events, anomalies, hourly congestion time series, user mobility profiles, spatial density heatmap data, trip quality funnel, and attribution summary (if available).

**Rationale:** Gold tables are the "product" of the pipeline—optimized for dashboards, reporting, and downstream consumption. Partitioning by date enables efficient time-range queries. Materialization decouples analytics logic from storage format, so we can change how we serve data without re-running the full pipeline.

---

### 8. Visualization

**What it does:** Generates matplotlib charts (trip duration/distance distributions, hourly trip patterns, congestion heatmaps, speed time series, anomaly timeline, trip quality funnel, user activity) and embeds them in a self-contained HTML report. Saves individual PNGs to `output/dashboards/` and the report to `output/reports/report.html`.

**Rationale:** Analytics without visualization are hard to interpret. The HTML report provides a single artifact for stakeholders—open it in a browser to see all charts and pipeline metrics. No server required; the report is fully portable.