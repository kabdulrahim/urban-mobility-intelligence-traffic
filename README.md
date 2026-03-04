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
