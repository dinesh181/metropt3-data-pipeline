# MetroPT-3 Batch Data Pipeline for Predictive Maintenance

**IU Data Engineering (DLMDSEDE02) — Phase 2 implementation**

## Project overview

This project implements a **local, containerized batch data-engineering backend** that prepares industrial sensor measurements for a future predictive-maintenance ML application. It uses the public **MetroPT-3** dataset, consisting of **1,516,948 timestamped records** collected from a metro train air production unit (APU). The project focuses on ingesting, storing, validating, cleaning, aggregating and delivering data; **training a machine-learning model is out of scope**.

The original CSV is divided into eight monthly batches (February–September 2020). The complete dataset is cleaned, and a demonstrator for **Q2 2020 (April–June)** is aggregated into hourly ML-ready features.

**Dataset:** [MetroPT-3, UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/791/metropt%2B3%2B). The full dataset is not committed to this repository.

## Architecture

```mermaid
flowchart TD
  A[MetroPT-3 historical CSV] --> B[Python monthly batch preparation]
  B --> C[Dockerized ingestion job]
  C --> D[(MinIO — raw CSV)]
  D --> E[Apache Spark — monthly validation and cleaning]
  E --> F[(MinIO — cleaned Parquet by year/month)]
  F --> G[Apache Spark — Q2 hourly aggregation]
  G --> H[(MinIO — curated Q2 Parquet)]
  H --> I[Python feature loader]
  I --> J[(PostgreSQL — apu_features)]
  J --> K[FastAPI — health, quarters, features]
  K -. prepared data .-> L[Future ML model — not implemented]
```

All processing and service components are defined with **Docker Compose** and run locally. Batch jobs are launched explicitly; no automatic quarterly scheduler is implemented.

## Technology choices

| Component | Role |
|---|---|
| Python | Monthly batch preparation; MinIO ingestion; PostgreSQL loading |
| MinIO | Raw, cleaned and curated object storage |
| Apache Spark / PySpark | Schema checks, timestamp/numeric conversion, cleaning, aggregation |
| Parquet + Snappy | Compressed, typed, columnar intermediate and curated outputs |
| PostgreSQL | Structured storage and SQL access for hourly feature records |
| FastAPI | HTTP endpoints exposing the prepared features |
| Docker Compose | Reproducible service definitions and isolated networking |
| Git | Version control of infrastructure and application code |

## Data transformations

### Monthly cleaning

- Download each uploaded monthly source CSV from the private `metropt3-raw` bucket.
- Validate required source columns and parse the timestamp and numeric sensor fields.
- Remove records missing essential feature inputs and remove identical records.
- Verify records belong to the named batch month.
- Write Snappy-compressed Parquet into the private `metropt3-cleaned` bucket, partitioned by `year` and `month`.
- Record input, invalid, duplicate, retained-row and processing-time metrics in a JSON report.

**Observed result:** 8 batches; **1,516,948 input records and 1,516,948 cleaned records**, with zero invalid/duplicate records detected by the implemented checks.

### Quarterly feature dataset

For Q2 2020, Spark reads cleaned April, May and June partitions and groups readings into **hourly time windows**, calculating:

- `reading_count`
- `avg_tp2`, `avg_tp3`
- `avg_oil_temperature`, `max_oil_temperature`
- `avg_motor_current`, `max_motor_current`
- `avg_comp_signal`
- `quarter` and `window_start`

The processed features are stored in the `metropt3-curated` bucket and loaded into the PostgreSQL table `apu_features`.

**Observed result:** **628,048 Q2 source readings** summarized into **1,850 hourly feature rows**. This output is a feature-preparation dataset, **not an evaluation of predictive-model accuracy**.

## Run locally

### Prerequisites

- Docker Desktop with Docker Compose
- Git
- Python 3 for the local monthly-batch preparation script
- MetroPT-3 source CSV from UCI

These instructions assume the code and Compose configuration in this repository match the project layout below. If a local file or service name differs, use the actual filename or service name in `compose.yaml`.

### 1. Configure the dataset and credentials

Place the downloaded CSV at:

```text
data/source/MetroPT3(AirCompressor).csv
```

Create `.env` from `.env.example`, filling in strong local values for all credentials. **Never commit `.env` or the full dataset.**

```powershell
Copy-Item .env.example .env
```

### 2. Prepare monthly batches

```powershell
python ingestion/prepare_batches.py
```

### 3. Start the core services

```powershell
docker compose config --quiet
docker compose up -d minio postgres api
docker compose ps
```

If this is a fresh installation, create the private `metropt3-raw` bucket in the MinIO Console at <http://localhost:9001> before running ingestion. The processing jobs create their cleaned/curated buckets when necessary.

### 4. Run batch ingestion and cleaning

```powershell
docker compose build ingestion spark feature-loader
docker compose run --rm ingestion
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=4 /workspace/processing/clean_all_months.py
```

### 5. Generate quarterly features and load PostgreSQL

```powershell
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=4 /workspace/processing/aggregate_q2.py
docker compose run --rm feature-loader
```

### 6. Verify SQL and API results

```powershell
docker compose exec postgres psql -U metropt3_user -d metropt3 -c "SELECT quarter, COUNT(*) AS feature_rows, SUM(reading_count) AS source_readings FROM apu_features GROUP BY quarter;"
Invoke-RestMethod "http://localhost:8000/health"
Invoke-RestMethod "http://localhost:8000/quarters" | ConvertTo-Json -Depth 5
Invoke-RestMethod "http://localhost:8000/features?quarter=2020-Q2&limit=5" | ConvertTo-Json -Depth 5
```

Open <http://localhost:8000/docs> for interactive Swagger documentation.

## API endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | Checks API/database availability |
| GET | `/quarters` | Lists available quarterly datasets and counts |
| GET | `/features?quarter=2020-Q2&limit=5&offset=0` | Retrieves paginated hourly feature rows |

Invalid quarter formats and excessive limits are rejected by request validation.

## Test evidence and observed performance

See **[Test results and evidence](docs/TEST_RESULTS.md)** for the recorded values and screenshots. Key observations:

| Check | Observed result |
|---|---|
| Raw batch ingestion | Eight files uploaded, zero failures, 3.89 s |
| Repeat ingestion | Eight unchanged files skipped, 2.08 s |
| April initial Spark read | 198,734 records, 4.98 s |
| April cleaning and Parquet output | 198,734 retained, 13.30 s |
| Full monthly cleaning | 1,516,948 input and cleaned records |
| Q2 Spark feature aggregation | 628,048 source records, 1,850 feature rows, 10.23 s |
| Repeat PostgreSQL feature loading | 1,850 rows, 628,048 readings represented, 0.42 s |
| API invalid-parameter cases | HTTP 422 |
| Database outage / recovery | HTTP 503 while down; HTTP 200 after restart |
| Repeat database load | 1,850 rows after reload — no duplicates added |

Timing values refer to different operations and runs; **they are not controlled performance benchmarks or proof of a speedup**.

### Selected screenshots

**Monthly Spark processing**

![All eight monthly batches processed](docs/screenshots/04_all_months_cleaned.png)

**Quarterly feature generation**

![Q2 feature summary](docs/screenshots/06_quarterly_feature_summary.png)

**SQL verification**

![PostgreSQL quarterly row and reading counts](docs/screenshots/13_database_validation.png)

**API response**

![FastAPI feature retrieval](docs/screenshots/11_fastapi_features_response.webp)

**Outage and recovery**

![HTTP 503 during outage and HTTP 200 after recovery](docs/screenshots/16_database_recovery.png)

## Reliability, maintainability and security

- **Data preservation:** Raw source batches remain in object storage so transformations can be repeated.
- **Repeatability:** Ingestion checks SHA-256 metadata and skips unchanged files; the feature-loader replaces a given quarter in a PostgreSQL transaction.
- **Failure reporting:** Batch scripts log errors; the API translates PostgreSQL failures into HTTP 503 rather than exposing database error details.
- **Storage formats:** Cleaned data uses time-partitioned Snappy Parquet files; hourly aggregates reduce the volume delivered downstream.
- **Reproducibility:** Dockerfiles, Compose services, SQL DDL and Python scripts are version-controlled.
- **Credentials:** Local secrets belong in `.env`, excluded from version control; services use an internal Docker network.

## Limitations and future work

- Batch jobs currently run **manually**; no production scheduler or automatic quarterly trigger has been implemented.
- The Q2 aggregation is a **demonstration**, not an automated framework for arbitrary quarters.
- The local Spark job uses `local[2]`; horizontal scaling is an architectural possibility, not benchmarked here.
- Cleaning checks essential-column nulls and identical-record duplicates; broader domain-specific range checks could be added.
- Q2 output is written as one Parquet file and is suitable for the local demo, not necessarily very large workloads.
- The current ingestion and processing services use privileged storage credentials from the environment; production deployments should use narrowly scoped service accounts, secret management and stronger access controls.
- A streaming extension could use Apache Kafka and Spark Structured Streaming, but **it is not implemented**.

## Project layout

```text
metropt3-data-pipeline/
├── compose.yaml
├── .env.example                 # copy to .env; never commit secrets
├── .gitignore
├── ingestion/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── prepare_batches.py
│   └── upload_batches.py
├── processing/
│   ├── Dockerfile
│   ├── check_spark.py
│   ├── clean_april.py
│   ├── clean_all_months.py
│   └── aggregate_q2.py
├── database/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── init.sql
│   └── load_features.py
├── api/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py
├── docs/
│   ├── TEST_RESULTS.md
│   └── screenshots/
└── data/                          # local-only data, not in Git
    ├── source/
    └── batches/
```

## Academic context and references

Developed as the **Task 1 batch-processing portfolio** for IU Data Engineering (DLMDSEDE02). Phase 2 focuses on implementation, a version-controlled repository, working microservices and reflection; the final project reflection is completed separately in Phase 3.

**Dataset:** MetroPT-3, UCI Machine Learning Repository: <https://archive.ics.uci.edu/dataset/791/metropt%2B3%2B>.
