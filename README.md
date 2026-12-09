# YouTube Music Metadata ETL Pipeline

> README доступен на [русском](docs/README-RU.md)!

An automated ETL pipeline designed to extract, clean, validate, and load music track metadata from the public YouTube Music API into an analytical Data Warehouse.

## Architecture & Data Flow

![](docs/pipeline-architecture.svg)

1. Extract (`src/extract.py`): Fetches track metadata via ytmusicapi with built-in retry logic and stores raw JSON payloads in MinIO (S3-compatible Data Lake).
2. Transform (`src/transform.py`): Normalizes text fields, converts durations to seconds, deduplicates records by track_id, filters out invalid entries and long compilations (> 10 minutes), and serializes data into Apache Parquet.
3. Load (`src/load.py`): Performs idempotent (UPSERT) loading of cleaned records into the dwh_tracks table in PostgreSQL 18.
4. Quality Check (`src/quality.py`): Executes automated data quality audits (completeness, key uniqueness, and duration constraints) directly against the DWH.
5. Orchestration (`dags/api_to_postgres_dag.py`): Manages scheduling, task dependencies, and isolated execution in a Python 3.15 environment using Apache Airflow 3.4.

## Tech Stack

• Language: Python 3.15  
• Orchestrator: Apache Airflow 3.4 (Task SDK, LocalExecutor)  
• Data Processing: Pandas, PyArrow, ytmusicapi  
• Storage: MinIO (S3 Data Lake), PostgreSQL 18 (Data Warehouse, psycopg v3)  
• Infrastructure: Docker, Docker Compose (compose.yaml)  
• Testing: pytest, pytest-cov (82% code coverage)

## Project Structure

![](/docs/project-structure.svg)

## Quick Start

1. Clone the repository and configure environment variables:

```shell
git clone https://github.com/zerobject/ytmusic-etl-pipeline
cd ytmusic-etl-pipeline
cp .env.example .env
```

(Update passwords or uncomment YTMUSIC_PROXY in .env if required by your network).

2. Spin up the entire infrastructure with a single command:

```shell
docker compose up -d --build
```

3. Access the web interfaces:  
	• Apache Airflow UI: http://localhost:8080  
	• MinIO Console: http://localhost:9001 (credentials from .env)  
	• PostgreSQL 18: localhost:5432
4. Run the pipeline: open the Airflow UI, unpause the ytmusic_media_enrichment DAG, and click Trigger.

## Testing

Run the test suite locally using pytest:

```shell
# Unit tests with code coverage report (82%)
pytest tests/test_etl_unit.py --cov=src --cov-report=term-missing

# Integration tests (requires running MinIO and PostgreSQL containers)
pytest tests/test_etl_integration.py -v

# Load/performance test on 100,000 synthetic records (~9.25s)
pytest tests/test_etl_performance.py -v -s
```
