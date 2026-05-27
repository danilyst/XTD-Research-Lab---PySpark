# XTD Research Labs – Historical Carbon Intensity ETL Pipeline

A distributed data engineering project focused on building a scalable ETL pipeline for processing historical carbon intensity data across the United Kingdom using PySpark, asynchronous Python, and PostgreSQL.

---

# Project Overview

XTD Research Labs required a scalable data platform capable of ingesting and processing over 1,000 days of regional electricity carbon intensity data for environmental research and longitudinal climate studies.

The existing in-memory pipeline could not handle the growing data volume, leading to performance bottlenecks, network latency, and scalability limitations.

To address this challenge, I designed and implemented a distributed Medallion ETL architecture capable of:

- Handling high-concurrency API ingestion
- Processing deeply nested JSON datasets at scale
- Preserving raw historical datasets for reproducibility
- Performing distributed transformations with PySpark
- Loading curated analytical datasets into PostgreSQL

---

# Business Problem

The legacy pipeline suffered from:

- In-memory processing limitations for multi-year datasets
- API rate-limiting and timeout issues caused by synchronous requests
- Lack of raw historical data preservation
- Inability to efficiently process nested regional energy structures
- Delays in environmental research and analytical reporting

The goal of this project was to transition the organization from a single-machine ingestion model into a scalable distributed data engineering architecture.

---

# Solution Architecture

The pipeline was designed using the Medallion Architecture pattern:

```text
Bronze Layer  → Raw Historical JSON Data
Silver Layer  → Flattened & Transformed Data
Gold Layer    → Aggregated Analytical Dataset
```

## End-to-End Workflow

```text
Carbon Intensity API
        ↓
Async Extraction (Bronze)
        ↓
PySpark Transformation (Silver)
        ↓
Feature Engineering & Aggregation (Gold)
        ↓
PostgreSQL Data Warehouse
```

The architecture supports scalable historical processing while preserving raw datasets for future reprocessing and reproducibility.

---

# Technologies Used

| Technology | Purpose |
|---|---|
| Python | ETL Development |
| PySpark | Distributed Data Processing |
| PostgreSQL | Analytical Data Warehouse |
| aiohttp | Asynchronous API Requests |
| asyncio | Concurrent Task Management |
| dotenv | Environment Variable Management |
| Git & GitHub | Version Control |
| VS Code | Development Environment |

---

# Key Engineering Features

## 1. Asynchronous High-Concurrency Data Extraction

Implemented asynchronous ingestion using `aiohttp` and `asyncio` to efficiently handle large-scale API requests without blocking execution.

### Features
- Semaphore-based concurrency control
- Retry logic with exponential backoff
- Rate-limit handling (`429` responses)
- Multi-year historical extraction (2022–2024)
- Automated duplicate-file prevention

### Outcome
- Successfully ingested over **1,096 days** of historical regional carbon intensity data
- Reduced ingestion bottlenecks significantly compared to synchronous requests

---

# 2. Distributed Data Transformation with PySpark

Built a scalable transformation engine using PySpark capable of processing thousands of nested JSON records in parallel.

## Transformation Tasks

- Reading raw JSON files from the Bronze layer
- Exploding deeply nested arrays (`regions`, `generationmix`)
- Flattening complex schemas into tabular format
- Pivoting fuel types into analytical columns
- Aggregating regional daily averages

## PySpark Techniques Used

- `explode()`
- `groupBy()`
- `pivot()`
- `agg()`
- `mean()`
- `mode()`
- Distributed partition processing

---

# 3. Medallion Data Architecture

Implemented a structured multi-layer data lake architecture.

## Bronze Layer
Stores immutable raw API JSON responses for historical reproducibility.

## Silver Layer
Contains cleaned, flattened, and standardized datasets optimized for transformations.

## Gold Layer
Contains curated analytical datasets with:
- Daily regional intensity averages
- Fuel mix breakdowns
- Aggregated research-ready metrics

---

# 4. PostgreSQL Data Warehouse Integration

Designed and implemented the final analytical load layer into PostgreSQL using Spark JDBC integration.

## Features

- Environment-based database configuration
- Secure credential management using `.env`
- JDBC-based distributed loading
- Structured SQL schema design
- Composite primary key implementation

---

# Data Engineering Workflow

## Extract (`extract.py`)
- Asynchronously extracts historical carbon intensity data
- Stores raw JSON files into the Bronze layer

## Transform (`transform.py`)
- Reads raw JSON datasets
- Performs distributed flattening and transformation
- Generates Gold analytical datasets

## Load (`load.py`)
- Loads curated Gold datasets into PostgreSQL

## Pipeline (`pipeline.py`)
- Orchestrates the complete ETL workflow:
  - Extract
  - Transform
  - Load

---

# Database Schema

The Gold layer contains the following analytical fields:

```text
regionid
date_recorded
shortname
dno
intensity_avg
index_mode
fuel_biomass
fuel_coal
fuel_gas
fuel_hydro
fuel_imports
fuel_nuclear
fuel_other
fuel_solar
fuel_wind
```

---

# Project Structure

```text
XTD_Research_Lab/
│
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── python/
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   ├── pipeline.py
│   └── config.py
│
├── sql/
│   └── create_table.sql
│
├── requirements.txt
├── .env
└── .gitignore
```

---

# Engineering Challenges Solved

## High-Volume Historical Processing
Built a scalable ingestion framework capable of processing multi-year datasets concurrently.

## Nested JSON Complexity
Designed distributed flattening logic to unpack deeply nested energy generation structures.

## Spark Environment Configuration
Configured PySpark, Java, Hadoop, and Windows environment dependencies manually.

## Data Quality & Validation
Implemented:
- Aggregation validation
- Rounding standards
- Mode calculations
- Schema consistency checks

---

# Results & Outcomes

- Processed over **1,000+ days** of regional energy data
- Built a fully operational distributed ETL pipeline
- Successfully transformed nested energy datasets into analytical tables
- Loaded curated research-ready data into PostgreSQL
- Implemented a scalable Medallion architecture suitable for future expansion

---

# Future Improvements

Potential enhancements include:

- Apache Airflow orchestration
- Docker containerization
- AWS S3 data lake integration
- Incremental loading strategy
- Automated monitoring & alerting
- CI/CD deployment pipelines
- Partitioned Parquet optimization

---

# Skills Demonstrated

- Distributed Data Engineering
- PySpark Transformations
- Asynchronous Python Programming
- ETL Pipeline Development
- PostgreSQL Integration
- Medallion Architecture
- Data Warehousing
- API Engineering
- Schema Flattening
- Feature Engineering
- Git & Version Control
- Environment Configuration

---
