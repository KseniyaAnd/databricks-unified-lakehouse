# Databricks Lakehouse Data Engineering Project

## Introduction

The purpose of this project is to explore **Databricks as a Unified Lakehouse Platform** and gain practical experience with its core data engineering capabilities.

The project implements an end-to-end data engineering pipeline using the Medallion Architecture. It covers batch and streaming ingestion, data cleansing, transformations, aggregations, optimization, data enrichment, Delta Lake features, and access control.

The solution is implemented using PySpark, Delta Lake, Unity Catalog, and Databricks Lakeflow Declarative Pipelines (DLT).

## Architecture

The project follows the **Medallion Architecture**, which separates data processing into three main layers:

- **Bronze** – stores raw data ingested from source files and streaming sources.
- **Silver** – contains cleaned, validated, and transformed data.
- **Gold** – contains aggregated and business-ready datasets.

The `raw_files` schema is used to store source files and streaming checkpoints.

## Technologies

- **Databricks** – Unified Lakehouse Platform.
- **PySpark** – distributed data processing.
- **Python** – pipeline logic and data generation.
- **Faker** – synthetic streaming data generation.
- **Delta Lake** – reliable storage, schema evolution, and Time Travel.
- **Unity Catalog** – data governance and access control.
- **Lakeflow Declarative Pipelines (DLT)** – declarative data pipeline implementation.
- **JSON** – workflow execution reporting.

## Project Workflow

### 1. Environment Setup

Created four schemas in the `workspace` catalog:

- `raw_files`
- `bronze`
- `silver`
- `gold`

Created a Unity Catalog Volume inside `raw_files` to store source files and streaming checkpoints.

Source datasets:
- `yellow_tripdata_2024-01.parquet` – taxi trip records.
- `users.avro` – user information.

### 2. Bronze Layer – Data Ingestion

Implemented batch and streaming ingestion.

**Batch ingestion**

Read Parquet and Avro files directly from the Unity Catalog Volume and saved them as Delta tables without applying transformations.

Tables:
- `bronze.taxi`
- `bronze.users`

**Streaming ingestion**

Used the Python Faker library to generate synthetic driver records with the following fields:

- `driver_id`
- `name`
- `car_number`
- `experience`
- `rating`
- `timestamp`

Implemented streaming ingestion into `bronze.drivers` with checkpointing.

**Schema Evolution and Time Travel**

- Added a new `phone` column to the generated driver data.
- Enabled schema evolution to support the updated schema.
- Verified the new schema and ingested records.
- Used Delta Lake Time Travel with `VERSION AS OF` to access a previous table version.
- Executed `RESTORE` to roll back the table to its earlier state.

### 3. Silver Layer – Data Cleansing

Applied validation, filtering, deduplication, and additional transformations.

| Table | Transformations |
|---|---|
| `silver.taxi` | Filtered invalid passenger counts, trip distances, and fare amounts. Mapped payment types to descriptions, added `ingest_time`, and removed duplicates. |
| `silver.drivers` | Filtered invalid experience and rating values, added `ingest_time`, and removed duplicates based on `driver_id`. |
| `silver.users` | Removed records with null names, added `ingest_time` and `registration_date`, and removed duplicates. |

### 4. Gold Layer – Aggregations and Optimization

Created business-ready datasets from the Silver layer.

**gold.taxi_metrics**

Grouped taxi trips by pickup location (`PULocationID`) and payment description.

Calculated:
- `total_trips` – total number of trips.
- `total_revenue` – total fare revenue, rounded to two decimal places.

Applied Liquid Clustering.

**gold.driver_metrics**

Grouped drivers by experience level.

Calculated:
- `drivers_count` – number of drivers.
- `avg_rating` – average driver rating, rounded to two decimal places.

Applied Z-Order optimization.

**gold.user_metrics**

Calculated the total number of users per registration date and sorted the results by user count in descending order.

**gold.enriched_trips**

Generated synthetic driver IDs for taxi trips and performed a LEFT JOIN between taxi trip records and driver profiles to create an enriched dataset.

**Maintenance**

Executed `OPTIMIZE` on all three Gold aggregation tables.

### 5. Lakeflow Declarative Pipelines (DLT)

Reimplemented the data processing workflow using Databricks Lakeflow Declarative Pipelines.

The declarative pipeline follows the same Medallion Architecture:

- **Bronze:** Ingests taxi, user, and driver data using streaming tables and Auto Loader.
- **Silver:** Applies transformations, data quality expectations, filtering, and validation.
- **Gold:** Produces business aggregations and enriched datasets.

Implemented data quality expectations using `@dp.expect_or_drop` to automatically exclude invalid records.

The pipeline provides a declarative approach to managing dependencies and data transformations.

### 6. Security and Governance

Implemented access control using Unity Catalog.

- Created a workspace user: `innowise@innowise.com`.
- Created a group named `innowise`.
- Added the user to the group.
- Granted the group `SELECT` and `USAGE` privileges on the Gold schema.
- Executed `REVOKE` statements to demonstrate privilege removal.

### 7. Workflow Execution Report

Implemented a Python script to programmatically generate a JSON report containing:

- Row counts for pipeline tables.
- Workflow execution results.
- Execution status information.

The report is saved as a JSON file with a timestamp in its filename, allowing multiple execution reports to be stored without overwriting previous results.

## Key Features Demonstrated

- Unity Catalog schemas and Volumes.
- Batch ingestion from Parquet and Avro.
- Structured streaming with checkpointing.
- Synthetic data generation using Faker.
- Delta Lake schema evolution.
- Delta Lake Time Travel and RESTORE.
- Data cleansing and deduplication with PySpark.
- Data quality expectations.
- Medallion Architecture (Bronze, Silver, Gold).
- Aggregations and data enrichment.
- Liquid Clustering and Z-Order optimization.
- Databricks Lakeflow Declarative Pipelines.
- Unity Catalog permissions and governance.
- Automated JSON execution reporting.

## Conclusion

This project demonstrates an end-to-end Lakehouse data engineering workflow in Databricks, covering the complete data lifecycle from raw ingestion to business-ready datasets.

It provides practical experience with distributed data processing, streaming ingestion, Delta Lake capabilities, declarative pipelines, performance optimization, and data governance.