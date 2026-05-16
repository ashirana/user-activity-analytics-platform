# User Activity Analytics Platform

A production-style end-to-end Data Engineering pipeline that generates synthetic user activity data, processes it using Apache Spark, orchestrates workflows with Apache Airflow, and loads transformed analytics data into PostgreSQL.

---

# Architecture

User Event Generator
        ↓
Raw Layer (JSON)
        ↓
Bronze Layer (Spark ETL)
        ↓
Silver Layer (Analytics Tables)
        ↓
PostgreSQL
        ↓
Airflow Orchestration

---

# Tech Stack

- Python
- Apache Airflow 3.x
- Apache Spark (PySpark)
- PostgreSQL
- Linux
- Git & GitHub

---

# Features

- Synthetic user activity event generation
- Multi-layer data lake architecture
- Spark-based ETL processing
- Automated Airflow DAG orchestration
- PostgreSQL analytics loading
- Modular production-style project structure

---

# Project Structure

```bash
user-activity-analytics-platform/
│
├── dags/
│   └── user_activity_pipeline.py
│
├── src/
│   ├── generator/
│   │   └── generate_events.py
│   │
│   ├── etl/
│   │   ├── raw_to_bronze.py
│   │   └── bronze_to_silver.py
│   │
│   └── load/
│       └── load_to_postgres.py
│
├── data/
│   ├── raw/
│   ├── bronze/
│   └── silver/
│
├── scripts/
│   └── test_spark.py
│
├── requirements.txt
└── README.md
```

---

# Pipeline Flow

## 1. Generate Events
Synthetic user activity events are generated using Faker and stored as raw JSON files.

## 2. Raw → Bronze
PySpark processes raw JSON data into cleaned Bronze datasets.

## 3. Bronze → Silver
Business-level transformations create analytics-ready Silver tables:
- user_daily_activity
- user_sessions

## 4. Load to PostgreSQL
Processed analytics tables are loaded into PostgreSQL for downstream analytics and BI usage.

## 5. Airflow Orchestration
Apache Airflow orchestrates the complete pipeline using DAG-based task dependencies.

---

# Airflow DAG

Pipeline DAG:
- generate_events
- bronze_etl
- silver_etl
- load_postgres

---

# Setup Instructions

## Clone Repository

```bash
git clone git@github.com:ashirana/user-activity-analytics-platform.git
cd user-activity-analytics-platform
```

## Create Virtual Environment

```bash
python -m venv venv
source venv/bin/activate
```

## Install Dependencies

```bash
pip install -r requirements.txt
```

## Start Airflow

```bash
airflow standalone
```

---

# Future Improvements

- Kafka real-time ingestion
- Docker containerization
- MinIO/S3 data lake integration
- Incremental ETL processing
- dbt transformations
- Great Expectations data validation
- CI/CD automation
- Spark optimization and partitioning

---

# Author

. Ashish