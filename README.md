# Advertising Attribution & Fraud Detection Pipeline (PySpark)

## Overview
This project implements an end-to-end data pipeline for processing real-time advertising data (Clicks and Conversions). It uses the **Medallion Architecture** (Bronze/Silver/Gold) on **Delta Lake** to ensure data quality and reliability.

## Architecture

1.  **Ingestion (Bronze)**:
    - Source: Simulated stream of JSON files (Clicks & Conversions).
    - Destination: Delta Lake Bronze Tables (`delta/bronze`).
    - Logic: Raw data ingestion with schema enforcement and metadata appending.

2.  **Transformation (Silver)**:
    - Logic:
        - **Stream-Stream Join**: Joins Clicks and Conversions on `user_id` and `ad_id` with a **1-hour Watermark** to handle late data.
        - **Fraud Detection**: Applies Rule-Based logic (e.g., High Velocity IP checks) to flag suspicious traffic.
    - Destination: Delta Lake Silver Table (`delta/silver`).

3.  **Machine Learning (Gold/Analysis)**:
    - **Conversion Prediction**: A Logistic Regression model (Spark MLlib) predicts the probability of conversion based on features like Browser and OS.
    - **Fraud Analysis**: Queries to identify and filter fraudulent IPs.

## Prerequisites
- Docker & Docker Compose
- Python 3.9+ (if running locally without Docker)

## Setup & Running

### 1. Start Infrastructure
```bash
docker-compose up --build -d
```
This spins up a Spark Master (localhost:8080) and a Spark Worker.

### 2. Generate Data
Run the data generator to simulate live traffic:
```bash
python src/ingest/data_generator.py
```
This will start writing JSON files to `data/raw/clicks` and `data/raw/conversions`.

### 3. Run Stream Processing
Submit the Spark job to process the stream:
```bash
# Inside the docker container or locally with spark-submit
spark-submit --packages io.delta:delta-spark_2.12:3.0.0 \
             src/transform/stream_processor.py
```

### 4. Train Model
Once sufficient data has been processed to Silver:
```bash
python src/models/conversion_prediction.py
```

## Why Spark MLlib vs Scikit-Learn?
For this production-level pipeline, **Spark MLlib** was chosen over Scikit-Learn for the following reasons:

1.  **Scalability**: Scikit-Learn runs on a single node. As advertising data grows to terabytes, Scikit-Learn would fail. Spark MLlib distributes training across the cluster.
2.  **Unified Pipeline**: Using Spark MLlib allows us to keep the data in the same distributed environment (Delta Lake/Spark) from ingestion to training, avoiding costly data movement to a single machine.
3.  **Streaming Integration**: Spark ML models can be easily applied to streaming DataFrames for real-time inference.

## Project Structure
```
├── src/
│   ├── ingest/       # Data generation
│   ├── transform/    # streaming logic (ETL)
│   ├── models/       # ML models (Logistic Regression) & Fraud Rules
├── tests/            # Unit tests
├── Dockerfile        # Spark environment
├── docker-compose.yml
└── requirements.txt
```

## Verification
To verify the Delta Tables, you can inspect the `spark-warehouse` or `delta` directories, or use the Spark SQL shell to query:
```sql
SELECT * FROM silver_attribution WHERE is_suspected_fraud = true;
```
