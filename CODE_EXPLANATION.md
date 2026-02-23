# Code Explanation: Advertising Attribution & Fraud Detection Pipeline

This document provides a detailed breakdown of the source code for the Advertising Attribution & Fraud Detection project.

## 1. Project Overview
The pipeline simulates a real-time ad tech environment. 
**Flow:**
1.  **Ingest**: Generate fake `Click` and `Conversion` events (JSON).
2.  **Process**: Spark Structured Streaming reads these JSONs, joins them to attribute conversions to clicks, checks for fraud, and saves to Delta Lake.
3.  **Analyze/Ml**: A Logistic Regression model is trained on the processed data to predict conversion probability.

---

## 2. Infrastructure

### `Dockerfile`
Builds the Spark environment.
- **Base Image**: `bitnami/spark:3.5` (A standard, production-ready Spark image).
- **Dependencies**: Installs `delta-spark` (for Delta Lake support), `pandas`, `scikit-learn`, and `faker` (for data generation) via `pip`.
- **Workdir**: Sets up directories for data persistence.

### `docker-compose.yml`
Orchestrates the containers.
- **spark-master**: The coordinator for the Spark cluster. Exposes UI on port 8080.
- **spark-worker**: The node that actually executes the tasks. Connects to the master.
- **Volumes**: Maps your local folder (`./`) to `/opt/bitnami/spark/work-dir` inside the container, so code changes are reflected immediately.

---

## 3. Data Ingestion (`src/ingest/data_generator.py`)
This script simulates the "world".

- **`Faker` Library**: Used to generate realistic IPs, User IDs, and User Agents.
- **`generate_click()`**: Creates a random click event with `ip_address`, `campaign_id`, etc.
- **`generate_conversion()`**: Creates a conversion event linked to a specific `user_id` and `ad_id`.
- **Bot Simulation**:
    - Randomly triggers a "burst" of 20 clicks from the same IP to simulate a bot attack.
- **Delayed Conversions**:
    - Stores recent clicks in a buffer (`recent_clicks`).
    - Randomly picks an old click to "convert" after a delay, simulating real user behavior.
- **Output**: Writes JSON files to `data/raw/clicks` and `data/raw/conversions`.

---

## 4. Transformation (`src/transform/stream_processor.py`)
This is the core ETL (Extract, Transform, Load) engine.

- **`SparkSession`**: Configured with `delta` extensions to support Delta Lake.
- **Medallion Architecture**:
    - **Bronze**: Raw data from JSON.
    - **Silver**: Cleaned, joined, and enriched data.

### Key Logic:
1.  **Streaming Read**: `spark.readStream.schema(...).json(...)`. Monitors the input folder for new files.
2.  **Watermarking**: `.withWatermark("event_time", "1 hour")`.
    -   Tells Spark: "Don't keep state for data older than 1 hour." This is crucial for streaming joins to prevent memory explosions.
3.  **Stream-Stream Join**:
    -   Joins Clicks and Conversions.
    -   **Condition**: `click.user_id = conversion.user_id` AND `time_constraint`.
    -   **Left Outer Join**: We keep ALL clicks (even if they didn't convert) because we need non-conversions to train our ML model (negative samples).
4.  **Fraud Detection (Rule-Based)**:
    -   A simple but effective rule implemented via `.withColumn`.
    -   Flags `True` if:
        -   IP starts with `10.0.0` (Simulated bad subnet).
        -   Browser is "Bot".
5.  **Streaming Write**: Writes the result to the `silver_attribution` Delta table.

---

## 5. Machine Learning (`src/models/conversion_prediction.py`)
Trains a model to predict: *Will this click lead to a conversion?*

- **Data Loading**: Reads from the `silver_attribution` table created by the stream processor.
- **Feature Engineering**:
    -   `StringIndexer`: Converts categorical text (e.g., "Chrome", "Firefox") into numerical indices.
    -   `OneHotEncoder`: Converts indices into binary vectors (better for ML models).
    -   `VectorAssembler`: Combines all features (Browser, OS, Fraud Flag) into a single feature vector.
- **Logistic Regression**:
    -   A simple, interpretable classification model.
    -   **Label**: `is_converted` (1 if conversion exists, 0 otherwise).
- **Pipeline**: Chains these steps together so they can be saved and reused.

---

## 6. Automation (`run_pipeline.bat`)
A helper script for Windows users.

1.  **Docker Check**: Verifies Docker is running.
2.  **`docker-compose up`**: Starts the cluster.
3.  **`start ... data_generator.py`**: Launches the data generator in a separate window so it runs in parallel.
4.  **`docker-compose exec ... spark-submit`**: Sends the streaming job to the Spark container.
5.  **`docker-compose exec ... python ...`**: Runs the ML training script after a delay.

---

### Why this design?
-   **Separation of Concerns**: Ingestion, Processing, and ML are decoupled.
-   **Scalability**: Spark Structured Streaming can handle petabytes of data; this code would work almost unchanged on a massive cluster.
-   **Robustness**: Watermarking handles out-of-order data and state management automatically.
