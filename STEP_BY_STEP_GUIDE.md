# Step-by-Step Guide: How to Run the Pipeline

This guide walks you through running the entire Advertising Attribution & Fraud Detection pipeline on your local Windows machine.

---

## Prerequisites

| Requirement | Version | Check Command |
|---|---|---|
| Python | 3.10+ | `python --version` |
| Java (JDK) | 11+ | `java --version` |
| PySpark | 3.5+ | `pip show pyspark` |
| Docker *(optional, for cluster mode)* | 27+ | `docker --version` |

> [!NOTE]
> HADOOP_HOME must be set to `C:\hadoop` with `winutils.exe` in `C:\hadoop\bin\`.
> This is already configured if you followed the setup.

---

## Step 1: Set Environment Variables (PowerShell)

Run these **every time** you open a new terminal:

```powershell
$env:HADOOP_HOME="C:\hadoop"
$env:PYSPARK_PYTHON=(Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON=(Get-Command python).Source
```

---

## Step 2: Generate Sample Data

```powershell
cd "D:\Github_repositories\SPARK PROJECT"
python src/ingest/data_generator.py
```

**What to expect:**
- A continuous stream of output like:
  ```
  Starting data generation stream...
  Generated 23 clicks.
  Generated 1 clicks.
  Generated 1 conversions.
  ```
- JSON files appear in `data/raw/clicks/` and `data/raw/conversions/`.
- Press `Ctrl+C` to stop after ~30 seconds (enough data for testing).

---

## Step 3: Run Unit Tests

```powershell
python -m pytest tests/test_transform.py -v
```

**What to expect:**
```
tests/test_transform.py::TestFraudRules::test_flag_fraud_bad_ip        PASSED [ 20%]
tests/test_transform.py::TestFraudRules::test_flag_fraud_bot_browser   PASSED [ 40%]
tests/test_transform.py::TestFraudRules::test_high_velocity_ips        PASSED [ 60%]
tests/test_transform.py::TestSchemas::test_click_schema_fields         PASSED [ 80%]
tests/test_transform.py::TestSchemas::test_conversion_schema_fields    PASSED [100%]

========= 5 passed in ~22s =========
```

---

## Step 4: Train the ML Model

```powershell
python src/models/conversion_prediction.py
```

**What to expect:**
```
============================================================
  Loading data for Conversion Prediction Model
============================================================
  Rows: 500

+------------+-----+
|is_converted|count|
+------------+-----+
|         0.0|  440|
|         1.0|   60|
+------------+-----+

  Training Logistic Regression model …

------------------------------------------------------------
  Model AUC-ROC  : 0.XXXX
  Coefficients   : [0.0, -0.02, ...]
  Intercept      : -2.XXXX
------------------------------------------------------------

  Sample Predictions:
  (table with campaign_id, browser, os, prediction, probability)

  Model saved to: models/log_reg_conversion
============================================================
```

> [!TIP]
> The model is saved to `models/log_reg_conversion/`. You can reload it later with `PipelineModel.load("models/log_reg_conversion")`.

---

## Step 5: Run the Stream Processor (Optional — needs data flowing)

```powershell
# Terminal 1: Start data generator
python src/ingest/data_generator.py

# Terminal 2: Start stream processor
python src/transform/stream_processor.py
```

**What to expect:**
- The stream processor reads from `data/raw/clicks` and `data/raw/conversions`.
- Every 10 seconds, it prints a batch of joined click-conversion records to the console.
- Fraud-flagged IPs will show `is_suspected_fraud = true`.

---

## Step 6 (Optional): Run with Docker

```powershell
docker-compose up -d --build
```

This starts a Spark Master (UI at `http://localhost:8080`) and a Spark Worker.

---

## Summary of Expected Outputs

| Step | Output |
|---|---|
| Data Generator | JSON files in `data/raw/clicks/` and `data/raw/conversions/` |
| Unit Tests | 5/5 tests PASSED |
| ML Model | AUC-ROC score printed, model saved to `models/log_reg_conversion/` |
| Stream Processor | Joined + fraud-flagged records printed to console |

---

## Troubleshooting

| Issue | Fix |
|---|---|
| `HADOOP_HOME and hadoop.home.dir are unset` | Set `$env:HADOOP_HOME="C:\hadoop"` |
| `Python was not found` | Set `$env:PYSPARK_PYTHON` (see Step 1) |
| `No module named pytest` | Run `pip install pytest` |
| Docker build fails | Ensure Docker Desktop is running |
