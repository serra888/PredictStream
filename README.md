# PredictStream — Industrial Predictive Maintenance

![Python](https://img.shields.io/badge/Python-3.11-blue)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.0.0-black)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.0.4-orange)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue)
![Grafana](https://img.shields.io/badge/Grafana-12.3.4-orange)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)

## Overview

PredictStream is an end-to-end streaming data analytics system developed for industrial predictive maintenance. It processes simulated machine sensor data in near real time, identifies potential machine failures using machine learning, and presents the results through an interactive Grafana dashboard.

The project combines Apache Kafka, Apache Spark Structured Streaming, Spark MLlib, PostgreSQL, and Grafana within an integrated data processing architecture.

This project was developed as an individual semester project for the Data Analytics course at Sakarya University, Department of Software Engineering.

## Key Features

- Real-time sensor data simulation using a CSV dataset.
- Event-driven data transfer through Apache Kafka.
- Micro-batch processing with Spark Structured Streaming.
- Automated preprocessing and feature engineering.
- Logistic Regression and Random Forest model comparison.
- Class weighting for imbalanced data.
- Validation-based threshold optimization.
- Three-level risk classification.
- PostgreSQL integration with duplicate message protection.
- Live monitoring through a 15-panel Grafana dashboard.
- Persistent streaming checkpoints.
- Docker-based infrastructure and reusable startup scripts.

## System Architecture

```mermaid
flowchart TD
    A[AI4I 2020 Dataset] --> B[Python Producer]
    B --> C[Apache Kafka]
    C --> D[Spark Structured Streaming]
    D --> E[JSON Parsing and Data Validation]
    E --> F[Preprocessing Pipeline]
    F --> G[Random Forest Model]
    G --> H[Risk Classification]
    H --> I[PostgreSQL]
    I --> J[Grafana Live Dashboard]
```

The producer reads sensor records from the streaming dataset and publishes one JSON message per second to Kafka.

Spark consumes these messages using a five-second micro-batch interval. The trained machine learning pipeline transforms incoming data and generates failure risk scores. Prediction results are stored in PostgreSQL and displayed through Grafana, which refreshes every five seconds.

## Technology Stack

| Technology | Version | Purpose |
|---|---|---|
| Python | 3.11 | Application development |
| Java | 17 | Spark runtime |
| Apache Kafka | 4.0.0 | Event streaming |
| Apache Spark | 4.0.4 | Streaming data processing |
| Spark MLlib | 4.0.4 | Machine learning |
| PostgreSQL | 16 | Prediction storage |
| Grafana | 12.3.4 | Data visualization |
| Docker Compose | 5.4.0 | Infrastructure management |
| Pandas | 3.1.2 | Exploratory data analysis |
| NumPy | 2.4.6 | Numerical operations |
| Matplotlib | 3.11.2 | Data visualization |
| Seaborn | 0.13.2 | Statistical visualization |
| Confluent Kafka | 2.16.2 | Kafka producer client |
| Psycopg2 | 2.9.13 | PostgreSQL integration |

## Dataset

The project uses the AI4I 2020 Predictive Maintenance Dataset from the UCI Machine Learning Repository.

Dataset source:
https://archive.ics.uci.edu/dataset/601/ai4i

The dataset contains 10,000 synthetic industrial records and 14 original attributes.

| Attribute | Value |
|---|---|
| Total records | 10,000 |
| Original attributes | 14 |
| Normal records | 9,661 |
| Failure records | 339 |
| Failure rate | 3.39% |
| Missing values | 0 |
| Duplicate full rows | 0 |

### Input Features

- Product type
- Air temperature (K)
- Process temperature (K)
- Rotational speed (RPM)
- Torque (Nm)
- Tool wear (minutes)

The target variable is `Machine failure`.

Record identifiers and individual failure-type labels are excluded from the model input to prevent data leakage.

### Dataset Split

The original record order is preserved during dataset splitting.

| Dataset | Records | Failure records | Purpose |
|---|---:|---:|---|
| Training | 6,000 | 255 | Model training |
| Validation | 1,500 | 29 | Model and threshold selection |
| Testing | 1,500 | 33 | Offline evaluation |
| Streaming | 1,000 | 22 | Live system simulation |

## Data Preprocessing

Exploratory data analysis was performed to examine data quality, class distribution, sensor distributions, correlations, and failure characteristics.

The preprocessing pipeline consists of:

1. Feature engineering using SQLTransformer.
2. Categorical indexing using StringIndexer.
3. Categorical encoding using OneHotEncoder.
4. Feature vector construction using VectorAssembler.
5. Feature scaling for Logistic Regression.

The same fitted preprocessing pipeline is used during model training and streaming inference.

### Feature Engineering

Three additional features are derived from the original sensor measurements:

| Feature | Calculation |
|---|---|
| Temperature Difference | Process temperature − Air temperature |
| Mechanical Power | Torque × Rotational speed × 2π / 60 |
| Wear Torque Interaction | Tool wear × Torque |

Class weighting is applied during model training to address the imbalance between normal and failure records.

## Machine Learning

Two classification algorithms were trained and evaluated using Spark MLlib:

- Logistic Regression
- Random Forest

### Validation Results

| Metric | Logistic Regression | Random Forest |
|---|---:|---:|
| Accuracy | 88.53% | 98.80% |
| Precision | 11.76% | 76.19% |
| Recall | 75.86% | 55.17% |
| F1-score | 20.37% | 64.00% |
| ROC-AUC | 0.8892 | 0.9560 |
| PR-AUC | 0.3975 | 0.6867 |

Random Forest was selected for deployment based on its stronger overall classification performance.

A total of 38 model-threshold combinations were evaluated using the validation dataset. The highest validation F1-score was obtained with Random Forest at a threshold of 0.60.

### Risk Classification

A two-level warning mechanism is implemented to balance failure detection and false alarms.

| Risk Level | Model Score | Interpretation |
|---|---|---|
| NORMAL | Below 0.30 | Low estimated risk |
| WARNING | 0.30 to below 0.60 | Inspection recommended |
| CRITICAL | 0.60 or higher | High estimated risk |

The risk score represents a model-generated classification score rather than a calibrated probability of machine failure.

## Offline Test Results

The selected model was evaluated on an independent test dataset containing 1,500 records.

| Metric | Warning + Critical | Critical Only |
|---|---:|---:|
| Threshold | 0.30 | 0.60 |
| Accuracy | 97.53% | 98.80% |
| Precision | 46.15% | 94.12% |
| Recall | 72.73% | 48.48% |
| F1-score | 56.47% | 64.00% |
| True Positives | 24 | 16 |
| False Positives | 28 | 1 |
| False Negatives | 9 | 17 |

Threshold-independent metrics:

- ROC-AUC: 0.9546
- PR-AUC: 0.7429

## Streaming Test Results

The complete system was tested using 1,000 previously reserved sensor records.

| Metric | Result |
|---|---:|
| Records processed | 1,000 / 1,000 |
| Unique record identifiers | 1,000 |
| Duplicate record identifiers | 0 |
| Actual failures | 22 |
| Normal events | 954 |
| Warning alerts | 32 |
| Critical alerts | 14 |
| Correct critical alerts | 13 |
| False critical alerts | 1 |
| Failures detected by either alert level | 17 / 22 |

### Streaming Classification Performance

| Metric | Result |
|---|---:|
| Critical Accuracy | 99.00% |
| Critical Precision | 92.86% |
| Critical Recall | 59.09% |
| Critical F1-score | 72.22% |
| Warning + Critical Recall | 77.27% |

### Processing Latency

| Metric | Latency |
|---|---:|
| Minimum | 0.20 seconds |
| Average | 3.47 seconds |
| Maximum | 6.54 seconds |

Latency represents the time between event creation and the Spark processing timestamp. It includes waiting time in the streaming pipeline but does not include the complete database write or Grafana refresh duration.

## Grafana Dashboard

The dashboard provides live visualization through 15 monitoring panels:

- Total Processed Events
- Normal Events
- Warning Alerts
- Critical Alerts
- Real-Time Failure Risk
- Risk Level Distribution
- Temperature Monitoring
- Rotational Speed
- Torque Monitoring
- Tool Wear Monitoring
- Mechanical Power
- Processing Latency
- Latest Alerts
- Actual vs Predicted Failures
- Model Performance — Offline Test

The dashboard configuration is available in:

`dashboard/predictstream_dashboard.json`

## Project Structure

```text
PredictStream/
├── config/
│   └── init.sql
├── dashboard/
│   └── predictstream_dashboard.json
├── data/
│   ├── ai4i2020.csv
│   ├── train.csv
│   ├── validation.csv
│   ├── test.csv
│   └── stream.csv
├── docs/
├── models/
│   ├── logistic_regression/
│   ├── random_forest/
│   ├── best_model_config.json
│   ├── deployment_config.json
│   ├── test_metrics.json
│   ├── threshold_results.json
│   └── validation_metrics.json
├── notebooks/
│   └── 01_exploratory_data_analysis.ipynb
├── producer/
│   └── producer.py
├── spark/
│   ├── database.py
│   ├── evaluate_test.py
│   ├── optimize_threshold.py
│   ├── preprocessing.py
│   ├── stream_prediction.py
│   └── train_models.py
├── tests/
│   ├── test_spark.py
│   ├── stream_consumer.py
│   └── stream_prediction_console.py
├── docker-compose.yml
├── environment.yml
├── requirements.txt
├── start.sh
├── stop.sh
├── run_spark.sh
├── run_producer.sh
├── .gitignore
└── README.md
```

## Installation

### Prerequisites

- Linux or Windows with WSL2
- Docker Desktop or Docker Engine
- Docker Compose
- Conda or Miniforge
- Internet access for initial dependency installation

### Environment Setup

From the project root directory:

```bash
conda env create -f environment.yml
conda activate predictstream
```

Alternatively, create the environment manually:

```bash
conda create -n predictstream python=3.11 -y
conda activate predictstream
conda install -c conda-forge openjdk=17 -y
pip install -r requirements.txt
```
### Environment Variables

Create the local environment configuration before starting the infrastructure:

```bash
cp .env.example .env
```

Edit the `.env` file and configure the following variables:

```env
POSTGRES_PASSWORD=your_database_password
GRAFANA_PASSWORD=your_grafana_password
```

The `.env` file is excluded from version control. These credentials are intended for local development only.
## Running the Project

### 1. Start Infrastructure

```bash
conda activate predictstream
bash start.sh
```

This starts Kafka, PostgreSQL, and Grafana, initializes the database schema, and creates the Kafka topic if it does not already exist.

### 2. Start Spark Streaming

In the first terminal:

```bash
bash run_spark.sh
```

The trained machine learning pipeline is loaded automatically from the models directory.

### 3. Start the Producer

In a second terminal:

```bash
conda activate predictstream
bash run_producer.sh
```

The producer streams the reserved sensor records to Kafka at approximately one record per second.

### 4. Configure Grafana

Open:

http://localhost:3000

Default local development credentials:

- Username: `admin`
- Password: `<password from .env>`

Add a PostgreSQL data source using the following configuration:

| Setting | Value |
|---|---|
| Host | postgres:5432 |
| Database | predictstream |
| Username | spark |
| Password | <password from .env> |
| SSL Mode | disable |
| Minimum time interval | 5s |

Import the dashboard JSON file from the dashboard directory and select the configured PostgreSQL data source.

Set the dashboard time range to **Last 5 minutes** and the refresh interval to **5 seconds**.

The provided credentials are intended only for local development.

### 5. Monitor Spark

The Spark Web UI is available while the Spark application is running:

http://localhost:4040

### 6. Stop the System

Stop the producer and Spark applications using Ctrl+C in their respective terminals.

Then run:

```bash
bash stop.sh
```

Persistent Docker volumes and stored prediction results are preserved.

Restarting the producer replays the streaming CSV file. A new demonstration run should be initialized separately to avoid mixing results with previous runs.

## Model Retraining

The trained models are included in the project. Retraining is optional.

To reproduce model training and evaluation:

```bash
conda activate predictstream

export JAVA_HOME="$CONDA_PREFIX"
export PATH="$JAVA_HOME/bin:$PATH"

python spark/train_models.py
python spark/optimize_threshold.py
python spark/evaluate_test.py
```

## Limitations

- The dataset contains synthetic industrial measurements rather than live factory sensor readings.
- The streaming environment simulates real-time data using existing CSV records.
- The model classifies failure risk from available measurements; it does not estimate remaining useful life or time until failure.
- The dataset contains a significant class imbalance.
- Some failure-type labels are inconsistent with the main target variable.
- Some actual failures remain undetected.
- The single-broker Kafka architecture does not provide broker-level fault tolerance.
- Driver-side collection is suitable for the current small-scale workload but would require redesign for larger streaming workloads.
- Model risk scores have not been calibrated as real-world failure probabilities.

## Future Improvements

- Integration with physical industrial IoT sensors.
- Multi-broker Kafka deployment.
- Larger-scale distributed streaming workloads.
- Model calibration and improved failure detection.
- Real-time notification services.
- Remaining useful life estimation.
- Automated model retraining and monitoring.
- Secure credential management and restricted database access.

## Conclusion

PredictStream demonstrates the integration of event streaming, distributed data processing, machine learning, database storage, and live visualization within a single industrial monitoring prototype.

The system successfully processed all 1,000 streaming records without duplicate record identifiers and achieved an average processing latency of 3.47 seconds. The deployed Random Forest model detected 77.27% of actual failures through its combined warning and critical alert mechanism.

## Author

Serranur Türkoğlu

Department of Software Engineering  
Sakarya University

Data Analytics — Semester Project, 2026

## References

- UCI Machine Learning Repository — AI4I 2020 Predictive Maintenance Dataset
- Apache Kafka — https://kafka.apache.org/
- Apache Spark — https://spark.apache.org/
- PostgreSQL — https://www.postgresql.org/
- Grafana — https://grafana.com/
- Docker — https://www.docker.com/
