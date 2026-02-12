# Denver Airport Arrivals - Delay Prediction Pipeline

## Table of Contents
- [Introduction](#introduction)
- [Project Purpose](#project-purpose)
- [Data Sources](#data-sources)
- [Tech Stack](#tech-stack)
- [Data Model](#data-model)
- [ETL Pipeline](#etl-pipeline)
- [Data Quality Checks](#data-quality-checks)
- [ML Model](#ml-model)
- [Power BI Dashboards](#power-bi-dashboards)
- [Screenshots](#screenshots)
- [Setup & Installation](#setup--installation)
- [Challenges & Lessons Learned](#challenges--lessons-learned)
- [Future Enhancements](#future-enhancements)
- [Author](#author)

---

## Introduction

This capstone project builds an end-to-end data pipeline that predicts flight arrival delays at Denver International Airport (DEN). The pipeline ingests flight arrival data, enriches it with weather data, transforms it using dbt into a star schema, trains a LightGBM binary classification model to predict delays, scores all flights, and visualizes insights in Power BI dashboards.

**Author:** Nathan Zlomke
**Email:** nzlomke@gmail.com

---

## Project Purpose

### Problem Statement
Flight delays cost airlines billions annually and frustrate passengers. Denver International Airport is the third-busiest airport in the US and experiences significant weather variability (snowstorms, wind, temperature extremes) that can impact arrivals. Predicting delays in advance enables better resource allocation, gate management, and passenger communication.

### Solution
Build a production-ready pipeline that:
1. Ingests historical flight arrival data from the Bureau of Transportation Statistics (1.5M+ records)
2. Enriches with hourly weather data from Open-Meteo API (~26K hourly observations)
3. Transforms data into an analytics-ready star schema using dbt
4. Trains a LightGBM binary classifier to predict whether flights will be late (15+ minutes delayed)
5. Scores all flights and loads predictions back to Snowflake
6. Visualizes insights in Power BI dashboards

### Expected Outputs
- Analytics-ready fact and dimension tables in Snowflake
- ML model predicting flight delays with ~70% accuracy
- Scored predictions table (`ML_PREDICTIONS`) in Snowflake
- Interactive Power BI dashboards showing delay patterns by carrier, time, weather, and ML predictions

---

## Data Sources

| Source | Format | Records | Description |
|--------|--------|---------|-------------|
| [Bureau of Transportation Statistics](https://www.transtats.bts.gov/) | CSV | ~1.5M+ | Flight arrival data for Denver (Oct 2023 - Sep 2025) |
| [Open-Meteo Archive API](https://open-meteo.com/) | JSON/API | ~26K | Hourly weather data for Denver Airport coordinates |

### Flight Data Fields
- **Carrier identifiers:** carrier_code, flight_number, tail_number
- **Route info:** origin_airport, scheduled_arrival_time, scheduled_elapsed_minutes
- **Target variable:** tgt_arrival_delay_minutes (negative = early, positive = late)

### Weather Data Fields
- **Temperature:** temperature_celsius (2m above ground)
- **Precipitation:** precipitation_mm (hourly total)
- **Wind:** wind_speed_kmh (10m above ground)
- **Snow:** snowfall_cm (hourly total)

### Why These Sources?
- **BTS data** is the authoritative source for US flight statistics, used by airlines and researchers
- **Open-Meteo** provides free historical weather data with hourly granularity, perfect for matching to flight arrival times

---

## Tech Stack

| Component | Technology | Justification |
|-----------|------------|---------------|
| **Data Warehouse** | Snowflake | Scalable cloud DW with native Python support via Snowpark, easy Power BI integration |
| **Data Loading** | Snowpark (Python) | Direct DataFrame writes to Snowflake, handles type conversion, no intermediate storage needed |
| **Transformation** | dbt | SQL-based transformations with built-in testing, documentation, lineage |
| **Orchestration** | Apache Airflow (Astronomer) | Industry standard, BashOperator for granular dbt task control, great UI for monitoring |
| **ML Model** | LightGBM (Binary Classification) | Fast gradient boosting, handles categorical features natively, better accuracy than regression for delay prediction |
| **Visualization** | Power BI | Business-friendly dashboards, direct Snowflake connector, rich interactivity |
| **Infrastructure** | Docker + Astro CLI | Reproducible local development, easy deployment to Astronomer Cloud |

---

## Data Model

### Star Schema

The data is modeled as a star schema optimized for analytical queries:

<p align="center">
  <img src="images/dbt/dbt_lineage_graph.png" alt="dbt Lineage Graph" width="80%"/>
  <br><em>dbt model lineage graph showing data flow from sources to fact table</em>
</p>

```
                    ┌─────────────────┐
                    │   dim_date      │
                    ├─────────────────┤
                    │ date_key (PK)   │
                    │ year            │
                    │ month           │
                    │ day_of_week     │
                    │ is_holiday      │
                    │ holiday_period  │
                    └────────┬────────┘
                             │
┌─────────────────┐          │          ┌─────────────────┐
│ dim_flight_info │          │          │   stg_weather   │
├─────────────────┤          │          ├─────────────────┤
│ flight_info_key │          │          │ weather_timestamp│
│ carrier_code    │          │          │ temperature     │
│ carrier_name    │          │          │ precipitation   │
│ flight_number   │◄─────────┼─────────►│ wind_speed      │
│ tail_number     │          │          │ snowfall        │
│ origin_airport  │          │          └────────┬────────┘
└────────┬────────┘          │                   │
         │          ┌────────┴────────┐          │
         └─────────►│  fact_arrivals  │◄─────────┘
                    ├─────────────────┤
                    │ arrival_id (PK) │
                    │ flight_info_key │
                    │ date_key (FK)   │
                    │ scheduled_arrival│
                    │ delay_minutes   │
                    │ is_late         │
                    │ weather columns │
                    └─────────────────┘
```

### dbt Models

| Layer | Model | Materialization | Description |
|-------|-------|-----------------|-------------|
| **Staging** | `stg_arrivals` | View | Cleans raw flight data, generates surrogate key |
| **Staging** | `stg_weather` | View | Cleans raw weather data, filters nulls |
| **Seeds** | `carrier_names` | Table | Lookup table mapping carrier codes to names |
| **Seeds** | `holiday_dates` | Table | Holiday periods for is_holiday flag |
| **Marts** | `dim_date` | Table | Date dimension with calendar + holiday attributes |
| **Marts** | `dim_flight_info` | Table | Flight/carrier/aircraft dimension |
| **Marts** | `fact_arrivals` | Table | Fact table joining flights + weather + dimensions |

### dbt Model Screenshots

#### dim_date
<p align="center">
  <img src="images/dbt/dim_date_sql.png" alt="dim_date SQL" width="48%"/>
  <img src="images/dbt/dim_date_yml.png" alt="dim_date yml" width="48%"/>
</p>

#### dim_flight_info
<p align="center">
  <img src="images/dbt/dim_flight_info_sql.png" alt="dim_flight_info SQL" width="48%"/>
  <img src="images/dbt/dim_flight_info_yml.png" alt="dim_flight_info yml" width="48%"/>
</p>

#### fact_arrivals
<p align="center">
  <img src="images/dbt/fact_arrivals_sql.png" alt="fact_arrivals SQL" width="48%"/>
  <img src="images/dbt/fact_arrivals_yml.png" alt="fact_arrivals yml" width="48%"/>
</p>

#### Staging Models
<p align="center">
  <img src="images/dbt/stg_arrivals_yml.png" alt="stg_arrivals yml" width="48%"/>
  <img src="images/dbt/stg_weather_yml.png" alt="stg_weather yml" width="48%"/>
</p>

---

## ETL Pipeline

### DAG: `denver_arrivals_weather_train_score_dag`

The pipeline is orchestrated by Apache Airflow with individual BashOperator tasks for each dbt model, providing granular control and visibility into each transformation step.

**Pipeline Flow:**
```
┌──────────────┐    ┌──────────────┐    ┌─────────────────────────────────────────────────────┐    ┌─────────────┐    ┌─────────────┐
│ load_flight  │───►│ load_weather │───►│                  dbt (BashOperator)                 │───►│ train_ml    │───►│ score_ml    │
│   _data      │    │    _data     │    │                                                     │    │   _model    │    │   _model    │
└──────────────┘    └──────────────┘    │  ┌────────────┐  ┌────────────┐                     │    └─────────────┘    └─────────────┘
                                        │  │seed_carriers│  │seed_holidays│                    │
                                        │  └─────┬──────┘  └──────┬─────┘                     │
                                        │        │                │                           │
                                        │        ▼                ▼                           │
                                        │  ┌────────────┐  ┌────────────┐                     │
                                        │  │stg_arrivals│  │stg_weather │                     │
                                        │  └─────┬──────┘  └──────┬─────┘                     │
                                        │        │                │                           │
                                        │        ▼                ▼                           │
                                        │  ┌────────────┐  ┌────────────┐                     │
                                        │  │ dim_date   │  │dim_flight  │                     │
                                        │  └─────┬──────┘  └──────┬─────┘                     │
                                        │        │                │                           │
                                        │        └───────┬────────┘                           │
                                        │                ▼                                    │
                                        │        ┌──────────────┐                             │
                                        │        │fact_arrivals │                             │
                                        │        └──────────────┘                             │
                                        └─────────────────────────────────────────────────────┘
```

**Trigger:** Manual (data is batch CSV uploads, not streaming)

### Task Details

| Task | Description | Technology |
|------|-------------|------------|
| `load_flight_data` | Reads CSV files, loads into `raw_arrivals` | PythonOperator + Snowpark |
| `load_weather_data` | Calls Open-Meteo API, loads into `raw_weather` | PythonOperator + Snowpark |
| `dbt_seed_carriers` | Loads carrier_names.csv seed | BashOperator (`dbt run -s carrier_names`) |
| `dbt_seed_holidays` | Loads holiday_dates.csv seed | BashOperator (`dbt run -s holiday_dates`) |
| `dbt_stg_arrivals` | Creates stg_arrivals view | BashOperator (`dbt run -s stg_arrivals`) |
| `dbt_stg_weather` | Creates stg_weather view | BashOperator (`dbt run -s stg_weather`) |
| `dbt_dim_date` | Creates dim_date table | BashOperator (`dbt run -s dim_date`) |
| `dbt_dim_flight` | Creates dim_flight_info table | BashOperator (`dbt run -s dim_flight_info`) |
| `dbt_fact_arrivals` | Creates fact_arrivals table | BashOperator (`dbt run -s fact_arrivals`) |
| `train_ml_model` | Trains LightGBM binary classifier | PythonOperator + LightGBM |
| `score_ml_model` | Scores flights, writes to `ML_PREDICTIONS` | PythonOperator + Snowpark |

### Airflow DAG Screenshots

<p align="center">
  <img src="images/airflow/airflow_dag_dimFlight_loadFlightdata.png" alt="DAG Part 1 - Data loading and dimension tasks" width="100%"/>
  <br><em>Data loading through dimension model tasks</em>
</p>

<p align="center">
  <img src="images/airflow/airflow_dag_stgWeather_mlScore.png" alt="DAG Part 2 - Staging through ML scoring" width="100%"/>
  <br><em>Staging models through ML training and scoring</em>
</p>

---

## Data Quality Checks

All data quality checks are implemented as dbt tests and run automatically as part of the pipeline. The tests ensure data integrity across all layers.

### Flight Data Quality (stg_arrivals) - 7 Tests

| Column | Test | Purpose |
|--------|------|---------|
| `arrival_id` | `unique` | Ensure no duplicate arrival records |
| `arrival_id` | `not_null` | Primary key integrity |
| `carrier_code` | `not_null` | Required for carrier analysis |
| `flight_date` | `not_null` | Required for date dimension join |
| `flight_number` | `not_null` | Required for flight identification |
| `origin_airport` | `not_null` | Required for route analysis |
| `scheduled_arrival_time` | `not_null` | Required for weather join |

### Weather Data Quality (stg_weather) - 2 Tests

| Column | Test | Purpose |
|--------|------|---------|
| `weather_timestamp` | `not_null` | Required for flight-weather join |
| `weather_timestamp` | `unique` | One observation per hour |

### Dimension Tables Quality

**dim_date - 6 Tests:**
| Column | Test | Purpose |
|--------|------|---------|
| `date_key` | `unique`, `not_null` | Primary key integrity |
| `year`, `month`, `day_of_week` | `not_null` | Calendar attributes required |
| `is_holiday` | `not_null`, `accepted_values [0,1]` | Valid binary flag |

**dim_flight_info - 5 Tests:**
| Column | Test | Purpose |
|--------|------|---------|
| `flight_info_key` | `unique`, `not_null` | Primary key integrity |
| `carrier_code`, `flight_number`, `origin_airport` | `not_null` | Required dimension attributes |

### Fact Table Quality (fact_arrivals) - 7 Tests

| Column | Test | Purpose |
|--------|------|---------|
| `arrival_id` | `unique`, `not_null` | Primary key integrity |
| `flight_info_key` | `not_null`, `relationships` | Valid FK to dim_flight_info |
| `date_key` | `not_null`, `relationships` | Valid FK to dim_date |
| `scheduled_arrival_time` | `not_null` | Required for analysis |
| `tgt_arrival_delay_minutes` | `not_null` | Target variable must exist |
| `is_late` | `not_null`, `accepted_values [0,1]` | Valid binary classification target |

### dbt Test Results

![dbt Test Log](images/dbt/dbt_test_log.png)

**Total: 27 data quality tests across all models**

---

## ML Model

### Model: LightGBM Binary Classifier

**Objective:** Predict whether a flight will be "late" (delayed 15+ minutes)

**Target Variable:** `is_late` (1 = delayed 15+ minutes, 0 = on-time or early)

### Features (18 total)

| Category | Features | Description |
|----------|----------|-------------|
| **Time** | `hour_of_day`, `day_of_week`, `month` | Temporal patterns |
| **Time (derived)** | `is_weekend`, `is_holiday`, `is_redeye`, `is_peak_hour` | Binary time flags |
| **Flight** | `scheduled_elapsed_minutes`, `carrier_code`, `origin_airport` | Flight characteristics |
| **Weather** | `temperature_celsius`, `precipitation_mm`, `wind_speed_kmh`, `snowfall_cm` | Raw weather |
| **Weather (derived)** | `has_precipitation`, `has_snow`, `is_cold`, `is_windy` | Binary weather flags |

### Time-Based Train/Validation Split

| Set | Date Range | Records | Rationale |
|-----|------------|---------|-----------|
| **Train** | Q4 2023 + Q4 2024 (Oct-Dec) | ~300K | Holiday travel patterns, winter weather |
| **Validation** | Q1 2025 (Jan-Mar) | ~150K | Tests generalization to new time period |

### Model Performance

| Metric | Value | Description |
|--------|-------|-------------|
| **AUC** | ~0.70 | Area under ROC curve for binary classification |
| **Accuracy** | ~70% | Overall prediction accuracy at 0.3 threshold |

### ML Model Screenshots

| Output | Screenshot |
|--------|------------|
| Training Log | ![ML Model Log](images/ml_model/ML_model_log.png) |
| Model Summary | ![ML Summary](images/ml_model/ml_summary.png) |

### Scoring Pipeline

After training, the model scores all flights in `fact_arrivals` and writes predictions to `ML_PREDICTIONS` table in Snowflake:

| Column | Description |
|--------|-------------|
| `arrival_id` | Links back to fact_arrivals |
| `delay_probability` | Model's predicted probability of being late |
| `predicted_late` | Binary prediction (1 if probability >= 0.3) |
| `actual_late` | Ground truth for evaluation |
| `prediction_timestamp` | When prediction was generated |
| `model_version` | Model version identifier |

---

## Power BI Dashboards

Three interactive dashboards connected directly to Snowflake:

### 1. Late Arrivals by Airline

Analyzes delay patterns across carriers with drill-down capabilities.

![Late Arrivals Airlines Dashboard](images/dashboards/Late_Arrivals_Airlines_Markup.PNG)

**Key Insights:**
- Compare on-time performance across carriers
- Identify worst-performing routes by origin airport
- Time-of-day delay patterns

### 2. Weather Impact Analysis

Correlates weather conditions with flight delays.

![Weather Dashboard](images/dashboards/Weather_markup.PNG)

**Key Insights:**
- Temperature vs delay relationship
- Precipitation and snowfall impact
- Wind speed thresholds affecting delays

### 3. ML Operations Dashboard

Monitors model predictions and compares to actuals.

![ML Ops Dashboard](images/dashboards/ML_Ops_Markup.PNG)

**Key Insights:**
- Prediction distribution by carrier
- Model accuracy by time period
- False positive/negative analysis

### Carrier Deep-Dive Example (United Airlines)

![United Airlines Analysis](images/dashboards/United.PNG)

---

## Screenshots

### Complete Pipeline Evidence

| Category | Screenshot | Description |
|----------|------------|-------------|
| **Airflow DAG** | [View](#airflow-dag-screenshots) | Full DAG with Cosmos dbt task group |
| **dbt Lineage** | ![Lineage](images/dbt/dbt_lineage_graph.png) | Model dependency graph |
| **dbt Tests** | ![Tests](images/dbt/dbt_test_log.png) | 27 passing data quality tests |
| **ML Training** | ![Training](images/ml_model/ML_model_log.png) | LightGBM training output |
| **Dashboards** | [View](#power-bi-dashboards) | 3 Power BI dashboards |

---

## Setup & Installation

### Prerequisites
- Docker Desktop
- Astro CLI (`brew install astro`)
- Snowflake account with RSA key-pair authentication
- Python 3.11+
- Power BI Desktop (for dashboard viewing)

### Quick Start

1. **Clone and navigate**
   ```bash
   git clone <repo-url>
   cd denver_arrivals_capstone
   ```

2. **Configure environment**

   Create `.env` in root directory:
   ```env
   SNOWFLAKE_ACCOUNT=<account>
   SNOWFLAKE_USER=<user>
   SNOWFLAKE_PRIVATE_KEY_PATH=/usr/local/airflow/rsa_key.p8
   SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=<passphrase>
   STUDENT_SCHEMA=<your_schema>
   ```

3. **Place RSA key**
   ```bash
   cp /path/to/your/rsa_key.p8 ./rsa_key.p8
   ```

4. **Start Airflow**
   ```bash
   astro dev start
   ```

5. **Trigger DAG**
   - Open Airflow UI: `http://localhost:8080`
   - Find `denver_arrivals_weather_ml_dag`
   - Trigger manually

### Snowflake RSA Key-Pair Setup

1. **Generate encrypted private key**
   ```bash
   openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 des3 -inform PEM -out rsa_key.p8
   ```

2. **Generate public key**
   ```bash
   openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
   ```

3. **Get Snowflake-compatible public key**
   ```bash
   openssl rsa -in rsa_key.p8 -pubout -outform DER | base64 | tr -d '\n'
   ```

4. Add public key to your Snowflake user account.

### dbt Local Development

```bash
cd dbt_project

# Set environment variables
export STUDENT_SCHEMA='your_schema'
export SNOWFLAKE_USER='your_user'
export SNOWFLAKE_PRIVATE_KEY_PATH='/path/to/rsa_key.p8'
export SNOWFLAKE_PRIVATE_KEY_PASSPHRASE='your_passphrase'

# Test connection
dbt debug

# Run models
dbt build
```

---

## Challenges & Lessons Learned

### Challenge 1: Virtual Environments in Docker
**Problem:** Initially tried using separate Python virtual environments for dbt and Snowpark inside Docker containers. This caused Python version conflicts and path issues.

**Solution:** Moved all dependencies to `requirements.txt` and let the Astro runtime handle package management. Cosmos automatically finds dbt in the system PATH.

### Challenge 2: RSA Key Authentication
**Problem:** Snowflake RSA key-pair auth required careful handling of key paths and passphrases across local development and Docker containers.

**Solution:** Used environment variables consistently and mapped key paths appropriately for each context (local vs container).

### Challenge 3: Weather Data Joining
**Problem:** Flight arrival times are point-in-time events, while weather data is hourly. Needed to match each flight to the appropriate weather observation.

**Solution:** Truncated both timestamps to hour-level and performed left join, allowing flights without weather matches to still be included.

### Challenge 4: Class Imbalance
**Problem:** Most flights are on-time, creating class imbalance for the binary classification model.

**Solution:** Used AUC as primary metric (robust to imbalance) and adjusted prediction threshold to 0.3 for better recall of delayed flights.

---

## Future Enhancements

- **Real-time data:** Integrate FlightAware API for live flight status updates
- **Origin weather:** Add weather data for origin airports (currently only Denver weather)
- **Inbound delay feature:** Add previous leg delay as a feature (cascading delays)
- **Automated retraining:** Schedule ML model retraining when new data arrives
- **Model registry:** Track model versions with MLflow
- **Alerting:** Add Airflow alerts for pipeline failures via Slack/email
- **Feature store:** Centralize feature engineering for ML experimentation

---

## Project Structure

```
denver_arrivals_capstone/
├── dags/
│   └── denver_arrivals_weather_train_score_dag.py  # Main DAG with Cosmos
├── dbt_project/
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_arrivals.sql / .yml
│   │   │   └── stg_weather.sql / .yml
│   │   └── marts/
│   │       ├── dim_date.sql / .yml
│   │       ├── dim_flight_info.sql / .yml
│   │       └── fact_arrivals.sql / .yml
│   ├── seeds/
│   │   ├── carrier_names.csv
│   │   └── holiday_dates.csv
│   ├── profiles.yml
│   └── dbt_project.yml
├── ml_model/
│   ├── TRAIN_arrival_delay_weather_model_binary.py
│   ├── SCORE_arrival_delay_weather_model_binary.py
│   └── trained_flight_delay_model.txt
├── raw_data/
│   ├── raw_arrivals_snowpark.py
│   ├── arrivals_csv_files/
│   └── weather/
│       └── raw_weather_snowpark.py
├── images/
│   ├── airflow/
│   ├── dbt/
│   ├── ml_model/
│   └── dashboards/
├── .env
├── requirements.txt
├── Dockerfile
└── README.md
```

---

## Author

**Nathan Zlomke**
Email: nzlomke@gmail.com

---

## Acknowledgments

- [DataExpert.io](https://dataexpert.io) Bootcamp for project guidance and infrastructure
- [Bureau of Transportation Statistics](https://www.transtats.bts.gov/) for flight data
- [Open-Meteo](https://open-meteo.com/) for free weather API
- [Astronomer](https://astronomer.io) for managed Airflow platform
