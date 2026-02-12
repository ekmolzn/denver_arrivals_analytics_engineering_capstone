"""
Denver Arrivals Delay Prediction Model (with Weather Features)

Target: tgt_arrival_delay_minutes (regression)
Model: LightGBM Regressor
Evaluation: RMSE + AUC (binary late/on-time)

Time-based Split:
  - Train: 2023-2024 Q4 (Oct-Dec)
  - Validation: 2025 Q1 (Jan-Mar)
  - Test: 2025 Q2-Q3 (Apr-Sep)
"""

import os
import pandas as pd
import numpy as np
import lightgbm as lgb
from sklearn.metrics import mean_squared_error, roc_auc_score, r2_score
airflow_home = os.environ.get('AIRFLOW_HOME', os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

LATE_THRESHOLD_MINUTES = 15

LGBM_PARAMS = {
    'objective': 'binary',
    'metric': 'auc',
    'num_leaves': 127,
    'learning_rate': 0.03,
    'min_data_in_leaf': 100,
    'max_depth': 10,
    'feature_fraction': 0.8,
    'bagging_fraction': 0.8,
    'bagging_freq': 5,
}

FEATURE_COLS = [
    # Time features
    'hour_of_day',
    'day_of_week',
    'month',
    'is_weekend',
    'is_holiday',
    'is_redeye',
    'is_peak_hour',
    
    # Flight features
    'scheduled_elapsed_minutes',
    'carrier_code',
    'origin_airport',
    
    # Weather features (NEW)
    'temperature_celsius',
    'precipitation_mm',
    'wind_speed_kmh',
    'snowfall_cm',
    'has_precipitation',
    'has_snow',
    'is_cold',
    'is_windy',
]


def load_data():
    """Load data from Snowflake."""
    from snowflake.snowpark import Session
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.backends import default_backend
    from dotenv import load_dotenv
    
    load_dotenv()
    
    # Load private key
    private_key_path = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH")
    private_key_passphrase = os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "").encode()
    
    with open(private_key_path, "rb") as key_file:
        p_key = serialization.load_pem_private_key(
            key_file.read(),
            password=private_key_passphrase,
        )
    
    pkb = p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )
    
    connection_parameters = {
        "account": os.getenv("SNOWFLAKE_ACCOUNT"),
        "user": os.getenv("SNOWFLAKE_USER"),
        "private_key": pkb,
        "role": os.getenv("SNOWFLAKE_ROLE", "ALL_USERS_ROLE"),
        "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        "database": os.getenv("SNOWFLAKE_DATABASE", "DATAEXPERT_STUDENT"),
        "schema": "NZLOMKE70593"
    }
    
    session = Session.builder.configs(connection_parameters).create()

    query = """
    SELECT
        f.is_late,
        f.tgt_arrival_delay_minutes,
        f.scheduled_arrival_time,
        f.scheduled_elapsed_minutes,
        f.temperature_celsius,
        f.precipitation_mm,
        f.wind_speed_kmh,
        f.snowfall_cm,
        d.date_key as flight_date,  -- ← Changed from d.flight_date
        d.month,
        d.day_of_week,
        d.is_holiday,
        fi.carrier_code,
        fi.origin_airport
    FROM fact_arrivals f
    JOIN dim_date d ON f.date_key = d.date_key
    JOIN dim_flight_info fi ON f.flight_info_key = fi.flight_info_key
    """

    df = session.sql(query).to_pandas()
    session.close()

    df.columns = df.columns.str.lower()
    df['flight_date'] = pd.to_datetime(df['flight_date'])
    
    # Handle scheduled_arrival_time (comes as TIME type from Snowflake)
    df['scheduled_arrival_time'] = pd.to_datetime(
        df['flight_date'].astype(str) + ' ' + df['scheduled_arrival_time'].astype(str)
    )

    return df


def engineer_features(df):
    """Add derived features."""
    df = df.copy()
    
    # Time features
    df['hour_of_day'] = df['scheduled_arrival_time'].dt.hour
    df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)
    df['is_redeye'] = df['hour_of_day'].apply(lambda x: 1 if x >= 22 or x < 6 else 0)
    df['is_peak_hour'] = df['hour_of_day'].apply(lambda x: 1 if 16 <= x <= 20 else 0)
    
    # Categorical features
    df['carrier_code'] = df['carrier_code'].astype('category')
    df['origin_airport'] = df['origin_airport'].astype('category')
    
    # Weather features (derived)
    df['has_precipitation'] = (df['precipitation_mm'] > 0).astype(int)
    df['has_snow'] = (df['snowfall_cm'] > 0).astype(int)
    df['is_cold'] = (df['temperature_celsius'] < 0).astype(int)  # Below freezing
    df['is_windy'] = (df['wind_speed_kmh'] > 30).astype(int)  # >30 km/h is windy
    
    # Fill missing weather with 0 (assume no weather issues if missing)
    weather_cols = ['temperature_celsius', 'precipitation_mm', 'wind_speed_kmh', 'snowfall_cm']
    df[weather_cols] = df[weather_cols].fillna(0)
    
    return df


def time_split(df):
    """Split by time period."""
    df['year'] = df['flight_date'].dt.year

    train = df[(df['month'].isin([10, 11, 12])) & (df['year'].isin([2023, 2024]))]
    val = df[(df['year'] == 2025) & (df['month'].isin([1, 2, 3]))]
    test = df[(df['year'] == 2025) & (df['month'].isin([4, 5, 6, 7, 8, 9]))]

    print(f"Train: {len(train):,} | Val: {len(val):,} | Test: {len(test):,}")
    return train, val, test


def train_model(train_df, val_df):
    """Train LightGBM model."""
    X_train, y_train = train_df[FEATURE_COLS], train_df['is_late']  # Changed
    X_val, y_val = val_df[FEATURE_COLS], val_df['is_late']

    train_data = lgb.Dataset(X_train, label=y_train, categorical_feature=['carrier_code', 'origin_airport'])
    val_data = lgb.Dataset(X_val, label=y_val, reference=train_data)

    model = lgb.train(
        LGBM_PARAMS, train_data,
        num_boost_round=1000,
        valid_sets=[val_data],
        callbacks=[lgb.early_stopping(50), lgb.log_evaluation(100)]
    )
    return model


def evaluate(model, df, name):
    """Evaluate and print metrics."""
    X, y = df[FEATURE_COLS], df['is_late']  # Changed
    pred_proba = model.predict(X)  # Probabilities for binary
    
    auc = roc_auc_score(y, pred_proba)
    
    # Add accuracy with threshold
    pred_class = (pred_proba >= 0.3).astype(int)
    accuracy = (pred_class == y).mean()
    
    print(f"{name}: AUC={auc:.4f}, Accuracy={accuracy:.4f}")
    return auc, accuracy


def main():
    print("Loading data from Snowflake...")
    df = load_data()
    df = engineer_features(df)
    df = df.dropna(subset=['tgt_arrival_delay_minutes'])

    # Split train/val (no test needed in production)
    df['year'] = df['flight_date'].dt.year
    train = df[(df['month'].isin([10, 11, 12])) & (df['year'].isin([2023, 2024]))]
    val = df[(df['year'] == 2025) & (df['month'].isin([1, 2, 3]))]
    
    print(f"Train: {len(train):,} | Val: {len(val):,}")

    print("\nTraining model...")
    model = train_model(train, val)

    print("\nValidation Results:")
    evaluate(model, val, "Val")
    
    # Save model
    #local path
    #model_path = '/Users/nathanzlomke/Documents/dataexpert/denver_arrivals_capstone/ml_model/trained_flight_delay_model.txt'
    
    #airflow path
    airflow_home = os.environ.get('AIRFLOW_HOME', os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    model_path = os.path.join(airflow_home, 'ml_model', 'trained_flight_delay_model.txt')
    model.save_model(model_path)
    print(f"\n✓ Model saved to {model_path}")
    
    return model


if __name__ == "__main__":
    main()

