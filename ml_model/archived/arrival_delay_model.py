"""
Denver Arrivals Delay Prediction Model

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
from sklearn.metrics import mean_squared_error, roc_auc_score

LATE_THRESHOLD_MINUTES = 15

LGBM_PARAMS = {
    'objective': 'regression',
    'metric': 'rmse',
    'num_leaves': 31,
    'learning_rate': 0.05,
    'feature_fraction': 0.8,
    'verbose': -1,
    'seed': 42,
}

FEATURE_COLS = [
    'hour_of_day',
    'day_of_week',
    'month',
    'is_weekend',
    'is_holiday',
    'is_redeye',
    'is_peak_hour',
    'scheduled_elapsed_minutes',
    'carrier_code',
    'origin_airport',
]


def load_data():
    """Load data from Snowflake."""
    from include.eczachly.snowflake_queries import get_snowpark_session

    session = get_snowpark_session(schema=os.getenv('STUDENT_SCHEMA', 'nzlomke70593'))

    query = """
    SELECT
        f.tgt_arrival_delay_minutes,
        d.flight_date,
        d.month,
        d.day_of_week,
        d.is_holiday,
        fi.carrier_code,
        fi.origin_airport,
        fi.scheduled_arrival_time,
        fi.scheduled_elapsed_minutes
    FROM fact_arrivals f
    JOIN dim_date d ON f.date_key = d.date_key
    JOIN dim_flight_info fi ON f.flight_info_key = fi.flight_info_key
    """

    df = session.sql(query).to_pandas()
    session.close()

    df.columns = df.columns.str.lower()
    df['flight_date'] = pd.to_datetime(df['flight_date'])
    df['scheduled_arrival_time'] = pd.to_datetime(df['scheduled_arrival_time'])

    return df


def engineer_features(df):
    """Add derived features."""
    df = df.copy()
    df['hour_of_day'] = df['scheduled_arrival_time'].dt.hour
    df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)
    df['is_redeye'] = df['hour_of_day'].apply(lambda x: 1 if x >= 22 or x < 6 else 0)
    df['is_peak_hour'] = df['hour_of_day'].apply(lambda x: 1 if 16 <= x <= 20 else 0)
    df['carrier_code'] = df['carrier_code'].astype('category')
    df['origin_airport'] = df['origin_airport'].astype('category')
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
    X_train, y_train = train_df[FEATURE_COLS], train_df['tgt_arrival_delay_minutes']
    X_val, y_val = val_df[FEATURE_COLS], val_df['tgt_arrival_delay_minutes']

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
    X, y = df[FEATURE_COLS], df['tgt_arrival_delay_minutes']
    pred = model.predict(X)

    rmse = np.sqrt(mean_squared_error(y, pred))
    auc = roc_auc_score((y >= LATE_THRESHOLD_MINUTES).astype(int), pred)

    print(f"{name}: RMSE={rmse:.2f} min, AUC={auc:.4f}")
    return rmse, auc


def main():
    print("Loading data from Snowflake...")
    df = load_data()
    df = engineer_features(df)
    df = df.dropna(subset=['tgt_arrival_delay_minutes'])

    train, val, test = time_split(df)

    print("\nTraining model...")
    model = train_model(train, val)

    print("\nResults:")
    evaluate(model, train, "Train")
    evaluate(model, val, "Val")
    evaluate(model, test, "Test")

    print("\nFeature Importance:")
    for feat, imp in sorted(zip(FEATURE_COLS, model.feature_importance()), key=lambda x: -x[1]):
        print(f"  {feat}: {imp}")

    return model


if __name__ == "__main__":
    main()
