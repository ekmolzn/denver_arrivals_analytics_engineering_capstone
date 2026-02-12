"""
Score flights and load predictions to Snowflake
"""
import os
import pandas as pd
import lightgbm as lgb
from snowflake.snowpark import Session
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv

# Same feature list as training
FEATURE_COLS = [
    'hour_of_day', 'day_of_week', 'month', 'is_weekend', 'is_holiday',
    'is_redeye', 'is_peak_hour', 'scheduled_elapsed_minutes', 
    'carrier_code', 'origin_airport', 'temperature_celsius',
    'precipitation_mm', 'wind_speed_kmh', 'snowfall_cm',
    'has_precipitation', 'has_snow', 'is_cold', 'is_windy',
]


def get_snowflake_session():
    """Create Snowflake session."""
    load_dotenv()
    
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
    
    return Session.builder.configs(connection_parameters).create()


def engineer_features(df):
    """Add derived features (same as training)."""
    df = df.copy()
    
    df['hour_of_day'] = df['scheduled_arrival_time'].dt.hour
    df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)
    df['is_redeye'] = df['hour_of_day'].apply(lambda x: 1 if x >= 22 or x < 6 else 0)
    df['is_peak_hour'] = df['hour_of_day'].apply(lambda x: 1 if 16 <= x <= 20 else 0)
    
    df['carrier_code'] = df['carrier_code'].astype('category')
    df['origin_airport'] = df['origin_airport'].astype('category')
    
    df['has_precipitation'] = (df['precipitation_mm'] > 0).astype(int)
    df['has_snow'] = (df['snowfall_cm'] > 0).astype(int)
    df['is_cold'] = (df['temperature_celsius'] < 0).astype(int)
    df['is_windy'] = (df['wind_speed_kmh'] > 30).astype(int)
    
    weather_cols = ['temperature_celsius', 'precipitation_mm', 'wind_speed_kmh', 'snowfall_cm']
    df[weather_cols] = df[weather_cols].fillna(0)
    
    return df


def main():
    print("Loading trained model...")
    # Local Path
    #model_path = '/Users/nathanzlomke/Documents/dataexpert/denver_arrivals_capstone/ml_model/trained_flight_delay_model.txt'
    
    # Airflow Path
    airflow_home = os.environ.get('AIRFLOW_HOME', os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    model_path = os.path.join(airflow_home, 'ml_model', 'trained_flight_delay_model.txt')
    model = lgb.Booster(model_file=model_path)
    
    print("Connecting to Snowflake...")
    session = get_snowflake_session()
    
    print("Loading flight data to score...")
    query = """
    SELECT
        f.arrival_id,
        f.scheduled_arrival_time,
        f.scheduled_elapsed_minutes,
        f.temperature_celsius,
        f.precipitation_mm,
        f.wind_speed_kmh,
        f.snowfall_cm,
        f.is_late as actual_late,
        d.date_key as flight_date,
        d.month,
        d.day_of_week,
        d.is_holiday,
        fi.carrier_code,
        fi.carrier_name,
        fi.origin_airport
    FROM fact_arrivals f
    JOIN dim_date d ON f.date_key = d.date_key
    JOIN dim_flight_info fi ON f.flight_info_key = fi.flight_info_key
    """
    
    df = session.sql(query).to_pandas()
    df.columns = df.columns.str.lower()
    
    if len(df) == 0:
        print("No flights to score. Exiting.")
        session.close()
        return
    
    print(f"Loaded {len(df):,} flights to score")
    
    # Process dates/times
    df['flight_date'] = pd.to_datetime(df['flight_date'])
    df['scheduled_arrival_time'] = pd.to_datetime(
        df['flight_date'].astype(str) + ' ' + df['scheduled_arrival_time'].astype(str)
    )
    
    # Engineer features
    df = engineer_features(df)
    
    # Generate predictions
    print("Generating predictions...")
    X = df[FEATURE_COLS]
    df['delay_probability'] = model.predict(X)
    df['predicted_late'] = (df['delay_probability'] >= 0.3).astype(int)
    
    # Prepare output
    predictions = df[[
        'arrival_id',
        'scheduled_arrival_time',
        'carrier_code',
        'carrier_name',
        'origin_airport',
        'delay_probability',
        'predicted_late',
        'actual_late'
    ]].copy()
    
    predictions['prediction_timestamp'] = pd.Timestamp.now()
    predictions['model_version'] = 'v1.0'
    
    # Convert datetime columns to strings BEFORE writing
    predictions['scheduled_arrival_time'] = predictions['scheduled_arrival_time'].dt.strftime('%Y-%m-%d %H:%M:%S')
    predictions['prediction_timestamp'] = predictions['prediction_timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')

    # Uppercase columns for Snowflake
    predictions.columns = predictions.columns.str.upper()
    
    # Write to Snowflake
    print(f"Writing {len(predictions):,} predictions to Snowflake...")
    from snowflake.connector.pandas_tools import write_pandas
    
    write_pandas(
        conn=session.connection,
        df=predictions,
        table_name='ML_PREDICTIONS',
        schema='NZLOMKE70593',
        auto_create_table=True,
        overwrite=False
    )
    
    print(f"✓ Successfully wrote {len(predictions):,} predictions")
    
    # Summary stats
    late_pct = (predictions['PREDICTED_LATE'] == 1).mean() * 100
    print(f"  - {late_pct:.1f}% of flights predicted to be late")
    
    session.close()


if __name__ == "__main__":
    main()