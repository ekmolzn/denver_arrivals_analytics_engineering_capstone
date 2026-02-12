import os
import pandas as pd
import requests
from snowflake.snowpark import Session
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv

# --- CONFIG ---
SCHEMA = "NZLOMKE70593"
TABLE = "raw_weather"
load_dotenv()

# --- FETCH WEATHER DATA FROM OPEN-METEO ---
print("Fetching weather data from Open-Meteo API...")
url = "https://archive-api.open-meteo.com/v1/archive"
params = {
    "latitude": 39.8561,  # Denver Airport
    "longitude": -104.6737,
    "start_date": "2023-01-01",
    "end_date": "2025-12-31",
    "hourly": "temperature_2m,precipitation,windspeed_10m,snowfall",
    "timezone": "America/Denver"
}

response = requests.get(url, params=params)
data = response.json()

# Convert to DataFrame
df_weather = pd.DataFrame(data['hourly'])
df_weather['time'] = pd.to_datetime(df_weather['time'])

# Rename columns
df_weather = df_weather.rename(columns={
    'time': 'weather_timestamp',
    'temperature_2m': 'temperature_celsius',
    'precipitation': 'precipitation_mm',
    'windspeed_10m': 'wind_speed_kmh',
    'snowfall': 'snowfall_cm'
})

print(f"Fetched {len(df_weather):,} weather records")

# --- SNOWFLAKE CONNECTION ---
print("Connecting to Snowflake...")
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
    "schema": SCHEMA
}

session = Session.builder.configs(connection_parameters).create()

# --- WRITE TO SNOWFLAKE ---
print(f"Loading data into {SCHEMA}.{TABLE}...")

# Uppercase columns to match Snowflake unquoted identifier convention
df_weather.columns = df_weather.columns.str.upper()

session.create_dataframe(df_weather).write.mode("overwrite").save_as_table(f"{SCHEMA}.{TABLE}")

print(f"✓ Successfully loaded {len(df_weather):,} rows into {SCHEMA}.{TABLE}")

session.close()