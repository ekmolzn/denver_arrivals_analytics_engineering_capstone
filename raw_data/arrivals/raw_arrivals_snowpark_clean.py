"""
Load flight arrival CSV files into Snowflake (v2 - fixed data types).

Converts data types to string formats that Snowflake can properly parse:
- flight_date: 'YYYY-MM-DD' (DATE)
- time columns: 'HH:MM:SS' (TIME)
- integer columns: preserved as float to handle NULLs
"""
import os
import pandas as pd
from snowflake.snowpark import Session
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv

# --- CONFIG ---
SCHEMA = "NZLOMKE70593"
TABLE = "RAW_ARRIVALS"
CSV_FOLDER = os.path.join(
    os.environ.get('AIRFLOW_HOME', '/Users/nathanzlomke/Documents/dataexpert/denver_arrivals_capstone'),
    'raw_data', 'arrivals', 'arrivals_csv_files'
)
load_dotenv()

# Column mapping: CSV column -> Snowflake column
COLUMN_MAP = {
    "Carrier Code": "carrier_code",
    "Date (MM/DD/YYYY)": "flight_date",
    "Flight Number": "flight_number",
    "Tail Number": "tail_number",
    "Origin Airport": "origin_airport",
    "Scheduled Arrival Time": "scheduled_arrival_time",
    "Actual Arrival Time": "actual_arrival_time",
    "Scheduled Elapsed Time (Minutes)": "scheduled_elapsed_minutes",
    "Actual Elapsed Time (Minutes)": "actual_elapsed_minutes",
    "Arrival Delay (Minutes)": "tgt_arrival_delay_minutes",
    "Wheels-on Time": "wheels_on_time",
    "Taxi-In time (Minutes)": "taxi_in_minutes",
    "Delay Carrier (Minutes)": "delay_carrier_minutes",
    "Delay Weather (Minutes)": "delay_weather_minutes",
    "Delay National Aviation System (Minutes)": "delay_nas_minutes",
    "Delay Security (Minutes)": "delay_security_minutes",
    "Delay Late Aircraft Arrival (Minutes)": "delay_late_aircraft_minutes"
}

# --- SNOWFLAKE CONNECTION ---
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

# --- READ AND CONCAT CSVs ---
print(f"Reading CSV files from {CSV_FOLDER}...")
all_dfs = []
for file in os.listdir(CSV_FOLDER):
    if file.endswith(".csv"):
        path = os.path.join(CSV_FOLDER, file)
        df = pd.read_csv(path, dtype=str)  # Read everything as string first
        all_dfs.append(df)
        print(f"  Read {file}: {len(df):,} rows")

df_all = pd.concat(all_dfs, ignore_index=True)
print(f"Total rows: {len(df_all):,}")

# --- RENAME COLUMNS ---
df_all = df_all.rename(columns=COLUMN_MAP)

# --- CONVERT DATA TYPES ---

# 1. Convert flight_date from 'M/D/YY' to 'YYYY-MM-DD' string
def parse_date(date_str):
    """Convert 'M/D/YY' or 'MM/DD/YYYY' to 'YYYY-MM-DD'."""
    if pd.isna(date_str) or date_str == '':
        return None
    try:
        dt = pd.to_datetime(date_str, format='mixed')
        return dt.strftime('%Y-%m-%d')
    except:
        return None

df_all['flight_date'] = df_all['flight_date'].apply(parse_date)

# 2. Convert time columns from 'H:MM' or 'HH:MM' to 'HH:MM:SS' string
def parse_time(time_str):
    """Convert 'H:MM' or 'HH:MM' to 'HH:MM:SS'."""
    if pd.isna(time_str) or time_str == '':
        return None
    try:
        time_str = str(time_str).strip()
        # Handle 24:00 edge case (midnight next day)
        if time_str.startswith('24:'):
            time_str = '00:' + time_str[3:]
        # Parse and format
        parts = time_str.split(':')
        if len(parts) == 2:
            hours = int(parts[0])
            minutes = int(parts[1])
            return f'{hours:02d}:{minutes:02d}:00'
        elif len(parts) == 3:
            return f'{int(parts[0]):02d}:{int(parts[1]):02d}:{int(parts[2]):02d}'
        return None
    except:
        return None

time_cols = ['scheduled_arrival_time', 'actual_arrival_time', 'wheels_on_time']
for col in time_cols:
    df_all[col] = df_all[col].apply(parse_time)

# 3. Convert integer columns to numeric (preserves NULLs as NaN)
int_cols = [
    'flight_number', 'scheduled_elapsed_minutes', 'actual_elapsed_minutes',
    'tgt_arrival_delay_minutes', 'taxi_in_minutes', 'delay_carrier_minutes',
    'delay_weather_minutes', 'delay_nas_minutes', 'delay_security_minutes',
    'delay_late_aircraft_minutes'
]
for col in int_cols:
    df_all[col] = pd.to_numeric(df_all[col], errors='coerce')

# 4. Clean string columns (trim whitespace)
string_cols = ['carrier_code', 'tail_number', 'origin_airport']
for col in string_cols:
    df_all[col] = df_all[col].str.strip()

print(f"\nSample data after conversion:")
print(df_all[['carrier_code', 'flight_date', 'scheduled_arrival_time', 'tgt_arrival_delay_minutes']].head())

# --- CREATE TABLE WITH EXPLICIT SCHEMA ---
print(f"\nCreating table {SCHEMA}.{TABLE}...")

create_table_sql = f"""
CREATE OR REPLACE TABLE {SCHEMA}.{TABLE} (
    carrier_code VARCHAR(10),
    flight_date DATE,
    flight_number INTEGER,
    tail_number VARCHAR(20),
    origin_airport VARCHAR(10),
    scheduled_arrival_time TIME,
    actual_arrival_time TIME,
    scheduled_elapsed_minutes INTEGER,
    actual_elapsed_minutes INTEGER,
    tgt_arrival_delay_minutes INTEGER,
    wheels_on_time TIME,
    taxi_in_minutes INTEGER,
    delay_carrier_minutes INTEGER,
    delay_weather_minutes INTEGER,
    delay_nas_minutes INTEGER,
    delay_security_minutes INTEGER,
    delay_late_aircraft_minutes INTEGER
)
"""
session.sql(create_table_sql).collect()

# --- WRITE DATA ---
print(f"Loading data into {SCHEMA}.{TABLE}...")

from snowflake.connector.pandas_tools import write_pandas

# Uppercase DataFrame columns to match Snowflake's unquoted identifiers
df_all.columns = df_all.columns.str.upper()

write_pandas(
    conn=session.connection,
    df=df_all,
    table_name=TABLE,
    schema=SCHEMA,
    auto_create_table=False,  # Use our explicit schema
    overwrite=False  # Table already created, just insert
)

print(f"✓ Loaded {len(df_all):,} rows into {SCHEMA}.{TABLE}")

# Verify
result = session.sql(f"SELECT COUNT(*) as cnt FROM {SCHEMA}.{TABLE}").collect()
print(f"✓ Verified: {result[0]['CNT']:,} rows in table")

session.close()
