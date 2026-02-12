"""
Denver Arrivals Capstone DAG

Pipeline:
1. Load flight CSV data (Snowpark)
2. Load weather data for matching date range (Open-Meteo API → Snowpark)
3. Run dbt models (BashOperator - seeds → staging → dims → facts)
4. Train ML model (saves to ml_model/trained_flight_delay_model.txt)
5. Score flights and load predictions to Snowflake
"""

import os
from pathlib import Path
from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()
airflow_home = os.environ['AIRFLOW_HOME']

PATH_TO_DBT_PROJECT = Path(f'{airflow_home}/dbt_project')
PATH_TO_RSA_KEY = os.path.join(airflow_home, 'rsa_key.p8')

# Environment variables for dbt
dbt_env = {
    **os.environ,
    'SNOWFLAKE_PRIVATE_KEY_PATH': PATH_TO_RSA_KEY,
    'PRIVATE_KEY_PATH': PATH_TO_RSA_KEY,
}

default_args = {
    "owner": "Nathan Zlomke",
    "retries": 0,
    "execution_timeout": timedelta(hours=1),
}


def run_flight_loader():
    """Load flight CSV data into Snowflake."""
    import subprocess
    import sys

    script_path = os.path.join(airflow_home, 'raw_data', 'arrivals', 'raw_arrivals_snowpark_clean.py')
    env = {
        **os.environ,
        'SNOWFLAKE_PRIVATE_KEY_PATH': PATH_TO_RSA_KEY,
        'AIRFLOW_HOME': airflow_home,
    }
    result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, env=env)

    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"Flight loader failed: {result.stderr}")


def run_weather_loader():
    """Load weather data for the date range in raw_arrivals."""
    import subprocess
    import sys

    script_path = os.path.join(airflow_home, 'raw_data', 'weather', 'raw_weather_snowpark.py')
    env = {
        **os.environ,
        'SNOWFLAKE_PRIVATE_KEY_PATH': PATH_TO_RSA_KEY,
        'AIRFLOW_HOME': airflow_home,
    }
    result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, env=env)

    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"Weather loader failed: {result.stderr}")


def run_ml_training():
    """Train ML model and save to ml_model folder."""
    import subprocess
    import sys

    script_path = os.path.join(airflow_home, 'ml_model', 'TRAIN_arrival_delay_weather_model_binary.py')
    env = {
        **os.environ,
        'SNOWFLAKE_PRIVATE_KEY_PATH': PATH_TO_RSA_KEY,
        'AIRFLOW_HOME': airflow_home,
    }
    result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, env=env)

    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"ML training failed: {result.stderr}")


def run_ml_scoring():
    """Score flights with trained model and load predictions to Snowflake."""
    import subprocess
    import sys

    script_path = os.path.join(airflow_home, 'ml_model', 'SCORE_arrival_delay_weather_model_binary.py')
    env = {
        **os.environ,
        'SNOWFLAKE_PRIVATE_KEY_PATH': PATH_TO_RSA_KEY,
        'AIRFLOW_HOME': airflow_home,
    }
    result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, env=env)

    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"ML scoring failed: {result.stderr}")


@dag(
    dag_id="denver_arrivals_weather_train_score_dag",
    description="Denver Arrivals: Load flights, weather, transform with dbt, train & score ML model",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger
    catchup=False,
    default_args=default_args,
    tags=["capstone", "denver_arrivals"],
)
def denver_arrivals_dag():

    load_flights = PythonOperator(
        task_id='load_flight_data',
        python_callable=run_flight_loader,
    )

    load_weather = PythonOperator(
        task_id='load_weather_data',
        python_callable=run_weather_loader,
    )

    # dbt seeds
    dbt_seed_carriers = BashOperator(
        task_id='dbt_seed_carriers',
        bash_command='dbt run -s carrier_names',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )
    
    dbt_seed_holidays = BashOperator(
        task_id='dbt_seed_holidays',
        bash_command='dbt run -s holiday_dates',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )

    # dbt staging
    dbt_stg_arrivals = BashOperator(
        task_id='dbt_stg_arrivals',
        bash_command='dbt run -s stg_arrivals',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )
    
    dbt_stg_weather = BashOperator(
        task_id='dbt_stg_weather',
        bash_command='dbt run -s stg_weather',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )

    # dbt dimensions
    dbt_dim_date = BashOperator(
        task_id='dbt_dim_date',
        bash_command='dbt run -s dim_date',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )
    
    dbt_dim_flight = BashOperator(
        task_id='dbt_dim_flight',
        bash_command='dbt run -s dim_flight_info',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )

    # dbt fact
    dbt_fact_arrivals = BashOperator(
        task_id='dbt_fact_arrivals',
        bash_command='dbt run -s fact_arrivals',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )

    train_ml_model = PythonOperator(
        task_id='train_ml_model',
        python_callable=run_ml_training,
    )

    score_ml_model = PythonOperator(
        task_id='score_ml_model',
        python_callable=run_ml_scoring,
    )

    # Pipeline dependencies -- CHAIN ERROR
    #load_flights >> load_weather >> [dbt_seed_carriers, dbt_seed_holidays]
    #[dbt_seed_carriers, dbt_seed_holidays] >> [dbt_stg_arrivals, dbt_stg_weather]
    #[dbt_stg_arrivals, dbt_stg_weather] >> [dbt_dim_date, dbt_dim_flight]
    #[dbt_dim_date, dbt_dim_flight] >> dbt_fact_arrivals
    #dbt_fact_arrivals >> train_ml_model >> score_ml_model

    # Pipeline dependencies
    load_flights >> load_weather
    load_weather >> dbt_seed_carriers
    load_weather >> dbt_seed_holidays

    dbt_seed_carriers >> dbt_stg_arrivals
    dbt_seed_carriers >> dbt_stg_weather
    dbt_seed_holidays >> dbt_stg_arrivals
    dbt_seed_holidays >> dbt_stg_weather

    dbt_stg_arrivals >> dbt_dim_date
    dbt_stg_arrivals >> dbt_dim_flight
    dbt_stg_weather >> dbt_dim_date
    dbt_stg_weather >> dbt_dim_flight

    dbt_dim_date >> dbt_fact_arrivals
    dbt_dim_flight >> dbt_fact_arrivals
    dbt_fact_arrivals >> train_ml_model >> score_ml_model


denver_arrivals_dag()