"""
Denver Arrivals Capstone DAG

Pipeline:
1. Load flight CSV data (Snowpark)
2. Load weather data for matching date range (Open-Meteo API → Snowpark)
3. Run dbt build
4. Run ML model
"""

import os
from airflow.decorators import dag
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()
airflow_home = os.environ['AIRFLOW_HOME']

PATH_TO_DBT_PROJECT = f'{airflow_home}/dbt_project'
PATH_TO_DBT_VENV = f'{airflow_home}/dbt_venv/bin/dbt'
PATH_TO_RSA_KEY = os.path.join(airflow_home, 'rsa_key.p8')
dbt_env = {**os.environ, 'PRIVATE_KEY_PATH': PATH_TO_RSA_KEY}

default_args = {
    "owner": "Nathan Zlomke",
    "retries": 0,
    "execution_timeout": timedelta(hours=1),
}


def run_flight_loader():
    """Load flight CSV data into Snowflake."""
    import subprocess
    import sys

    script_path = os.path.join(airflow_home, 'raw_data', 'raw_arrivals_snowpark.py')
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


def run_ml_model():
    """Train and evaluate ML model."""
    import subprocess
    import sys

    script_path = os.path.join(airflow_home, 'ml_model', 'arrival_delay_weather_model.py')
    env = {
        **os.environ,
        'SNOWFLAKE_PRIVATE_KEY_PATH': PATH_TO_RSA_KEY,
        'AIRFLOW_HOME': airflow_home,
    }
    result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, env=env)

    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"ML model failed: {result.stderr}")


@dag(
    dag_id="denver_arrivals_weather_ml_dag",
    description="Denver Arrivals: Load flights, weather, transform with dbt, train ML model",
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

    dbt_build = BashOperator(
        task_id='dbt_build',
        bash_command=f'{PATH_TO_DBT_VENV} build',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )

    train_ml_model = PythonOperator(
        task_id='train_ml_model',
        python_callable=run_ml_model,
    )

    # Pipeline: flights >> weather >> dbt >> ML
    load_flights >> load_weather >> dbt_build >> train_ml_model


denver_arrivals_dag()
