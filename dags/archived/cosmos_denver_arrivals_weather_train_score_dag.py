"""
Denver Arrivals Capstone DAG

Pipeline:
1. Load flight CSV data (Snowpark)
2. Load weather data for matching date range (Open-Meteo API → Snowpark)
3. Run dbt models (via Cosmos - seeds → staging → marts → facts)
4. Train ML model (saves to ml_model/trained_flight_delay_model.txt)
5. Score flights and load predictions to Snowflake
"""

import os
from pathlib import Path
from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from dotenv import load_dotenv
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig

load_dotenv()
airflow_home = os.environ['AIRFLOW_HOME']

PATH_TO_DBT_PROJECT = Path(f'{airflow_home}/dbt_project')
PATH_TO_RSA_KEY = os.path.join(airflow_home, 'rsa_key.p8')

# Environment variables for dbt (Cosmos passes these to dbt)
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
    dag_id="cosmos_denver_arrivals_weather_train_score_dag",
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

    # Cosmos DbtTaskGroup - creates individual tasks for each dbt model
    # Automatically handles dependencies: seeds → staging → marts → facts
    dbt_transform = DbtTaskGroup(
        group_id='dbt_transform',
        project_config=ProjectConfig(
            dbt_project_path=PATH_TO_DBT_PROJECT,
        ),
        profile_config=ProfileConfig(
            profile_name='my-snowflake-db',
            target_name='dev',
            profiles_yml_filepath=PATH_TO_DBT_PROJECT / 'profiles.yml',
        ),
        operator_args={
            'env': dbt_env,
        },
    )

    train_ml_model = PythonOperator(
        task_id='train_ml_model',
        python_callable=run_ml_training,
    )

    score_ml_model = PythonOperator(
        task_id='score_ml_model',
        python_callable=run_ml_scoring,
    )

    # Pipeline: flights >> weather >> dbt (seeds→staging→marts→facts) >> train >> score
    load_flights >> load_weather >> dbt_transform >> train_ml_model >> score_ml_model


denver_arrivals_dag()
