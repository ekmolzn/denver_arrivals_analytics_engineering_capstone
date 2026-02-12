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

def run_snowpark_loader():
    """Run the existing Snowpark script as a subprocess."""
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
        raise Exception(f"Snowpark script failed: {result.stderr}")

@dag(
    dag_id="denver_arrivals_dag",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["capstone", "denver_arrivals"],
)
def denver_arrivals_dag():
    load_raw_arrivals = PythonOperator(
        task_id='load_raw_arrivals',
        python_callable=run_snowpark_loader,
    )

    dbt_build = BashOperator(
        task_id='dbt_build',
        bash_command=f'{PATH_TO_DBT_VENV} build',
        cwd=PATH_TO_DBT_PROJECT,
        env=dbt_env,
    )

    load_raw_arrivals >> dbt_build

denver_arrivals_dag()