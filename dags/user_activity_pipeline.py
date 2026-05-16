from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

PROJECT_DIR = "/home/ashish/user-activity-analytics-platform"

default_args = {
    "owner": "ashish",
}


with DAG(
    dag_id="user_activity_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 5, 16),
    schedule="@daily",
    catchup=False,
    tags=["data-engineering"],
) as dag:

    generate_events = BashOperator(
        task_id="generate_events",
        bash_command=f"""
        cd {PROJECT_DIR} &&
        source venv/bin/activate &&
        python src/generator/generate_events.py
        """
    )

    bronze_etl = BashOperator(
        task_id="bronze_etl",
        bash_command=f"""
        cd {PROJECT_DIR} &&
        source venv/bin/activate &&
        python src/etl/raw_to_bronze.py
        """
    )

    silver_etl = BashOperator(
        task_id="silver_etl",
        bash_command=f"""
        cd {PROJECT_DIR} &&
        source venv/bin/activate &&
        python src/etl/bronze_to_silver.py
        """
    )

    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=f"""
        cd {PROJECT_DIR} &&
        source venv/bin/activate &&
        python src/load/load_to_postgres.py
        """
    )

    (
        generate_events
        >> bronze_etl
        >> silver_etl
        >> load_postgres
    )