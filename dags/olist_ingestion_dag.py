from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "retries": 2,
}

with DAG(
    dag_id="olist_ingestion",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:
    load_to_postgres = BashOperator(
        task_id="load_to_postgres",
        bash_command="cd /opt/airflow && python scripts/load_to_postgres.py",
    )

    fetch_exchange_rates = BashOperator(
        task_id="fetch_exchange_rates",
        bash_command="cd /opt/airflow && python scripts/fetch_exchange_rates.py",
    )

    generate_stream = BashOperator(
        task_id="generate_stream",
        bash_command="cd /opt/airflow && python scripts/generate_stream.py",
    )

    clean_with_spark = BashOperator(
        task_id="clean_with_spark",
        bash_command="cd /opt/airflow && python spark/clean_data.py",
    )

    [load_to_postgres, fetch_exchange_rates] >> generate_stream
    [load_to_postgres, fetch_exchange_rates] >> clean_with_spark
