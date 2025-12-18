from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from src.job2_cleaner import clean_and_store

with DAG('dag2_hourly_cleaning', start_date=datetime(2025,12,18), schedule='@hourly', catchup=False) as dag:
    PythonOperator(task_id='kafka_to_sqlite', python_callable=clean_and_store)