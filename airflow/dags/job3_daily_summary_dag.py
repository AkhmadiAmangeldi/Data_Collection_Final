from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from src.job3_analytics import generate_daily_summary

with DAG('dag3_daily_analytics', start_date=datetime(2025,12,18), schedule='@daily', catchup=False) as dag:
    PythonOperator(task_id='compute_summary', python_callable=generate_daily_summary)