from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from src.job1_producer import produce_crypto_data
from src.db_utils import init_db

with DAG('dag1_ingestion', start_date=datetime(2025,12,18), schedule_interval='*/5 * * * *', catchup=False) as dag:
    # init_db runs first to make sure table exists
    t0 = PythonOperator(task_id='init_db', python_callable=init_db)
    t1 = PythonOperator(task_id='api_to_kafka', python_callable=produce_crypto_data)
    t0 >> t1