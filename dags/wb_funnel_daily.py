from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from etl.wb_funnel_etl import run_funnel_etl

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="wb_funnel_daily",
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 8 * * *",
    catchup=False,
    default_args=default_args,
    tags=["wildberries", "funnel"]
) as dag:
    
    funnel_task = PythonOperator(
        task_id="calculate_daily_funnel",
        python_callable=run_funnel_etl
    )
