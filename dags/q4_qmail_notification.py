from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

with DAG(
    'q4_email_notification',
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={
        'email': ['admin@example.com'],
        'email_on_failure': True, 
        'retries': 0
    }
) as dag:

    PythonOperator(
        task_id='critical_task_fails',
        python_callable=lambda: 1 / 0
    )