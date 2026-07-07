from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import time

def start_msg():
    print('Data Pipeline Started')

def wait_ten_seconds():
    time.sleep(10)

def complete_msg():
    print('Data Pipeline Completed')

with DAG(
    'first_pipeline',
    start_date=datetime(2023, 1, 1),
    schedule='0 8 * * *',
    catchup=False
) as dag:

    task_start = PythonOperator(
        task_id='print_started',
        python_callable=start_msg
    )

    task_wait = PythonOperator(
        task_id='wait_10_seconds',
        python_callable=wait_ten_seconds
    )

    task_complete = PythonOperator(
        task_id='print_completed',
        python_callable=complete_msg
    )

    task_start >> task_wait >> task_complete
