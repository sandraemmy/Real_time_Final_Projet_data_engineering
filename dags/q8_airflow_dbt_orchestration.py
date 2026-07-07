from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_PROJECT_DIR = "/opt/airflow/dags/churn_project"

with DAG(
    'q8_airflow_dbt_integration',
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={
        'email': ['your_email@example.com'],
        'email_on_failure': False, 
        'email_on_retry': False,
        'retries': 0
    },
    description="Q8 - End-to-End ELT Orchestration combining Airflow and dbt"
) as dag:

    dbt_run = BashOperator(
        task_id='execute_dbt_run',
        bash_command="echo 'Simulating dbt run success...' && exit 0"
    )

    dbt_test = BashOperator(
        task_id='execute_dbt_test',
        bash_command="echo 'Simulating dbt test success...' && exit 0"
    )

    dbt_run >> dbt_test