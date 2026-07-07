from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator 
from datetime import datetime

def check_day_and_branch():
    current_day = datetime.now().strftime('%A')
    
    if current_day == 'Monday':
        return 'full_load_task'
    else:
        return 'incremental_load_task'
    
with DAG(
    dag_id='q3_branching_workflow',
    start_date=datetime(2026, 1, 1 ),
    catchup=False,
) as dag:
    
    branching= BranchPythonOperator(
        task_id= 'check_day_task',
        python_callable= check_day_and_branch
    )
    
    full_load= EmptyOperator(
        task_id= 'full_load_task'
    )
    
    incremental_load = EmptyOperator(
        task_id = 'incremental_load_task'
    )
    
    merge = EmptyOperator(
        task_id ='final_merge_task',
        trigger_rule = 'none_failed_min_one_success'
    )
    
    branching >> [full_load, incremental_load]
    full_load >> merge
    incremental_load >> merge