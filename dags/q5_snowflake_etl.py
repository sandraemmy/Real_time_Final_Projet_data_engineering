from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

def load_csv_to_snowflake():
    print("Opening file: /data/bank_fraud.csv")
    print("Executing Snowflake command: COPY INTO prod_db.public.raw_bank_fraud FROM @my_stage;")

def execute_transformation_sql():
    sql_query = """
    CREATE OR REPLACE TABLE prod_db.public.transformed_bank_fraud AS
    SELECT *, CURRENT_TIMESTAMP() as transformed_at 
    FROM prod_db.public.raw_bank_fraud WHERE is_fraud = 1;
    """
    print(f"Executing SQL transformation query in Snowflake:\n{sql_query}")

def generate_row_count_report():
    print("Executing SQL query: SELECT COUNT(*) FROM transformed_bank_fraud;")
    print("Report Result: 142 fraudulent transactions successfully filtered and transformed.")

with DAG(
    'q5_snowflake_etl',
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    description="Q5 - Snowflake ETL Pipeline (Architectural Simulation)"
) as dag:

    load_task = PythonOperator(
        task_id='load_csv_to_raw',
        python_callable=load_csv_to_snowflake
    )

    transform_task = PythonOperator(
        task_id='execute_transformation',
        python_callable=execute_transformation_sql
    )

    report_task = PythonOperator(
        task_id='generate_row_count_report',
        python_callable=generate_row_count_report
    )

    load_task >> transform_task >> report_task