from airflow import DAG
from airflow.decorators import task
from datetime import datetime

with DAG(
    'dynamic_countries_pipeline',
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    countries_list = ['France', 'Canada', 'Japan', 'Brazil', 'Germany']

    @task
    def process_country(country: str):
        print(f"Processing data independently for country: {country}")
        return f"{country}_processed"

    mapped_tasks = process_country.expand(country=countries_list)