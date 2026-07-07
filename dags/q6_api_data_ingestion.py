from datetime import datetime
import json
import sqlite3
import urllib.request
from airflow import DAG
from airflow.operators.python import PythonOperator

def weather_api_etl_process():
  
    url = "https://api.open-meteo.com/v1/forecast?latitude=52.52&longitude=13.40&current_weather=true"
    
    with urllib.request.urlopen(url) as response:
        raw_json = response.read().decode('utf-8')
    
    data = json.loads(raw_json)
    current_weather = data.get('current_weather', {})
    
    conn = sqlite3.connect('/opt/airflow/berlin_weather_data.db')
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_reports (
            timestamp TEXT,
            temperature REAL,
            windspeed REAL,
            weathercode INTEGER
        )
    """)
    
    timestamp = current_weather.get('time', 'UNKNOWN')
    temperature = current_weather.get('temperature', 0.0)
    windspeed = current_weather.get('windspeed', 0.0)
    weathercode = current_weather.get('weathercode', 0)
    
    cursor.execute(
        "INSERT INTO weather_reports VALUES (?, ?, ?, ?)", 
        (timestamp, temperature, windspeed, weathercode)
    )
        
    conn.commit()
    conn.close()
    print(f"Successfully processed Berlin weather data: {temperature}°C at {timestamp}")

with DAG(
    'q6_weather_api_ingestion',
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:

    PythonOperator(
        task_id='weather_api_ingestion_and_load',
        python_callable=weather_api_etl_process
    )