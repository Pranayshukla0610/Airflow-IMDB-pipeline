from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd

# File paths
INPUT_PATH = "/opt/airflow/dags/movie.csv"
OUTPUT_PATH = "/opt/airflow/dags/cleaned_movie.csv"

def extract():
    df = pd.read_csv(INPUT_PATH)
    print("Extracted rows:", len(df))

def transform():
    df = pd.read_csv(INPUT_PATH)
    
    # Cleaning
    df = df.dropna()
    df = df.drop_duplicates()
    
    # Feature example
    if "budget" in df.columns and "revenue" in df.columns:
        df["profit"] = df["revenue"] - df["budget"]
    
    df.to_csv(OUTPUT_PATH, index=False)
    print("Transformed data saved")

def load():
    df = pd.read_csv(OUTPUT_PATH)
    print("Loaded rows:", len(df))
    print(df.head())

with DAG(
    "imdb_pipeline",
    start_date=datetime(2024,1,1),
    schedule_interval=None,
    catchup=False
) as dag:

    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)

    t1 >> t2 >> t3