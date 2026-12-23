
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'shiva',
    'retries': 3,
    'retry_delay': timedelta(minutes=5)
}

def extract():
    print("Extracting files from GCS")
xx
def transform():
    print("Running PySpark Dataproc Job")

def load():
    print("Loading into BigQuery")

with DAG(
    dag_id='insurance_elt_pipeline2',
    default_args=default_args,
    start_date=datetime(2026,1,1),
    schedule_interval='0 2 * * *',
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load
    )

    extract_task >> transform_task >> load_task
