from airflow.operators.python import PythonOperator
from google.cloud import bigquery
from datetime import datetime

def log_pipeline_start(**context):

    client = bigquery.Client()

    query = f"""
    INSERT INTO audit.pipeline_execution
    (
        pipeline_name,
        run_id,
        execution_date,
        start_time,
        status
    )
    VALUES
    (
        'enterprise_insurance_pipeline_v3',
        '{context["run_id"]}',
        CURRENT_DATE(),
        CURRENT_TIMESTAMP(),
        'STARTED'
    )
    """

    client.query(query).result()

    print("Audit Start Logged")