from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.operators.empty import EmptyOperator
from datetime import timedelta

PROJECT_ID = "gcp-elt-496405"
REGION = "us-central1"
CLUSTER_NAME = "elt-cluster"

default_args = {
    "owner": "shiva",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="insurance_elt_pipeline1",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="0 2 * * *",
    catchup=False
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    spark_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri":
            "gs://insurance-elt-bucket-srk/scripts/insurance_pyspark_job.py"
        },
    }

    run_spark_job = DataprocSubmitJobOperator(
        task_id="run_spark_job",
        job=spark_job,
        region=REGION,
        project_id=PROJECT_ID
    )

    validate_bigquery = BigQueryInsertJobOperator(
        task_id="validate_bigquery",
        configuration={
            "query": {
                "query": """
                    SELECT COUNT(*)
                    FROM insurance_dw.claims_summary
                """,
                "useLegacySql": False,
            }
        },
        location="US"
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> run_spark_job >> validate_bigquery >> end