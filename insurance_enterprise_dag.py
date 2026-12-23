from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from datetime import timedelta

# ==========================================================
# Read Airflow Variables
# ==========================================================

PROJECT_ID = Variable.get("project_id")
BUCKET = Variable.get("bucket_name")
REGION = Variable.get("region")
CLUSTER = Variable.get("cluster_name")

# ==========================================================
# Default Arguments
# ==========================================================

default_args = {
    "owner": "Srk_Bitla",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5)
}

# ==========================================================
# DAG Definition
# ==========================================================

with DAG(
    dag_id="enterprise_insurance_pipeline",
    description="Enterprise Insurance ELT Pipeline",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="0 2 * * *",
    catchup=False,
    tags=["Insurance", "Dataproc", "BigQuery", "Production"]
) as dag:

    # ======================================================
    # Start Task
    # ======================================================

    start = EmptyOperator(
        task_id="start"
    )

    # ======================================================
    # Wait for customers.csv
    # ======================================================

    wait_customers = GCSObjectExistenceSensor(
        task_id="wait_customers_file",
        bucket=BUCKET,
        object="raw/customers.csv",
        timeout=600,
        poke_interval=30
    )

    # ======================================================
    # Wait for claims.csv
    # ======================================================

    wait_claims = GCSObjectExistenceSensor(
        task_id="wait_claims_file",
        bucket=BUCKET,
        object="raw/claims.csv",
        timeout=600,
        poke_interval=30
    )

    # ======================================================
    # Wait for advanced_policy.csv
    # ======================================================

    wait_advanced_policy = GCSObjectExistenceSensor(
        task_id="wait_advanced_policy_file",
        bucket=BUCKET,
        object="raw/advanced_policy.csv",
        timeout=600,
        poke_interval=30
    )

    # ======================================================
    # End Task
    # ======================================================

    end = EmptyOperator(
        task_id="end"
    )

    # ======================================================
    # Task Dependencies
    # ======================================================

    start >> [wait_customers, wait_claims]

    [wait_customers, wait_claims] >> wait_advanced_policy

    wait_advanced_policy >> end