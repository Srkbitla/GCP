from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator
from datetime import timedelta

# ==========================================================
# GCP Configuration
# ==========================================================

PROJECT_ID = "gcp-elt-496405"
REGION = "asia-south1"
CLUSTER_NAME = "genius-cluster"      # Replace if different
BUCKET = "insurance-elt-bucket-srk"

# ==========================================================
# Default Arguments
# ==========================================================

default_args = {
    "owner": "Shiva",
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
    schedule="0 2 * * *",          # Airflow 2.5+
    catchup=False,
    tags=["Insurance", "Dataproc", "BigQuery", "Production"]
) as dag:

    # ======================================================
    # START
    # ======================================================

    start = EmptyOperator(
        task_id="start"
    )

    # ======================================================
    # WAIT FOR SOURCE FILES
    # ======================================================

    wait_customers = GCSObjectExistenceSensor(
        task_id="wait_customers_file",
        bucket=BUCKET,
        object="raw/customers.csv",
        timeout=600,
        poke_interval=30
    )

    wait_claims = GCSObjectExistenceSensor(
        task_id="wait_claims_file",
        bucket=BUCKET,
        object="raw/claims.csv",
        timeout=600,
        poke_interval=30
    )

    wait_advanced_policy = GCSObjectExistenceSensor(
        task_id="wait_advanced_policy_file",
        bucket=BUCKET,
        object="raw/advanced_policy.csv",
        timeout=600,
        poke_interval=30
    )

    # ======================================================
    # DATAPROC JOB DEFINITIONS
    # ======================================================

    insurance_job = {
        "reference": {
            "project_id": PROJECT_ID
        },
        "placement": {
            "cluster_name": CLUSTER_NAME
        },
        "pyspark_job": {
            "main_python_file_uri":
                f"gs://{BUCKET}/scripts/insurance_elt.py"
        }
    }

    dq_job = {
        "reference": {
            "project_id": PROJECT_ID
        },
        "placement": {
            "cluster_name": CLUSTER_NAME
        },
        "pyspark_job": {
            "main_python_file_uri":
                f"gs://{BUCKET}/scripts/claims_data_quality_framework.py"
        }
    }

    advanced_job = {
        "reference": {
            "project_id": PROJECT_ID
        },
        "placement": {
            "cluster_name": CLUSTER_NAME
        },
        "pyspark_job": {
            "main_python_file_uri":
                f"gs://{BUCKET}/scripts/advanced_pyspark_transformations.py"
        }
    }

    # ======================================================
    # RUN DATAPROC JOBS
    # ======================================================

    run_insurance_pipeline = DataprocSubmitJobOperator(
        task_id="run_insurance_pipeline",
        job=insurance_job,
        region=REGION,
        project_id=PROJECT_ID
    )

    run_data_quality = DataprocSubmitJobOperator(
        task_id="run_data_quality_framework",
        job=dq_job,
        region=REGION,
        project_id=PROJECT_ID
    )

    run_advanced_transformations = DataprocSubmitJobOperator(
        task_id="run_advanced_transformations",
        job=advanced_job,
        region=REGION,
        project_id=PROJECT_ID
    )

    # ======================================================
    # BIGQUERY VALIDATION
    # ======================================================

    validate_state_claims = BigQueryCheckOperator(
        task_id="validate_state_claims",
        sql="""
            SELECT COUNT(*) > 0
            FROM insurance_dw.state_claims
        """,
        use_legacy_sql=False,
        location="US"
    )

    validate_advanced_policy = BigQueryCheckOperator(
        task_id="validate_advanced_policy",
        sql="""
            SELECT COUNT(*) > 0
            FROM insurance_dw.advanced_policy
        """,
        use_legacy_sql=False,
        location="US"
    )

    # ======================================================
    # END
    # ======================================================

    end = EmptyOperator(
        task_id="end"
    )

    # ======================================================
    # TASK DEPENDENCIES
    # ======================================================

    start >> [wait_customers, wait_claims]

    [wait_customers, wait_claims] >> wait_advanced_policy

    wait_advanced_policy >> run_insurance_pipeline

    run_insurance_pipeline >> run_data_quality

    run_data_quality >> run_advanced_transformations

    run_advanced_transformations >> validate_state_claims

    validate_state_claims >> validate_advanced_policy

    validate_advanced_policy >> end