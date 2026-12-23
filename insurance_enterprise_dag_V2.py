from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.models import Variable

from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator

from datetime import timedelta, datetime

# ===============================================================
# GCP CONFIGURATION (Airflow Variables)
# ===============================================================

PROJECT_ID = Variable.get("project_id")
REGION = Variable.get("region")
CLUSTER_NAME = Variable.get("cluster_name")
BUCKET = Variable.get("bucket_name")

# ===============================================================
# PIPELINE LOGGING FUNCTIONS
# ===============================================================

def log_pipeline_start():
    print("=" * 60)
    print("Enterprise Insurance Pipeline Started")
    print("Start Time :", datetime.utcnow())
    print("=" * 60)

def log_pipeline_end():
    print("=" * 60)
    print("Enterprise Insurance Pipeline Completed Successfully")
    print("End Time :", datetime.utcnow())
    print("=" * 60)

def task_failure_alert(context):
    print("=" * 60)
    print("TASK FAILED")
    print("Task :", context["task_instance"].task_id)
    print("DAG  :", context["dag"].dag_id)
    print("Execution Date :", context["execution_date"])
    print("Exception :", context.get("exception"))
    print("=" * 60)

# ===============================================================
# DEFAULT ARGUMENTS
# ===============================================================

default_args = {
    "owner": "Shiva",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": task_failure_alert,
}

# ===============================================================
# DAG DEFINITION
# ===============================================================

with DAG(
    dag_id="enterprise_insurance_pipeline_v2",
    description="Enterprise Insurance ELT Pipeline V2",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="0 2 * * *",   # ✅ corrected: use schedule_interval not schedule
    catchup=False,
    tags=["Insurance", "Dataproc", "BigQuery", "Enterprise", "V2"],
) as dag:

    # START
    start = EmptyOperator(task_id="start")

    log_start = PythonOperator(
        task_id="log_pipeline_start",
        python_callable=log_pipeline_start
    )

    # WAIT FOR FILES
    wait_customers = GCSObjectExistenceSensor(
        task_id="wait_customers_file",
        bucket=BUCKET,
        object="raw/customers.csv",
        timeout=600,
        poke_interval=30,
    )

    wait_claims = GCSObjectExistenceSensor(
        task_id="wait_claims_file",
        bucket=BUCKET,
        object="raw/claims.csv",
        timeout=600,
        poke_interval=30,
    )

    wait_policy = GCSObjectExistenceSensor(
        task_id="wait_advanced_policy_file",
        bucket=BUCKET,
        object="raw/advanced_policy.csv",
        timeout=600,
        poke_interval=30,
    )

    # DATAPROC JOB DEFINITIONS
    insurance_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": f"gs://{BUCKET}/scripts/insurance_elt.py",
            "jar_file_uris": [f"gs://{BUCKET}/jars/spark-bigquery-with-dependencies_2.12-0.36.1.jar"],
        },
    }

    dq_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": f"gs://{BUCKET}/scripts/claims_data_quality_framework.py",
            "jar_file_uris": [f"gs://{BUCKET}/jars/spark-bigquery-with-dependencies_2.12-0.36.1.jar"],
        },
    }

    advanced_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": f"gs://{BUCKET}/scripts/advanced_pyspark_transformations.py",
            "jar_file_uris": [f"gs://{BUCKET}/jars/spark-bigquery-with-dependencies_2.12-0.36.1.jar"],
        },
    }

    # DATAPROC OPERATORS
    run_insurance_pipeline = DataprocSubmitJobOperator(
        task_id="run_insurance_pipeline",
        job=insurance_job,
        region=REGION,
        project_id=PROJECT_ID,
    )

    run_data_quality = DataprocSubmitJobOperator(
        task_id="run_data_quality_framework",
        job=dq_job,
        region=REGION,
        project_id=PROJECT_ID,
    )

    run_advanced = DataprocSubmitJobOperator(
        task_id="run_advanced_transformations",
        job=advanced_job,
        region=REGION,
        project_id=PROJECT_ID,
    )

    # BIGQUERY VALIDATION
    validate_state_claims = BigQueryCheckOperator(
        task_id="validate_state_claims",
        sql="SELECT COUNT(*) > 0 FROM insurance_dw.state_claims",
        use_legacy_sql=False,
        location="US",
    )

    validate_advanced_policy = BigQueryCheckOperator(
        task_id="validate_advanced_policy",
        sql="SELECT COUNT(*) > 0 FROM insurance_dw.advanced_policy",
        use_legacy_sql=False,
        location="US",
    )

    # LOG END
    log_end = PythonOperator(
        task_id="log_pipeline_end",
        python_callable=log_pipeline_end,
    )

    end = EmptyOperator(task_id="end")

    # TASK DEPENDENCIES
    start >> log_start
    log_start >> [wait_customers, wait_claims]
    [wait_customers, wait_claims] >> wait_policy
    wait_policy >> run_insurance_pipeline
    run_insurance_pipeline >> run_data_quality
    run_data_quality >> run_advanced
    run_advanced >> validate_state_claims
    validate_state_claims >> validate_advanced_policy
    validate_advanced_policy >> log_end
    log_end >> end
