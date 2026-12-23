"""
===============================================================
Enterprise Insurance Pipeline V3
===============================================================

Author  : Shiva
Version : V3
Purpose : Enterprise ELT Pipeline using

- Cloud Composer
- Dataproc
- BigQuery
- Cloud Storage
- XCom
- BranchPythonOperator
- Audit Logging
- Trigger Rules
- Notifications

===============================================================
"""

# ============================================================
# IMPORTS
# ============================================================

from airflow import DAG
from airflow.models import Variable
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule

from airflow.operators.empty import EmptyOperator
from airflow.operators.python import (
    PythonOperator,
    BranchPythonOperator
)

from airflow.providers.google.cloud.sensors.gcs import (
    GCSObjectExistenceSensor
)

from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator
)

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator
)

from google.cloud import storage
from google.cloud import bigquery

from datetime import datetime, timedelta

# ============================================================
# AIRFLOW VARIABLES
# ============================================================

PROJECT_ID = Variable.get("project_id")
REGION = Variable.get("region")
CLUSTER_NAME = Variable.get("cluster_name")
BUCKET = Variable.get("bucket_name")

# ============================================================
# LOGGING FUNCTIONS
# ============================================================

def log_pipeline_start(**context):

    print("=" * 70)
    print("Enterprise Insurance Pipeline Started")
    print("Run ID :", context["run_id"])
    print("Execution Date :", context["execution_date"])
    print("Start Time :", datetime.utcnow())
    print("=" * 70)


def log_pipeline_end(**context):

    print("=" * 70)
    print("Pipeline Completed")
    print("Run ID :", context["run_id"])
    print("End Time :", datetime.utcnow())
    print("=" * 70)

# ============================================================
# FAILURE CALLBACK
# ============================================================

def task_failure_alert(context):

    print("=" * 70)
    print("PIPELINE FAILED")

    print("Task :",
          context["task_instance"].task_id)

    print("DAG :",
          context["dag"].dag_id)

    print("Exception :",
          context.get("exception"))

    print("=" * 70)

# ============================================================
# AUDIT START
# ============================================================

def audit_pipeline_start(**context):

    client = bigquery.Client()

    sql = f"""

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

    client.query(sql).result()

    print("Audit Start Logged")

# ============================================================
# COUNT SOURCE RECORDS
# ============================================================

def count_source_records(ti):

    client = storage.Client()

    bucket = client.bucket(BUCKET)

    blob = bucket.blob(
        "raw/advanced_policy.csv"
    )

    data = blob.download_as_text()

    rows = len(data.splitlines()) - 1

    print("Source Records :", rows)

    ti.xcom_push(
        key="source_count",
        value=rows
    )

# ============================================================
# BRANCH LOGIC
# ============================================================

def branch_source_validation(ti):

    rows = ti.xcom_pull(

        task_ids="count_source_records",

        key="source_count"

    )

    print("Source Rows :", rows)

    if rows > 0:

        return "run_insurance_pipeline"

    return "stop_pipeline"

# ============================================================
# TARGET RECORD COUNT
# ============================================================

def count_target_records(ti):

    client = bigquery.Client()

    query = """

    SELECT COUNT(*)

    FROM insurance_dw.advanced_policy

    """

    result = client.query(query).result()

    rows = list(result)[0][0]

    print("Target Records :", rows)

    ti.xcom_push(

        key="target_count",

        value=rows

    )

# ============================================================
# UPDATE AUDIT
# ============================================================

def update_audit(**context):

    ti = context["ti"]

    source = ti.xcom_pull(

        task_ids="count_source_records",

        key="source_count"

    )

    target = ti.xcom_pull(

        task_ids="count_target_records",

        key="target_count"

    )

    client = bigquery.Client()

    sql = f"""

    UPDATE audit.pipeline_execution

    SET

    end_time=CURRENT_TIMESTAMP(),

    status='SUCCESS',

    source_records={source},

    target_records={target}

    WHERE

    run_id='{context["run_id"]}'

    """

    client.query(sql).result()

    print("Audit Updated")

# ============================================================
# SUCCESS NOTIFICATION
# ============================================================

def success_notification():

    print("=" * 60)
    print("PIPELINE SUCCESS")
    print("=" * 60)

# ============================================================
# FAILURE NOTIFICATION
# ============================================================

def failure_notification():

    print("=" * 60)
    print("PIPELINE FAILED")
    print("=" * 60)

# ============================================================
# DEFAULT ARGUMENTS
# ============================================================

default_args = {

    "owner": "Shiva",

    "depends_on_past": False,

    "email_on_failure": False,

    "email_on_retry": False,

    "retries": 3,

    "retry_delay": timedelta(minutes=5),

    "on_failure_callback": task_failure_alert

}

# ============================================================
# DAG
# ============================================================

with DAG(

    dag_id="enterprise_insurance_pipeline_v3",

    description="Enterprise Insurance ELT Pipeline",

    default_args=default_args,

    schedule="0 2 * * *",

    start_date=days_ago(1),

    catchup=False,

    tags=[
        "Enterprise",
        "Insurance",
        "Dataproc",
        "BigQuery",
        "Composer"
    ]

) as dag:

    # --------------------------------------------------------

    start = EmptyOperator(
        task_id="start"
    )

    log_start = PythonOperator(
        task_id="log_pipeline_start",
        python_callable=log_pipeline_start
    )

    audit_start = PythonOperator(
        task_id="audit_pipeline_start",
        python_callable=audit_pipeline_start
    )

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

    wait_policy = GCSObjectExistenceSensor(
        task_id="wait_advanced_policy_file",
        bucket=BUCKET,
        object="raw/advanced_policy.csv",
        timeout=600,
        poke_interval=30
    )

    count_source = PythonOperator(
        task_id="count_source_records",
        python_callable=count_source_records
    )

    branch = BranchPythonOperator(
        task_id="branch_source_validation",
        python_callable=branch_source_validation
    )

    stop_pipeline = EmptyOperator(
        task_id="stop_pipeline"
    )

    # --------------------------------------------------------
    # Dataproc Job Definitions 
    
        # --------------------------------------------------------
    # DATAPROC JOB DEFINITIONS
    # --------------------------------------------------------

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

    # --------------------------------------------------------
    # DATAPROC OPERATORS
    # --------------------------------------------------------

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

    # --------------------------------------------------------
    # TARGET RECORD COUNT
    # --------------------------------------------------------

    count_target = PythonOperator(

        task_id="count_target_records",

        python_callable=count_target_records

    )

    # --------------------------------------------------------
    # BIGQUERY VALIDATIONS
    # --------------------------------------------------------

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

    # --------------------------------------------------------
    # AUDIT UPDATE
    # --------------------------------------------------------

    audit_update = PythonOperator(

        task_id="update_audit_table",

        python_callable=update_audit,

        trigger_rule=TriggerRule.ALL_DONE

    )

    # --------------------------------------------------------
    # SUCCESS NOTIFICATION
    # --------------------------------------------------------

    success_notify = PythonOperator(

        task_id="success_notification",

        python_callable=success_notification,

        trigger_rule=TriggerRule.NONE_FAILED

    )

    # --------------------------------------------------------
    # FAILURE NOTIFICATION
    # --------------------------------------------------------

    failure_notify = PythonOperator(

        task_id="failure_notification",

        python_callable=failure_notification,

        trigger_rule=TriggerRule.ONE_FAILED

    )

    # --------------------------------------------------------
    # PIPELINE END
    # --------------------------------------------------------

    log_end = PythonOperator(

        task_id="log_pipeline_end",

        python_callable=log_pipeline_end,

        trigger_rule=TriggerRule.ALL_DONE

    )

    end = EmptyOperator(

        task_id="end",

        trigger_rule=TriggerRule.ALL_DONE

    )

    # =========================================================
    # TASK DEPENDENCIES
    # =========================================================

    start >> log_start

    log_start >> audit_start

    audit_start >> [wait_customers, wait_claims]

    [wait_customers, wait_claims] >> wait_policy

    wait_policy >> count_source

    count_source >> branch

    # ----------------------------
    # Branch : Stop Pipeline
    # ----------------------------

    branch >> stop_pipeline

    stop_pipeline >> log_end

    # ----------------------------
    # Branch : Continue Processing
    # ----------------------------

    branch >> run_insurance_pipeline

    run_insurance_pipeline >> run_data_quality

    run_data_quality >> run_advanced_transformations

    run_advanced_transformations >> count_target

    count_target >> validate_state_claims

    validate_state_claims >> validate_advanced_policy

    validate_advanced_policy >> audit_update

    # ----------------------------
    # Notifications
    # ----------------------------

    audit_update >> success_notify

    audit_update >> failure_notify

    success_notify >> log_end

    failure_notify >> log_end

    # ----------------------------
    # END
    # ----------------------------

    log_end >> end
    