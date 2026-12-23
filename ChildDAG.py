import datetime

from airflow import models
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.dates import days_ago

# Config
project_id = "gcp-de-485403"
region = "us-central1"
bucket_name = "dataprcsrk"
cluster_name = "mycluster"

default_args = {
    "project_id": project_id,
    "region": region,
    "start_date": days_ago(1)
}

with models.DAG(
    "ChildDAG",
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:

    # Start
    start_task1 = DummyOperator(
        task_id='start_task1'
    )

    # Wait for Parent DAG
    wait_for_parent_task = ExternalTaskSensor(
        task_id='wait_for_parent_task',
        external_dag_id='ParentDAG',
        external_task_id='copy_files',
        mode='poke',        # you can change to 'reschedule'
        poke_interval=60,
        timeout=600,
    )

    # Drop table
    drop = DataprocSubmitJobOperator(
        task_id='drop',
        job={
            "reference": {"project_id": project_id},
            "placement": {"cluster_name": cluster_name},
            "spark_sql_job": {
                "query_file_uri": f'gs://{bucket_name}/scripts/drop.sql'
            }
        }
    )

    # Parallel tasks
    customer_lo = DataprocSubmitJobOperator(
        task_id='customer_lo',
        job={
            "reference": {"project_id": project_id},
            "placement": {"cluster_name": cluster_name},
            "spark_sql_job": {
                "query_file_uri": f'gs://{bucket_name}/scripts/cust_lo.sql'
            }
        }
    )

    customer_ny = DataprocSubmitJobOperator(
        task_id='customer_ny',
        job={
            "reference": {"project_id": project_id},
            "placement": {"cluster_name": cluster_name},
            "spark_sql_job": {
                "query_file_uri": f'gs://{bucket_name}/scripts/cust_ny.sql'
            }
        }
    )

    salesman_lo = DataprocSubmitJobOperator(
        task_id='salesman_lo',
        job={
            "reference": {"project_id": project_id},
            "placement": {"cluster_name": cluster_name},
            "spark_sql_job": {
                "query_file_uri": f'gs://{bucket_name}/scripts/sales_lo.sql'
            }
        }
    )

    salesman_ny = DataprocSubmitJobOperator(
        task_id='salesman_ny',
        job={
            "reference": {"project_id": project_id},
            "placement": {"cluster_name": cluster_name},
            "spark_sql_job": {
                "query_file_uri": f'gs://{bucket_name}/scripts/sales_ny.sql'
            }
        }
    )

    orders = DataprocSubmitJobOperator(
        task_id='orders',
        job={
            "reference": {"project_id": project_id},
            "placement": {"cluster_name": cluster_name},
            "spark_sql_job": {
                "query_file_uri": f'gs://{bucket_name}/scripts/orders.sql'
            }
        }
    )

    # Final summary
    result_summary = DataprocSubmitJobOperator(
        task_id='result_summary',
        job={
            "reference": {"project_id": project_id},
            "placement": {"cluster_name": cluster_name},
            "spark_sql_job": {
                "query_file_uri": f'gs://{bucket_name}/scripts/Retail_Summary.sql'
            }
        }
    )

    # End
    end_task = DummyOperator(
        task_id='end_task'
    )

    # Workflow
    start_task1 >>  wait_for_parent_task >> customer_lo >> customer_ny >> salesman_lo >> salesman_ny >> orders >> result_summary >> end_task