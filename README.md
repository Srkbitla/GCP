# GCP Insurance ELT Platform

This repository contains Apache Airflow DAG examples and Apache PySpark jobs for building an insurance ELT pipeline on Google Cloud Platform. The implementation uses Cloud Storage for source and curated data, Dataproc for Spark processing, and BigQuery for analytical storage.

> The repository is a learning and demonstration project. It contains fixed project, bucket, and cluster values in several files, so replace those values before running the pipeline in a different GCP environment.

## Architecture

```text
CSV files in GCS raw/
        |
        v
Cloud Composer / Airflow
        |
        +--> GCS file sensors
        |
        +--> Dataproc PySpark jobs
        |       |
        |       +--> Customer/claim incremental aggregation
        |       +--> Data-quality validation
        |       +--> Advanced policy transformations
        |
        v
Curated Parquet in GCS
        |
        v
BigQuery insurance_dw datasets
```

The primary enterprise workflow is `insurance_enterprise_dag_V3.py`. It demonstrates source availability checks, an XCom-based branch decision, Dataproc jobs, BigQuery checks, pipeline audit logging, success/failure notifications, and trigger rules.

## Pipeline Flow

1. Wait for `customers.csv`, `claims.csv`, and `advanced_policy.csv` in GCS.
2. Count source records and continue only when the advanced policy file contains data.
3. Run the insurance ELT job to join recent claims with customer data and aggregate claim amounts by state.
4. Run the data-quality framework to separate valid and invalid claim records.
5. Run advanced policy transformations and load them into BigQuery.
6. Validate target tables in BigQuery and update the pipeline audit record.

## Repository Layout

| Path | Purpose |
| --- | --- |
| `insurance_enterprise_dag_V3.py` | Most complete enterprise Airflow DAG example |
| `insurance_enterprise_dag_V2.py` | Variable-based V2 DAG with logging and failure callbacks |
| `insurance_enterprise_dag_V1.py` | V1 DAG with fixed GCP configuration |
| `insurance_enterprise_dag.py` | Source-file sensor and base enterprise DAG example |
| `insurance_elt_dag.py` | Small Dataproc-to-BigQuery DAG |
| `insurance_airflow_dag.py` | Basic Airflow DAG with BigQuery Python operations |
| `insurance_elt.py` | Core Spark customer-and-claims aggregation job |
| `updated_pyspak_job.py` | Typed-schema and incremental Spark job |
| `insurance_pyspark_job.py` | Basic Spark customer-and-claims job |
| `claims_data_quality_framework.py` | Null, duplicate, and negative-amount checks |
| `advanced_pyspark_transformations.py` | Policy coverages, UDF, AQE, and BigQuery transformations |
| `claims_window_functions.py` | Deduplication and latest-claim window example |
| `spark_optimization_demo.py` | Spark cache, broadcast join, and coalesce example |
| `bigquery_table_creation.sql` | Example partitioned and clustered BigQuery table |
| `*.csv` | Small sample insurance datasets |
| `audit_start.py`, `audit_end.py`, `audit_fail.py` | Standalone audit examples |
| `ParentDAG.py`, `ChildDAG.py` | Airflow parent/child and GCS orchestration examples |

## Source Data

The repository includes the following sample CSV files:

| File | Key fields |
| --- | --- |
| `customers.csv` | `customer_id`, `customer_name`, `city`, `state`, `updated_date` |
| `claims.csv` | `claim_id`, `customer_id`, `policy_id`, `claim_amount`, `claim_status`, `claim_date` |
| `policies.csv` | `policy_id`, `customer_id`, `policy_type`, `premium_amount`, `updated_date` |
| `payments.csv` | `payment_id`, `claim_id`, `payment_amount`, `payment_date` |
| `agents.csv` | `agent_id`, `agent_name`, `region` |
| `advanced_policy.csv` | `policy_id`, `customer_id`, `coverages`, `premiums`, `state` |

## GCS Layout

The DAG examples assume a layout similar to:

```text
gs://<bucket>/
|-- raw/
|   |-- customers.csv
|   |-- claims.csv
|   `-- advanced_policy.csv
|-- scripts/
|   |-- insurance_elt.py
|   |-- claims_data_quality_framework.py
|   `-- advanced_pyspark_transformations.py
|-- jars/
|   `-- spark-bigquery-with-dependencies_2.12-0.36.1.jar
|-- curated/
|   |-- good_records/
|   |-- bad_records/
|   `-- state_claims_summary/
`-- advanced_output/
```

## Prerequisites

- Google Cloud project with billing enabled
- Cloud Storage bucket
- Dataproc cluster
- BigQuery datasets and tables, including `insurance_dw` and `audit`
- Cloud Composer or another Airflow 2.x environment
- Google providers for Airflow
- PySpark jobs uploaded to GCS
- Spark BigQuery connector JAR, if required by the selected Dataproc runtime
- GCP service account permissions for GCS, Dataproc, and BigQuery

There is no dependency manifest or automated setup script in the repository. Install and configure the providers and packages required by the chosen Cloud Composer environment.

## Configuration

Set these Airflow variables when using the variable-based enterprise DAG versions:

| Variable | Example |
| --- | --- |
| `project_id` | `gcp-elt-496405` |
| `region` | `us-central1` |
| `cluster_name` | `your-dataproc-cluster` |
| `bucket_name` | `your-insurance-bucket` |

Create them through the Airflow UI or CLI:

```bash
airflow variables set project_id gcp-elt-496405
airflow variables set region us-central1
airflow variables set cluster_name your-dataproc-cluster
airflow variables set bucket_name your-insurance-bucket
```

If a fixed-value DAG is used instead, update `PROJECT_ID`, `REGION`, `CLUSTER_NAME`, `BUCKET`, and any hard-coded BigQuery table names directly in that file.

## Deployment

1. Upload the source CSV files under `gs://<bucket>/raw/`.
2. Upload the Spark Python files under `gs://<bucket>/scripts/`.
3. Upload the Spark BigQuery connector JAR under `gs://<bucket>/jars/`.
4. Configure the required Airflow variables and GCP connection.
5. Copy the selected DAG into the Composer DAG bucket.
6. Confirm that the DAG imports and appears without errors in the Airflow UI.
7. Trigger the DAG manually or use its `02:00` UTC daily schedule.

Example GCS upload commands:

```bash
gsutil cp *.csv gs://<bucket>/raw/
gsutil cp *.py gs://<bucket>/scripts/
```

Use the variable-based `insurance_enterprise_dag_V3.py` as the starting point for a deployed environment. Several earlier DAG and Spark files contain fixed values or demonstrate individual concepts and may require adaptation.

## BigQuery Outputs

The Spark and SQL examples reference tables such as:

- `insurance_dw.state_claims_summary`
- `insurance_dw.state_claims`
- `insurance_dw.advanced_policy`
- `audit.pipeline_execution`

Table datasets and schemas must exist or be created before loading data. `bigquery_table_creation.sql` provides an example for creating a partitioned and clustered claims table.

## Local Validation

The scripts require GCP and PySpark dependencies, so local execution may need a Spark installation and GCP credentials. Basic Python syntax validation does not require installing the project dependencies:

```bash
python3 -m compileall -q .
```

For Dataproc, verify submitted Python files, GCS paths, service-account permissions, and Spark connector versions before triggering the workflow.
