def log_pipeline_success(**context):

    client = bigquery.Client()

    query = f"""
    UPDATE audit.pipeline_execution

    SET

        end_time = CURRENT_TIMESTAMP(),

        status='SUCCESS'

    WHERE

    run_id='{context["run_id"]}'
    """

    client.query(query).result()

    print("Audit Updated")