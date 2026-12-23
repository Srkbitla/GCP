def task_failure_alert(context):

    client = bigquery.Client()

    query=f"""
    UPDATE audit.pipeline_execution

    SET

        status='FAILED',

        end_time=CURRENT_TIMESTAMP(),

        error_message=""" + "'" + str(context["exception"]) + "'" + """

    WHERE

    run_id='""" + context["run_id"] + """'
    """

    client.query(query).result()