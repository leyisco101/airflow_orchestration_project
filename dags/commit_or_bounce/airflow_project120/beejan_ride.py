from airflow.sdk import DAG
from pendulum import datetime
from datetime import timedelta
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator

DBT_DIR = "/opt/airflow/dbt_Project_003"
DBT_CMD = f"cd {DBT_DIR} && dbt --profile dbt_project03"

#Default Arguments
default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


with DAG(
    dag_id="airflow_project_003",
    start_date=datetime(2025, 4, 25),
    schedule="0 6 * * *",
    catchup=True,
    max_active_runs=1,
    tags=["dbt", "airbyte", "etl"],
) as dag:

    sync = AirbyteTriggerSyncOperator(
        task_id="trigger_airbyte_sync",
        airbyte_conn_id="airbyte_conn",
        connection_id="b3f18deb-d8f5-457c-a2db-38f064c049df",
        wait_seconds=3,
        timeout=3600,

    )

    dbt_debug = BashOperator(
        task_id="dbt_debug",
        bash_command=f"{DBT_CMD} debug"
    )

    run_staging = BashOperator(
        task_id="run_staging",
        bash_command=f"{DBT_CMD} run --select staging"
    )

    run_intermediate = BashOperator(
        task_id="run_intermediate",
        bash_command=f"{DBT_CMD} run --select intermediate"
    )

    run_marts = BashOperator(
        task_id="run_marts",
        bash_command=f"{DBT_CMD} run --select marts"
    )

    run_tests = BashOperator(
        task_id="run_tests",
        bash_command=f"{DBT_CMD} test"
    )


    send_notification = EmailOperator(
        task_id="send_notification",
        from_email="adeleyeadepoju100@gmail.com", 
        to=["adeleyeadepoju.009@gmail.com", "adeleyeadepoju115@gmail.com"],
        subject="BeejanRide Pipeline Completed Successfully",
        html_content="""
        <h3>BeejanRide ELT Pipeline Succeeded</h3>
        <p>Hi Team,</p>
        <p>The BeejanRide Airflow pipeline has completed successfully.</p>
        <ul>
            <li><b>Airbyte Sync:</b> Completed</li>
            <li><b>dbt Staging:</b> Completed</li>
            <li><b>dbt Intermediate:</b> Completed</li>
            <li><b>dbt Marts:</b> Completed</li>
            <li><b>dbt Tests:</b> All 42 tests passed</li>
        </ul>
        <p>Best Regards,<br>BeejanRide Data Team</p>
        """,
        conn_id="smtp_conn",
    )

    
    sync >> dbt_debug >> run_staging >> run_intermediate >> run_marts >> run_tests >> send_notification