from airflow.sdk import DAG # type: ignore
from pendulum import datetime # type: ignore
from airflow.providers.standard.operators.bash import BashOperator # type: ignore
from airflow.operators.python import PythonOperator # type: ignore
from commit_or_bounce.include.get_pictures import get_rockets 
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.models import Variable   # ← Variable was never imported
import os


Environment = Variable.get("environment", default_var="development")

with DAG(
    dag_id="commit_rocket",
    start_date=datetime(2026, 3, 24),
    schedule=None,
):

    download_launches = BashOperator(
        task_id="download_launches",
        bash_command="curl -o /opt/airflow/dags/commit_or_bounce/launches/launches.json -L https://ll.thespacedevs.com/2.2.0/launch/upcoming/"
    )

    get_image = PythonOperator(
        task_id="get_image",
        python_callable=get_rockets
    )

    def _get_image_count(ti):
        image_count = len(os.listdir("/opt/airflow/dags/commit_or_bounce/images/"))
        ti.xcom_push(key="image_count", value=image_count)

    get_image_count = PythonOperator(
        task_id="get_image_count",
        python_callable=_get_image_count
    )
    send_notification = EmailOperator(
        task_id="send_notification",
        from_email="adeleyeadepoju100@gmail.com", 
        to=["adeleyeadepoju.009@gmail.com", "adeleyeadepoju115@gmail.com"],
        subject=f"Notification of Rocket images Download to the {Environment} environment",
        html_content="""
        <h3>Rocket Images Downloaded</h3>
        <p>Hi John, The Airflow pipeline has downloaded {{ ti.xcom_pull(task_ids='get_image_count', key='image_count') }} images successfully.</p>
        <p>Best Regards, The Commit or Bounce team.</p>
        """,

        conn_id="smtp_conn"
    )
    

download_launches >> get_image >> get_image_count >> send_notification