from airflow.sdk import DAG, task, dag
from pendulum import datetime
 
# with DAG(
#     dag_id="commit_task_context",
#     start_date=datetime(2026, 3, 28),
#     schedule=None
# ):
 
 
@dag(
        dag_id="commit_context",
        start_date=datetime(2026, 3, 28),
        schedule=None
)
def context_dag():
 
    # @task
    # def print_context(ti):
    #     name = "Taibat"
    #     ti.xcom_push(key="email_name", value=name)
    #     #task_instance = context['task_instance']
    #     print(f"This is are Airflow context - {ti}")
 
    # @task
    # def capture_xcom(ti):
    #     email_xcom = ti.xcom_pull(task_ids="print_context", key="email_name")
    #     print(f"This is the email Xcom: {email_xcom}")
 
    @task
    def _xcom_push():
        name = "Kate"
        return name
 
    @task
    def _xcom_pull(name):
        print(f"This is the Xcom value - {name}")
 
    xcom_name = _xcom_push()
    _xcom_pull(xcom_name)
 
 
    # print_context() >> capture_xcom()
    # email_name = print_context()
    # capture_xcom(email_name)
 
 
context_dag()