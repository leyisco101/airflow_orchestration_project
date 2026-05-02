# get complaint data
# get customer data
# clean complaint data
# clean customer data
# join datasets
# Train ML model
# Deploy ML model
 
from airflow.sdk import DAG, chain, task
from pendulum import datetime, duration
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from pendulum import datetime
from utils.email_alert import send_failure_email
 
 
def task_failure_alert(dag_owner):
    print(f"There is a task failure in {dag_owner}'s DAG")
 
 
arg = {
    "on_failure_callback": task_failure_alert,
    "params": {
        "dag_owner": "Adeleye"
    },
    "retries": 3,
    "retry_delay": duration(seconds=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": duration(hours=2)
}
 
with DAG(
    dag_id="commit_dependency",
    start_date=datetime(2026,4,7),
    schedule="@daily",
    tags=["Commit", "Engineering"],
    description="This is a DAG to practicalise dependency",
    doc_md="This is a DAG documentation",
    default_args=arg
):
 
    CRM_CHANGE_DATE = datetime(2026, 4, 20)
 
    start = EmptyOperator(
        task_id="start"
    )
 
    @task(retries=2)
    def raise_error():
        raise KeyError
 
    get_old_customer_data = EmptyOperator(task_id="get_old_customer_data")
    clean_old_customer_data = EmptyOperator(task_id="clean_old_customer_data")
 
    get_new_customer_data = EmptyOperator(task_id="get_new_customer_data")
    clean_new_customer_data = EmptyOperator(task_id="clean_new_customer_data")
 
    def pick_crm_date(CRM_CHANGE_DATE, **context):
        if context["logical_date"] < CRM_CHANGE_DATE:
            return "get_old_customer_data"
        else:
            return "get_new_customer_data"
 
    pick_crm_data = BranchPythonOperator(task_id="pick_crm_data",
                                         python_callable=pick_crm_date,
                                         op_args=[CRM_CHANGE_DATE]
                                         )
 
    get_complaint_data = EmptyOperator(task_id="get_complaint_data")
    clean_complaint_data = EmptyOperator(task_id="clean_complaint_data")
 
    join_datasets = EmptyOperator(task_id="join_datasets",
                                  trigger_rule="none_failed")
 
    train_ml = EmptyOperator(task_id="train_ml")
 
    deploy_ml = EmptyOperator(task_id="deploy_ml")
 
    # get_complaint_data.set_downstream(clean_complaint_data)
    # chain(get_complaint_data, clean_complaint_data)
 
    start >> raise_error() >> [pick_crm_data, get_complaint_data]
    pick_crm_data >> [get_old_customer_data, get_new_customer_data]
    get_old_customer_data >> clean_old_customer_data
    get_new_customer_data >> clean_new_customer_data
    get_complaint_data >> clean_complaint_data
    [clean_old_customer_data, clean_new_customer_data, clean_complaint_data] >> join_datasets
    join_datasets >> train_ml >> deploy_ml
 
 
    # [get_complaint_data, get_customer_data] #Fan in
    # get_complaint_data >> clean_complaint_data
    # get_customer_data >> clean_customer_data
    # [clean_complaint_data, clean_customer_data] >> join_datasets #Fan out
    # join_datasets >> train_ml >> deploy_ml