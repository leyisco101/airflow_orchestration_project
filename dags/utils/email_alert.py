
def send_failure_email(context):
    """
    This function will be triggered when a task fails
    """

    dag_owner = context["params"].get("dag_owner", "Adeleye")
    task_id = context["task_instance"].task_id

    message = f"Hi {dag_owner}, your dag/task with task_id {task_id} has failed"

    # Simulate sending email (replace with real SMTP later)
    print("Sending Email Alert...")
    print(message)