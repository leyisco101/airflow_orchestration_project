
#import the DAG class from airflow.sdk to create a dag object
from airflow.sdk import DAG # type: ignore
from pendulum import datetime # type: ignore
from airflow.providers.standard.operators.python import PythonOperator # type: ignore

# Default arguments
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 3, 22),  
    'retries': 1,
}

# Task 1: Generate Data
def generate_data(ti):
    numbers = list(range(1, 11))
    print(f"Generated numbers: {numbers}")
    return numbers

# Task 2: Process Data
def process_data(ti):
    numbers = ti.xcom_pull(task_ids='generate_data_task')
    squared = [x**2 for x in numbers]
    print(f"Squared numbers: {squared}")
    return squared

# Task 3: Save Data
def save_data(ti):
    squared = ti.xcom_pull(task_ids='process_data_task')
    file_path = "/tmp/processed_data.txt"
    with open(file_path, "w") as f:
        for num in squared:
            f.write(f"{num}\n")
    print(f"Data saved to {file_path}")

# Task 4: Notify Completion
def notify_completion():
    print("Pipeline executed successfully!")

# Define DAG
with DAG(
    dag_id='simple_data_pipeline',
    default_args=default_args,
    schedule=None,   
    catchup=False,
) as dag:
  
    # Create tasks using PythonOperator
    generate_data_task = PythonOperator(
        task_id='generate_data_task',
        python_callable=generate_data,
    )

    process_data_task = PythonOperator(
        task_id='process_data_task',
        python_callable=process_data,
    )

    save_data_task = PythonOperator(
        task_id='save_data_task',
        python_callable=save_data,
    )

    notify_task = PythonOperator(
        task_id='notify_completion_task',
        python_callable=notify_completion,
    )

    # Set task dependencies
    generate_data_task >> process_data_task >> save_data_task >> notify_task