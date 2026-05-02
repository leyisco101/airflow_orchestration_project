#import the DAG class from airflow.sdk to create a dag object
from airflow.sdk import DAG # type: ignore
from pendulum import datetime # type: ignore
from airflow.providers.standard.operators.python import PythonOperator # type: ignore

#creating an object called my_own_dag which is an instance of a dag
my_own_dag = DAG(
            dag_id="weather_dag",
            start_date=datetime(2026, 3, 20),
            schedule=None
)

def fetch_weather():
    print("Weather data fetched successfully")

def transform_weather():
    print("Weather data transformed successfully")

def load_weather_data():
    print("Weather data loaded successfully")


fetch_data = PythonOperator(
            task_id = "Fetch_weather_data",
            python_callable = fetch_weather,
            dag=my_own_dag
)

transform_data = PythonOperator(
            task_id = "transform_weather_data",
            python_callable = transform_weather,
            dag=my_own_dag
)

load_data = PythonOperator(
            task_id = "load_weather_data",
            python_callable = load_weather_data,
            dag=my_own_dag
)


fetch_data >> transform_data >> load_data