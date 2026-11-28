from datetime import datetime

from airflow.sdk import DAG, task

with DAG(
    dag_id="hello_world",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["demo"],
) as dag:

    @task
    def say_hello():
        print("Hello from Airflow")
        return "hello"

    @task
    def shout(message):
        print(message.upper())

    shout(say_hello())
