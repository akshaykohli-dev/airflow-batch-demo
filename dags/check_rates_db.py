from datetime import datetime

from airflow.sdk import DAG, task

with DAG(
    dag_id="check_rates_db",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["demo"],
) as dag:

    @task
    def check():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="rates_db")
        row = hook.get_first("SELECT current_database(), current_user, version()")
        print(row)

    check()
