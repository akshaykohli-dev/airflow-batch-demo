from datetime import datetime, timedelta

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import DAG, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

BASE = "EUR"
SYMBOLS = ["USD", "GBP", "INR"]
CONN_ID = "rates_db"
API_URL = "https://api.frankfurter.dev/v1"

with DAG(
    dag_id="exchange_rates_daily",
    start_date=datetime(2026, 11, 1),
    schedule=CronTriggerTimetable("0 6 * * *", timezone="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["rates"],
) as dag:

    @task(retries=0)
    def check_table():
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        found = hook.get_first("SELECT to_regclass('public.exchange_rates')")[0]
        if found is None:
            raise RuntimeError(
                "Table public.exchange_rates is missing. "
                "Run sql/001_create_exchange_rates.sql in rates-db."
            )

    @task
    def fetch_rates():
        ctx = get_current_context()
        run_date = ctx.get("logical_date") or ctx["dag_run"].run_after
        wanted = (run_date - timedelta(days=1)).date()
        response = requests.get(
            f"{API_URL}/{wanted}",
            params={"base": BASE, "symbols": ",".join(SYMBOLS)},
            timeout=30,
        )
        response.raise_for_status()
        data = response.json()
        return {"rate_date": data["date"], "base": data["base"], "rates": data["rates"]}

    @task
    def load_rates(payload):
        sql = """
            INSERT INTO exchange_rates (rate_date, base, currency, rate)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (rate_date, base, currency)
            DO UPDATE SET rate = EXCLUDED.rate, loaded_at = now()
        """
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        for currency, rate in payload["rates"].items():
            hook.run(sql, parameters=(payload["rate_date"], payload["base"], currency, rate))

    @task
    def check_rows(payload):
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        count = hook.get_first(
            "SELECT count(*) FROM exchange_rates WHERE rate_date = %s AND base = %s",
            parameters=(payload["rate_date"], payload["base"]),
        )[0]
        if count != len(SYMBOLS):
            raise ValueError(
                f"Expected {len(SYMBOLS)} rows for {payload['rate_date']}, found {count}"
            )

    table_ok = check_table()
    payload = fetch_rates()
    loaded = load_rates(payload)
    checked = check_rows(payload)

    table_ok >> payload >> loaded >> checked
