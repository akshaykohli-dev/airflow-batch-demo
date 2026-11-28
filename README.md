# airflow-batch-demo

A learning project: a daily Apache Airflow DAG that loads EUR exchange rates from the free [Frankfurter API](https://frankfurter.dev) into PostgreSQL. Airflow 3.4.0 runs from the official image in Docker Compose, with the LocalExecutor, two Postgres databases, health checks, restart policies and resource limits.

The DAG, `exchange_rates_daily`, runs at 06:00 UTC and has four tasks:

```
check_table -> fetch_rates -> load_rates -> check_rows
```

It stores one row per date and currency (EUR to USD, GBP and INR). The load is an upsert, so running a day twice creates no duplicates.

## Architecture

```mermaid
flowchart TD
    you["you: browser on 127.0.0.1:8080"]
    dags[/"./dags folder: bind mount of the host folder"/]
    logs[/"airflow-logs: named volume, task logs"/]

    subgraph net["Docker Compose network"]
        init["airflow-init: db migrate, then exits 0"]
        api["airflow-api-server: UI and API"]
        sch["airflow-scheduler: LocalExecutor, tasks run inside it"]
        dp["airflow-dag-processor: parses DAG files"]
        adb[("airflow-db: Postgres, Airflow metadata")]
        rdb[("rates-db: Postgres, our rates data")]
    end

    you -->|"port 8080, localhost only"| api
    init -->|"creates the tables"| adb
    api -->|"reads state"| adb
    sch -->|"reads and writes state"| adb
    dp -->|"saves each DAG's shape"| adb
    dags -->|"read by"| dp
    dags -->|"loaded again when a task runs"| sch
    sch -->|"writes task logs"| logs
    logs -->|"read for the UI Logs tab"| api
    sch -->|"load_rates writes rows"| rdb
    sch -->|"tasks report their state"| api
```

Start order: `airflow-db` is healthy, then `airflow-init` runs and exits with code 0, then the api-server, scheduler and dag-processor start.

## Project layout

| Path | Purpose |
|---|---|
| `docker-compose.yml` | The whole stack |
| `dags/` | DAG files, mounted into the Airflow containers. `exchange_rates_daily.py` is the real DAG. `hello_world.py` and `check_rates_db.py` are small helpers for learning and for testing the connection. |
| `sql/001_create_exchange_rates.sql` | One-time setup of the rates table. It is run by hand, outside the daily DAG. |
| `docs/airflow-refresher.md` | Notes: how Airflow works, how this setup was built, how to investigate problems |
| `.env` (not in git) | Passwords and keys read by Compose |
| `simple_auth_passwords.json` (not in git) | The UI login password |

## Setup

Needs Docker Engine with Compose v2.

1. **Create `.env`** in the project folder with two passwords that you choose:

   ```
   AIRFLOW_DB_PASSWORD=<choose one>
   RATES_DB_PASSWORD=<choose one>
   ```

   Then append three generated keys. This prints nothing:

   ```
   { echo "AIRFLOW_FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')"; echo "AIRFLOW_JWT_SECRET=$(openssl rand -hex 32)"; echo "AIRFLOW_API_SECRET_KEY=$(openssl rand -hex 32)"; } >> .env
   ```

2. **Create the login file** `simple_auth_passwords.json` with a password of your choice, and make it writable for the container user (Airflow opens it in append mode, so mode 644 crashes the api-server):

   ```
   {"admin": "<choose one>"}
   ```

   ```
   chmod 666 simple_auth_passwords.json
   ```

3. **Validate and start.** Use `--quiet`: plain `docker compose config` prints every secret.

   ```
   docker compose config --quiet && echo "file is valid" && docker compose up -d
   docker compose ps
   ```

   After about a minute the five long-running services show `healthy`.

4. **Create the table** in `rates-db`:

   ```
   docker compose exec -T rates-db psql -U rates -d rates -v ON_ERROR_STOP=1 < sql/001_create_exchange_rates.sql
   ```

5. **Add the connection** in the UI at `http://127.0.0.1:8080/connections` (sign in as `admin`): Connection ID `rates_db`, type Postgres, host `rates-db`, database `rates`, login `rates`, port `5432`, and the value of `RATES_DB_PASSWORD` as the password.

6. **Run it.** A new DAG file can take up to 5 minutes to appear. Trigger `exchange_rates_daily` in the UI, or load a past window:

   ```
   docker compose exec -T airflow-scheduler airflow backfill create --dag-id exchange_rates_daily --from-date 2026-11-23 --to-date 2026-11-27 --max-active-runs 2
   ```

   Add `--dry-run` to see what would run. Check the data:

   ```
   docker compose exec -T rates-db psql -U rates -d rates -c "SELECT * FROM exchange_rates ORDER BY 1,3;"
   ```

## When something goes wrong

Work from the outside in:

```
docker compose ps -a
docker compose logs --tail 30 airflow-scheduler
docker compose logs | grep -E "\[(error|critical) "
docker compose exec -T airflow-scheduler find /opt/airflow/logs -type f
```

Task logs are on the `airflow-logs` volume, one file per task attempt, and the UI **Logs** tab reads them. With the LocalExecutor, tasks run inside the scheduler container, so their output also appears in its container log. More detail is in `docs/airflow-refresher.md`, sections 11 and 12.

## Notes

- This setup uses Airflow's simple auth manager, which stores the password in plaintext. It is for local use only. A public server needs a real auth manager (for example the FAB provider or SSO) and HTTPS in front of the UI.
- The memory and CPU limits are per container, not per task. With the LocalExecutor, every task shares the scheduler container's limit.
- Secrets live only in `.env` and `simple_auth_passwords.json`, both git-ignored.
