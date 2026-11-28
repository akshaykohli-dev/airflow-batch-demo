# Airflow refresher

Personal notes for the `airflow-batch-demo` project: a DAG that fetches daily exchange rates from the Frankfurter API and loads them into Postgres, run in Docker. These notes cover how Airflow works (sections 1 to 6), the Docker setup we built (7), the real DAG (8), resources (9 and 10), how to investigate problems (11) and what went wrong along the way (12).

Naming follows Airflow 3 (we run 3.4.0). In Airflow 2 the **api-server** was called the **webserver**, and the **dag-processor** was part of the scheduler. Where a default is marked "confirmed", we checked it in our own stack. The others are values I remember, so confirm them before relying on them.

## 1. The components

| Component | Job | Notes |
|---|---|---|
| **Metadata database** (Postgres) | Stores DAG structures, runs, task states, connections, variables | The memory of Airflow. If it is down, the other services cannot work. |
| **dag-processor** | Runs your `.py` DAG files and saves the DAG structure to the metadata DB | Loops over the files on an interval. Not part of scheduling. |
| **scheduler** | Creates runs and task instances, checks dependencies and limits, hands tasks to the executor | One continuous loop over all DAGs |
| **executor** | Decides *where* a task runs | **Code inside the scheduler**, not a separate machine |
| **api-server** | The UI and API | Reads status from the metadata DB and logs from log storage |
| **triggerer** | Handles deferrable tasks that wait without holding a worker slot | Optional |

Each Airflow component is its own container started from the same `apache/airflow` image with a different command. Postgres is a separate image and container. In Docker we publish only the UI port.

## 2. The whole loop

Two separate loops run at the same time. They only meet through the metadata DB.

```mermaid
flowchart TD
    files["dags folder: *.py files"]
    dp["dag-processor<br/>runs each file every ~30 s"]
    db[("metadata DB<br/>Postgres")]
    sch["scheduler loop<br/>continuous"]
    exe["executor<br/>code inside the scheduler"]
    run["task runs<br/>local: scheduler subprocess<br/>celery: worker<br/>kubernetes: pod"]
    logs[/"task logs<br/>file or remote storage"/]
    ui["api-server<br/>UI and API"]
    you["you"]

    files --> dp
    dp -->|"1. save the DAG structure"| db
    db -->|"2. DAG due? create run and task instances"| sch
    sch -->|"3. checks pass: scheduled, then queued"| exe
    exe -->|"4. start the task"| run
    run -->|"5. report the state"| db
    run -->|"write the output"| logs
    db -->|"6. read the status"| ui
    logs -->|"read the log text"| ui
    you --> ui
```

Key points:
- **Parsing and scheduling are separate.** The dag-processor parses files on its own interval, whether or not anything is running. The scheduler never parses a file to schedule a task. It reads the saved DAG structure from the metadata DB.
- **The scheduler runs one loop over all DAGs.** It is not repeated per file or per task. A DAG run with 5 tasks creates 5 task instances. Each one goes through the lifecycle below once.
- **Parsing repeats, but writing only happens on change.** The dag-processor parses each file on every interval and compares the new description with the stored one (by a hash). If it is the same, nothing is written. If it changed, a new entry is stored. In Airflow 3 that is a new DAG version and the old one is kept (the metadata database has a `dag_version` table, and a change of `retries` from 2 to 3 created version 2). A change inside a task function's body created no version, because the JSON stores only the function's name (`python_callable_name`), not its code. The `dag_code` row held the new text anyway. Changing `retries` back to 2 did **not** create version 3: version 2 was overwritten in place (same hash as version 1, a new `last_updated`). My inference, not yet tested, is that a new version is created only when the latest version already has a run attached.
- **The saved description is the DAG's shape, not its code.** The `serialized_dag` table holds the name, schedule, tasks, order and settings as JSON, and for a Python task only the function's name. A task runs from the `.py` file, which its process loads again when it starts, so the `dags` folder must be visible to both the dag-processor and the scheduler. The file's full source text is also stored in the `dag_code` table for the UI Code tab, but it is not what runs.
- **Versions live in the `dag_version` table.** Each row is one version of one DAG. `serialized_dag`, `dag_code`, `dag_run` (`created_dag_version_id`) and `task_instance` (`dag_version_id`) point to it, so a run and its tasks are tied to the version they started with.
- **State and logs go to different places.** State goes to the metadata DB. Log text goes to files (a volume, or remote storage such as blob storage).

## 3. Heartbeats and intervals

| Setting | Meaning | Default I remember |
|---|---|---|
| `min_file_process_interval` | Minimum time between parses of the same DAG file | 30 s, confirmed in our stack (the Astronomer stack used 150 s). New files are found by a separate scan, `[dag_processor] refresh_interval` = 300 s. |
| `scheduler_heartbeat_sec` | How often the scheduler reports that it is alive | 5 s |
| Task heartbeat | A running task tells Airflow it is alive, so dead tasks can be detected | n/a |

The heartbeat is **not** the parse interval. Editing a DAG file shows up after the next parse.

## 4. Task lifecycle

```mermaid
stateDiagram-v2
    [*] --> none
    none --> scheduled: upstream done, pool and limits have room
    scheduled --> queued: handed to the executor
    queued --> running: executor starts it
    running --> success
    running --> failed: retries used up
    running --> up_for_retry: failed, retries left
    up_for_retry --> scheduled: after retry_delay
    none --> upstream_failed: a dependency failed
    none --> skipped: branch or short-circuit
    success --> [*]
    failed --> [*]
```

Where a task gets stuck tells you what is wrong:
- Stuck in **scheduled**: a limit (pool, parallelism, max active tasks) is blocking it. A missing pool left tasks in `scheduled` forever on the local Astronomer stack.
- Stuck in **queued**: the executor is not picking it up, often because the scheduler is down or overloaded.
- **failed** straight away: read the task log.

## 5. Executors: where the task actually runs

| Executor | Where a task runs | What you need |
|---|---|---|
| **Sequential** | In the scheduler's process, one task at a time | Only for tiny dev setups with SQLite |
| **Local** | A **subprocess of the scheduler**, on the same machine or container, using its CPU and memory | Nothing extra. Fits one server. |
| **Celery** | A separate, long-running **worker** picks the task up from a message broker (Redis or RabbitMQ) | Broker plus worker containers. Scale by adding workers. |
| **Kubernetes** | A **new pod per task instance**, created through the Kubernetes API and removed afterwards | A cluster. CPU and memory are set per task or in the pod template, not per DAG. |

Our project uses the Local executor, so tasks share the scheduler container's memory. That is why limits matter on a small VPS.

## 6. Concurrency limits

A task only moves from `scheduled` to `queued` if every limit has room.

| Setting | Limits | Default I remember |
|---|---|---|
| `parallelism` | Running tasks across all DAGs, per scheduler. Tasks over the limit wait in `scheduled`. | 32 (confirmed in our scheduler log: `LocalExecutor(parallelism=32)`). **Our Compose file sets 4** with `AIRFLOW__CORE__PARALLELISM`, because every task runs inside the 1 GiB scheduler container. |
| `max_active_tasks` (per DAG) | Running tasks inside one DAG, across its runs | 16 |
| `max_active_runs` (per DAG) | Runs of one DAG in progress | 16 |
| Pool | Running tasks that use that named pool (1 slot each by default) | `default_pool` has 128 slots |

A run is one execution of the whole DAG for a date. A task is one step in it. In a backfill of many days, `max_active_runs` limits how many days load at once, and `max_active_tasks` limits how many steps run at once. Our three tasks run in a chain, so each run has only one task running at a time. Setting `max_active_runs` to 1 processes days in order, the safest option on a small server.

## 7. The Docker setup for this project

Status on 2026-11-28: the whole stack is running, hardened and in use. `airflow-db`, `rates-db` and `airflow-init` were checked first (73 tables, exit code 0). The api-server, scheduler and dag-processor then started, the UI answers on `127.0.0.1:8080`, and the health endpoint (`/api/v2/monitor/health`) reports the metadata database, scheduler and dag-processor as healthy. The triggerer shows `unhealthy` because we do not run one, which is fine until a DAG uses deferrable tasks. Since then: the `rates_db` connection was stored and tested, the real DAG `exchange_rates_daily` ran (scheduled, manual and backfill runs), and health checks, restart policies, resource limits and `parallelism` were added (see "Hardening" below and sections 8, 11 and 12).

The whole stack at a glance:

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

### Decisions

| Decision | Choice | Reason |
|---|---|---|
| Airflow image | `apache/airflow:3.4.0`, pinned | Newest stable tag on Docker Hub on 2026-11-27. A pin never changes under us. |
| Executor | LocalExecutor | One machine, no broker or workers. Tasks share the scheduler container's CPU and memory. |
| Databases | Two Postgres 16 containers | Airflow's metadata and our data have different load, backup, access and failure impact |
| UI port | `127.0.0.1:8080` only | Reachable from this machine, not from the network. Databases have no published port. |
| Secrets | In a git-ignored `.env` | Compose fills the `${...}` references. Nothing secret is in `docker-compose.yml`. |

### The six services

| Service | Image | Command | Starts after | Port |
|---|---|---|---|---|
| `airflow-db` | `postgres:16` | image default | nothing | none |
| `rates-db` | `postgres:16` | image default | nothing | none |
| `airflow-init` | `apache/airflow:3.4.0` | `db migrate` | `airflow-db` is healthy | none |
| `airflow-api-server` | `apache/airflow:3.4.0` | `api-server` | `airflow-init` exited 0 | `127.0.0.1:8080` |
| `airflow-scheduler` | `apache/airflow:3.4.0` | `scheduler` | `airflow-init` exited 0 | none |
| `airflow-dag-processor` | `apache/airflow:3.4.0` | `dag-processor` | `airflow-init` exited 0 | none |

Each Airflow component is its own container started from the same image with a different command. Airflow never connects to `rates-db`. Only our DAG's tasks will.

### What waits for what

```mermaid
flowchart LR
    db["airflow-db: Postgres, health check passes"]
    init["airflow-init: db migrate, then exits 0"]
    api["airflow-api-server"]
    sch["airflow-scheduler"]
    dp["airflow-dag-processor"]
    rates["rates-db: independent, starts on its own"]

    db -->|"service_healthy"| init
    init -->|"service_completed_successfully"| api
    init -->|"service_completed_successfully"| sch
    init -->|"service_completed_successfully"| dp
```

- `service_healthy` waits until the health check (`pg_isready` every 5 s) passes. Plain `depends_on` would only wait for the container to start, and Postgres needs a few more seconds before it accepts connections.
- `service_completed_successfully` waits until `airflow-init` has exited with code 0, so the tables exist before the long-running services start.
- `airflow-init` has `restart: "no"` because it is a one-shot job.

### The shared block

`x-airflow-common: &airflow-common` at the top of the file holds the image, environment and volumes once. Each Airflow service starts with `<<: *airflow-common`.

| Piece | Meaning |
|---|---|
| `x-` prefix | Compose ignores top-level keys that start with `x-`, so it is a safe place for reusable pieces |
| `&airflow-common` | An anchor: names the block. This is YAML, not Compose. |
| `*airflow-common` | An alias: refers to the named block |
| `<<:` | The merge key: take every key from the block and add it here. The service's own keys win on a clash. |

The merge is shallow. A service that writes its own `environment:` replaces the whole shared one instead of adding to it.

### Settings (the `AIRFLOW__SECTION__KEY` pattern)

Airflow reads any environment variable named `AIRFLOW__<SECTION>__<KEY>` as a config setting, and it overrides `airflow.cfg`. The double underscores separate the parts.

| Variable | What it does |
|---|---|
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | SQLAlchemy URL of the metadata database: `postgresql+psycopg2://airflow:<password>@airflow-db/airflow`. Pieces: dialect and driver, user, password, host (the service name), database name. Only PostgreSQL, MySQL and SQLite are supported for this. |
| `AIRFLOW__CORE__EXECUTOR` | `LocalExecutor` |
| `AIRFLOW__CORE__LOAD_EXAMPLES` | `"false"`, no bundled example DAGs |
| `AIRFLOW__CORE__PARALLELISM` | `"4"`, at most 4 tasks running at once across all DAGs (Airflow's default is 32). Set once in the shared block. Check it with `airflow config get-value core parallelism`. |
| `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` | `http://airflow-api-server:8080/execution/`. Tasks run inside the scheduler container and report to the api-server. The default is `localhost`, which would be the scheduler itself, so it uses the service name. |
| `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS` | `admin:admin` means username `admin` with the role `admin`. It is not a password. |
| `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE` | Path inside the container of the JSON file holding that user's password |

### Secrets

None of these values are in the Compose file or in git. They live in `.env` and in `simple_auth_passwords.json`, both git-ignored.

| `.env` name | Made by | Fed into | Purpose |
|---|---|---|---|
| `AIRFLOW_DB_PASSWORD` | typed by hand | `POSTGRES_PASSWORD` of `airflow-db`, and the connection URL | Database login for the metadata database |
| `RATES_DB_PASSWORD` | typed by hand | `POSTGRES_PASSWORD` of `rates-db` | Login for our data database |
| `AIRFLOW_FERNET_KEY` | `openssl rand -base64 32`, then `tr '+/' '-_'` | `AIRFLOW__CORE__FERNET_KEY` | Encrypts passwords stored in Airflow Connections |
| `AIRFLOW_JWT_SECRET` | `openssl rand -hex 32` | `AIRFLOW__API_AUTH__JWT_SECRET` | One shared secret: the scheduler signs task tokens, the api-server checks them with the same secret. It must be identical in both. (Airflow also supports asymmetric keys, which we do not use.) |
| `AIRFLOW_API_SECRET_KEY` | `openssl rand -hex 32` | `AIRFLOW__API__SECRET_KEY` | The api-server's own signing key |

| File | Content | Purpose |
|---|---|---|
| `simple_auth_passwords.json` | `{"admin": "<password>"}`, typed by hand | The password for signing in to the UI as `admin`. Create it before the first `up`: if the file is missing, Docker creates a directory with that name and the mount breaks. The file must also be **writable by the container user** (`chmod 666`): the simple auth manager opens it in append mode, and the container's `airflow` user (ID 50000) is not the owner (ID 1000), so with mode 644 the api-server crashed with `PermissionError`. The `{"admin": "<password>"}` format was accepted on first start. |

The names with a single underscore (`AIRFLOW_DB_PASSWORD`) are our own, read by Compose only. The names with double underscores are read by Airflow.

The secrets are not fetched from anywhere. They are random strings we generate, and the only requirement is that they stay private and are the same in every service that uses them. They have nothing to do with the contents of either database.

The login is only for the UI: view DAGs and runs, trigger, pause and unpause, read logs. DAG code is not edited there. DAG files are `.py` files in `./dags`, edited on the host and picked up by the dag-processor.

### Volumes and mounts

| Line | Type | Meaning |
|---|---|---|
| `airflow-db-data:/var/lib/postgresql/data` | Named volume | Metadata database files, kept when the container is removed |
| `rates-db-data:/var/lib/postgresql/data` | Named volume | Rates database files |
| `airflow-logs:/opt/airflow/logs` | Named volume | Task logs, kept between restarts |
| `./dags:/opt/airflow/dags` | Bind mount of a folder | Our DAG files, live, on every Airflow container |
| `./simple_auth_passwords.json:/opt/airflow/simple_auth_passwords.json` | Bind mount of a file | The UI password file |

Format is `source:destination-in-container`. A source starting with `./` is a path on the host. A bare name is a Docker-managed volume, which must also be declared under the top-level `volumes:`.

### What talks to what, once running

- The dag-processor reads `./dags` and saves each DAG's shape to `airflow-db`.
- The scheduler reads `airflow-db`, starts tasks as its own subprocesses, and writes their logs to `airflow-logs`.
- Tasks report their state to the api-server through the execution API URL, with a JWT token. A task's `print` output appears in the **scheduler** container's log, which confirms that with LocalExecutor the task runs inside the scheduler container.
- The api-server reads `airflow-db` for the UI, and reads task log files from the shared `airflow-logs` volume. The scheduler container also runs a small log server on port 8793. My understanding, not tested, is that the api-server asks it for a log only when the file is not on its own disk.
- The processes share state through the database.
- A task process loads the `.py` DAG file again when it runs (the log shows `Filling up the DagBag from /opt/airflow/dags/...`). A new file is found by a scan every 300 s (`[dag_processor] refresh_interval`). A known file is re-parsed about every 30 s (`min_file_process_interval`), and in our test an edit to it was parsed within about a second (the dag-processor log shows a parse right after each edit).

### Hardening: health checks, restart policy, limits, parallelism

Added on 2026-11-28 and checked with `docker inspect` and `docker stats`.

| Item | Setting | Notes |
|---|---|---|
| Health check, api-server | `curl --fail http://localhost:8080/api/v2/monitor/health` | `curl` is a general HTTP tool, the address is Airflow's REST API. It passes on HTTP 200 even though the triggerer reports `unhealthy`, so it proves the api-server answers and reaches the database. |
| Health check, scheduler and dag-processor | `airflow jobs check --job-type SchedulerJob` (or `DagProcessorJob`) with `--hostname "$$HOSTNAME"` | An Airflow CLI command. Each component writes a row to the `job` table and updates `latest_heartbeat`. The command exits 0 when it finds a live job of that type. `$$` is the Compose escape for a literal `$`. The container has no `hostname` program, but Docker sets the `HOSTNAME` variable. |
| Health check settings | `interval 30s`, `timeout 10s` (30 s for the CLI checks), `retries 5`, `start_period 30s` | `retries` is part of `healthcheck`: 5 failed checks in a row mark the container `unhealthy`. Docker only marks it. It does not restart it. |
| Restart policy | `unless-stopped` on the five long-running services, `"no"` on `airflow-init` | Restarts after an exit (a crash or an out-of-memory kill with code 137), not after `unhealthy`. After a reboot it works only when the Docker engine runs: inside WSL it starts with the distro, on a VPS with the machine. |
| Memory and CPU limits | scheduler 1 GiB and 1 core, api-server 768 MiB and 1 core, dag-processor 768 MiB and 1 core, `airflow-db` 512 MiB and 1 core, `rates-db` 256 MiB and 0.5 core | `deploy.resources.limits` in each service. Idle use was 20 to 400 MiB. The numbers are a first estimate and have not been stressed. |
| `parallelism` | 4 | See section 6 |

The limits are per **container**, not per task. With LocalExecutor every task is a subprocess of the scheduler container and shares its 1 GiB and 1 core. A memory overrun kills a process in that container, which could be the task (return code -9) or the scheduler itself (exit 137, then the restart policy starts it again). A CPU overrun throttles the whole container, which can slow the scheduler's heartbeat. A limit for a single task is possible only when each task has its own pod, as with the Kubernetes executor.

### The `rates_db` connection (stored in the UI)

A Connection is a named set of connection details. The DAG uses only the name (`PostgresHook(postgres_conn_id="rates_db")`), so the code holds no secret.

| Field | Value |
|---|---|
| Connection ID | `rates_db` |
| Type | Postgres |
| Host | `rates-db` (the service name, not `localhost`, because the task runs inside the scheduler container) |
| Database, Login | `rates`, `rates` |
| Port | `5432` |
| Password | typed into the UI by the user, stored encrypted in the `connection` table with the fernet key |

There were two choices: stored in the database (chosen) or an `AIRFLOW_CONN_RATES_DB` environment variable fed from `.env`. The environment variable keeps one copy of the password and is invisible in the UI. The database copy is typed a second time and is lost if the `airflow-db` volume is deleted. If `AIRFLOW_FERNET_KEY` ever changes, stored connections cannot be decrypted and must be entered again.

To check a connection without printing the password, query only the other columns: `SELECT conn_id, host, port, schema, login FROM connection;`. The CLI `airflow connections list` and `get` can print the password, so avoid them here.

### Compose behaviour worth remembering

- Container names are `<project>-<service>-<number>`. The project name is the folder name, and the number is the replica number. `--scale` starts copies of a container. They are independent, writable copies, not database replicas, so it suits stateless services only.
- `docker compose up -d` leaves a container alone if its definition is unchanged, and recreates it if the definition changed. Data in named volumes survives either way.
- `docker compose config --quiet` validates the file and prints nothing when it is fine. Never run plain `docker compose config` here: it prints every secret value.

### How to answer "how do I set up Airflow in Docker?"

Short answer: Airflow is a database plus a few processes that share one image. In Compose, run a Postgres container with a health check for the metadata, a one-shot init container that runs `airflow db migrate` and exits, then the api-server, scheduler and dag-processor from the same image with identical settings. Mount a dags folder, keep secrets in a git-ignored `.env`, and publish only the UI port on localhost.

Recipe:

1. Postgres for the metadata, with a health check and a named volume.
2. `airflow db migrate` once, as its own service waiting for the database to be healthy.
3. Generate the fernet key, JWT secret and API secret key into `.env`, and set up a login.
4. Define api-server, scheduler and dag-processor from one shared block, each waiting for init to exit 0.
5. Mount `dags` and a logs volume.
6. `docker compose up -d`, then open `127.0.0.1:8080`.

### Reusing this file for another project

Reusable as is: `airflow-db`, `airflow-init`, the three Airflow services, the shared block. Change per project: the data database (`rates-db`), the `dags` content, every secret in `.env`, the password file, the image tag, and the host port if it clashes. It is a template for one machine with LocalExecutor. The simple auth manager is for local use (plaintext passwords, generated passwords printed to logs), so a public server needs a real auth manager and HTTPS. A Kubernetes deployment is a different setup.

### Still open

- The full idempotence test: run the same backfill with `--reprocess-behavior completed` and confirm the table stays at 18 rows.
- A stress test of the memory and CPU limits, for example a large backfill while watching `docker stats`.
- When to `git init` the project, with the personal identity. `.env` and `simple_auth_passwords.json` are already git-ignored.
- Deployment to the Oracle free-tier VPS: its size and CPU type are unknown. An ARM machine needs multi-platform images. It also needs a real auth manager and HTTPS in front of the UI.

## 8. The DAG for this project

The file is `dags/exchange_rates_daily.py`. It loads daily exchange rates from the free Frankfurter API (`https://api.frankfurter.dev/v1`, no key) into `rates-db`. The older address `api.frankfurter.app` answers HTTP 301, so use the `.dev/v1` one.

```
check_table -> fetch_rates -> load_rates -> check_rows
```

### Decisions

| Decision | Choice |
|---|---|
| Base and currencies | EUR to USD, GBP, INR |
| Schedule | Daily at 06:00 UTC (`CronTriggerTimetable("0 6 * * *", timezone="UTC")`) |
| `catchup` and `max_active_runs` | `catchup=False`, `max_active_runs=1`. Past days are loaded with a backfill. |
| Retries | 2, with a 5 minute delay. `check_table` has 0, because a retry cannot create a table. |
| Table owner | Option B: the table is created once by `sql/001_create_exchange_rates.sql`, outside the daily DAG. The DAG only checks that it exists and fails with a clear message if not. |

### The table

```sql
CREATE TABLE IF NOT EXISTS exchange_rates (
    rate_date date NOT NULL, base char(3) NOT NULL, currency char(3) NOT NULL,
    rate numeric(18,8) NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (rate_date, base, currency)
);
```

`numeric` is exact, `float` would round. The primary key makes the load idempotent.

### The tasks

| Task | What it does |
|---|---|
| `check_table` | `SELECT to_regclass('public.exchange_rates')` returns `NULL` when the table is missing, and the task raises an error that names the setup file |
| `fetch_rates` | `requests.get` to the API for the day before the run, with `timeout=30` and `raise_for_status()`. Returns the API's `date`, `base` and `rates` as a small XCom. |
| `load_rates` | For each currency, an upsert: `INSERT ... ON CONFLICT (rate_date, base, currency) DO UPDATE SET rate = EXCLUDED.rate, loaded_at = now()`, through `hook.run(sql, parameters=...)` |
| `check_rows` | Counts the rows for that date and base over a new connection, and fails unless there are 3. This also proves the load was committed. |

The hook methods used: `PostgresHook(postgres_conn_id=...)` (looks up the Connection, does not connect yet), `get_first(sql, parameters)` (first row as a tuple), `run(sql, parameters=...)` (runs a statement). They come from `DbApiHook`, so they work the same for other SQL databases. `%s` placeholders pass the values separately from the SQL text.

### Dates: verified facts

| Fact | Evidence |
|---|---|
| A weekend date returns Friday's rates | Requests for Saturday 2026-11-21 and Sunday 2026-11-22 returned `date` 2026-11-20 |
| A future date is an error | 2026-12-25 returned HTTP 404 `{"message":"not found"}` |
| A manual run has no logical date | The context has **no `logical_date` key at all** (not `None`), so `ctx["logical_date"]` raised `KeyError`. The code uses `ctx.get("logical_date") or ctx["dag_run"].run_after`. |

The ECB publishes each day's rates in the afternoon, so at 06:00 UTC the same day's rates do not exist yet. A run with date D therefore fetches D minus 1. Weekend runs fetch Friday again, and the primary key keeps the repeat from adding rows.

### Runs so far

- Unpausing the DAG created one scheduled run by itself for the latest missed slot (`catchup=False` still creates the most recent one).
- A backfill of 2026-11-23 to 2026-11-27 created 4 runs. The 11-27 run already existed, and the default `--reprocess-behavior none` skips existing runs. All succeeded in under 12 seconds.
- `rates-db` holds 18 rows: 6 dates (2026-11-20, 23, 24, 25, 26, 27) times 3 currencies, and none for the weekend.
- A manual run for a date that was already loaded left the table at 18 rows.

### Backfill command

```
airflow backfill create --dag-id exchange_rates_daily --from-date 2026-11-23 --to-date 2026-11-27 --max-active-runs 2 [--dry-run]
```

Run it inside the scheduler container (`docker compose exec -T airflow-scheduler airflow ...`). The window includes both ends. `--reprocess-behavior` is `none` (missing runs only), `failed` or `completed` (all runs again).

## 9. CPU, memory, limits and pool slots

How much computer a task gets, and how Airflow keeps the total under what the cluster allows. This applies to the Kubernetes executor, where every task instance runs in its own pod. Values in the examples are illustrative.

### Units

`1 CPU = 1 core = 1000m`. The `m` means millicores, so `500m` is half a core and `2` is two cores. Memory uses `Mi` and `Gi` (`8Gi` is 8 gibibytes, about 8.6 GB).

### Request and limit

Every pod states two numbers for CPU and two for memory, set independently of each other.

| | Meaning | If exceeded |
|---|---|---|
| **Request** | What Kubernetes **reserves** when it picks a node for the pod | Allowed when the node has spare capacity |
| **Limit** | The **ceiling** the pod may not pass | CPU: throttled (slower). Memory: killed (return code -9, exit 137) |

Nothing scales a pod automatically. Its real usage rises and falls with its work, between zero and the limit.

```mermaid
flowchart LR
    node["Node with free room for the requests"]
    subgraph pod["One task pod"]
        direction TB
        cpu["CPU: request 0.5 core reserved, limit 2 cores ceiling"]
        mem["Memory: request 2Gi reserved, limit 8Gi ceiling"]
    end
    thr["CPU over 2 cores: throttled, runs slower"]
    oom["Memory over 8Gi: killed, exit 137"]

    node --> pod
    pod --> thr
    pod --> oom
```

### Pool slots

A **pool** is a named bucket of slots inside Airflow. Kubernetes never sees it. Here the pool is a CPU budget:

`pool_slots` for a task = its **CPU limit in cores, rounded up, minimum 1**.

| CPU limit | Cores | Pool slots |
|---|---|---|
| 250m | 0.25 | 1 (minimum) |
| 500m | 0.5 | 1 |
| 1 | 1 | 1 |
| 1500m | 1.5 | 2 (rounded up) |
| 2 | 2 | 2 |
| 3 | 3 | 3 |

Slots use the **limit**, not the request, because the namespace quota adds up the limits of all pods.

### Worked example: request 500m, limit 2 cores, pool of 40 slots

Each task takes 2 slots, so 40 / 2 = **20 tasks** can run at once, not 80.

| Counting by | Tasks allowed | CPU reserved (requests) | CPU if every task uses its limit |
|---|---|---|---|
| Request (0.5), not used | 80 | 40 cores | 160 cores, four times the budget |
| Limit (2), what Airflow does | 20 | 10 cores | 40 cores, exactly the budget |

At 20 tasks only 10 cores are actually reserved, so the pool is strict. The gap comes from the 4 times ratio between limit and request. If most tasks never need 2 cores, a lower limit lets more tasks run at once. `parallelism` (the global task cap) still applies as well, so the number running is the smaller of the two limits.

### The chain from pool to node

```mermaid
flowchart TD
    subgraph AF["Airflow side"]
        pool["Pool: 40 slots, 1 slot = 1 core of CPU limit"]
        task["Task with CPU limit 2 takes 2 slots"]
    end
    subgraph K8["Kubernetes side"]
        quota["Namespace quota: total of all limits must stay under the cap"]
        sched["Scheduler places the pod on a node that has its request free"]
        node["Node enforces the limit while the task runs"]
    end

    pool -->|"slots free? start the task"| task
    task -->|"create pod: request 500m, limit 2"| quota
    quota -->|"room left: pod admitted"| sched
    sched --> node
```

1. Airflow's pool decides whether a task may start.
2. Kubernetes admits the pod if the namespace quota has room.
3. The scheduler places it on a node with enough unreserved **request**.
4. The node enforces the **limit** while the task runs.

### Quota, pool and nodes

- A **namespace** is a logical group of pods in a cluster. It does not own nodes. Nodes belong to the cluster and all namespaces share them.
- A **quota** is a spending cap on the namespace, for example "all pods here may total 20 cores of limits". It does not dedicate hardware.
- The pool must be **smaller** than the quota minus the limits of Airflow's own pods (scheduler, api-server, dag-processor and so on). Example: quota 20 cores, Airflow's own pods 5 cores, so 15 are left for tasks, and a pool of about 11 slots keeps a buffer of roughly 25%.
- Nothing checks that the pool matches the quota. Someone keeps the two numbers in step by hand.

### The pool covers CPU only. What guards memory?

| When | Guard | If it fails |
|---|---|---|
| DAG import | A parse-time check that the memory limit fits the per-pod cap | The DAG fails to load, visibly |
| Pod creation | The namespace memory quota, plus a per-pod memory cap | Kubernetes refuses the pod (403). It is retried or the task fails, depending on settings. |
| Placement | The pod's memory **request** must fit on some node | The pod waits as pending |
| While running | The pod's memory **limit** | The task is killed (exit 137) |

A task belongs to **one** pool, so you cannot have both a CPU pool and a memory pool. Options: do the arithmetic (tasks that can run at once times memory limit must fit the memory quota), cap concurrency with `max_active_tis_per_dag` or `parallelism`, or weight `pool_slots` by whichever resource is tighter.

### Which resource is the tight one?

The one that runs out first. CPU and memory are chosen separately per pod, so it depends on the tasks. With a toy quota of 20 cores and 80 GiB:

| Task | Fits by CPU | Fits by memory | Runs out first |
|---|---|---|---|
| 2 cores, 4Gi | 10 | 20 | CPU |
| 1 core, 8Gi | 20 | 10 | Memory |

To find it for real, add up the limits of everything running at the busiest moment and compare each total with its quota. A GPU is a third, separate resource, requested in whole cards (`nvidia.com/gpu`). Batch jobs like ours need only CPU and memory.

### How do you know what a task needs?

You do not know up front. Start with a reasonable guess, run on production-sized data, measure CPU and memory usage while it runs, set the request near typical usage and the limit above the peak with headroom, and re-check when data grows.

| What you see | Meaning | What to try |
|---|---|---|
| Killed (return code -9, exit 137) | Memory went over the limit | Do less work per step (smaller chunks), or raise the memory limit |
| Slow while CPU sits at the limit | CPU throttling | Raise the CPU limit (it takes more pool slots) |
| Usage far below the request | Reserved more than needed | Lower the request |
| Rejected, or pending | Quota or per-pod cap exceeded, or no node has room | Lower limits, shrink the pool, or ask for more quota |

More memory is not always the fix. A copy job kept running out of memory because the whole result set was read at once, so its chunk size limited nothing. Reading the data as a stream fixed it.

## 10. What a productionised DAG looks like (anonymised reference)

This is a generic sketch written for these notes, based on the pattern of a real production DAG. Names, numbers and tables are illustrative, and no company code is copied. It runs on the Kubernetes executor, so each task gets its own pod.

Requests, limits, pool slots, the namespace quota and the per-pod cap are explained in section 9.

### The sketch

```python
from datetime import timedelta
from airflow import DAG
from airflow.models import Variable
from airflow.providers.standard.operators.python import PythonOperator
from airflow.timetables.interval import CronDataIntervalTimetable
from kubernetes.client import models as k8s

ENV = Variable.get("env", default_var="dev").upper()
IS_PROD = ENV == "PROD"
TABLES = ["orders", "customers", "invoices"]
QUOTA_POOL = "cpu_budget_pool"

CPU_LIMIT = "2" if IS_PROD else "1"
MEMORY_LIMIT = "8Gi" if IS_PROD else "4Gi"
assert_memory_within_namespace_cap(MEMORY_LIMIT)    # fails at parse time, not at run time

resource_config = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(containers=[
    k8s.V1Container(
        name="base",                                  # tasks run in the 'base' container
        resources=k8s.V1ResourceRequirements(
            limits={"cpu": CPU_LIMIT, "memory": MEMORY_LIMIT},
            requests={"cpu": "500m", "memory": "2Gi"},
        ),
    )
]))}

POOL_SLOTS = pool_slots_for_cpu(CPU_LIMIT)            # 1 slot = 1 core, rounded up

default_args = {"pool": QUOTA_POOL, "pool_slots": 1, "retries": 0,
                "on_failure_callback": page_on_failure}

with DAG(
    dag_id="copy_source_to_storage",
    default_args=default_args,
    schedule=CronDataIntervalTimetable("*/15 * * * *", timezone="UTC"),
    max_active_runs=1,
    catchup=False,
    tags=[f"PLATFORM_{ENV}"],
) as dag:
    refresh_metadata = PythonOperator(
        task_id="refresh_metadata", python_callable=refresh_metadata_fn,
        executor_config=resource_config, pool=QUOTA_POOL, pool_slots=POOL_SLOTS)

    extract = PythonOperator.partial(
        task_id="extract", python_callable=extract_table,
        retries=4, retry_delay=timedelta(seconds=10),
        max_active_tis_per_dag=6,
        executor_config=resource_config, pool=QUOTA_POOL, pool_slots=POOL_SLOTS,
    ).expand(op_args=[[t] for t in TABLES])           # one task instance per table

    load = PythonOperator.partial(
        task_id="load", python_callable=load_table, retries=1,
        retry_delay=timedelta(seconds=10), max_active_tis_per_dag=6,
        executor_config=resource_config, pool=QUOTA_POOL, pool_slots=POOL_SLOTS,
    ).expand(op_args=[[t] for t in TABLES])

    quality_checks = PythonOperator(task_id="quality_checks", python_callable=run_checks)

    summary = PythonOperator(task_id="record_run_summary", python_callable=summarise_run,
                             trigger_rule="all_done")  # runs even if upstream tasks failed

    refresh_metadata >> extract >> load >> quality_checks
    summary.set_upstream([t for t in dag.tasks if t is not summary])   # the only leaf task
```

### Why each part is there

| Part | Reason |
|---|---|
| `IS_PROD` switches the CPU and memory values | One file for every environment, with smaller pods outside production |
| `assert_memory_within_namespace_cap(...)` | A bad memory value breaks the DAG import, which is visible, instead of every pod being rejected silently at runtime |
| `pod_override` on the `base` container | Per-task requests and limits. This is how the Kubernetes executor sizes a task's pod. |
| A shared pool, with `pool_slots` derived from the CPU limit | Airflow's `parallelism` counts tasks, not cores. Weighting by CPU keeps the total CPU limit under the quota, and the slot count is read from the same CPU value so the two cannot drift apart. |
| `max_active_tis_per_dag` | Caps how many mapped task instances run at once |
| `.expand(...)` (dynamic task mapping) | One task instance per table, created at run time |
| `retries` per task | More retries on the flaky extract, fewer on the load |
| `max_active_runs=1` and `catchup=False` | A slow run never overlaps the next one, and downtime does not trigger a flood of missed runs |
| The final summary task with `trigger_rule="all_done"`, and the only leaf | Decides the run's final state in one place, so one failing pipeline pages once instead of once per task |
| Environment-keyed values, connections from a secret backend | No passwords or hostnames in the code |
| Smaller chunks for big tables | A server-side cursor reading N rows at a time keeps memory under the pod limit |

The pool only counts CPU. Memory is protected separately, by the pod limit, the parse-time check, and chunking.

### Locally, with Docker

The LocalExecutor has no pods, so `executor_config` and `pod_override` do not apply. The equivalents in our project are a container memory and CPU limit in the compose file, a low `parallelism`, and `max_active_runs=1`.

## 11. Investigating a problem: where to look

Work from the outside in: containers, then the run, then the log file. This order found every fault we hit.

| Step | Command (run in the project folder) | Purpose |
|---|---|---|
| 1 | `docker compose ps -a` | Is every container alive? `-a` includes stopped ones. `Exited (1)` is an error. A missing row means it never started, or it is stopped and `-a` was left out. |
| 2 | `docker compose logs --tail 30 airflow-scheduler` | What a service printed. Replace the service name. `-f` follows. Read from the bottom up, an error is usually near the end. |
| 3 | `docker compose logs \| grep -E "\[(error\|critical) "` | Only error-level lines. Search by **level**: searching for the word `error` also matches names such as `uvicorn.error`. |
| 4 | `docker compose exec -T airflow-scheduler find /opt/airflow/logs -type f` | List the task log files, one per task attempt |
| 5 | `docker compose exec -T -w /opt/airflow/logs airflow-scheduler sh -c 'cat dag_id=<dag>/run_id=*<part>*/task_id=<task>/attempt=1.log'` | Read one task log. Each line is a JSON record: read `event`, `level`, `logger`. |
| - | `docker compose exec -T airflow-scheduler airflow dags list-runs <dag>` | State of the runs. The run ID wraps over two lines in the table, so do not `grep` the whole ID. |
| - | `docker compose exec -T airflow-scheduler airflow tasks states-for-dag-run <dag> <run_id>` | State of each task |

Where to look first, by symptom:

| Symptom | First log |
|---|---|
| A DAG does not appear, or shows an import error | `airflow-dag-processor`, and `airflow dags list-import-errors` |
| A run stays `queued` or `scheduled` | `airflow-scheduler` |
| A task failed | The task log file. With LocalExecutor, also the scheduler container log. |
| UI, login or port fails | `airflow-api-server` |
| Everything fails | `airflow-db`, then `docker compose ps -a` |

Two kinds of log exist. The container output is what the process prints and Docker keeps it only while the container exists. The task log files are on the `airflow-logs` named volume, one file per task attempt (`dag_id=.../run_id=.../task_id=.../attempt=N.log`). The UI Logs tab reads the files, because the api-server mounts the same volume. The volume is stored by Docker at `/var/lib/docker/volumes/airflow-batch-demo_airflow-logs/_data` inside WSL, owned by root, so it is not visible in the project folder. Use a container or the UI.

With the Kubernetes executor the picture changes: a task runs in its own pod, so its output is in that pod's log (`kubectl logs`), the scheduler log shows only executor events, and because a finished pod is usually removed, logs must go to remote storage.

`airflow dags test` runs the task inside the command's own process and prints to the terminal. It writes no log file, so the UI shows "Log file not found on worker" for that run. A run started through the scheduler (UI Trigger, `airflow dags trigger`, a backfill, the schedule) does write a file.

## 12. What went wrong and what it taught

| Fault | Symptom | Cause | Fix |
|---|---|---|---|
| Compose file missing | `docker compose config` had nothing to check | The handoff note said it existed, but it did not | Created it. Check the folder before trusting a note. |
| api-server exited | Missing from `docker compose ps`. `ps -a` showed `Exited (1)` and the log ended with `PermissionError: ... simple_auth_passwords.json`. | The simple auth manager opens its password file in append mode (`"a+"`), which needs write access, even when no password is written. The file was owned by user 1000 with mode 644 and the container runs as user 50000. | `chmod 666` on the file |
| Connection refused | `connection to server at "172.21.0.2", port 5418 failed` | The saved Connection had the wrong port (5418, then 5402, a typing slip in the number field). The name lookup had worked, so the host was right. | Read the stored row with SQL (never the password), correct the port to 5432, confirm in the table, run again |
| `KeyError: 'logical_date'` | `fetch_rates` went to `up_for_retry` | A manual run has no logical date and the context has no such key | `ctx.get("logical_date") or ctx["dag_run"].run_after`. A retry loads the fixed file, so a code fix reaches a retry. |
| "Log file not found on worker" | The UI Logs tab for a `check_rates_db` run | That run came from `airflow dags test`, which writes no file | Open a run that went through the scheduler |
| Pasted command hung | `cat` waited, then the path ran as a command | A long command was broken over two lines by the copy | Keep the command on one line, or use a shorter form with `-w` and a `*` |
| New DAG not visible | An empty list for up to 5 minutes | New files are scanned every 300 s | Wait, or run `airflow dags reserialize` |

Habits that worked: read the last line of a traceback first, check the stored state with a query instead of guessing, test a claim against the real stack before writing it down, and keep secrets out of every command that prints.
