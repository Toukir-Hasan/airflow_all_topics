# Apache Airflow 3 Tutorial

A hands-on tutorial project covering core Apache Airflow 3 concepts using the TaskFlow API, Docker Compose, and CeleryExecutor. Each DAG in the `dags/` folder demonstrates a specific feature — from basic task sequencing to full DAG orchestration.

---

## Tech Stack

| Component | Version |
|-----------|---------|
| Apache Airflow | 3.2.2 |
| Executor | CeleryExecutor |
| Message Broker | Redis 7.2 |
| Metadata DB | PostgreSQL 16 |
| Python | ≥ 3.11 |
| Package Manager | [uv](https://github.com/astral-sh/uv) |

---

## Project Structure

```
airflow_tutorial/
├── dags/
│   ├── first_dag.py          # Basic sequential DAG (TaskFlow API intro)
│   ├── second_dag.py         # Extended sequential DAG (5 tasks)
│   ├── schedualing.py        # Scheduling with cron + catchup
│   ├── xcom_auto.py          # XCom: automatic push/pull via return values
│   ├── xcom_manual.py        # XCom: manual push/pull via kwargs/ti
│   ├── parallel_task.py      # Parallel tasks: fan-out ETL pattern
│   ├── branch.py             # Branching: conditional task execution
│   ├── incremental.py        # Incremental loading with data intervals
│   ├── dag_orcha_parent.py   # DAG orchestration: parent trigger DAG
│   ├── dag_orcha_1.py        # DAG orchestration: child DAG 1
│   └── dag_orcha_2.py        # DAG orchestration: child DAG 2
├── config/
│   └── airflow.cfg           # Airflow configuration file
├── plugins/                  # Custom Airflow plugins (empty by default)
├── logs/                     # Airflow task logs (gitignored)
├── docker-compose.yaml       # Full Airflow stack via Docker Compose
├── pyproject.toml            # Python project metadata (uv)
└── .env                      # Environment variables (see setup below)
```

---

## Getting Started

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and Docker Compose
- At least **4 GB RAM** and **2 CPUs** allocated to Docker
- At least **10 GB** free disk space

### 1. Clone the Repository

```bash
git clone <your-repo-url>
cd airflow_tutorial
```

### 2. Create the `.env` File

Create a `.env` file in the root directory with the following variables:

```env
AIRFLOW_UID=50000
FERNET_KEY=<your-fernet-key>
AIRFLOW__API_AUTH__JWT_SECRET=airflow_jwt_secret
AIRFLOW__API_AUTH__JWT_ISSUER=airflow
```

To generate a Fernet key:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 3. Start the Stack

```bash
docker compose up airflow-init   # Run once to initialize the DB and create admin user
docker compose up -d             # Start all services in the background
```

### 4. Access the Airflow UI

Open [http://localhost:8080](http://localhost:8080) in your browser.

- **Username:** `airflow`
- **Password:** `airflow`

### 5. Stop the Stack

```bash
docker compose down              # Stop containers
docker compose down -v           # Stop containers AND remove volumes (fresh start)
```

---

## DAG Catalog

### 1. `first_dag.py` — Basic Sequential DAG

**DAG ID:** `first_dag`

Introduces the TaskFlow API (`@dag`, `@task`). Three tasks run one after another using the `>>` operator.

```
first_task >> second_task >> third_task
```

---

### 2. `second_dag.py` — Extended Sequential DAG

**DAG ID:** `version_dag`

Same pattern as `first_dag` but extended to five tasks. Good for understanding linear dependency chains.

```
first_task >> second_task >> third_task >> fourth_task >> fifth_task
```

---

### 3. `schedualing.py` — Scheduling & Catchup

**DAG ID:** `first_schedule_dag`

Demonstrates how to schedule a DAG with a cron expression and enable **catchup** to backfill missed runs since the `start_date`.

```python
schedule="@daily"
catchup=True
is_paused_upon_creation=False
```

---

### 4. `xcom_auto.py` — XCom (Automatic)

**DAG ID:** `xcoms_dag_auto`

Shows how Airflow automatically handles XCom passing when tasks **return values** and downstream tasks declare matching parameters. No manual `xcom_push`/`xcom_pull` needed.

```
first_task() → second_task(data) → third_task(data)
```

---

### 5. `xcom_manual.py` — XCom (Manual via kwargs)

**DAG ID:** `xcoms_dag_kwargs`

Demonstrates the explicit approach: using `ti.xcom_push(key, value)` and `ti.xcom_pull(task_ids, key)` through `**kwargs`. Useful when you need fine-grained control over keys and task references.

---

### 6. `parallel_task.py` — Parallel Tasks (Fan-Out/Fan-In)

**DAG ID:** `parallel_dag`

An ETL pipeline where a single extract task feeds three parallel transform tasks (API, DB, S3), which all converge into one load task.

```
extract_task >> [transform_api, transform_db, transform_s3] >> load_task
```

---

### 7. `branch.py` — Conditional Branching

**DAG ID:** `branch_dag`

Extends the parallel ETL pattern with a `@task.branch` decision node. Based on a `weekend_flag` pulled from XCom, the DAG either runs `load_task` or `no_load_task` — skipping the other path entirely.

```
extract >> [transform_api, transform_db, transform_s3] >> decider >> [load_task | no_load_task]
```

---

### 8. `incremental.py` — Incremental Data Loading

**DAG ID:** `incremental_load_dag`

Uses `CronDataIntervalTimetable` and the `data_interval_start` / `data_interval_end` context variables to simulate incremental data fetching. Runs daily from June 1–6, 2026 with catchup enabled.

```python
schedule=CronDataIntervalTimetable("@daily", timezone="America/New_York")
catchup=True
```

---

### 9. `dag_orcha_*.py` — DAG Orchestration

**DAG IDs:** `dag_orchestrate_parent`, `first_orchestrator_dag`, `second_orchestrator_dag`

Demonstrates inter-DAG orchestration using `TriggerDagRunOperator`. The parent DAG triggers two child DAGs sequentially and waits for each to complete before moving on.

```
trigger_first_orchestrator_dag >> trigger_second_orchestrator_dag
```

> **Note:** Both child DAGs (`first_orchestrator_dag`, `second_orchestrator_dag`) must be **unpaused** in the Airflow UI before triggering the parent, otherwise triggered runs will remain in a `queued` state.

---

## Services Overview (Docker Compose)

| Service | Role | Port |
|---------|------|------|
| `airflow-apiserver` | REST API + Airflow UI | `8080` |
| `airflow-scheduler` | Schedules DAG runs | — |
| `airflow-dag-processor` | Parses DAG files | — |
| `airflow-worker` | Executes tasks (Celery) | — |
| `airflow-triggerer` | Handles deferrable operators | — |
| `postgres` | Airflow metadata database | `5432` (internal) |
| `redis` | Celery message broker | `6379` (internal) |
| `flower` *(optional)* | Celery monitoring UI | `5555` |

To enable Flower:

```bash
docker compose --profile flower up -d
```

---

## Concepts Covered

- TaskFlow API (`@dag`, `@task`, `@task.python`, `@task.bash`, `@task.branch`)
- Task dependencies with `>>` operator and fan-out lists
- XCom: automatic (return values) and manual (`ti.xcom_push` / `ti.xcom_pull`)
- Scheduling: cron expressions, `start_date`, `catchup`, `is_paused_upon_creation`
- Incremental loading with `data_interval_start` / `data_interval_end`
- Parallel task execution (fan-out / fan-in)
- Conditional branching with `@task.branch`
- DAG orchestration with `TriggerDagRunOperator`
- CeleryExecutor setup with Redis and PostgreSQL via Docker Compose
