# Person 4: Infrastructure (Docker, Airflow, CI, integration tests)

This layer does not change what the pipeline computes. It makes the pipeline
**run the same way everywhere**, **run in the right order automatically**, and
**get tested on every change**.

| Question | Tool | Files |
|---|---|---|
| Where does it run? | Docker | `Dockerfile`, `.dockerignore`, `docker-compose.yml`, `docker/postgres/init-databases.sh` |
| In what order, with retries? | Airflow | `dags/credit_pipeline.py` |
| Is the code still correct after a change? | GitHub Actions CI | `.github/workflows/ci.yml` |
| Do the pieces fit together? | Integration test | `tests/test_end_to_end.py` |

## 1. Run everything with Docker

Requirements: Docker Desktop with **at least 8 GB of memory** (12 GB recommended;
Settings → Resources) and about 4 GB of free disk for the full dataset.

```bash
cp .env.example .env          # then change the passwords in .env
docker compose up -d --build  # first run takes several minutes
docker compose ps             # postgres healthy; webserver and scheduler running
```

| Service | Purpose |
|---|---|
| `postgres` | PostgreSQL 16: the `credit` database (pipeline data) and the `airflow` database (Airflow's own records) |
| `airflow-init` | One-time setup: creates Airflow's tables and the admin login, then exits |
| `airflow-webserver` | Airflow website at http://localhost:8080 |
| `airflow-scheduler` | Runs the DAG's tasks |

**Why one image for Airflow and the pipeline:** the image starts from the official
Airflow image and adds `requirements.txt`, so every task runs with the same Python
and library versions on every machine. The project folder is mounted into the
containers, so code changes are picked up without rebuilding (rebuild with
`--build` only when `requirements.txt` changes).

Stop with `docker compose down`. Data in PostgreSQL survives (named volume
`pgdata`). `docker compose down -v` deletes the database too.

### Database logins (least privilege)

`docker/postgres/init-databases.sh` runs once, when the database volume is first created:

| Login | Access | Used by |
|---|---|---|
| `airflow` | Owns the `airflow` database only | Airflow |
| `POSTGRES_USER` (default `credit_app`) | Owns the `credit` database and schema; loads data | `src/storage/load.py`, `src/modeling/analyze.py` |
| `dashboard_reader` | **SELECT only** on every table and view in `credit` | Dashboard (Person 5) |

Passwords come from `.env` (never committed). Changing them in `.env` after the
first start does not update the database; run `docker compose down -v` and start
again to recreate it.

**Dashboard connection (Person 5):** host `localhost`, port `5432`, database
`credit`, user `dashboard_reader`, password `DASHBOARD_DB_PASSWORD` from `.env`.
Read from `credit.loan_analysis` / `credit.loan_features`, or the CSVs in
`data/analysis/`.

## 2. Orchestrate with Airflow

```
ingest_lendingclub ─┐
                    ├─► transform ─► load_database ─► train ─► analyze
ingest_fred ────────┘
```

1. Open http://localhost:8080 and log in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
2. Switch on `credit_score_pipeline` (new DAGs start paused on purpose).
3. Click ▶ **Trigger DAG**, then watch the **Graph** tab.

Design decisions:

- **Each task calls a teammate's existing function** (`ingest_lendingclub()`,
  `ingest_fred()`, `transform()`, `load_database()`, `train()`, `analyze()`).
  Each raises an error on failure, so Airflow marks the task failed and stops
  everything downstream. No partial data reaches the database or the models.
- **The two ingestions run in parallel** because the sources are independent.
- **Retries:** every task retries once after 2 minutes; FRED (a network call)
  retries twice. Retries are safe because every step is idempotent (ingestion
  skips unchanged files, loading upserts on primary keys).
- **`schedule=None`:** the source data is historical (2007–2018), so the DAG runs on demand.
- **Imports inside the task functions:** Airflow re-parses DAG files about every
  30 seconds, so heavy libraries load only when a task actually runs.

Check the DAG file for errors: `docker compose exec airflow-scheduler airflow dags list-import-errors`.

**Verified run (November 30, 2026):** the full dataset ran end to end in under
4 minutes on a laptop (12 GB Docker memory). It produced 1,345,350 eligible loans
(1,062,380 train / 282,970 test) and ROC AUC 0.600 (baseline) vs 0.676 (expanded),
the same results as Person 3's independent run. That shows the containerized
pipeline is reproducible.

## 3. Continuous integration (GitHub Actions)

`.github/workflows/ci.yml` runs on every push and on pull requests into `main`. It has 2 jobs:

- **tests:** installs Python 3.11 and `requirements.txt`, starts a throwaway
  PostgreSQL 16 service container, sets `TEST_DATABASE_URL`, and runs `pytest`.
  Without the database, the storage and end-to-end tests would skip silently.
  CI uses small fixtures, never the full LendingClub download.
- **docker:** validates `docker-compose.yml` and builds the image, so a broken
  dependency is caught before merge.

The password in the workflow (`ci-only-password`) is not a secret: the database
exists only for that run and contains only test fixtures.

## 4. Integration test

Unit tests check each step alone. `tests/test_end_to_end.py` runs the whole chain
on about 250 synthetic loans and a fake FRED response, with no internet needed.
It checks every handoff: raw files exist, all loans reach the clean layer and
PostgreSQL, every loan matches an unemployment rate, the model's eligible
population equals the database's resolved-loan count, and all dashboard CSVs are
written.

Run the full test suite locally inside Docker (needs an empty database):

```bash
docker compose exec postgres createdb -U postgres credit_test   # once
docker compose exec -e TEST_DATABASE_URL=postgresql://postgres:<POSTGRES_ADMIN_PASSWORD>@postgres:5432/credit_test \
  airflow-scheduler python -m pytest -q
```

## Data engineering principles demonstrated

- **Reproducibility:** pinned base image plus `requirements.txt`; one command
  starts the system; identical results on a second machine.
- **Orchestration and reliability:** explicit dependencies, automatic retries,
  failures stop downstream tasks, and idempotent steps make reruns safe.
- **Security:** secrets only in the ignored `.env`; `.dockerignore` keeps `.env`
  and data out of the image; ports bound to `127.0.0.1`; separate least-privilege
  database roles, including a read-only dashboard role.
- **Testing and CI:** unit tests, real-database tests and an end-to-end test run
  automatically on every change.
- **Modularity:** the infrastructure only calls the public functions of each
  layer, so teammates' code needed no changes.
