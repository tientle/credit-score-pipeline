"""Airflow DAG: runs the whole credit-score pipeline in the right order.

    ingest_lendingclub ─┐
                        ├─> transform ─> load_database ─> train ─> analyze
    ingest_fred ────────┘

Each task calls a function a teammate already wrote, and each of those functions
raises an error on failure. Airflow then marks the task red, retries it if
allowed, and does not start anything downstream of it.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# The project's imports happen INSIDE these small wrapper functions, not at the top
# of the file. Airflow re-reads DAG files every ~30 seconds; importing polars and
# scikit-learn each time would slow that down. Inside a wrapper, they load only
# when the task actually runs.


def run_ingest_lendingclub() -> None:
    from src.ingestion.lendingclub import ingest_lendingclub
    ingest_lendingclub()


def run_ingest_fred() -> None:
    from src.ingestion.fred import ingest_fred
    ingest_fred()


def run_transform() -> None:
    from src.transformation.pipeline import transform
    transform()


def run_load_database() -> None:
    from src.storage.load import load_database
    load_database()


def run_train() -> None:
    from src.modeling.train import train
    train()


def run_analyze() -> None:
    from src.modeling.analyze import analyze
    analyze()


default_args = {
    "owner": "team8",
    "retries": 1,                          # try a failed task once more...
    "retry_delay": timedelta(minutes=2),   # ...after waiting 2 minutes
}

with DAG(
    dag_id="credit_score_pipeline",
    description="LendingClub + FRED -> clean data -> PostgreSQL -> models -> dashboard CSVs",
    start_date=datetime(2026, 11, 1),
    schedule=None,     # run on demand: the source data is historical and doesn't change daily
    catchup=False,     # don't try to "make up" runs for past dates
    default_args=default_args,
    tags=["credit", "team8"],
) as dag:
    ingest_lendingclub = PythonOperator(
        task_id="ingest_lendingclub",
        python_callable=run_ingest_lendingclub,
    )
    ingest_fred = PythonOperator(
        task_id="ingest_fred",
        python_callable=run_ingest_fred,
        retries=2,   # a network call to FRED can fail briefly, so allow one extra retry
    )
    transform = PythonOperator(task_id="transform", python_callable=run_transform)
    load_database = PythonOperator(task_id="load_database", python_callable=run_load_database)
    train = PythonOperator(task_id="train", python_callable=run_train)
    analyze = PythonOperator(task_id="analyze", python_callable=run_analyze)

    # The order. A list means "these run in parallel"; >> means "then".
    # The two sources don't depend on each other, so they are ingested at the same time.
    [ingest_lendingclub, ingest_fred] >> transform >> load_database >> train >> analyze
