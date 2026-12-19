"""Qəbələ sensor məlumatı üçün günlük Airflow DAG."""

from datetime import timedelta
import os
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator
import pendulum


PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT))

from src.extract import DEFAULT_API, extract_day
from src.load import load_day
from src.retry import DEFAULT_BASE_DELAY, DEFAULT_RETRIES
from src.transform import transform_day


def workspace():
    return Path(os.environ.get("WEEK4_WORKSPACE", PROJECT)).resolve()


def extract_task(day, run_id):
    extract_day(
        workspace(), day, run_id,
        api_url=os.environ.get("WEEK4_API_URL", DEFAULT_API),
        max_retries=int(os.environ.get("WEEK4_HTTP_RETRIES", DEFAULT_RETRIES)),
        base_delay=float(os.environ.get("WEEK4_BASE_DELAY", DEFAULT_BASE_DELAY)),
    )


def transform_task(day, run_id):
    transform_day(workspace(), day, run_id)


def load_task(day, run_id):
    load_day(workspace(), day, run_id)


with DAG(
    dag_id="week4_2026201217",
    description="Etibarsız API-dən Bronze, Silver və Gold yükləməsi",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=15),
                  "execution_timeout": timedelta(minutes=3)},
    tags=["aztu", "week4"],
) as dag:
    params = {"day": "{{ ds }}", "run_id": "{{ run_id }}"}
    extract = PythonOperator(task_id="extract", python_callable=extract_task, op_kwargs=params)
    transform = PythonOperator(task_id="transform", python_callable=transform_task, op_kwargs=params)
    load = PythonOperator(task_id="load", python_callable=load_task, op_kwargs=params)
    extract >> transform >> load
