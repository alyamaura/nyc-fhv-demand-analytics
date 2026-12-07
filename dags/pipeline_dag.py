"""Airflow DAG: Ingestion -> Cleaning -> Batch Analytics -> Model Training.

Setiap task memanggil script project yang sama dengan yang dipakai manual / run_pipeline.py.
Konfigurasi lewat variabel lingkungan Airflow:
  NYC_PROJECT_DIR : path absolut root project (default: folder induk dari dags/)
  NYC_PYTHON      : interpreter Python yang memiliki PySpark (default: 'python')
  NYC_PROFILE     : default | dev | sample (default: default)
Jalankan manual:  airflow dags trigger nyc_mobility_intelligence
"""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("NYC_PROJECT_DIR", str(Path(__file__).resolve().parents[1]))
PYTHON = os.environ.get("NYC_PYTHON", "python")
PROFILE = os.environ.get("NYC_PROFILE", "default")
PROFILE_ARG = "" if PROFILE == "default" else f"--profile {PROFILE}"

default_args = {
    "owner": "kelompok-bigdata",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(hours=6),
}


def _cmd(script: str) -> str:
    return f'cd "{PROJECT_DIR}" && "{PYTHON}" scripts/{script} {PROFILE_ARG}'


with DAG(
    dag_id="nyc_mobility_intelligence",
    description="NYC FHVHV: ingest -> cleaning -> batch analytics -> model training",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,          # dijalankan manual (data historis Jan-Jun 2026)
    catchup=False,
    max_active_runs=1,
    tags=["bigdata", "pyspark", "nyc-tlc"],
) as dag:

    ingest = BashOperator(task_id="ingest", bash_command=_cmd("run_ingestion.py"))
    cleaning = BashOperator(task_id="cleaning", bash_command=_cmd("run_cleaning.py"))
    batch_analytics = BashOperator(task_id="batch_analytics", bash_command=_cmd("run_batch.py"))
    # Model training = fitur -> regresi (LR vs RF) -> K-Means (berurutan, berhenti bila ada yang gagal)
    model_training = BashOperator(
        task_id="model_training",
        bash_command=" && ".join([_cmd("run_features.py"), _cmd("run_ml.py"), _cmd("run_clustering.py")]),
    )

    ingest >> cleaning >> batch_analytics >> model_training
