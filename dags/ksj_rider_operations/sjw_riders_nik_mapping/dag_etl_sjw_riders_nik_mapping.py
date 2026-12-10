"""
DAG: ETL Sejuta Jiwa Rider NIK Mapping

Reads `Database KSJ 2025.xlsx` (sheet "Data Rider") that Power Automate puts in
GCS (`jiwa-reference-data/rider-ksj-data/`), builds one row per rider_id
(rider_id, nik, person_key, nik_check) and replaces the whole content of
`sejutajiwa_rider_nik_mapping` in the Data Lake and the Data Warehouse.
Runs daily at 07:00 Asia/Jakarta. Sends a single email report at the end of each run.
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pendulum
import os
import importlib.util

from common.pipeline_loader import load_pipeline_dir
load_pipeline_dir(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'pipelines'))

from etl_orchestrator import run_all


def load_config(config_path):
    spec = importlib.util.spec_from_file_location("config", config_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CONFIG_DW = load_config("/opt/airflow/config/config_db_datawarehouse.py")


def run_pipeline(**context):
    run_all(CONFIG_DW)


local_tz = pendulum.timezone("Asia/Jakarta")

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id="etl_sejutajiwa_riders_nik_mapping",
    default_args=default_args,
    description="ETL Sejuta Jiwa rider_id <-> NIK mapping: GCS Excel -> sejutajiwa_rider_nik_mapping (Data Lake + DWH, replace all)",
    schedule="0 7 * * *",  # daily @ 07:00 Asia/Jakarta
    start_date=datetime(2026, 1, 1, tzinfo=local_tz),
    catchup=False,
    tags=["etl", "riders", "nik", "gcs", "datalake", "dwh", "production"],
    max_active_runs=1,
) as dag:

    PythonOperator(
        task_id="run_pipeline",
        python_callable=run_pipeline,
    )
