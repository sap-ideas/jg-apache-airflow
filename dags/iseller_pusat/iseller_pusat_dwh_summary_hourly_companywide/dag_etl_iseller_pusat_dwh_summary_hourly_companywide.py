"""
DAG: ETL iSeller Pusat - DWH summary 8/8: hourly_outlet_transaction_summary_companywide_new (semua baris kecuali datasource='ISELLER' AND ownership_model='MITRA')

Tanpa jadwal. Rantai harian: etl_iseller_pusat_dwh_summary_companywide -> DAG ini (H-8 s/d H-1).
Sumber iSeller-nya tabel DWH hourly_transaction_summary_iseller_pusat, jadi DAG ini TIDAK dipicu kalau
etl_iseller_pusat_dwh_summary_hourly gagal di rantai yang sama.
Alur lengkap: plugins/common/mitra_chain.py.
Trigger manual: isi start_date / end_date.
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import importlib.util
import os

from common.pipeline_loader import load_pipeline_dir
load_pipeline_dir(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'pipelines'))

from etl_orchestrator import DISPLAY_NAME, run_all
from common.mitra_chain import (
    LOCAL_TZ, PUSAT_DWH_HOURLY_COMPANYWIDE, dwh_params, window_from_params,
)


def load_config(config_path):
    spec = importlib.util.spec_from_file_location("config", config_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CONFIG_DW = load_config("/opt/airflow/config/config_db_datawarehouse.py")


def run_pipeline(**context):
    start_date, end_date = window_from_params(context["params"])
    ti = context["ti"]
    return run_all(start_date, end_date, CONFIG_DW, dry_run=context["params"]["dry_run"],
                   notify_failure=ti.try_number > ti.max_tries)  # email gagal hanya di percobaan terakhir


default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# DAG terakhir di rantai: tidak ada DAG berikutnya, jadi tanpa trigger_next
params = dwh_params("iSeller Pusat")
params.pop("trigger_next")

with DAG(
    dag_id=PUSAT_DWH_HOURLY_COMPANYWIDE,
    dag_display_name=DISPLAY_NAME,
    default_args=default_args,
    description="ETL iSeller Pusat DWH 8/8: hourly_outlet_transaction_summary_companywide_new (dipicu rantai harian, tanpa jadwal)",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=LOCAL_TZ),
    catchup=False,
    tags=["etl", "iseller", "pusat", "dwh", "production"],
    max_active_runs=1,
    params=params,
) as dag:

    PythonOperator(
        task_id="run_pipeline",
        python_callable=run_pipeline,
        execution_timeout=timedelta(hours=2),
    )
