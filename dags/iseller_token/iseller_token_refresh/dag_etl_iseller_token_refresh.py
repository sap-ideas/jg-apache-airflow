"""
DAG: iSeller - Token refresh harian (satu DAG untuk semua toko iSeller)
Per toko (Janji Jiwa Mitra, Janji Jiwa Pusat, Sejuta Jiwa Mitra; daftar di pipelines/extract.py STORES): tukar
refresh token terbaru (Variable iseller_refresh_token_<toko>) jadi access token baru lewat OAuth iSeller, lalu timpa
Variable access token toko itu (access_token_mitra, access_token_pusat, access_token_sejutajiwa_mitra) yang dibaca
pipeline-nya. Token tidak perlu lagi diupdate manual tiap 14 hari.

Jalan 01:00 WIB, sebelum semua pipeline iSeller (backfilling Pusat 01:50, ingestion Mitra 06:00). Tiap hari walau
token hidup 14 hari: kalau refresh gagal, masih ada ~13 hari untuk memperbaiki sebelum pipeline kena 401.
Refresh token baru dari tiap refresh disimpan ke Variable refresh token toko itu (diisi manual sekali di awal).
Toko gagal tidak menahan toko lain. Ada yang gagal -> email + Teams, access token toko itu tidak disentuh.
Butuh env: ISELLER_CLIENT_ID, ISELLER_CLIENT_SECRET (lihat .env.example).
"""
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os

import pendulum

_BASE = os.path.dirname(os.path.abspath(__file__))

from common.pipeline_loader import load_pipeline_dir
load_pipeline_dir(_BASE)
load_pipeline_dir(os.path.join(_BASE, 'pipelines'))

from etl_orchestrator import run_all

local_tz = pendulum.timezone("Asia/Jakarta")


def run_pipeline(**context):
    ti = context["ti"]
    dry_run = context["dag_run"].run_type == "manual" and bool(context["params"].get("dry_run"))
    return run_all(dry_run=dry_run, airflow_context=context,
                   notify_failure=ti.try_number > ti.max_tries)  # email gagal hanya di percobaan terakhir


default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id="etl_iseller_token_refresh",
    default_args=default_args,
    description="iSeller token refresh harian (Mitra, Pusat, Sejuta Jiwa Mitra): timpa Variable access_token_* (tidak perlu update manual)",
    schedule="0 1 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=local_tz),
    catchup=False,
    tags=["iseller", "mitra", "pusat", "sejutajiwa", "token", "production"],
    max_active_runs=1,
    params={
        "dry_run": Param(
            False,
            type="boolean",
            title="Dry run",
            description="Hanya trigger manual. True = refresh + cek token baru (tetap memanggil iSeller), "
                        "tapi Variable (access token & refresh token) TIDAK ditulis dan tidak kirim email/Teams.",
        ),
    },
) as dag:

    PythonOperator(
        task_id="run_pipeline",
        python_callable=run_pipeline,
        execution_timeout=timedelta(minutes=10),
    )
