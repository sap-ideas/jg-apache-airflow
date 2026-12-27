"""
DAG: ETL iSeller Pusat - Backfill Fulfillment (Data Lake only)
Detects unfulfilled orders, re-pulls from iSeller API, updates Data Lake (header + details),
then sends email + Teams report. DWH summary tables are NOT re-dumped by this DAG (sejak 2026-12: 9 DAG
etl_iseller_pusat_dwh_summary_*, alur lengkap di plugins/common/mitra_chain.py).

Dua cara jalan, window H-8 s/d H-1:
- Dipicu etl_iseller_pusat_ingestion (rantai 04:30): selesai (sukses ATAU gagal) -> selalu memicu APPS DWH - 1 (daily),
  lalu 9 DWH Pusat.
- Terjadwal 08:30 WIB: memicu DWH items (lalu 8 DWH lainnya) HANYA kalau ada order yang jadi fulfilled
  (header di-update + details di-dump). All fulfilled / hub sync required / gagal -> DWH tidak disentuh.
Trigger manual: isi start_date / end_date; centang trigger_next untuk lanjut seperti rantai 04:30.
"""
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pendulum
import os
import importlib.util

_BASE = os.path.dirname(os.path.abspath(__file__))

from common.pipeline_loader import load_pipeline_dir
load_pipeline_dir(_BASE)
load_pipeline_dir(os.path.join(_BASE, 'pipelines'))

from etl_orchestrator import run_all
from common.mitra_chain import (
    LOOKBACK_DAYS, PUSAT_DWH_APPS_DAILY, PUSAT_DWH_ITEMS, PUSAT_FULFILLMENT, add_chain_tasks, days_before,
    trigger_next_param, window_from_params,
)


def load_config(config_path):
    spec = importlib.util.spec_from_file_location("config", config_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CONFIG_DW = load_config("/opt/airflow/config/config_db_datawarehouse.py")

local_tz = pendulum.timezone("Asia/Jakarta")


def _target_end_date_yesterday_jakarta(**context):
    """
    Kalender kemarin di Asia/Jakarta relatif ke akhir interval Airflow.
    Untuk scheduled run pagi, data_interval_end adalah hari run, jadi minus 1 = H-1.
    """
    anchor = context.get("data_interval_end") or context.get("logical_date")
    if anchor is None:
        raise ValueError("context missing data_interval_end and logical_date")
    jakarta = pendulum.instance(anchor).in_timezone(local_tz)
    return jakarta.subtract(days=1).to_date_string()


# Isi awal form trigger = window default saat file DAG di-parse. Run terjadwal / dari rantai tidak memakainya.
DEFAULT_END_DATE = pendulum.now(local_tz).subtract(days=1).to_date_string()
DEFAULT_START_DATE = days_before(DEFAULT_END_DATE, LOOKBACK_DAYS)


def run_pipeline(**context):
    if context["dag_run"].run_type == "scheduled":
        end_date = _target_end_date_yesterday_jakarta(**context)
        start_date = days_before(end_date, LOOKBACK_DAYS)
    else:
        # manual, atau dipicu ingestion (window H-8 s/d H-1 ada di conf)
        start_date, end_date = window_from_params(context.get("params") or {})
    print(f"  DATE WINDOW: {start_date} s/d {end_date} ({context['dag_run'].run_type})")

    result = run_all(start_date, end_date, CONFIG_DW, airflow_context=context)
    # dibaca next_conf: run 08:30 hanya memicu DWH kalau ada order yang jadi fulfilled
    return {"changed": bool((result.get("backfill") or {}).get("total_fulfilled")),
            "start_date": start_date, "end_date": end_date}


def _next_dag_id(context):
    """Run 08:30 -> langsung DWH items. Dari rantai 04:30 / manual -> APPS DWH (5 DAG) dulu."""
    return PUSAT_DWH_ITEMS if context["dag_run"].run_type == "scheduled" else PUSAT_DWH_APPS_DAILY


def _next_conf(result, context):
    if context["dag_run"].run_type == "scheduled":
        if not (result and result["changed"]):
            print("  Run 08:30 tanpa order yang jadi fulfilled (atau gagal): DWH tidak dipicu.")
            return None
        return {"start_date": result["start_date"], "end_date": result["end_date"]}
    # Rantai 04:30: sukses ATAU gagal tetap lanjut ke APPS DWH - 1
    start_date, end_date = window_from_params(context["params"])
    return {"start_date": start_date, "end_date": end_date}


default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=3),
}

with DAG(
    dag_id=PUSAT_FULFILLMENT,
    default_args=default_args,
    description="ETL iSeller Pusat: Backfill fulfillment ke Data Lake (dipicu ingestion 04:30, terjadwal 08:30), lalu memicu DWH",
    schedule="30 8 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=local_tz),
    catchup=False,
    tags=["etl", "iseller", "pusat", "fulfillment", "datalake", "production"],
    max_active_runs=1,
    params={
        "start_date": Param(
            DEFAULT_START_DATE,
            type="string",
            format="date",
            title="Start date",
            description="Awal window. Run terjadwal / dari rantai selalu H-8. Satu hari saja: isi sama dengan end date.",
        ),
        "end_date": Param(
            DEFAULT_END_DATE,
            type="string",
            format="date",
            title="End date",
            description="Akhir window, ikut diproses. Run terjadwal / dari rantai selalu H-1.",
        ),
        "trigger_next": trigger_next_param("iSeller Pusat"),
    },
) as dag:

    run = PythonOperator(
        task_id="run_pipeline",
        python_callable=run_pipeline,
    )

    add_chain_tasks(run, _next_dag_id, _next_conf)
