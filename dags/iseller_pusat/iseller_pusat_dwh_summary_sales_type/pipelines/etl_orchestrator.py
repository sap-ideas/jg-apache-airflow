"""
ETL DWH iSeller Pusat 5/8: daily_sales_type_summary_iseller_pusat (sources='iseller_pusat').

  1. Extract agregasi transaksi per sales type + payment dari Data Lake
  2. Transform: tipe kolom + load_data_at + sources
  3. Load: DELETE window + INSERT dalam satu transaksi (dry_run: hanya bandingkan dengan DWH sekarang)
  4. Email sukses / gagal
"""

import time

from common.db_helpers import get_summary_before, print_before_after
from common.mitra_dwh_summary import compare_rows, send_report_email

from extract import extract_sales_type
from transform import transform_sales_type
from load import OWNED_WHERE, SUMMARY_COLS, TABLE_NAME, load_sales_type

LABEL = "Pusat"
DISPLAY_NAME = "DWH PUSAT 5 · sales_type"  # = dag_display_name, juga dipakai di subject email


def run_all(start_date, end_date, config_dw, dry_run=False, notify_failure=True):
    print("=" * 65)
    print(f"  [5/8] {TABLE_NAME} (iseller_pusat): {start_date} s/d {end_date}" + ("  [DRY RUN]" if dry_run else ""))
    print("=" * 65)
    t0 = time.time()
    try:
        df_final = transform_sales_type(extract_sales_type(start_date, end_date, config_dw))
        if dry_run:
            return compare_rows(config_dw, TABLE_NAME, df_final, start_date, end_date, OWNED_WHERE, SUMMARY_COLS)
        before = get_summary_before(config_dw, TABLE_NAME, SUMMARY_COLS, start_date, end_date, where_extra=OWNED_WHERE)
        deleted, inserted = load_sales_type(config_dw, df_final, start_date, end_date)
    except Exception as e:
        if not dry_run and notify_failure:
            send_report_email(TABLE_NAME, start_date, end_date, error=e, label=LABEL, display_name=DISPLAY_NAME)
        raise

    after = {c: float(df_final[c].sum()) for c in SUMMARY_COLS}
    print_before_after(before, after)
    result = {"deleted": deleted, "inserted": inserted, "before": before, "after": after,
              "seconds": round(time.time() - t0, 1)}
    send_report_email(TABLE_NAME, start_date, end_date, result=result, label=LABEL, display_name=DISPLAY_NAME)
    return result
