"""
ETL APPS DWH 5/5: daily_payment_sales_type_summary_apps_new_v2 (order app JIWA+ dari Jiwa+, per outlet per hari per transaction_method (sales_type), payment_method JIWA+).

  1. Extract Jiwa+ + outlet mapping
  2. Transform: atribut outlet
  3. Load: DELETE window + INSERT dalam satu transaksi (dry_run: hanya bandingkan dengan DWH sekarang)
  4. Email sukses / gagal
"""

import time

from common.db_helpers import get_summary_before, print_before_after
from common.jiwaplus_apps_dwh import LABEL, OWNED_WHERE
from common.mitra_dwh_summary import compare_rows, send_report_email

from extract import extract_jiwaplus, extract_outlets
from transform import transform
from load import SUMMARY_COLS, TABLE_NAME, load

DISPLAY_NAME = "APPS DWH - 5 · payment v2"  # = dag_display_name, juga dipakai di subject email


def run_all(start_date, end_date, config_dw, config_jiwaplus, dry_run=False, notify_failure=True):
    print("=" * 65)
    print(f"  [APPS 5/5] {TABLE_NAME}: {start_date} s/d {end_date}" + ("  [DRY RUN]" if dry_run else ""))
    print("=" * 65)
    t0 = time.time()
    try:
        df_final = transform(extract_jiwaplus(start_date, end_date, config_jiwaplus), extract_outlets(config_dw))
        if dry_run:
            return compare_rows(config_dw, TABLE_NAME, df_final, start_date, end_date, OWNED_WHERE, SUMMARY_COLS)
        before = get_summary_before(config_dw, TABLE_NAME, SUMMARY_COLS, start_date, end_date, where_extra=OWNED_WHERE)
        deleted, inserted = load(config_dw, df_final, start_date, end_date)
    except Exception as e:
        if not dry_run and notify_failure:
            send_report_email(TABLE_NAME, start_date, end_date, error=e, label=LABEL, display_name=DISPLAY_NAME)
        raise

    after = {c: float(df_final[c].astype(float).sum()) for c in SUMMARY_COLS}
    print_before_after(before, after)
    result = {"deleted": deleted, "inserted": inserted, "before": before, "after": after,
              "seconds": round(time.time() - t0, 1)}
    send_report_email(TABLE_NAME, start_date, end_date, result=result, label=LABEL, display_name=DISPLAY_NAME)
    return result
