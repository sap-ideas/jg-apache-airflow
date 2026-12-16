"""
ETL DWH Jiwa+ apps: PLACEHOLDER, belum melakukan apa pun.

Nanti diisi logika notebook summary apps Jiwa+ untuk 3 tabel DWH yang dibaca DWH Pusat:
  - daily_outlet_transaction_summary_apps_new   (dibaca DWH companywide)
  - hourly_outlet_transaction_summary_apps_new  (dibaca DWH hourly_companywide)
  - daily_items_summary_apps_new                (dibaca DWH items_sales_type)
Sumber Jiwa+: config/config_db_jiwaplus.py. Saat diisi, pecah jadi extract.py / transform.py / load.py
(pola sama dengan DAG DWH lain: DELETE + INSERT satu transaksi lewat common.mitra_dwh_summary.replace_rows).

Selama placeholder, 3 tabel itu tetap diisi cron apps (±05:41 WIB), jadi rantai Pusat belum boleh menggantikan cron.
"""


def run_all(start_date, end_date, config_dw, dry_run=False, notify_failure=True):
    print("=" * 65)
    print(f"  DWH apps Jiwa+: {start_date} s/d {end_date}" + ("  [DRY RUN]" if dry_run else ""))
    print("  PLACEHOLDER: belum ada logika, tidak ada yang dibaca / ditulis. Rantai lanjut ke DWH Pusat.")
    print("=" * 65)
    return {"placeholder": True}
