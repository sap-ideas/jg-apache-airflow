"""Load daily_payment_sales_type_summary_apps_new_v2: ganti baris window (DELETE + INSERT satu transaksi).

Notebook lama DELETE `>= H-8` dulu (di-commit), baru INSERT: gagal INSERT = window kosong. Di sini satu transaksi.
"""

import sqlalchemy.types as types
from common.jiwaplus_apps_dwh import OWNED_WHERE
from common.mitra_dwh_summary import replace_rows

TABLE_NAME = 'daily_payment_sales_type_summary_apps_new_v2'
SUMMARY_COLS = ['total_collected', 'total_order']
DTYPE = {
    'outlet_code': types.VARCHAR(length=255),
    'ownership_model': types.VARCHAR(length=255),
}


def load(config_dw, df_final, start_date, end_date):
    return replace_rows(config_dw, TABLE_NAME, df_final, start_date, end_date, OWNED_WHERE, DTYPE)
