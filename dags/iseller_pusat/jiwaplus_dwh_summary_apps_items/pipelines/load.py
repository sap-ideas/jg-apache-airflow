"""Load daily_items_summary_apps_new: ganti baris window (DELETE + INSERT satu transaksi).

Notebook lama DELETE `>= H-8` dulu (di-commit), baru INSERT: gagal INSERT = window kosong. Di sini satu transaksi.
"""

import sqlalchemy.types as types
from common.jiwaplus_apps_dwh import OWNED_WHERE
from common.mitra_dwh_summary import replace_rows

TABLE_NAME = 'daily_items_summary_apps_new'
SUMMARY_COLS = ['total_net_sales', 'total_quantity']
DTYPE = {
    'outlet_code': types.VARCHAR(length=255),
    'ownership_model': types.VARCHAR(length=255),
}


def load(config_dw, df_final, start_date, end_date):
    return replace_rows(config_dw, TABLE_NAME, df_final, start_date, end_date, OWNED_WHERE, DTYPE)
