"""Load daily_transaction_summary_iseller_pusat: ganti baris milik Pusat di window (sources='iseller_pusat'), satu transaksi.

Baris sources='iseller_mitra' ditulis DAG DWH Mitra dengan tabel yang sama.
"""

import sqlalchemy.types as types
from common.mitra_dwh_summary import replace_rows

TABLE_NAME = 'daily_transaction_summary_iseller_pusat'
OWNED_WHERE = "sources = 'iseller_pusat'"
SUMMARY_COLS = ['total_collected', 'total_order']
DTYPE = {
    'outlet_code': types.VARCHAR(length=255),
    'ownership_model': types.VARCHAR(length=255),
    'outlet_name': types.VARCHAR(length=255),
    'outlet_brand': types.VARCHAR(length=255),
    'sources': types.VARCHAR(length=255),
}


def load_transactions(config_dw, df_final, start_date, end_date):
    return replace_rows(config_dw, TABLE_NAME, df_final, start_date, end_date, OWNED_WHERE, DTYPE)
