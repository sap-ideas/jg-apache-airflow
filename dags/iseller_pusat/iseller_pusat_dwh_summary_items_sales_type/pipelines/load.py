"""Load daily_items_salestype_summary_pusat: ganti baris milik Pusat di window (semua baris, tabel khusus Pusat), satu transaksi.

Tabel ini hanya ditulis pipeline Pusat.
"""

import sqlalchemy.types as types
from common.mitra_dwh_summary import replace_rows

TABLE_NAME = 'daily_items_salestype_summary_pusat'
OWNED_WHERE = "1 = 1"
SUMMARY_COLS = ['total_collected', 'total_quantity']
DTYPE = {
    'sku': types.VARCHAR(length=255),
    'sales_type_name': types.VARCHAR(length=255),
    'item_name': types.VARCHAR(length=255),
    'jilid': types.VARCHAR(length=255),
    'ownership_model': types.VARCHAR(length=255),
}


def load_items_sales_type(config_dw, df_final, start_date, end_date):
    return replace_rows(config_dw, TABLE_NAME, df_final, start_date, end_date, OWNED_WHERE, DTYPE)
