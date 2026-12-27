"""Load daily_bundling_summary_iseller_pusat_v2: ganti baris milik Pusat di window (sources='iseller_pusat'), satu transaksi.

Tabel dibuat manual di DBeaver (struktur = daily_bundling_summary_iseller_pusat). Baris sources lain tidak disentuh.
"""

import sqlalchemy.types as types
from common.mitra_dwh_summary import replace_rows

TABLE_NAME = 'daily_bundling_summary_iseller_pusat_v2'
OWNED_WHERE = "sources = 'iseller_pusat'"
SUMMARY_COLS = ['total_amount', 'quantity']
DTYPE = {
    'sku': types.VARCHAR(length=255),
    'item_name': types.VARCHAR(length=255),
    'item_variant_name': types.VARCHAR(length=255),
    'jilid': types.VARCHAR(length=255),
    'ownership_model': types.VARCHAR(length=255),
    'bundling_name': types.VARCHAR(length=255),
    'sources': types.VARCHAR(length=255),
}


def load_bundlings(config_dw, df_final, start_date, end_date):
    return replace_rows(config_dw, TABLE_NAME, df_final, start_date, end_date, OWNED_WHERE, DTYPE)
