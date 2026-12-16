"""Load hourly_outlet_transaction_summary_companywide_new: ganti HANYA baris ISELLER + MITRA di window (satu transaksi).

Baris lain dipegang etl_iseller_pusat_dwh_summary_hourly_companywide (memakai kondisi kebalikannya),
jadi tidak ada baris yang ditulis oleh dua pipeline.
"""

import sqlalchemy.types as types
from common.mitra_dwh_summary import replace_rows

TABLE_NAME = 'hourly_outlet_transaction_summary_companywide_new'
OWNED_WHERE = "datasource = 'ISELLER' AND ownership_model = 'MITRA'"
SUMMARY_COLS = ['total_collected', 'total_order']
DTYPE = {
    'jilid': types.VARCHAR(length=255),
    'outlet_name': types.VARCHAR(length=255),
    'ownership_model': types.VARCHAR(length=255),
    'datasource': types.VARCHAR(length=255),
}


def load_hourly_companywide(config_dw, df_final, start_date, end_date):
    return replace_rows(config_dw, TABLE_NAME, df_final, start_date, end_date, OWNED_WHERE, DTYPE)
