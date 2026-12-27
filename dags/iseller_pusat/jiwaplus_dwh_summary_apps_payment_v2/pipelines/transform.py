"""Transform daily_payment_sales_type_summary_apps_new_v2: tambah atribut outlet (INNER JOIN outlet_mapping, sama dengan notebook)."""

import datetime
import pandas as pd

from common.jiwaplus_apps_dwh import add_outlet_info

FINAL_COLS = [
    'transaction_date', 'week', 'month', 'year', 'outlet_code', 'ownership_model', 'outlet_name', 'outlet_brand',
    'region', 'provinsi', 'kota', 'sales_type', 'payment_method', 'total_gross_sales', 'total_discount',
    'total_net_sales', 'total_collected', 'total_order'
]


def transform(df_jiwaplus, df_outlets):
    df = df_jiwaplus.copy()
    df['transaction_date'] = pd.to_datetime(df['transaction_date'])
    df = add_outlet_info(df, df_outlets)[FINAL_COLS]
    # sama dengan notebook v5 (kolom week tabel ini int)
    for col in ['week', 'month', 'year']:
        df[col] = df[col].astype(int)
    df['load_data_at'] = datetime.datetime.now()
    print(f"        Transformed: {len(df):,} rows")
    return df
