"""Transform daily_items_salestype_summary_pusat: agregasi item iSeller per sales type, lalu gabung item Jiwa+."""

import datetime
import pandas as pd

GROUPING_COLS = ['transaction_date', 'jilid', 'ownership_model', 'outlet_name', 'sales_type_name', 'sku', 'item_name']
SUM_COLS = ['total_quantity', 'total_gross_sales', 'total_collected']
FINAL_COLS = ['transaction_date', 'jilid', 'ownership_model', 'outlet_name',
              'sales_type_name', 'sku', 'item_name', 'total_quantity',
              'total_gross_sales', 'total_collected']


def transform_items_sales_type(df_details, df_headers, df_jiwaplus):
    df_headers = df_headers.copy()
    df_headers['jilid'] = df_headers['jilid'].astype(str).str.zfill(5)
    # Order split payment punya >1 baris header (1 per transaksi); nominalnya sudah dibagi per porsi, tapi details hanya 1 set.
    # 1 header per order supaya details tidak tergandakan saat merge.
    df_merge = df_headers.drop_duplicates(subset='order_id').merge(df_details, on='order_id', how='inner')
    df_iseller = df_merge.groupby(GROUPING_COLS)[SUM_COLS].sum().reset_index()
    df_iseller['transaction_date'] = pd.to_datetime(df_iseller['transaction_date'])

    df_final = pd.concat([df_iseller, df_jiwaplus])[FINAL_COLS]
    df_final['load_data_at'] = datetime.datetime.now()
    df_final['transaction_date'] = pd.to_datetime(df_final['transaction_date'])
    print(f"        Transformed: {len(df_final):,} rows (iSeller {len(df_iseller):,} + Jiwa+ {len(df_jiwaplus):,})")
    return df_final
