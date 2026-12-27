"""Transform daily_bundling_summary_iseller_pusat (v1): gabung qty + amount + header, agregasi per tanggal/outlet/bundling.

Sumber bundling per order (bukan per payment type, supaya tidak ada yang dobel atau terbuang):
- comboset di details iSeller (order POS, termasuk input manual kasir dengan payment Grab/Go/Shopee Food dan
  sales_type Jiwa+);
- Jiwa+ untuk order web GrabFood / GoFood / ShopeeFood: dicocokkan lewat unique_id = segmen terakhir
  order_reference iSeller (mis. F/TIARA/93ZA.101226 -> 93ZA.101226). Order ini tidak punya comboset di iSeller.
Order web app JIWA+ tidak punya comboset di iSeller dan di v1 tidak diambil dari Jiwa+, jadi bundling-nya tidak
masuk v1 (ada di v2).
Atribut order (tanggal, outlet, sales_type, payment_method) dan syarat order sah selalu dari header iSeller.
"""

import datetime
import pandas as pd

GROUPING_COLS = ['transaction_date', 'week', 'month', 'year', 'jilid', 'ownership_model',
                 'outlet_name', 'outlet_brand', 'region', 'provinsi', 'kota',
                 'sales_type', 'payment_method', 'bundling_name']
SUM_COLS = ['quantity', 'total_amount']


def transform_bundlings(df_detail_qty, df_detail_amount, df_headers, df_jiwaplus):
    df_headers = df_headers.copy()
    df_headers['jilid'] = df_headers['jilid'].astype(str).str.zfill(5)
    df_merge_details = pd.merge(df_detail_qty, df_detail_amount, on=['order_id', 'bundling_name'], how='inner')
    # Order split payment punya >1 baris header (1 per transaksi); nominalnya sudah dibagi per porsi, tapi details hanya 1 set.
    # 1 header per order supaya details tidak tergandakan saat merge.
    df_headers = df_headers.drop_duplicates(subset='order_id')
    df_merge_headers = df_merge_details.merge(df_headers, on='order_id', how='inner')

    # Bundling Jiwa+ ditempel ke header iSeller lewat unique_id
    df_headers['unique_id'] = df_headers['order_reference'].astype(str).str.split('/').str[-1]
    df_headers_jp = df_headers[df_headers['unique_id'].isin(df_jiwaplus['unique_id'])]
    if df_headers_jp['unique_id'].duplicated().any():
        dup = df_headers_jp.loc[df_headers_jp['unique_id'].duplicated(keep=False), 'order_reference'].head(10).tolist()
        raise RuntimeError(f"unique_id Jiwa+ cocok ke >1 order iSeller (bundling bisa dobel), contoh: {dup}")
    df_merge_jiwaplus = df_jiwaplus.merge(df_headers_jp, on='unique_id', how='inner')
    both = df_headers_jp[df_headers_jp['order_id'].isin(df_merge_headers['order_id'])]
    if len(both):
        raise RuntimeError(f"{len(both):,} order punya comboset iSeller DAN bundling Jiwa+ (bundling bisa dobel), "
                           f"contoh: {both['order_reference'].head(10).tolist()}")
    print(f"        Bundling iSeller comboset: {df_merge_headers['order_id'].nunique():,} order | "
          f"Jiwa+: {df_merge_jiwaplus['order_id'].nunique():,} order")

    df_all = pd.concat([df_merge_headers[GROUPING_COLS + SUM_COLS], df_merge_jiwaplus[GROUPING_COLS + SUM_COLS]])
    # sales_type huruf besar, seragam dengan Mitra + tabel DWH sales_type (Walk In -> WALK IN, Jiwa+ -> JIWA+)
    df_all['sales_type'] = df_all['sales_type'].str.upper()
    df_final = df_all.groupby(GROUPING_COLS)[SUM_COLS].sum().reset_index()
    df_final['load_data_at'] = datetime.datetime.now()
    df_final['transaction_date'] = pd.to_datetime(df_final['transaction_date'])
    df_final['week'] = df_final['week'].astype(int)
    df_final['month'] = df_final['month'].astype(int)
    df_final['year'] = df_final['year'].astype(int)
    df_final['sources'] = 'iseller_pusat'
    print(f"        Transformed: {len(df_final):,} rows")
    return df_final
