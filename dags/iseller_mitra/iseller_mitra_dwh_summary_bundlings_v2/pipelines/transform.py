"""Transform daily_bundling_summary_iseller_pusat_v2 (iSeller Mitra): gabung qty + amount + header, agregasi per
tanggal/outlet/bundling.

Sumber bundling:
- comboset di details iSeller Mitra, KECUALI order dengan payment Jiwa+ (order app JIWA+ yang di-input ulang kasir);
- bundling app JIWA+ outlet MITRA langsung dari Jiwa+ (lihat extract_jiwaplus_app_bundlings), sales_type JIWA+.
Input ulang tidak punya kunci ke Jiwa+, jadi tidak bisa dicocokkan per order seperti Pusat; membuang semua combo
payment Jiwa+ lalu memakai Jiwa+ mencegah order app terhitung dua kali.
"""

import datetime
import pandas as pd

GROUPING_COLS = ['transaction_date', 'week', 'month', 'year', 'jilid', 'ownership_model',
                 'outlet_name', 'outlet_brand', 'region', 'provinsi', 'kota',
                 'sales_type', 'payment_method', 'bundling_name']
SUM_COLS = ['quantity', 'total_amount']


def _mysql_week_mode7(d):
    """= MySQL WEEK(d, 7) yang dipakai extract_headers: minggu mulai Senin, 1..53; hari sebelum Senin pertama
    tahun itu ikut minggu terakhir tahun sebelumnya."""
    week = int(d.strftime('%W'))
    return week if week else int(datetime.date(d.year - 1, 12, 31).strftime('%W'))


def _jiwaplus_rows(df_jiwaplus, df_outlet_mapping):
    df = df_jiwaplus.copy()
    df['jilid'] = df['outlet_code'].astype(str).str.zfill(5)
    om = df_outlet_mapping.copy()
    om['jilid'] = om['jilid'].astype(str).str.zfill(5)
    df = df.merge(om, on='jilid', how='left')
    unmapped = df.loc[df['outlet_name'].isna(), 'jilid'].unique()
    if len(unmapped):
        print(f"        Jiwa+ outlet tanpa outlet_mapping (atribut '-'): {list(unmapped)[:20]}")
    # Sama dengan CASE di extract_headers: sebelum start_date transisi pakai ownership / brand lama
    before_transition = df['start_date'].notna() & (df['transaction_date'] < df['start_date'])
    df['ownership_model'] = df['old_ownership_model'].where(before_transition, df['ownership_model'].fillna('-'))
    df['outlet_brand'] = df['old_outlet_brand'].where(before_transition, df['outlet_brand'].fillna('-'))
    for col in ['outlet_name', 'region', 'provinsi', 'kota']:
        df[col] = df[col].fillna('-')
    dates = pd.to_datetime(df['transaction_date'])
    df['week'] = [str(_mysql_week_mode7(d)) for d in dates]
    df['month'] = dates.dt.month.astype(str)
    df['year'] = dates.dt.year.astype(str)
    df['sales_type'] = 'JIWA+'
    df['payment_method'] = 'Jiwa+'
    return df[GROUPING_COLS + SUM_COLS]


def transform_bundlings(df_detail_qty, df_detail_amount, df_headers, df_jiwaplus, df_outlet_mapping):
    df_headers = df_headers.copy()
    df_headers['jilid'] = df_headers['jilid'].astype(str).str.zfill(5)
    df_merge_details = pd.merge(df_detail_qty, df_detail_amount, on=['order_id', 'bundling_name'], how='inner')
    # Order split payment punya >1 baris header (1 per transaksi); nominalnya sudah dibagi per porsi, tapi details hanya 1 set.
    # 1 header per order supaya details tidak tergandakan saat merge.
    df_merge_headers = df_merge_details.merge(df_headers.drop_duplicates(subset='order_id'), on='order_id', how='inner')

    # Input ulang order app (payment Jiwa+, termasuk split payment) dibuang; bundling app diambil dari Jiwa+
    reentry_orders = set(df_headers.loc[df_headers['payment_method'] == 'Jiwa+', 'order_id'])
    is_reentry = df_merge_headers['order_id'].isin(reentry_orders)
    print(f"        Comboset iSeller: {df_merge_headers['order_id'].nunique():,} order | dibuang (payment Jiwa+): "
          f"{df_merge_headers.loc[is_reentry, 'order_id'].nunique():,} order, "
          f"{df_merge_headers.loc[is_reentry, 'quantity'].sum():,.0f} qty")
    df_jp = _jiwaplus_rows(df_jiwaplus, df_outlet_mapping)
    print(f"        Bundling app JIWA+ MITRA dari Jiwa+: {df_jp['quantity'].sum():,.0f} qty")

    df_all = pd.concat([df_merge_headers.loc[~is_reentry, GROUPING_COLS + SUM_COLS], df_jp])
    df_final = df_all.groupby(GROUPING_COLS)[SUM_COLS].sum().reset_index()
    df_final['load_data_at'] = datetime.datetime.now()
    df_final['transaction_date'] = pd.to_datetime(df_final['transaction_date'])
    df_final['week'] = df_final['week'].astype(int)
    df_final['month'] = df_final['month'].astype(int)
    df_final['year'] = df_final['year'].astype(int)
    df_final['sources'] = 'iseller_mitra'
    print(f"        Transformed: {len(df_final):,} rows")
    return df_final
