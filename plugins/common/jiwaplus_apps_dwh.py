"""Helper 5 DAG APPS DWH (tabel *_apps_new, rantai harian iSeller Pusat).

Logika dari notebook cron summary_jiwaplus_new_v2 (05:40 WIB, sebelum 2026-12): order app JIWA+
(transaction_channel_id = 1) yang ORDER_COMPLETED, semua outlet (KBN + MITRA) kecuali id_outlet 2097,
atribut outlet dari outlet_mapping lewat INNER JOIN (outlet yang tidak ada di outlet_mapping tidak ikut, sama
dengan notebook; dicetak di log).

- app_orders_where: filter order app di window (transaction_datetime_gmt isinya jam WIB).
- JIWAPLUS_OUTLET_SQL: subquery outlet Jiwa+ (outlet_code 5 digit), alias `outlet`.
- gross_sql: total gross per transaksi (qty x (harga produk + harga modifier)), hanya transaksi di window.
- fetch_jiwaplus / fetch_outlet_mapping / add_outlet_info: ambil data + gabung atribut outlet.
"""

import pandas as pd

from common.db_helpers import get_connection, jiwaplus_db_conn

LABEL = "Pusat"  # label email (common.mitra_dwh_summary.send_report_email)
OWNED_WHERE = "1 = 1"  # tabel *_apps_new seluruhnya milik DAG APPS DWH

JIWAPLUS_OUTLET_SQL = """(
                SELECT DISTINCT
                    id_outlet,
                    LEFT(outlet_code, 5) AS outlet_code,
                    outlet_name
                FROM outlet
            ) outlet"""

OUTLET_COLUMNS = ['outlet_code', 'ownership_model', 'outlet_name', 'outlet_brand', 'region', 'provinsi', 'kota']


def app_orders_where(start_date, end_date, alias='transactions'):
    return f"""{alias}.transaction_datetime_gmt >= DATE '{start_date}'
              AND {alias}.transaction_datetime_gmt < DATE '{end_date}' + 1
              AND {alias}.id_outlet NOT IN ('2097')
              AND {alias}.latest_transaction_status IN ('ORDER_COMPLETED')
              AND {alias}.transaction_channel_id = 1"""


def gross_sql(start_date, end_date):
    return f"""(
                SELECT
                    transaction_product.id_transaction AS id_transactions,
                    SUM(transaction_product.qty * (transaction_product.transaction_product_price
                                                   + transaction_product.transaction_modifier_price)) AS total_gross
                FROM transaction_product
                JOIN transactions ON transactions.id_transaction = transaction_product.id_transaction
                WHERE {app_orders_where(start_date, end_date)}
                GROUP BY 1
            ) gross"""


def fetch_jiwaplus(config_jiwaplus, sql, columns):
    conn = jiwaplus_db_conn(config_jiwaplus)
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        df = pd.DataFrame(cursor.fetchall(), columns=columns)
    finally:
        conn.close()
    print(f"        Jiwa+: {len(df):,} rows")
    return df


def fetch_outlet_mapping(config_dw):
    conn = get_connection(config_dw, config_dw.db_resource)
    try:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT DISTINCT
                jilid,
                ownership_model,
                customer_name,
                CASE WHEN outlet_brand_mapping.brand_name IS NOT NULL THEN outlet_brand_mapping.brand_name
                     ELSE outlet_mapping.brand
                END outlet_brand,
                region,
                provinsi,
                kota
            FROM outlet_mapping
            LEFT JOIN outlet_brand_mapping ON outlet_mapping.brand = outlet_brand_mapping.brand
        """)
        df = pd.DataFrame(cursor.fetchall(), columns=OUTLET_COLUMNS)
    finally:
        conn.close()
    print(f"        Outlet mapping: {len(df):,} rows")
    return df


def add_outlet_info(df, df_outlets):
    """INNER JOIN atribut outlet (sama dengan notebook). Outlet tanpa outlet_mapping dicetak, tidak ikut."""
    dropped = df.loc[~df['outlet_code'].isin(df_outlets['outlet_code'])]
    if len(dropped):
        print(f"        PERHATIAN: {len(dropped):,} baris dari {dropped['outlet_code'].nunique()} outlet tanpa "
              f"outlet_mapping tidak ikut: {sorted(dropped['outlet_code'].unique())[:20]}")
    return df.merge(df_outlets, on='outlet_code', how='inner')
