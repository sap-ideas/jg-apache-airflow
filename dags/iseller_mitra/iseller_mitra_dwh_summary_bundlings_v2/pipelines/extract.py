"""Extract daily_bundling_summary_iseller_pusat_v2 (iSeller Mitra) dari Data Lake + bundling app JIWA+ outlet MITRA dari Jiwa+.

sales_type dari payment (huruf besar, seragam dengan Pusat): GoFood / ShopeeFood / GrabFood / Jiwa+ / Grab Dine Out /
Tokopedia Go / QPON, selain itu WALK IN. Combo payment Jiwa+ (order app yang di-input ulang kasir) dibuang di transform
dan diganti bundling dari Jiwa+.
"""

import pandas as pd
from common.db_helpers import get_connection, jiwaplus_db_conn
from common.mitra_dwh_summary import OUTLET_MAPPING_SQL


def _fetch(config_dw, sql, columns):
    conn = get_connection(config_dw, config_dw.db_resource)
    cursor = conn.cursor()
    cursor.execute(sql)
    df = pd.DataFrame(cursor.fetchall(), columns=columns)
    conn.close()
    return df


def extract_detail_qty(start_date, end_date, config_dw):
    df = _fetch(config_dw, f"""
        SELECT
            order_id,
            bundling_name,
            SUM(total_qty) as quantity
        FROM
        (
            SELECT
                order_id,
                order_detail_id,
                bundling_id,
                bundling_name,
                SUM(quantity) AS total_qty
            FROM
            (
                SELECT DISTINCT
                    order_id,
                    order_detail_id,
                    bundling_id,
                    product_generic_name AS bundling_name,
                    quantity
                FROM transactions_items_iseller_mitra
                WHERE
                    bundling_id != ''
                    AND type = 'comboset'
                    AND date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'
            ) AS unique_order_details
            GROUP BY order_id, order_detail_id, bundling_id, bundling_name
        ) AS details
        GROUP BY order_id, bundling_name
    """, ['order_id', 'bundling_name', 'quantity'])
    print(f"        Detail qty: {len(df):,} rows")
    return df


def extract_detail_amount(start_date, end_date, config_dw):
    df = _fetch(config_dw, f"""
        SELECT
            order_id,
            bundling_name,
            SUM(total_amount) as total_amount
        FROM
        (
            SELECT
                order_id,
                order_detail_id,
                bundling_id,
                product_generic_name AS bundling_name,
                SUM(total_amount) as total_amount
            FROM transactions_items_iseller_mitra
            WHERE
                bundling_id != ''
                AND type = 'comboset'
                AND date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'
            GROUP BY 1, 2, 3, 4
        ) AS details
        GROUP BY order_id, bundling_name
    """, ['order_id', 'bundling_name', 'total_amount'])
    print(f"        Detail amount: {len(df):,} rows")
    return df


def extract_headers(start_date, end_date, config_dw):
    df = _fetch(config_dw, f"""
        SELECT
            transactions.order_id,
            DATE_FORMAT(transactions.transaction_date, '%Y-%m-%d') AS date,
            CAST(WEEK(transactions.transaction_date, 7) AS CHAR) AS week,
            CAST(MONTH(transactions.transaction_date) AS CHAR) AS month,
            CAST(YEAR(transactions.transaction_date) AS CHAR) AS year,
            transactions.outlet_code AS jilid,
            CASE
                WHEN date_format(transactions.transaction_date, "%Y-%m-%d") < outlet_mapping.start_date THEN outlet_mapping.old_ownership_model
                WHEN outlet_mapping.ownership_model IS NOT NULL THEN outlet_mapping.ownership_model
                ELSE '-'
            END as ownership_model,
            CASE
                WHEN outlet_mapping.outlet_name IS NOT NULL THEN outlet_mapping.outlet_name
                ELSE '-'
            END as outlet_name,
            CASE
                WHEN date_format(transactions.transaction_date, "%Y-%m-%d") < outlet_mapping.start_date THEN outlet_mapping.old_outlet_brand
                WHEN outlet_mapping.outlet_brand IS NOT NULL THEN outlet_mapping.outlet_brand
                ELSE '-'
            END as outlet_brand,
            CASE WHEN outlet_mapping.region IS NOT NULL THEN outlet_mapping.region ELSE '-' END as region,
            CASE WHEN outlet_mapping.provinsi IS NOT NULL THEN outlet_mapping.provinsi ELSE '-' END as provinsi,
            CASE WHEN outlet_mapping.kota IS NOT NULL THEN outlet_mapping.kota ELSE '-' END as kota,
            CASE
                WHEN transactions_payment_type_name = 'GoFood' THEN 'GO FOOD'
                WHEN transactions_payment_type_name = 'ShopeeFood' THEN 'SHOPEE FOOD'
                WHEN transactions_payment_type_name = 'GrabFood' THEN 'GRAB FOOD'
                WHEN transactions_payment_type_name = 'Jiwa+' THEN 'JIWA+'
                WHEN transactions_payment_type_name = 'Grab Dine Out' THEN 'GRAB DINE OUT'
                WHEN transactions_payment_type_name = 'Tokopedia Go' THEN 'TOKOPEDIA GO'
                WHEN transactions_payment_type_name = 'QPON' THEN 'QPON'
            ELSE 'WALK IN'
            END AS sales_type,
            transactions.transactions_payment_type_name as payment_method
        FROM
            transactions_iseller_mitra transactions
        LEFT JOIN {OUTLET_MAPPING_SQL} outlet_mapping ON transactions.outlet_code = outlet_mapping.jilid
        WHERE
            date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'
            AND payment_status = 'paid'
            AND fulfillment_status = 'fulfilled'
            AND transactions_status = 'success'
    """, ['order_id', 'transaction_date', 'week', 'month', 'year', 'jilid',
          'ownership_model', 'outlet_name', 'outlet_brand', 'region', 'provinsi', 'kota',
          'sales_type', 'payment_method'])
    print(f"        Headers: {len(df):,} rows")
    return df


def extract_jiwaplus_app_bundlings(start_date, end_date, config_jiwaplus):
    """Bundling order app JIWA+ (channel 1) di outlet MITRA yang ORDER_COMPLETED, per outlet + tanggal + nama bundling.

    Outlet MITRA tidak terintegrasi ke iSeller: order app di-input ulang kasir (payment Jiwa+) tanpa kunci ke Jiwa+,
    jadi bundling-nya diambil langsung dari Jiwa+ (sama dengan JIWA+ MITRA di companywide). outlet_ownership MITRA
    memisahkannya dari Pusat v2 (KBN, lewat unique_id order web iSeller Pusat), jadi 1 order tidak bisa masuk dua-duanya.
    transaction_datetime_gmt isinya jam WIB. total_amount = SUM(product_subtotal) item bundling (termasuk bagian yang
    dibayar Jiwapoint; Jiwapoint = alat bayar, keputusan manager 2026-12-22).
    """
    conn = jiwaplus_db_conn(config_jiwaplus)
    cursor = conn.cursor()
    cursor.execute(f"""
        SELECT
            t.outlet_code,
            TO_CHAR(t.transaction_datetime_gmt, 'YYYY-MM-DD') AS transaction_date,
            tb.bundling_name,
            SUM(tb.transaction_bundling_qty) AS quantity,
            SUM((SELECT SUM(tp.product_subtotal) FROM transaction_product tp
                 WHERE tp.id_transaction = tb.id_transaction
                   AND tp.id_transaction_bundling = tb.id_transaction_bundling)) AS total_amount
        FROM transactions t
        JOIN transaction_bundling tb ON tb.id_transaction = t.id_transaction
        WHERE
            t.transaction_datetime_gmt >= DATE '{start_date}'
            AND t.transaction_datetime_gmt < DATE '{end_date}' + 1
            AND t.transaction_channel_id = 1
            AND t.outlet_ownership = 'MITRA'
            AND t.latest_transaction_status = 'ORDER_COMPLETED'
        GROUP BY 1, 2, 3
    """)
    df = pd.DataFrame(cursor.fetchall(), columns=['outlet_code', 'transaction_date', 'bundling_name',
                                                  'quantity', 'total_amount'])
    conn.close()
    df['quantity'] = df['quantity'].astype(float)
    df['total_amount'] = df['total_amount'].astype(float)
    print(f"        Jiwa+ app MITRA bundlings: {len(df):,} rows")
    return df


def extract_outlet_mapping(config_dw):
    """Atribut outlet (sama dengan join outlet_mapping di extract_headers) untuk baris dari Jiwa+."""
    df = _fetch(config_dw, f"""
        SELECT jilid, outlet_name, region, provinsi, kota, ownership_model, outlet_brand,
               start_date, old_ownership_model, old_outlet_brand
        FROM {OUTLET_MAPPING_SQL} outlet_mapping
    """, ['jilid', 'outlet_name', 'region', 'provinsi', 'kota', 'ownership_model', 'outlet_brand',
          'start_date', 'old_ownership_model', 'old_outlet_brand'])
    print(f"        Outlet mapping: {len(df):,} rows")
    return df
