"""Extract daily_bundling_summary_iseller_pusat_v2 (iSeller Pusat) dari Data Lake + bundling order web dari Jiwa+.
SQL Data Lake dari iseller_pusat_fulfillment/pipelines/pipeline_daily_bundlings.py (sebelum 2026-12 redump DWH ada di DAG fulfillment)."""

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
                FROM transactions_items_iseller_pusat
                WHERE
                    bundling_id != ''
                    AND type = 'comboset'
                    AND transaction_date >= DATE_SUB('{start_date}', INTERVAL 1 DAY)
                    AND transaction_date < DATE_ADD('{end_date}', INTERVAL 2 DAY)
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
            FROM transactions_items_iseller_pusat
            WHERE
                bundling_id != ''
                AND type = 'comboset'
                AND transaction_date >= DATE_SUB('{start_date}', INTERVAL 1 DAY)
                AND transaction_date < DATE_ADD('{end_date}', INTERVAL 2 DAY)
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
            transactions.sales_type,
            transactions.transactions_payment_type_name as payment_method,
            transactions.order_reference
        FROM
            transactions_iseller_pusat transactions
        LEFT JOIN {OUTLET_MAPPING_SQL} outlet_mapping ON transactions.outlet_code = outlet_mapping.jilid
        WHERE
            date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'
            AND payment_status = 'paid'
            AND fulfillment_status = 'fulfilled'
            AND transactions_status = 'success'
    """, [
        'order_id', 'transaction_date', 'week', 'month', 'year', 'jilid',
        'ownership_model', 'outlet_name', 'outlet_brand', 'region', 'provinsi', 'kota',
        'sales_type', 'payment_method', 'order_reference'
    ])
    print(f"        Headers: {len(df):,} rows")
    return df


def extract_jiwaplus_bundlings(start_date, end_date, config_jiwaplus):
    """Bundling order dari Jiwa+ (app JIWA+ + GrabFood/GoFood/ShopeeFood), per unique_id + nama bundling.

    Order ini masuk iSeller sebagai order web tanpa baris comboset (bundling-nya terpecah jadi item satuan),
    jadi isi bundling diambil dari Jiwa+. Status / tanggal / outlet tetap dari header iSeller (lihat transform).
    transaction_channel_id: 1 JIWA+ app, 2 GrabFood, 3 GoFood, 4 ShopeeFood.
    outlet_ownership KBN saja: app outlet MITRA diambil Mitra v2 langsung dari Jiwa+, jadi 1 order tidak bisa masuk
    dua-duanya (cek 2025-10..2026-12: 0 order MITRA cocok ke order web iSeller Pusat; FA hanya ada di KBN).
    transaction_datetime_gmt isinya jam WIB (sama dengan transaction_date iSeller); window +-1 hari sama dengan details.
    total_amount = SUM(product_subtotal) item bundling (FA = total_amount details iSeller; app = nilai di Jiwa+ termasuk
    bagian yang dibayar Jiwapoint, yang di iSeller dicatat sebagai diskon).
    """
    conn = jiwaplus_db_conn(config_jiwaplus)
    cursor = conn.cursor()
    cursor.execute(f"""
        WITH trx AS (
            SELECT id_transaction, unique_id, transaction_channel_id
            FROM transactions
            WHERE
                transaction_datetime_gmt >= DATE '{start_date}' - 1
                AND transaction_datetime_gmt < DATE '{end_date}' + 2
                AND transaction_channel_id IN (1, 2, 3, 4)
                AND outlet_ownership = 'KBN'
        )
        SELECT
            unique_id,
            bundling_name,
            SUM(quantity) AS quantity,
            SUM(total_amount) AS total_amount
        FROM
        (
            SELECT
                trx.unique_id,
                tb.fa_bundling_name AS bundling_name,
                tb.transaction_fa_bundling_qty AS quantity,
                (SELECT SUM(tp.product_subtotal) FROM transaction_product tp
                 WHERE tp.id_transaction = tb.id_transaction AND tp.id_transaction_fa_bundling = tb.id) AS total_amount
            FROM trx
            JOIN transaction_fa_bundling tb ON tb.id_transaction = trx.id_transaction
            WHERE trx.transaction_channel_id IN (2, 3, 4)

            UNION ALL

            SELECT
                trx.unique_id,
                tb.bundling_name,
                tb.transaction_bundling_qty AS quantity,
                (SELECT SUM(tp.product_subtotal) FROM transaction_product tp
                 WHERE tp.id_transaction = tb.id_transaction AND tp.id_transaction_bundling = tb.id_transaction_bundling) AS total_amount
            FROM trx
            JOIN transaction_bundling tb ON tb.id_transaction = trx.id_transaction
            WHERE trx.transaction_channel_id = 1
        ) AS bundlings
        GROUP BY unique_id, bundling_name
    """)
    df = pd.DataFrame(cursor.fetchall(), columns=['unique_id', 'bundling_name', 'quantity', 'total_amount'])
    conn.close()
    df['quantity'] = df['quantity'].astype(float)
    df['total_amount'] = df['total_amount'].astype(float)
    print(f"        Jiwa+ bundlings: {len(df):,} rows")
    return df
