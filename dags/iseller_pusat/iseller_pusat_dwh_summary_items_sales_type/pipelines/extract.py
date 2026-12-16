"""Extract daily_items_salestype_summary_pusat: details + headers iSeller Pusat dari Data Lake, item Jiwa+ dari DWH
daily_items_summary_apps_new (jadi jalan SETELAH DAG DWH apps Jiwa+).
SQL dari iseller_pusat_fulfillment/pipelines/pipeline_daily_items_sales_type.py (sebelum 2026-12 redump DWH ada di DAG fulfillment)."""

import pandas as pd
from common.db_helpers import get_connection
from common.mitra_dwh_summary import OUTLET_MAPPING_SQL


def extract_details(start_date, end_date, config_dw):
    """Details iSeller, gross dikali 1.1 (sama dengan pipeline lama)."""
    conn = get_connection(config_dw, config_dw.db_resource)
    cursor = conn.cursor()
    cursor.execute(f"""
        SELECT
            ti.order_id,
            ti.sku,
            ti.product_name AS item_name,
            CASE
                WHEN ti.product_variant_name IS NOT NULL THEN ti.product_variant_name
                ELSE '-'
            END AS item_variant_name,
            SUM(ti.quantity) AS total_quantity,
            SUM(ti.total_order_amount) * 1.1 AS total_gross_sales,
            SUM(ti.discount_amount) AS total_discount_amount,
            SUM(ti.promotion_amount) AS total_promotion_amount,
            SUM(ti.subtotal) AS total_net_sales,
            SUM(ti.tax_amount) AS total_taxes,
            SUM(ti.total_amount) AS total_collected
        FROM transactions_items_iseller_pusat ti
        WHERE ti.transaction_date >= DATE_SUB('{start_date}', INTERVAL 1 DAY)
            AND ti.transaction_date < DATE_ADD('{end_date}', INTERVAL 2 DAY)
        GROUP BY 1, 2, 3, 4
    """)
    df = pd.DataFrame(cursor.fetchall(), columns=[
        "order_id", "sku", "item_name", "item_variant_name", "total_quantity",
        "total_gross_sales", "total_discount_amount", "total_promotion_amount",
        "total_net_sales", "total_taxes", "total_collected"
    ])
    conn.close()
    print(f"        Details: {len(df):,} rows")
    return df


def extract_headers(start_date, end_date, config_dw):
    conn = get_connection(config_dw, config_dw.db_resource)
    cursor = conn.cursor()
    cursor.execute(f"""
        SELECT
            order_id,
            DATE_FORMAT(transactions.transaction_date, '%Y-%m-%d') AS date,
            CAST(WEEK(transactions.transaction_date, 7) AS CHAR) AS week,
            CAST(MONTH(transactions.transaction_date) AS CHAR) AS month,
            CAST(YEAR(transactions.transaction_date) AS CHAR) AS year,
            transactions.outlet_code AS jilid,
            sales_type AS sales_type_name,
            transactions.transactions_payment_type_name AS payment_type,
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
            CASE WHEN outlet_mapping.kota IS NOT NULL THEN outlet_mapping.kota ELSE '-' END as kota
        FROM
            transactions_iseller_pusat transactions
        LEFT JOIN {OUTLET_MAPPING_SQL} outlet_mapping ON transactions.outlet_code = outlet_mapping.jilid
        WHERE
            date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'
            AND payment_status = 'paid'
            AND fulfillment_status = 'fulfilled'
            AND transactions_status = 'success'
            AND sales_type NOT LIKE '%jiwa+%'
    """)
    df = pd.DataFrame(cursor.fetchall(), columns=[
        'order_id', 'transaction_date', 'week', 'month', 'year', 'jilid',
        'sales_type_name', 'payment_type', 'ownership_model', 'outlet_name',
        'outlet_brand', 'region', 'provinsi', 'kota'
    ])
    conn.close()
    print(f"        Headers: {len(df):,} rows")
    return df


def extract_jiwaplus(start_date, end_date, config_dw):
    """Item Jiwa+ KBN dari DWH daily_items_summary_apps_new."""
    conn = get_connection(config_dw, config_dw.db_target)
    cursor = conn.cursor()
    cursor.execute(f"""
        SELECT
            date_format(transaction_date, "%Y-%m-%d") as transaction_date,
            outlet_code as jilid,
            'KBN' as ownership_model,
            outlet_name,
            'JIWA+' as sales_type,
            sku,
            product_name as product_name,
            SUM(total_quantity) as total_quantity,
            SUM(total_gross_sales) as total_gross_sales,
            SUM(total_net_sales) as total_collected
        FROM daily_items_summary_apps_new
        WHERE
            transaction_date IS NOT NULL
            AND date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'
            AND ownership_model = 'KBN'
        GROUP BY 1, 2, 3, 4, 5, 6, 7
    """)
    df = pd.DataFrame(cursor.fetchall(), columns=[
        'transaction_date', 'jilid', 'ownership_model', 'outlet_name',
        'sales_type_name', 'sku', 'item_name', 'total_quantity', 'total_gross_sales', 'total_collected'
    ])
    conn.close()
    print(f"        Jiwa+: {len(df):,} rows")
    return df
