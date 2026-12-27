"""Extract daily_items_summary_apps_new dari Jiwa+ (per outlet per hari per produk / topping) + outlet mapping DWH.

SQL dari notebook daily_items_transactions_jiwaplus_new_v3.ipynb (cron 05:40); bedanya hanya filter window (rentang transaction_datetime_gmt,
hasil sama dengan TO_CHAR BETWEEN) dan subquery gross dibatasi ke transaksi di window. Order app JIWA+ ORDER_COMPLETED,
semua outlet kecuali id_outlet 2097 (lihat common.jiwaplus_apps_dwh).
"""

from common.jiwaplus_apps_dwh import JIWAPLUS_OUTLET_SQL, app_orders_where, fetch_jiwaplus, fetch_outlet_mapping


def extract_jiwaplus(start_date, end_date, config_jiwaplus):
    app_orders = f"""(
                SELECT transactions.id_transaction, transactions.transaction_datetime_gmt, outlet.outlet_code
                FROM transactions
                JOIN {JIWAPLUS_OUTLET_SQL} ON transactions.id_outlet = outlet.id_outlet
                WHERE {app_orders_where(start_date, end_date)}
            )"""
    return fetch_jiwaplus(config_jiwaplus, f"""
        SELECT
            TO_CHAR(transaction_datetime_gmt, 'YYYY-MM-DD') AS transaction_date,
            TO_CHAR(transaction_datetime_gmt, 'IW') AS week,
            TO_CHAR(transaction_datetime_gmt, 'MM') AS month,
            TO_CHAR(transaction_datetime_gmt, 'YYYY') AS year,
            transactions.outlet_code,
            transaction_product.product_variant_group_code AS sku,
            product_variants.product_name,
            SUM(qty) AS total_quantity,
            SUM(transaction_product_price * qty) AS total_gross,
            SUM(transaction_product_price * qty) - SUM(transaction_product_net_sales * qty) AS total_disccount,
            SUM(transaction_product_subtotal + COALESCE(invoice_discount_charged_central, 0)) AS total_net_sales
        FROM transaction_product
        JOIN product_variant_groups ON transaction_product.id_product_variant_group = product_variant_groups.id_product_variant_group
        JOIN products AS product_variants ON product_variants.id_product = product_variant_groups.id_product
        JOIN {app_orders} transactions ON transaction_product.id_transaction = transactions.id_transaction
        GROUP BY 1, 2, 3, 4, 5, 6, 7

        UNION

        SELECT
            TO_CHAR(transaction_datetime_gmt, 'YYYY-MM-DD') AS transaction_date,
            TO_CHAR(transaction_datetime_gmt, 'IW') AS week,
            TO_CHAR(transaction_datetime_gmt, 'MM') AS month,
            TO_CHAR(transaction_datetime_gmt, 'YYYY') AS year,
            transactions.outlet_code,
            transaction_product_modifier.sku,
            topping_name AS product_name,
            SUM(quantity) AS total_quantity,
            SUM(topping_price * quantity) AS total_gross,
            '0' AS total_disccount,
            SUM(topping_price * quantity) AS total_net_sales
        FROM transaction_product_modifier
        JOIN products ON transaction_product_modifier.id_product = products.id_product
        JOIN {app_orders} transactions ON transaction_product_modifier.id_transaction = transactions.id_transaction
        GROUP BY 1, 2, 3, 4, 5, 6, 7
    """, [
        'transaction_date', 'week', 'month', 'year', 'outlet_code', 'sku', 'product_name', 'total_quantity',
        'total_gross_sales', 'total_discount', 'total_net_sales'
    ])


def extract_outlets(config_dw):
    return fetch_outlet_mapping(config_dw)
