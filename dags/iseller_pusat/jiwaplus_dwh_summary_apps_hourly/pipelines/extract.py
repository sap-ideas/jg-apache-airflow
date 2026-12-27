"""Extract hourly_outlet_transaction_summary_apps_new dari Jiwa+ (per outlet per jam) + outlet mapping DWH.

SQL dari notebook hourly_transactions_jiwaplus_new_v3.ipynb (cron 05:40); bedanya hanya filter window (rentang transaction_datetime_gmt,
hasil sama dengan TO_CHAR BETWEEN) dan subquery gross dibatasi ke transaksi di window. Order app JIWA+ ORDER_COMPLETED,
semua outlet kecuali id_outlet 2097 (lihat common.jiwaplus_apps_dwh).
"""

from common.jiwaplus_apps_dwh import JIWAPLUS_OUTLET_SQL, app_orders_where, fetch_jiwaplus, fetch_outlet_mapping, gross_sql


def extract_jiwaplus(start_date, end_date, config_jiwaplus):
    return fetch_jiwaplus(config_jiwaplus, f"""
        SELECT
            TO_CHAR(transaction_datetime_gmt, 'HH24') AS transaction_hour,
            TO_CHAR(transaction_datetime_gmt, 'YYYY-MM-DD') AS transaction_date,
            TO_CHAR(transaction_datetime_gmt, 'IW') AS week,
            TO_CHAR(transaction_datetime_gmt, 'MM') AS month,
            TO_CHAR(transaction_datetime_gmt, 'YYYY') AS year,
            outlet.outlet_code,
            SUM(gross.total_gross) + SUM(COALESCE(takeaway_charge, 0)) + SUM(COALESCE(invoice_discount_charged_central, 0)) AS transaction_gross,
            (SUM(gross.total_gross) + SUM(COALESCE(takeaway_charge, 0)) + SUM(COALESCE(invoice_discount_charged_central, 0)))
                - (SUM(transaction_net_sales) + SUM(COALESCE(takeaway_charge, 0)) + SUM(COALESCE(invoice_discount_charged_central, 0))) AS total_discount,
            SUM(dpp) AS total_net_sales,
            SUM(tax) AS total_taxes,
            SUM(transaction_net_sales) + SUM(COALESCE(takeaway_charge, 0)) + SUM(COALESCE(invoice_discount_charged_central, 0)) AS total_collected,
            COUNT(DISTINCT transactions.id_transaction) AS total_order
        FROM transactions
        JOIN {JIWAPLUS_OUTLET_SQL} ON transactions.id_outlet = outlet.id_outlet
        JOIN {gross_sql(start_date, end_date)} ON transactions.id_transaction = gross.id_transactions
        WHERE {app_orders_where(start_date, end_date)}
        GROUP BY 1, 2, 3, 4, 5, 6
    """, [
        'transaction_hour', 'transaction_date', 'week', 'month', 'year', 'outlet_code', 'total_gross_sales',
        'total_discount', 'total_net_sales', 'total_taxes', 'total_collected', 'total_order'
    ])


def extract_outlets(config_dw):
    return fetch_outlet_mapping(config_dw)
