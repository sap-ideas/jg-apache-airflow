"""Extract hourly_outlet_transaction_summary_companywide_new (semua sumber kecuali ISELLER MITRA) dari tabel DWH:
Moka, Jiwa+ apps, Arthapos, dan hourly_transaction_summary_iseller_pusat (jadi jalan SETELAH DAG DWH apps Jiwa+
dan DWH hourly). Baris ISELLER + MITRA ditulis etl_iseller_mitra_dwh_summary_hourly_companywide.
SQL dari iseller_pusat_fulfillment/pipelines/pipeline_hourly_companywide.py (sebelum 2026-12 redump DWH ada di DAG fulfillment); bagian ISELLER ditambah filter ownership_model <> 'MITRA'
(sebelumnya pipeline ini juga menulis baris MITRA)."""

import pandas as pd
from common.db_helpers import get_connection


def extract_hourly_companywide(start_date, end_date, config_dw):
    conn = get_connection(config_dw, config_dw.db_target)
    cursor = conn.cursor()
    cursor.execute(f"""
        SELECT
            transaction_date,
            WEEK(transaction_date, 7) as week,
            MONTH(transaction_date) as month,
            YEAR(transaction_date) as year,
            transaction_hour,
            outlet_code as jilid,
            outlet_name,
            ownership_model,
            outlet_brand,
            region,
            provinsi,
            kota,
            SUM(total_gross_sales) as total_gross_sales,
            SUM(total_discount) as total_discount,
            SUM(total_net_sales) as total_net_sales,
            SUM(total_taxes) as total_taxes,
            SUM(total_collected) as total_collected,
            SUM(total_order) as total_order,
            'MOKA' as datasource
        FROM
        (
            SELECT
                date_format(hourly_outlet_transaction_summary_new.transaction_date, "%Y-%m-%d") as transaction_date,
                transaction_hour,
                hourly_outlet_transaction_summary_new.outlet_id,
                hourly_outlet_transaction_summary_new.outlet_code,
                outlet_name,
                ownership_model,
                outlet_brand,
                region,
                provinsi,
                kota,
                SUM(total_order) - SUM(total_refund_order * 2) as total_order,
                SUM(total_gross_sales) as total_gross_sales,
                SUM(total_discount) as total_discount,
                SUM(total_net_sales) as total_net_sales,
                SUM(total_taxes) as total_taxes,
                SUM(total_collected) as total_collected
            FROM hourly_outlet_transaction_summary_new
            WHERE
                date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'
                AND outlet_id != 217043
            GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
        ) hourly_outlet_transaction_summary_new
        GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12

        UNION

        SELECT
            transaction_date, week, month, year, transaction_hour,
            LPAD(outlet_code, 5, "0") as jilid,
            outlet_name, ownership_model, outlet_brand,
            region, provinsi, kota,
            total_gross_sales, total_discount, total_net_sales,
            total_taxes, total_collected, total_order,
            'JIWA+' as datasource
        FROM hourly_outlet_transaction_summary_apps_new
        WHERE date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'

        UNION

        SELECT
            transaction_date, week, month, year, transaction_hour,
            LPAD(outlet_code, 5, "0") as jilid,
            outlet_name, ownership_model, brand_name,
            region, provinsi, kota,
            total_gross_sales, total_discount, total_net_sales,
            total_taxes, total_collected, total_order,
            'ARTHAPOS' as datasource
        FROM hourly_outlet_transaction_summary_arthapos_new
        WHERE date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'

        UNION

        SELECT
            transaction_date, week, month, year, transaction_hour,
            LPAD(outlet_code, 5, "0") as jilid,
            outlet_name, ownership_model,
            outlet_brand as brand_name,
            region, provinsi, kota,
            total_gross_sales,
            total_discount_amount + total_promotion_amount as total_discount,
            total_net_sales, total_taxes, total_collected, total_order,
            'ISELLER' as datasource
        FROM hourly_transaction_summary_iseller_pusat
        WHERE date_format(transaction_date, "%Y-%m-%d") BETWEEN '{start_date}' AND '{end_date}'
            AND ownership_model <> 'MITRA'
    """)
    df = pd.DataFrame(cursor.fetchall(), columns=[
        "transaction_date", "week", "month", "year", "transaction_hour", "jilid",
        "outlet_name", "ownership_model", "outlet_brand", "region",
        "provinsi", "kota", "total_gross_sales", "total_discount",
        "total_net_sales", "total_taxes", "total_collected", "total_order", "datasource"
    ])
    conn.close()
    print(f"        Extracted: {len(df):,} rows")
    return df
