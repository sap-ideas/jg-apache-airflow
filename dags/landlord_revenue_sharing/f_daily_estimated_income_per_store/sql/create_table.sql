-- ============================================================
-- Table: daily_est_income_per_store_for_landlord
-- Database: MySQL Data Warehouse (config_dw.db_target)  -- MySQL 5.7
-- Written by: dags/landlord_revenue_sharing/f_daily_estimated_income_per_store/pipelines/load.py
--   DELETE FROM daily_est_income_per_store_for_landlord WHERE date = :d
--   then to_sql(if_exists='append') — overwrite-per-date, safe to retry.
-- Read by: dags/landlord_revenue_sharing/api_integration_landlord_00570 (extract.py)
--
-- Format long: satu baris per date + outlet + payment_type.
-- Payment type baru TIDAK perlu kolom baru (cukup entry di transform.py).
-- Nominal yang dibagi ke landlord (uang masuk) = total_sales - sales_type_commission (sejak 2026-12-14;
-- sebelumnya (total_sales - tax_amount) - sales_type_commission). Basis komisi tetap net sales.
-- (net sales = total_amount - total_tax_amount; kolom subtotal = raw iSeller, bukan basis lagi sejak 2026-12-09)
-- (dihitung saat dipakai, tidak disimpan).
--
-- Referensi schema: dijalankan manual di DBeaver (lihat migrate_wide_to_long.sql
-- untuk urutan cutover dari format wide lama).
-- ============================================================

CREATE TABLE daily_est_income_per_store_for_landlord (
    `date` DATE NOT NULL,
    outlet_code VARCHAR(10) NOT NULL,
    outlet_name VARCHAR(150) NULL,
    payment_type VARCHAR(100) NOT NULL COMMENT 'Payment type resmi (mis. Go Food, iSeller QRIS); yang belum dikenal = nama asli dari iSeller',

    subtotal DECIMAL(20,4) NOT NULL DEFAULT 0 COMMENT 'Subtotal iSeller apa adanya (SUM subtotal). BUKAN basis net sales: net sales = total_sales - tax_amount',
    tax_amount DECIMAL(20,4) NOT NULL DEFAULT 0 COMMENT 'Pajak (SUM total_tax_amount, apa adanya dari iSeller)',
    total_sales DECIMAL(20,4) NOT NULL DEFAULT 0 COMMENT 'Gross sales (SUM total_amount)',
    total_order INT NOT NULL DEFAULT 0 COMMENT 'Jumlah order unik (COUNT DISTINCT order_id) per payment type, order split payment dihitung sekali per payment type yang dipakai, jadi jangan dijumlah antar payment type',
    sales_type_commission DECIMAL(20,4) NOT NULL DEFAULT 0 COMMENT 'Komisi payment type dalam rupiah = (total_sales - tax_amount) x pct (tidak dibulatkan di kode)',

    load_data_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    load_data_by VARCHAR(250) NULL,

    UNIQUE KEY uq_date_outlet_payment (`date`, outlet_code, payment_type),
    KEY idx_outlet_date (outlet_code, `date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
  COMMENT='Daily estimated income per store per payment type for landlord (est. income = total_sales - tax_amount - sales_type_commission)';
