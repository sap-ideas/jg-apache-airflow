-- Referensi schema saja: TIDAK dieksekusi oleh DAG. Tabel dibuat/diubah manual di DBeaver
-- di data_lake_jiwa dan data_warehouse_jiwa sebelum DAG etl_sejutajiwa_riders_nik_mapping diaktifkan.
-- (DWH saat ini memakai kolom `updated_at` sebagai pengganti `load_data_at`; DAG tidak mengirim kolom waktu.)
CREATE TABLE `sejutajiwa_rider_nik_mapping` (
  `rider_id` varchar(20) NOT NULL,
  `nik` varchar(32) DEFAULT NULL,
  `person_key` varchar(64) DEFAULT NULL,
  `nik_check` varchar(32) DEFAULT NULL,
  `load_data_by` varchar(100) DEFAULT NULL,
  `load_data_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`rider_id`),
  KEY `idx_nik` (`nik`),
  KEY `idx_person_key` (`person_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Tabel yang sudah ada (2026-12-10): tambah kolom load_data_by di DL dan DWH
-- ALTER TABLE sejutajiwa_rider_nik_mapping ADD COLUMN load_data_by varchar(100) DEFAULT NULL AFTER nik_check;
