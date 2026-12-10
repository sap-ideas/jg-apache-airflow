# `sjw_riders_nik_mapping` — Mapping rider_id ↔ NIK Sejuta Jiwa

Membaca Excel KSJ (`Database KSJ 2025.xlsx`, sheet **Data Rider**) yang ditaruh
Power Automate di Google Cloud Storage, membentuk **satu baris per `rider_id`**,
lalu **mengganti seluruh isi** tabel `sejutajiwa_rider_nik_mapping` di Data Lake
dan Data Warehouse. Tujuannya: tahu rider_id mana saja yang dimiliki satu orang
(NIK yang sama) tanpa harus membuka NIK, lewat `person_key`.

Asal logika: notebook `sejutajiwa_rider_nik_mapping.ipynb` di folder yang sama
(validasi NIK dari `nik_person_map.ipynb`).

## Metadata DAG

File: `dag_etl_sjw_riders_nik_mapping.py`

| Field | Nilai |
|---|---|
| `dag_id` | `etl_sejutajiwa_riders_nik_mapping` |
| `schedule` | `"0 7 * * *"`: 07:00 Asia/Jakarta |
| `start_date` | `datetime(2026, 1, 1, tzinfo=local_tz)` |
| `catchup` | `False` |
| `max_active_runs` | `1` |
| `tags` | `["etl", "riders", "nik", "gcs", "datalake", "dwh", "production"]` |
| `default_args` | `owner='data-team'`, `retries=2`, `retry_delay=5 menit` |
| Task | 1x `PythonOperator("run_pipeline")` |

**Date window**: tidak ada. Sumbernya snapshot (file Excel terbaru), jadi tiap run
mengganti isi tabel seluruhnya.

## Alur Pipeline (`etl_orchestrator.run_all`)

```
EXTRACT (extract.py)
  └─ get_ksj_excel_bytes() — GCS bucket GCS_BUCKET_NAME, folder GCS_BUCKET_FOLDER:
       cari KSJ_EXCEL_NAME (default "Database KSJ 2025.xlsx"),
       STOP kalau file lebih tua dari KSJ_MAX_SOURCE_AGE_HOURS (default 30 jam),
       download ke memori (tidak disimpan ke disk)

TRANSFORM (transform.py)
  └─ build_rider_nik_mapping() — sheet "Data Rider" (case/spasi diabaikan),
       kolom "Rider ID" + "NO KTP":
       ├─ rider_id: spasi dibuang, huruf besar
       ├─ nik_check: ok | missing | typed_as_number | not_16_digits | conflict_several_nik
       ├─ nik: 16 digit kalau ok, selain itu NULL
       ├─ person_key: 24 hex pertama HMAC-SHA256(NIK, PERSON_KEY_SECRET)
       └─ checks (STOP kalau gagal): tidak kosong, rider_id unik & ≤ 20 char,
            baris ok punya nik 16 digit + person_key, baris tidak ok tanpa nik/person_key

LOAD (load.py) — per database, DELETE + INSERT dalam SATU transaksi:
  ├─ data_lake_jiwa.sejutajiwa_rider_nik_mapping
  └─ data_warehouse_jiwa.sejutajiwa_rider_nik_mapping
     Guard: tolak kalau baris baru < 50% isi tabel sekarang (Excel rusak/terpotong),
     rollback kalau jumlah baris setelah insert ≠ jumlah DataFrame.
     Satu DB gagal tidak menghentikan DB lain; setelah itu task di-raise → retry.

NOTIFIKASI (_send_report_email)
  Email HTML via Gmail SMTP: file sumber + jam update, jumlah per nik_check,
  orang dengan 2+ rider_id, -hapus/+insert per DB. NIK tidak pernah dikirim.
```

## Tabel target

Dibuat manual di DBeaver (lihat `sql/create_table_mysql.sql`, referensi saja).
Kolom yang ditulis DAG: `rider_id, nik, person_key, nik_check, load_data_by`
(`'NEXUS_AIRFLOW'`). Kolom waktu (`load_data_at` di DL, `updated_at` di DWH)
**tidak dikirim**, diisi `DEFAULT CURRENT_TIMESTAMP` oleh DB.

## Sistem Eksternal

- **Google Cloud Storage**: bucket `jiwa-reference-data`, folder `rider-ksj-data` (diisi Power Automate).
- **MySQL Data Lake + DWH**: lewat `common.db_helpers.get_engine_datalake` / `get_engine`.
- **Email (Gmail SMTP)**: pola sama dengan DAG lain. Tidak memakai Teams.

## Connections / Variables / Env

Tidak ada Airflow Connection/Variable. Env dari `.env` (lihat `.env.example`):

| Key | Isi |
|---|---|
| `GCS_KEY` | JSON service account, **satu baris tanpa tanda kutip pembungkus** |
| `GCS_PROJECT_ID`, `GCS_BUCKET_NAME`, `GCS_BUCKET_FOLDER` | lokasi file |
| `PERSON_KEY_SECRET` | base64, **harus sama** dengan `nik_person_map.ipynb` (beda secret = semua person_key berubah) |
| `KSJ_EXCEL_NAME`, `KSJ_SHEET`, `KSJ_MAX_SOURCE_AGE_HOURS` | opsional, override default |

Dependency: `openpyxl` (di `requirements.txt`, jadi **image harus di-rebuild** waktu
deploy pertama). `google-cloud-storage` sudah ikut base image.

## Kapan DAG merah

- File tidak ada di GCS, atau lebih tua dari 30 jam (cek flow Power Automate).
- Sheet / kolom `Rider ID` / `NO KTP` hilang, atau checks gagal.
- Baris baru < 50% isi tabel sekarang.
- Salah satu DB gagal ditulis (DB lain tetap diganti, yang gagal tetap data lama).

Semua kasus di atas tetap kirim email `[FAILED]`. Re-run aman karena replace all.
