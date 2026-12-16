# `iseller_pusat_ingestion` — ETL iSeller Pusat (Ingestion harian order H-1)

Menarik order **H-1** dari API iSeller Pusat (header + details) ke Data Lake. Order yang sudah ada di Data Lake **dilewati**,
jadi retry atau trigger ulang tidak menggandakan data. Berhenti di Data Lake: tidak ada redump DWH.
Menggantikan cron ingestion Pusat di luar Airflow (cutover menunggu DAG DWH apps Jiwa+ terisi, lihat
[`iseller_pusat_dwh_summary.md`](./iseller_pusat_dwh_summary.md)).

Pipeline-nya salinan [`iseller_pusat_backfilling`](./iseller_pusat_backfilling.md) (extract, transform, load), dengan dua beda:
- Tidak ada langkah "isi details saja untuk order existing tanpa details" (itu tugas backfilling).
- **Jendela GetOrders dibelah otomatis.** GetOrders membalas maksimal 200 order per panggilan. Balasan yang tepat 200 order
  dianggap terpotong: jendela dibelah dua dan ditarik ulang, terus sampai tiap potongan di bawah 200 (sama dengan
  [`iseller_pusat_intraday`](./iseller_pusat_intraday.md)). Jendela < 60 detik yang masih 200 order = gagal, bukan terpotong diam-diam.

**Urutan dengan DAG lain** (sejak 2026-12): DAG terjadwal pertama rantai harian Pusat. Sukses → memicu
`etl_iseller_pusat_fulfillment` (H-8 s/d H-1), lalu DWH apps Jiwa+ dan 8 DAG DWH Pusat. **Gagal → rantai berhenti**; rerun
manual dengan `trigger_next` dicentang untuk menjalankan seluruh rantai. Detail: [`iseller_pusat_dwh_summary.md`](./iseller_pusat_dwh_summary.md).

## Metadata DAG

File: `dag_etl_iseller_pusat_ingestion.py`

| Field | Nilai |
|---|---|
| `dag_id` | `etl_iseller_pusat_ingestion` |
| `schedule` | `"30 4 * * *"` — harian 04:30 Asia/Jakarta |
| `start_date` | `datetime(2026, 1, 1, tzinfo=local_tz)` |
| `catchup` | `False` |
| `max_active_runs` | `1` |
| `tags` | `["etl", "iseller", "pusat", "ingestion", "datalake", "production"]` |
| `default_args` | `owner='data-team'`, `retries=2`, `retry_delay=timedelta(minutes=5)` |
| Task | `run_pipeline` → `next_conf` → `trigger_etl_iseller_pusat_fulfillment`, plus `status_akhir`; `run_pipeline` `execution_timeout=timedelta(hours=2)` |
| Param | `start_date`, `end_date`, `dry_run`, `trigger_next` — hanya dipakai saat **Trigger DAG w/ config** (manual) |

**Date window**: run terjadwal memproses **H-1** di Asia/Jakarta dari `data_interval_end`. Trigger manual memakai
`start_date`/`end_date` dari form. `dry_run = True` (manual saja) = tarik + proses lengkap tapi **tidak menulis Data Lake dan
tidak kirim email/Teams**; run terjadwal selalu menulis.

## Alur Pipeline (`etl_orchestrator.run_all`)

```
1. Token: Airflow Variable access_token_pusat (fallback env var) → kosong = MissingAccessTokenError (tanpa retry)
2. Extract: getstoreinfo + GetProducts + GetOrders per (outlet x jendela 4 jam, dibelah kalau 200 order), 10 worker, retry 5x
3. Filter: hanya order yang belum ada di Data Lake (dicek per order_id, tanpa filter tanggal)
4. Transform (pipelines/transform.py, identik dengan backfilling, intraday, dan fulfillment)
5. Load: header + details dalam 1 TRANSAKSI; order_id existing dicek ulang di dalam transaksi
6. Email + Teams. Panggilan API yang TETAP gagal: data yang berhasil tetap di-load, task digagalkan (PARTIAL) supaya Airflow retry
   ⛔ MissingAccessTokenError / TokenExpiredError (401) → task GAGAL tanpa retry; exception lain → GAGAL, retry Airflow (aman, idempoten)
```

## Detail

- **Transform** salinan identik `iseller_pusat_backfilling/pipelines/transform.py`. **Kalau transform diubah, ubah juga di
  file pasangannya** (backfilling, intraday, `iseller_pusat_fulfillment/pipelines/pipeline_backfill_fulfillment.py`).
- Insert-only (SOP order closed tidak berubah): order yang sudah ada tidak diubah. Order `fulfillment_status='none'` saat ditarik
  masuk tanpa details; fulfillment di rantai yang sama menariknya lagi setelah fulfilled.
- `load_data_at` ditulis transform dengan jam container (UTC), sama dengan backfilling. Cron lama menulis jam WIB.

## Sistem Eksternal

- **iSeller Pusat REST API** — `https://janjijiwapusat.isellershop.com/api/v2/{getstoreinfo,GetProducts,GetOrders}` (Bearer token).
- **MySQL Data Lake** (`config_dw.db_resource`) — `transactions_iseller_pusat` dan `transactions_items_iseller_pusat` (append).
- **Email (Gmail SMTP)** — password dari env `GMAIL_SMTP_PASSWORD`.
- **MS Teams via Power Automate** — `teams_report_iseller_pusat_ingestion.py` (completed / partial / stopped), best-effort.

## Connections / Variables

- Airflow Variable `access_token_pusat` (**expired berkala**; Variable didahulukan atas env var).
- Airflow Variable `POWER_AUTOMATE_TEAMS_WEBHOOK_URL`; password SMTP dari env `GMAIL_SMTP_PASSWORD`.

## Manual Run

- **Airflow UI → Trigger DAG w/ config**: isi `start_date`/`end_date`; centang `dry_run` untuk uji tanpa menulis,
  `trigger_next` untuk lanjut ke fulfillment dan DWH.
