# `iseller_pusat_fulfillment` — ETL iSeller Pusat

Backfill status fulfillment lewat API iSeller ke Data Lake. Sejak 2026-12 DAG ini **tidak lagi me-redump DWH**:
8 tabel DWH Pusat ditulis DAG `etl_iseller_pusat_dwh_summary_*` yang dipicu setelah DAG ini
(alur lengkap: [`iseller_pusat_dwh_summary.md`](./iseller_pusat_dwh_summary.md)).

Dua cara jalan, window **H-8 s/d H-1**:
- **Dipicu `etl_iseller_pusat_ingestion` (rantai 04:30):** selesai sukses atau gagal → selalu memicu 5 APPS DWH (Jiwa+), lalu 9 DWH Pusat.
- **Terjadwal 08:30:** memicu DWH items (lalu 7 tabel lainnya) **hanya kalau ada order yang jadi fulfilled**
  (header di-update + details di-dump). All fulfilled / hub sync required / gagal → DWH tidak disentuh.

## Metadata DAG

File: `dag_etl_iseller_pusat_fulfillment.py`

| Field | Nilai |
|---|---|
| `dag_id` | `etl_iseller_pusat_fulfillment` |
| `schedule` | `"30 8 * * *"` — harian 08:30 Asia/Jakarta (juga dipicu `etl_iseller_pusat_ingestion`) |
| `start_date` | `datetime(2026, 1, 1, tzinfo=local_tz)` |
| `catchup` | `False` |
| `max_active_runs` | `1` |
| `tags` | `["etl", "iseller", "pusat", "fulfillment", "datalake", "production"]` |
| `default_args` | `owner='data-team'`, `depends_on_past=False`, `email_on_failure=False`, `email_on_retry=False`, `retries=2`, `retry_delay=timedelta(minutes=5)`, `execution_timeout=timedelta(hours=3)` |
| Task | `run_pipeline` → `next_conf` → `trigger_next_dag` (DAG berikutnya dipilih dari `run_type`), plus `status_akhir` |
| Param | `start_date`, `end_date`, `trigger_next` (manual; centang = lanjut seperti rantai 04:30) |

**Date window**: run terjadwal: `end_date` = "kemarin" di Asia/Jakarta (dari `data_interval_end`), `start_date = end_date - 7 hari`
→ **H-8 s/d H-1** (sebelum 2026-12: H-9 s/d H-1). Dipicu ingestion: window dari conf (H-8 s/d H-1). Manual: dari form.

## Alur Pipeline

```
1. Backfill fulfillment (pipeline_backfill_fulfillment.py)
   ├─ Deteksi order fulfillment_status='none' & payment_status='paid' di window H-8 s/d H-1
   ├─ Kalau ada → GetProducts (semua page sampai kosong) + GetOrders paralel (ThreadPoolExecutor, 10 workers), timeout 60 detik per request
   ├─ Proses response → details per (order_detail × komponen combo × transaksi sale/refund), sales_type per order
   ├─ Order yang sudah punya details di DL di-skip (tidak di-append lagi) → run ulang tidak menggandakan data
   ├─ Dalam 1 transaksi DB: insert details baru ke transactions_items_iseller_pusat
   │    + UPDATE transactions_iseller_pusat SET fulfillment_status='fulfilled', sales_type=<hasil hitung per order>
   │    (gagal di tengah → rollback semua)
   └─ Setelah commit: email alert partial (order yang masih unfulfilled, dari snapshot DL)

   Hasil (kirim email+Teams):
      - MissingAccessTokenError  → token belum di-set              → task GAGAL tanpa retry
      - TokenExpiredError        → API 401, kirim tabel unfulfilled → task GAGAL tanpa retry
      - Exception saat backfill  → error teknis (API 5xx, DB, dll.) → task GAGAL, Airflow retry (aman, backfill idempoten)
      - no_unfulfilled_found     → semua sudah fulfilled            → task SUCCESS
      - total_fulfilled==0 tapi total_unfulfilled>0 → "Hub sync required" → task SUCCESS
      - total_fulfilled>0        → "Data Lake updated"              → task SUCCESS (run 08:30: memicu 8 DWH)

2. next_conf → DAG berikutnya (lihat atas). Task gagal tetap memicu DWH apps di rantai 04:30.
```

Semua email dikirim lewat `_send_email_safe`: SMTP error hanya di-log, tidak menggagalkan task (kalau gagal, retry akan menjalankan ulang seluruh pipeline).

## Detail Tiap Pipeline

- **`pipeline_backfill_fulfillment.py`** (gatekeeper, bukan bagian dari "8 tabel"): baca `access_token_pusat` dari Airflow Variable (fallback env var), raise `MissingAccessTokenError` kalau kosong. Panggil REST API `https://janjijiwapusat.isellershop.com/api/v2/{GetProducts,GetOrders}` per outlet per jendela 6 jam (4 jendela/hari, akhir jendela `xx:59:59.999` supaya transaksi yang closed di `xx:59:59,xxx` tidak jatuh di celah antar jendela), paralel via `ThreadPoolExecutor`. HTTP 401 → `TokenExpiredError`. Reshape pandas berat: expand bundling ("comboset"), tax 11% vs 10%. Pemrosesan details mengikuti notebook ingest `transaction_janji_jiwa_pusat_v3.ipynb`:
  - `PRODUCT_ID_SJW_LABEL` (40 ID, sama dengan notebook ingest v3; termasuk Matcha - KSJ FCH040036, Matcha - SJO ITM022191, dan Es Kopi Susu Honey FCH040025) — label `sales_type = 'Sejuta Jiwa'`: order berisi **minimal 1** produk di list ini. `is_sjw` dihitung 1 nilai per order (`any()`), supaya order campuran tidak jadi 2 baris header.
  - **Tarif pajak dari API** (`tax_percentage` per order_detail; combo memakai tarif level paket): `divisor = 1 + tarif`, `pajak = subtotal × tarif`. List lama `PRODUCT_ID_TAX_11` disimpan sebagai komentar di atas file untuk referensi, tidak dipakai lagi (list hardcode sempat ketinggalan produk baru, mis. Matcha).
  - Selain itu `sales_type` dari `payment_type_name`: Go Food, Grab Food, Shopee Food, Jiwa+, Grab Dine Out, Tokopedia Go, QPON → `Qpon`, default Walk In.
  - Promo & discount di-group 1 baris per `order_detail_id` (amount di-SUM, nama digabung). Promo **dikurangkan** dari subtotal seperti v2: `promotion_amount = SUM promo ÷ jumlah row detail ÷ divisor pajak`. Diskon dari `discount_order_amount` dengan rumus yang sama. Pembagian dihitung per `(order_detail_id, transactions_type)`, jadi row `sale` dan `refund` masing-masing kena potongan penuh.
  - **Combo:** nilai paket dari API (`total_order_amount` level detail) dibagi ke komponen **proporsional harga master × qty** (`combo_share`), jadi total komponen selalu = harga paket = header. Promo/diskon paket dibagi dengan bobot yang sama. Kalau ada komponen tanpa harga master, paket dibagi rata. (Versi lama memakai harga master langsung, sehingga order combo meleset dari header.)
  - **Fetch GetOrders:** respons HTTP 200 dengan body error (`status: false` / `error_message`), timeout, 429 dan 5xx di-retry (3×); 401/403 langsung jadi `TokenExpiredError`. Panggilan yang hasilnya 0 order di-fetch ulang sekali (5 worker) untuk menangkap kegagalan diam-diam, dan jumlah yang terpulihkan dicetak di log. Field `has_next_item` sengaja tidak dipakai: di `GetOrders` nilainya hampir selalu `true`, termasuk untuk respons 0 order, jadi bukan penanda data terpotong (dicek 2026-10-13: 18.437/18.437 transaksi 12 Okt lengkap vs Data Lake).
  - **Order `fulfillment_status = none` tidak punya details dari API** (`order_details` kosong sampai order fulfilled). Itu memang tugas backfill ini: menarik ulang order tersebut setelah fulfilled.
  - Pengaman sebelum menulis DL: non-combo harus unik per dedup key details (sama dengan mitra), combo harus = jumlah `product_combos` di raw JSON. Dilanggar → pipeline berhenti (backfill failed), DL tidak ditulis. Log juga mencetak rekonsiliasi total details vs `total_amount` header API per order.
  - **Details tidak di-`drop_duplicates`.** Row kembar di sini sah: komponen combo identik (mis. Thai Milk Tea ×3 dalam 1 paket) dan baris sale/refund. Dedup pakai `order_detail_id` saja akan membuang komponen combo — lihat [`KNOWLEDGE_comboset_komponen_identik_vs_duplicate.md`](../../dags/iseller_mitra/iseller_mitra_cleaning/KNOWLEDGE_comboset_komponen_identik_vs_duplicate.md). Duplikat dicegah di sumbernya: promo/discount diambil 1 baris per `order_detail_id` sebelum merge, dan order yang sudah punya details di DL tidak di-append ulang.
  - Custom exception `TokenExpiredError(message, df_unfulfilled=None)` membawa DataFrame unfulfilled untuk ditampilkan di email/Teams.
- **Logika 8 tabel DWH** (dulu `pipeline_daily_*.py` / `pipeline_hourly_*.py` di folder ini) pindah apa adanya ke
  `dags/iseller_pusat/iseller_pusat_dwh_summary_*/`; lihat [`iseller_pusat_dwh_summary.md`](./iseller_pusat_dwh_summary.md).

## Sistem Eksternal

- **iSeller REST API** — `GetProducts`, `GetOrders` (Bearer token), dipanggil hanya saat backfill.
- **MySQL Data Lake** (`config_dw.db_resource`) — source: `transactions_iseller_pusat`, `transactions_items_iseller_pusat`, `outlet_mapping`, `outlet_brand_mapping`, `kbn_transition_outlets`.
- **Email (Gmail SMTP)** — `smtp.gmail.com`, pengirim `saputra.christabel20@gmail.com` (password dari env `GMAIL_SMTP_PASSWORD`), penerima `athens.jiwagroup@gmail.com`, `lahia.ardhanlahia@gmail.com`.
- **MS Teams via Power Automate** — `teams_report_iseller_pusat_unfulfilled.py`, mirroring skenario email. Warna kartu mengikuti severity:
  - 🔴 merah (`attention`) — pipeline berhenti karena error: missing token, token expired, backfill failed (judul berisi tipe exception + excerpt log).
  - 🟡 kuning (`warning`) — hub sync required: total unfulfilled + total amount, tabel per outlet (`Jilid | Nama Outlet | Date | Total Orders Unfulfilled | Total Amount`).
  - 🟢 hijau (`good`) — semua fulfilled, atau Data Lake updated (ada order yang jadi fulfilled, + fulfilled/unfulfilled amount).

  Best-effort via `post_teams_safe`.

## Connections / Variables

- Airflow Variable `access_token_pusat` — token API iSeller Pusat (**expired berkala, harus di-update manual** — lihat root [`README.md`](../../README.md#api-token-access_token_pusat)).
- Airflow Variable `POWER_AUTOMATE_TEAMS_WEBHOOK_URL` — webhook Teams.
- Tidak ada Airflow Connection native — semua kredensial DB dari `config/config_db_datawarehouse.py` (env var + fallback hardcoded).
- Password SMTP Gmail dari environment variable `GMAIL_SMTP_PASSWORD` (bukan Variable/Connection).

## Manual Run

Ada notebook pendamping `dags/iseller_pusat/iseller_pusat_fulfillment/manual_run_iseller_pusat_fulfillment.ipynb` untuk trigger manual dengan parameter `AUTO_MODE`, `MANUAL_START_DATE`, `MANUAL_END_DATE`, `DRY_RUN` — detail lengkap ada di root [`README.md`](../../README.md#manual-run-notebook). Notebook tidak memicu DWH: setelah backfill memproses order, trigger manual `etl_iseller_pusat_dwh_summary_items` dengan `trigger_next` dicentang.

- `DRY_RUN = True` (bawaan) → `run_all(..., dry_run=True)`: backfill jalan penuh (baca DL + API iSeller, termasuk cek details yang sudah ada di DL) tapi **tidak menulis apa pun** — details tidak di-dump, header tidak di-UPDATE, email/Teams tidak dikirim. Hasilnya dikembalikan di `result['backfill']['frames']` (`df_headers`, `df_details`, `df_details_skipped`, `df_unfulfilled_dl`) dan ditampilkan di bagian **DRY RUN RESULT** notebook, lengkap dengan rekonsiliasi total details vs header per order.

## Catatan Lain

- Konstanta `PUSAT_OUTLET_CODES` dideklarasikan di `pipeline_backfill_fulfillment.py` tapi filter SQL yang memakainya di-comment out — kode mati/vestigial.