# Rantai harian iSeller Mitra + 8 DAG `etl_iseller_mitra_dwh_summary_*`

Mulai 2026-11-19 agregasi DWH Mitra (sebelumnya CRON di luar Airflow) dikerjakan 6 DAG Airflow, satu
DAG per tabel; DAG ke-7 (hourly_companywide) dan bundlings v2 (2b) ditambah 2026-12. Semua DAG Mitra membentuk satu rantai; **hanya ingestion yang punya jadwal** (06:00 WIB),
DAG lain jalan begitu DAG sebelumnya selesai. Kode rantai: `plugins/common/mitra_chain.py`.

## Alur

```
06:00  etl_iseller_mitra_ingestion (H-1)
          ├─ gagal  -> STOP. Rerun manual dengan trigger_next dicentang -> seluruh rantai jalan.
          └─ sukses
                ▼
       etl_iseller_mitra_backfilling (H-8..H-7)        lanjut apa pun hasilnya
                ▼
       etl_iseller_mitra_fulfillment (H-8..H-1)        lanjut apa pun hasilnya
                ▼
       etl_iseller_mitra_cleaning (run_mode datalake_only)
          window H-8..H-1 kalau backfilling menambah order / gagal, atau fulfillment membuat ≥1 order fulfilled;
          selain itu H-1.                               lanjut apa pun hasilnya (DWH dobel lebih mudah dicek daripada kosong)
                ▼
       DWH (H-8..H-1), satu tabel gagal -> tabel berikutnya tetap jalan
          1 items -> 2a bundlings v1 -> 2b bundlings v2 -> 3 transactions -> 4 hourly -> 5 sales_type -> 6 companywide
          -> 7 hourly_companywide
             3 transactions gagal -> 6 companywide TIDAK dipicu (menyalin tabel transactions)
             4 hourly gagal       -> 7 hourly_companywide TIDAK dipicu (menyalin tabel hourly)
```

Window paling jauh H-8 di semua DAG (H-1 = kemarin Asia/Jakarta dari jadwal ingestion, dibawa lewat conf
`chain_h1`). Durasi DWH 8 hari (diukur dry_run 2026-11-18): items ~96 dtk, bundlings ~63, transactions ~12,
hourly ~42, sales_type ~24, companywide ~3.

## 8 DAG DWH

| # | dag_id | Tabel DWH | Baris yang dipegang |
|---|---|---|---|
| 1 | `etl_iseller_mitra_dwh_summary_items` | `daily_items_summary_iseller_pusat` | `sources='iseller_mitra'` |
| 2a | `etl_iseller_mitra_dwh_summary_bundlings` | `daily_bundling_summary_iseller_pusat` | `sources='iseller_mitra'` |
| 2b | `etl_iseller_mitra_dwh_summary_bundlings_v2` | `daily_bundling_summary_iseller_pusat_v2` | `sources='iseller_mitra'` |
| 3 | `etl_iseller_mitra_dwh_summary_transactions` | `daily_transaction_summary_iseller_pusat` | `sources='iseller_mitra'` |
| 4 | `etl_iseller_mitra_dwh_summary_hourly` | `hourly_transaction_summary_iseller_pusat` | `sources='iseller_mitra'` |
| 5 | `etl_iseller_mitra_dwh_summary_sales_type` | `daily_sales_type_summary_iseller_pusat` | `sources='iseller_mitra'` |
| 6 | `etl_iseller_mitra_dwh_summary_companywide` | `daily_outlet_transaction_summary_companywide_new` | `datasource='ISELLER' AND ownership_model='MITRA'` (sumber: tabel DWH #3) |
| 7 | `etl_iseller_mitra_dwh_summary_hourly_companywide` | `hourly_outlet_transaction_summary_companywide_new` | `datasource='ISELLER' AND ownership_model='MITRA'` (sumber: tabel DWH #4) |

DAG #7 (2026-12): sebelumnya baris ISELLER + MITRA di tabel hourly companywide ditulis pipeline Pusat (menyalin tabel
hourly tanpa filter ownership). Sejak rantai Pusat, pembagiannya sama dengan daily companywide: Pusat memegang kebalikannya
(lihat [`iseller_pusat_dwh_summary.md`](./iseller_pusat_dwh_summary.md)).

SQL dan transform sama persis dengan pipeline re-dump di `iseller_mitra_cleaning/pipelines/pipeline_daily_*.py`
(subquery mapping outlet ada sekali di `plugins/common/mitra_dwh_summary.py`). Parity terhadap isi DWH hasil
CRON, 2026-11-10 s/d 2026-11-17: 6 tabel, 8 tanggal, jumlah baris dan kolom nominal identik.

Tiap DAG: extract → transform → load (`replace_rows`: DELETE `BETWEEN start AND end` + baris milik pipeline,
lalu INSERT, **satu transaksi**; gagal di tengah = rollback, DWH tidak berubah). Hasil hitung 0 baris padahal
DWH punya baris di window = gagal tanpa menghapus. Email `[OK]` / `[FAILED] DWH MITRA <n> · <tabel>` per tabel (gagal hanya di
percobaan terakhir; `retries=2`, aman karena idempotent).

## Bundlings v1 dan v2

Dua DAG, keputusan owner 2026-12-27 (aturan sama dengan Pusat, lihat
[`iseller_pusat_dwh_summary.md`](./iseller_pusat_dwh_summary.md)):

| | DWH MITRA 2a · bundlings v1 | DWH MITRA 2b · bundlings v2 |
|---|---|---|
| Tabel | `daily_bundling_summary_iseller_pusat` | `daily_bundling_summary_iseller_pusat_v2` (dibuat manual, `CREATE TABLE ... LIKE` tabel v1) |
| Comboset iSeller Mitra, payment selain Jiwa+ | ya | ya |
| Comboset iSeller Mitra, payment Jiwa+ (order app yang di-input ulang kasir) | ya | **tidak** |
| Bundling app JIWA+ outlet MITRA dari Jiwa+ | tidak | ya |

- `sales_type` dari payment, huruf besar (seragam dengan Pusat): `GO FOOD`, `SHOPEE FOOD`, `GRAB FOOD`, `JIWA+`,
  `GRAB DINE OUT`, `TOKOPEDIA GO`, `QPON`, selain itu `WALK IN`. Sebelum 2026-12-27 Jiwa+ / Grab Dine Out / Tokopedia Go /
  QPON masuk `WALK IN`.
- Kenapa v2 tidak mencocokkan per order seperti Pusat: outlet MITRA tidak terintegrasi, iSeller Mitra tidak punya order
  `web`, dan input ulang kasir memakai referensi `#...` tanpa kunci ke Jiwa+ (cocok jam + nominal hanya 79%, sebagian
  ambigu). Jadi v2 membuang semua combo payment Jiwa+ dan mengambil bundling app langsung dari Jiwa+
  (`transaction_bundling`, channel 1, `outlet_ownership='MITRA'`, `ORDER_COMPLETED`, per `outlet_code` + tanggal WIB),
  sama dengan cara companywide mencatat penjualan app Mitra (datasource JIWA+). Atribut outlet dari subquery outlet
  mapping yang sama dengan header; `sales_type='JIWA+'`, `payment_method='Jiwa+'`; `total_amount` = SUM(`product_subtotal`)
  item bundling (termasuk bagian yang dibayar Jiwapoint).
- Pusat v2 hanya mengambil Jiwa+ `outlet_ownership='KBN'`, jadi 1 order app tidak bisa masuk Pusat v2 dan Mitra v2
  sekaligus (cek 2025-10..2026-12: 0 dari 193.320 order app MITRA cocok ke order web iSeller Pusat).
- Cek sebelum implementasi (read-only, 2026-12-27):
  - Input ulang dengan payment lain sebagai combo (akan dobel di v2): 1–20 Des 17 order vs kontrol kebetulan 11;
    Mar 2026 15 vs 7. Praktis nol.
  - Combo payment Jiwa+ tanpa pasangan bundling Jiwa+ COMPLETED di outlet-hari yang sama (tidak ikut v2): 1–20 Des 13 dari
    174 qty; Mar 2026 293 dari 5.262 qty (109 di antaranya order yang dibatalkan di Jiwa+).
  - Bundling app yang masuk v2: 1–20 Des 943 qty (v1: 174), Mar 2026 17.481 qty (v1: 5.262). Sebelum Mar 2026 banyak
    outlet Mitra belum memakai iSeller, jadi bundling app-nya baru muncul di v2.

## Task tiap DAG di rantai

```
run_pipeline ──(apa pun hasilnya)──> next_conf ──> trigger_<DAG berikutnya>
     └──────────────────────────────> status_akhir (merah kalau run_pipeline gagal)
```

`status_akhir` perlu karena tanpa task ini run terlihat hijau walau `run_pipeline` gagal (task terakhirnya
sukses). `next_conf` menentukan conf DAG berikutnya: `start_date`, `end_date`, `trigger_next`, `chain_h1`,
`failed` (dag_id yang gagal di rantai ini), dan khusus `dl_changed` (backfilling → fulfillment) serta
`run_mode` (fulfillment → cleaning). `hourly_companywide` adalah DAG terakhir: hanya `run_pipeline`.

## Trigger manual

| Param | Isi |
|---|---|
| `start_date` / `end_date` | Date picker, wajib, inklusif. Default DAG DWH: H-8 s/d H-1 saat file di-parse. |
| `trigger_next` | Default **mati**: hanya DAG ini yang jalan. Centang = lanjut ke DAG berikutnya. DAG DWH meneruskan window yang sama; DAG Data Lake di tengah rantai memakai H-1 hari ini. |
| `dry_run` (DWH) | Hitung lalu bandingkan per tanggal dengan isi DWH sekarang (baris + kolom nominal). Tidak menulis, tidak email, tidak memicu DAG berikutnya. |

Contoh: re-dump satu tabel = trigger DAG itu saja. Re-dump semua tabel = trigger `..._items` dengan
`trigger_next` dicentang. Companywide untuk window tertentu: pastikan DAG transactions (hourly_companywide: DAG hourly)
untuk window itu sudah sukses.

Di UI, 8 DAG DWH tampil dengan `dag_display_name` bernomor urut rantai: `DWH MITRA 1 · items` s/d
`DWH MITRA 7 · hourly_companywide`, bundlings `DWH MITRA 2a · bundlings v1` / `DWH MITRA 2b · bundlings v2` (DAG 1 ber-tooltip `START REDUMP HERE`). Nama yang sama dipakai di subject
email; sumbernya konstanta `DISPLAY_NAME` di `pipelines/etl_orchestrator.py` tiap DAG; `dag_id` tidak berubah.

## Catatan

- Jangan pause DAG di tengah rantai: run yang dipicu menunggu (queued) sampai DAG itu dinyalakan lagi.
  Untuk melewati satu langkah, trigger manual DAG berikutnya.
- `max_active_runs=1` tiap DAG: rantai kedua di hari yang sama antre, tidak bentrok.
- Cleaning `run_mode=full` (trigger manual) masih me-redump DWH dengan kode lamanya sendiri; rantai harian
  memakai `datalake_only` sehingga DWH hanya ditulis 8 DAG ini.
