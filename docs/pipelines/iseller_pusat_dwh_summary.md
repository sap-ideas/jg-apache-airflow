# Rantai harian iSeller Pusat + 9 DAG `etl_iseller_pusat_dwh_summary_*`

Mulai 2026-12 ingestion dan agregasi DWH Pusat (sebelumnya cron di luar Airflow, plus redump DWH di dalam DAG
fulfillment) dikerjakan rantai DAG Airflow, satu DAG per tabel DWH. Pola sama dengan rantai Mitra
([`iseller_mitra_dwh_summary.md`](./iseller_mitra_dwh_summary.md)); kode rantai: `plugins/common/mitra_chain.py`.

## Alur

```
01:50  etl_iseller_pusat_backfilling (H-8..H-7)        terjadwal, berdiri sendiri, tidak memicu apa pun

04:30  etl_iseller_pusat_ingestion (H-1)
          ├─ gagal  -> STOP. Rerun manual dengan trigger_next dicentang -> seluruh rantai jalan.
          └─ sukses
                ▼
       etl_iseller_pusat_fulfillment (H-8..H-1)        lanjut apa pun hasilnya
                ▼
       APPS DWH (Jiwa+ app, H-8..H-1), satu tabel gagal -> tabel berikutnya tetap jalan
          1 daily -> 2 items -> 3 payment -> 4 hourly -> 5 payment_v2
                ▼
       DWH Pusat (H-8..H-1), satu tabel gagal -> tabel berikutnya tetap jalan
          1 items -> 2a bundlings v1 -> 2b bundlings v2 -> 3 transactions -> 4 hourly -> 5 sales_type
          -> 6 items_sales_type -> 7 companywide -> 8 hourly_companywide
             3 transactions gagal -> 7 companywide TIDAK dipicu (menyalin tabel transactions)
             4 hourly gagal       -> 8 hourly_companywide TIDAK dipicu (menyalin tabel hourly)

08:30  etl_iseller_pusat_fulfillment (terjadwal, H-8..H-1)
          ├─ ada order yang jadi fulfilled -> 1 items -> ... -> 8 hourly_companywide (window yang sama)
          └─ all fulfilled / hub sync required / gagal -> DWH tidak disentuh
```

Backfilling 01:50 tidak memicu DWH: order yang ia masukkan (H-8..H-7) ikut ter-redump oleh rantai 04:30 di pagi yang sama,
karena window DWH H-8..H-1.

Fulfillment memilih DAG berikutnya dari `run_type`: `scheduled` (08:30) → DWH items, hanya kalau `total_fulfilled > 0`;
selain itu (dipicu ingestion, atau manual dengan `trigger_next`) → APPS DWH - 1. Task trigger-nya bernama `trigger_next_dag`.

## 9 DAG DWH

| # | dag_id | Tabel DWH | Baris yang dipegang |
|---|---|---|---|
| 1 | `etl_iseller_pusat_dwh_summary_items` | `daily_items_summary_iseller_pusat` | `sources='iseller_pusat'` |
| 2a | `etl_iseller_pusat_dwh_summary_bundlings` (bundlings v1) | `daily_bundling_summary_iseller_pusat` (+ bundling order web FA dari Jiwa+) | `sources='iseller_pusat'` |
| 2b | `etl_iseller_pusat_dwh_summary_bundlings_v2` (bundlings v2) | `daily_bundling_summary_iseller_pusat_v2` (+ bundling order web FA dan app JIWA+ dari Jiwa+) | `sources='iseller_pusat'` |
| 3 | `etl_iseller_pusat_dwh_summary_transactions` | `daily_transaction_summary_iseller_pusat` | `sources='iseller_pusat'` |
| 4 | `etl_iseller_pusat_dwh_summary_hourly` | `hourly_transaction_summary_iseller_pusat` | `sources='iseller_pusat'` |
| 5 | `etl_iseller_pusat_dwh_summary_sales_type` | `daily_sales_type_summary_iseller_pusat` | `sources='iseller_pusat'` |
| 6 | `etl_iseller_pusat_dwh_summary_items_sales_type` | `daily_items_salestype_summary_pusat` | semua baris (tabel khusus Pusat) |
| 7 | `etl_iseller_pusat_dwh_summary_companywide` | `daily_outlet_transaction_summary_companywide_new` | semua kecuali `datasource='ISELLER' AND ownership_model='MITRA'` |
| 8 | `etl_iseller_pusat_dwh_summary_hourly_companywide` | `hourly_outlet_transaction_summary_companywide_new` | semua kecuali `datasource='ISELLER' AND ownership_model='MITRA'` |

SQL dan transform dipindah apa adanya dari `iseller_pusat_fulfillment/pipelines/pipeline_*.py` (dihapus 2026-12; subquery
mapping outlet memakai `OUTLET_MAPPING_SQL` di `plugins/common/mitra_dwh_summary.py`, isinya sama). Teks SQL dicek identik
(spasi diabaikan) kecuali:
- **hourly_companywide:** bagian ISELLER ditambah `ownership_model <> 'MITRA'`, DELETE mengecualikan ISELLER + MITRA.
  Baris ISELLER + MITRA sekarang ditulis `etl_iseller_mitra_dwh_summary_hourly_companywide` (ujung rantai Mitra),
  sama dengan pembagian daily companywide. Dulu pipeline Pusat menulis semua baris, jadi baris Mitra H-1 baru benar
  kalau Pusat jalan setelah rantai Mitra.
- **items_sales_type:** alias tabel details `ti` (dulu `transaction_items`), isinya sama.

Sumber lintas tabel (karena itu urutannya penting):
- items_sales_type membaca `daily_items_summary_apps_new` (Jiwa+ KBN).
- companywide membaca DWH #3 + `daily_outlet_transaction_summary_apps_new` (+ Moka/Arthapos, sudah tidak ada data baru).
- hourly_companywide membaca DWH #4 + `hourly_outlet_transaction_summary_apps_new`.
- bundlings membaca Jiwa+ PostgreSQL (`config/config_db_jiwaplus.py`), lihat bagian di bawah.

## Bundlings: order web dari Jiwa+ (mulai 2026-12, BOS0004-23)

Order app JIWA+ dan order integrasi GrabFood / GoFood / ShopeeFood masuk iSeller sebagai order `channel='web'` **tanpa
baris comboset**: bundling-nya terpecah jadi item satuan. Akibatnya bundling channel itu hilang dari
`daily_bundling_summary_iseller_pusat` sejak integrasinya (Grab Sep 2025, GoFood Jan-Apr 2026, ShopeeFood semua outlet
7 Des 2026; app JIWA+ praktis tidak pernah ada sejak Nov 2023).

Dua DAG, keputusan manager owner 2026-12-22 (logika sama, hanya beda channel Jiwa+ dan tabel tujuan):

| | DWH PUSAT 2a · bundlings v1 | DWH PUSAT 2b · bundlings v2 |
|---|---|---|
| dag_id | `etl_iseller_pusat_dwh_summary_bundlings` | `etl_iseller_pusat_dwh_summary_bundlings_v2` |
| Tabel | `daily_bundling_summary_iseller_pusat` | `daily_bundling_summary_iseller_pusat_v2` (dibuat manual, `CREATE TABLE ... LIKE` tabel v1) |
| Comboset iSeller (termasuk `sales_type` Jiwa+ input kasir) | ya | ya |
| Jiwa+ GrabFood / GoFood / ShopeeFood (channel 2/3/4) | ya | ya |
| Jiwa+ app JIWA+ (channel 1) | **tidak** | ya |

Order web app JIWA+ tidak punya comboset di iSeller, jadi di v1 bundling-nya tidak tercatat sama sekali; di v2 diambil
dari Jiwa+.

Aturan per order (bukan per payment type):
- **Comboset iSeller** tetap diambil seperti sebelumnya (order POS, termasuk input manual kasir dengan payment
  Grab/Go/Shopee Food sebelum outlet terintegrasi; ±1,3 juta order sejak Sep 2025, tidak ada satu pun di Jiwa+).
- **Jiwa+** (`transaction_fa_bundling` channel 2/3/4, dan khusus v2 `transaction_bundling` channel 1) ditempel ke header iSeller lewat
  `unique_id` = segmen terakhir `order_reference` (mis. `F/TIARA/93ZA.101226` → `93ZA.101226`). Tanggal, outlet,
  `sales_type`, `payment_method`, dan syarat order sah (paid / fulfilled / success) tetap dari header iSeller, jadi
  order yang tidak sah di iSeller tidak ikut, dan order yang dibatalkan driver di Jiwa+ tetap ikut selama iSeller
  mencatatnya sah (sama dengan revenue DWH).
- Order yang punya comboset iSeller **dan** bundling Jiwa+, atau `unique_id` yang cocok ke >1 order iSeller, membuat
  pipeline **gagal** (tidak ditulis), supaya tidak ada bundling dobel. Cek 2025-09..2026-12: 0 kasus.
- `quantity` = `transaction_fa_bundling_qty` / `transaction_bundling_qty`; `total_amount` = SUM(`product_subtotal`) item
  bundling. FA: sama dengan `total_amount` details iSeller (99,9% order; amount bundling tidak pernah melebihi nilai
  order di iSeller). App JIWA+: termasuk bagian yang dibayar customer dengan Jiwapoint. iSeller mencatat Jiwapoint
  sebagai diskon ("Discount (Jiwapoint)") dan tidak menerima ongkir, sehingga total order app di iSeller =
  `transaction_grandtotal` − Jiwapoint (`transaction_payments.jiwa_point`) − `delivery_amount` (cocok 5.597/5.597
  order, 15–16 Des 2026), ±5% di bawah Jiwa+. Nilai Jiwa+ sejalan dengan tabel `*_apps_new` yang jadi sumber
  penjualan app di DWH (keputusan owner 2026-12-21, sama dengan query analyst).
- `bundling_name` = nama bundling di transaksi Jiwa+ apa adanya; bisa beda dengan nama combo POS untuk promo yang sama
  (mis. `Triple Drinks Offer Delivery` di POS vs `Triple Drinks Offer` di Jiwa+).
- `sales_type` ditulis huruf besar (`WALK IN`, `GO FOOD`, `SHOPEE FOOD`, `JIWA+`, `SEJUTA JIWA`, ...), seragam dengan
  bundling Mitra dan tabel `daily_sales_type_summary_iseller_pusat` (keputusan owner 2026-12-27; sebelumnya ikut huruf
  Data Lake, mis. `Walk In`). `payment_method` tetap apa adanya.
- Baris tetap `sources='iseller_pusat'` (ordernya order iSeller Pusat). Jiwa+ yang diambil hanya `outlet_ownership='KBN'`;
  bundling app outlet MITRA diambil Mitra v2 (lihat [`iseller_mitra_dwh_summary.md`](./iseller_mitra_dwh_summary.md)), jadi
  1 order tidak bisa masuk dua-duanya.

Tiap DAG: extract → transform → load (`replace_rows`: DELETE `BETWEEN start AND end` + baris milik pipeline, lalu INSERT,
**satu transaksi**; gagal di tengah = rollback). Hasil hitung 0 baris padahal DWH punya baris di window = gagal tanpa
menghapus. Email `[OK]` / `[FAILED] DWH PUSAT <n> · <tabel>` per tabel (gagal hanya di percobaan terakhir; `retries=2`).
Dulu DELETE dan INSERT di fulfillment terpisah (DELETE di-commit dulu), jadi gagal INSERT = window kosong.

## 5 DAG APPS DWH (Jiwa+ app, tabel `*_apps_new`)

Pengganti notebook cron `summary_jiwaplus_new_v2` (05:40 WIB), urutan sama dengan cron. Posisinya sebelum DWH Pusat karena
items_sales_type, companywide, dan hourly_companywide membaca tabel apps (dulu placeholder
`etl_jiwaplus_dwh_summary_apps`, diganti 2026-12-27).

| # | dag_id | Tabel DWH | Notebook asal |
|---|---|---|---|
| 1 | `etl_jiwaplus_dwh_summary_apps_daily` | `daily_outlet_transaction_summary_apps_new` | `daily_transactions_jiwaplus_new_v3` |
| 2 | `etl_jiwaplus_dwh_summary_apps_items` | `daily_items_summary_apps_new` | `daily_items_transactions_jiwaplus_new_v3` |
| 3 | `etl_jiwaplus_dwh_summary_apps_payment` | `daily_payment_sales_type_summary_apps_new` | `daily_sales_payment_jiwaplus_new_v4` |
| 4 | `etl_jiwaplus_dwh_summary_apps_hourly` | `hourly_outlet_transaction_summary_apps_new` | `hourly_transactions_jiwaplus_new_v3` |
| 5 | `etl_jiwaplus_dwh_summary_apps_payment_v2` | `daily_payment_sales_type_summary_apps_new_v2` | `daily_sales_payment_jiwaplus_new_v5` |

- Di UI: `APPS DWH - 1 · daily` s/d `APPS DWH - 5 · payment v2` (juga subject email).
- Sumber `config/config_db_jiwaplus.py`: order app JIWA+ (`transaction_channel_id = 1`) `ORDER_COMPLETED`, semua outlet
  (KBN + MITRA) kecuali `id_outlet` 2097. Atribut outlet dari `outlet_mapping` lewat INNER JOIN (outlet tanpa mapping tidak
  ikut, dicetak di log; Des 2026: 0 outlet). Helper bersama: `plugins/common/jiwaplus_apps_dwh.py`.
- Rumus nominal sama dengan notebook. Beda dengan notebook: DELETE + INSERT satu transaksi (notebook DELETE `>= H-8`
  di-commit dulu, gagal INSERT = window kosong), filter window pakai rentang `transaction_datetime_gmt`, subquery gross
  hanya transaksi di window. Seluruh baris tabel milik DAG ini (`OWNED_WHERE = 1 = 1`).
- Dry run 2026-12-19..2026-12-26 (window cron 2026-12-27) vs tabel hasil cron: kelima tabel identik per tanggal dan per
  baris (semua kolom angka, 0 baris beda). Durasi hitung 8 hari: daily ±15 dtk, lainnya 2–5 dtk.
- **Cron apps 05:40 harus dimatikan di hari yang sama dengan unpause 5 DAG ini**: keduanya menulis tabel yang sama, dan
  DELETE cron yang tidak satu transaksi bisa bertabrakan.

## Trigger manual

Sama dengan Mitra: `start_date` / `end_date` (wajib, inklusif, default H-8 s/d H-1), `trigger_next` (default mati),
`dry_run` (hitung lalu bandingkan per tanggal dengan isi DWH sekarang; tidak menulis, tidak email, tidak memicu).
Re-dump semua tabel = trigger `etl_iseller_pusat_dwh_summary_items` dengan `trigger_next` dicentang.

Di UI, 9 DAG ini tampil dengan `dag_display_name` bernomor urut rantai: `DWH PUSAT 1 · items`, `DWH PUSAT 2a · bundlings v1`,
`DWH PUSAT 2b · bundlings v2`, s/d
`DWH PUSAT 8 · hourly_companywide` (diurutkan per nama = urutan redump; DAG 1 ber-tooltip `START REDUMP HERE`).
Nama yang sama dipakai di subject email. Sumbernya konstanta `DISPLAY_NAME` di `pipelines/etl_orchestrator.py`
tiap DAG; `dag_id` tidak berubah. Redump mulai dari DAG ke-n = DAG n s/d 8 ikut jalan.

## Cutover dari cron

1. Merge dalam keadaan paused. 2. `dry_run` ingestion beberapa hari vs Data Lake hasil cron; `dry_run` 9 DWH → PARITY OK.
3. `dry_run` 5 DAG APPS DWH vs tabel apps hasil cron. 4. Matikan cron Pusat (ingestion + DWH + apps 05:40) dan
unpause rantai di hari yang sama. Jangan pause DAG di tengah rantai: run yang dipicu menunggu (queued).
