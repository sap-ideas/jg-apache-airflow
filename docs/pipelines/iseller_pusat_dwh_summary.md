# Rantai harian iSeller Pusat + 8 DAG `etl_iseller_pusat_dwh_summary_*`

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
       etl_jiwaplus_dwh_summary_apps                   PLACEHOLDER (belum ada logika), lanjut apa pun hasilnya
                ▼
       DWH Pusat (H-8..H-1), satu tabel gagal -> tabel berikutnya tetap jalan
          1 items -> 2 bundlings -> 3 transactions -> 4 hourly -> 5 sales_type -> 6 items_sales_type
          -> 7 companywide -> 8 hourly_companywide
             3 transactions gagal -> 7 companywide TIDAK dipicu (menyalin tabel transactions)
             4 hourly gagal       -> 8 hourly_companywide TIDAK dipicu (menyalin tabel hourly)

08:30  etl_iseller_pusat_fulfillment (terjadwal, H-8..H-1)
          ├─ ada order yang jadi fulfilled -> 1 items -> ... -> 8 hourly_companywide (window yang sama)
          └─ all fulfilled / hub sync required / gagal -> DWH tidak disentuh
```

Backfilling 01:50 tidak memicu DWH: order yang ia masukkan (H-8..H-7) ikut ter-redump oleh rantai 04:30 di pagi yang sama,
karena window DWH H-8..H-1.

Fulfillment memilih DAG berikutnya dari `run_type`: `scheduled` (08:30) → DWH items, hanya kalau `total_fulfilled > 0`;
selain itu (dipicu ingestion, atau manual dengan `trigger_next`) → DWH apps Jiwa+. Task trigger-nya bernama `trigger_next_dag`.

## 8 DAG DWH

| # | dag_id | Tabel DWH | Baris yang dipegang |
|---|---|---|---|
| 1 | `etl_iseller_pusat_dwh_summary_items` | `daily_items_summary_iseller_pusat` | `sources='iseller_pusat'` |
| 2 | `etl_iseller_pusat_dwh_summary_bundlings` | `daily_bundling_summary_iseller_pusat` (+ bundling order web dari Jiwa+) | `sources='iseller_pusat'` |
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

Aturan per order (bukan per payment type):
- **Comboset iSeller** tetap diambil seperti sebelumnya (order POS, termasuk input manual kasir dengan payment
  Grab/Go/Shopee Food sebelum outlet terintegrasi; ±1,3 juta order sejak Sep 2025, tidak ada satu pun di Jiwa+).
- **Jiwa+** (`transaction_fa_bundling` channel 2/3/4, `transaction_bundling` channel 1) ditempel ke header iSeller lewat
  `unique_id` = segmen terakhir `order_reference` (mis. `F/TIARA/93ZA.101226` → `93ZA.101226`). Tanggal, outlet,
  `sales_type`, `payment_method`, dan syarat order sah (paid / fulfilled / success) tetap dari header iSeller, jadi
  order yang tidak sah di iSeller tidak ikut, dan order yang dibatalkan driver di Jiwa+ tetap ikut selama iSeller
  mencatatnya sah (sama dengan revenue DWH).
- Order yang punya comboset iSeller **dan** bundling Jiwa+, atau `unique_id` yang cocok ke >1 order iSeller, membuat
  pipeline **gagal** (tidak ditulis), supaya tidak ada bundling dobel. Cek 2025-09..2026-12: 0 kasus.
- `quantity` = `transaction_fa_bundling_qty` / `transaction_bundling_qty`; `total_amount` = SUM(`product_subtotal`) item
  bundling. FA: sama dengan `total_amount` details iSeller (99,9% order; amount bundling tidak pernah melebihi nilai
  order di iSeller). App JIWA+: ±5% lebih tinggi dari iSeller, karena iSeller mencatat order app ±5% di bawah yang
  dibayar customer (tidak pernah di atas): potongan promo kadang tercatat dua kali (promosi + diskon), plus alokasi
  diskon ongkir. Nilai Jiwa+ sejalan dengan tabel `*_apps_new` yang jadi sumber penjualan app di DWH
  (keputusan owner 2026-12-21, sama dengan query analyst).
- `bundling_name` = nama bundling di transaksi Jiwa+ apa adanya; bisa beda dengan nama combo POS untuk promo yang sama
  (mis. `Triple Drinks Offer Delivery` di POS vs `Triple Drinks Offer` di Jiwa+).
- Baris tetap `sources='iseller_pusat'` (ordernya order iSeller Pusat). Mitra belum ikut.

Tiap DAG: extract → transform → load (`replace_rows`: DELETE `BETWEEN start AND end` + baris milik pipeline, lalu INSERT,
**satu transaksi**; gagal di tengah = rollback). Hasil hitung 0 baris padahal DWH punya baris di window = gagal tanpa
menghapus. Email `[OK]` / `[FAILED] DWH PUSAT <n> · <tabel>` per tabel (gagal hanya di percobaan terakhir; `retries=2`).
Dulu DELETE dan INSERT di fulfillment terpisah (DELETE di-commit dulu), jadi gagal INSERT = window kosong.

## DAG DWH apps Jiwa+ (`etl_jiwaplus_dwh_summary_apps`) — placeholder

Folder `dags/iseller_pusat/jiwaplus_dwh_summary_apps/`. Sekarang hanya mencetak log dan meneruskan rantai. Nanti diisi
logika notebook summary apps Jiwa+ untuk 3 tabel di atas (`daily_outlet_transaction_summary_apps_new`,
`hourly_outlet_transaction_summary_apps_new`, `daily_items_summary_apps_new`), sumber `config/config_db_jiwaplus.py`.
**Selama masih placeholder, cron apps (±05:41 WIB) tetap harus jalan dan rantai Pusat belum boleh menggantikan cron**:
DWH Pusat ±05:00 akan membaca data apps H-1 yang belum diisi.

## Trigger manual

Sama dengan Mitra: `start_date` / `end_date` (wajib, inklusif, default H-8 s/d H-1), `trigger_next` (default mati),
`dry_run` (hitung lalu bandingkan per tanggal dengan isi DWH sekarang; tidak menulis, tidak email, tidak memicu).
Re-dump semua tabel = trigger `etl_iseller_pusat_dwh_summary_items` dengan `trigger_next` dicentang.

Di UI, 8 DAG ini tampil dengan `dag_display_name` bernomor urut rantai: `DWH PUSAT 1 · items` s/d
`DWH PUSAT 8 · hourly_companywide` (diurutkan per nama = urutan redump; DAG 1 ber-tooltip `START REDUMP HERE`).
Nama yang sama dipakai di subject email. Sumbernya konstanta `DISPLAY_NAME` di `pipelines/etl_orchestrator.py`
tiap DAG; `dag_id` tidak berubah. Redump mulai dari DAG ke-n = DAG n s/d 8 ikut jalan.

## Cutover dari cron

1. Merge dalam keadaan paused. 2. `dry_run` ingestion beberapa hari vs Data Lake hasil cron; `dry_run` 8 DWH → PARITY OK.
3. Isi DAG apps Jiwa+ dari notebook, `dry_run` vs tabel apps hasil cron. 4. Matikan cron Pusat (ingestion + DWH + apps) dan
unpause rantai di hari yang sama. Jangan pause DAG di tengah rantai: run yang dipicu menunggu (queued).
