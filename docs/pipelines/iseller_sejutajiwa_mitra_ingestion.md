# iseller_sejutajiwa_mitra_ingestion

| | |
|---|---|
| DAG | `etl_iseller_sejutajiwa_mitra_ingestion` |
| Folder | `dags/iseller_sejutajiwa_mitra/iseller_sejutajiwa_mitra_ingestion/` |
| Jadwal | `30 5 * * *` (05:30 WIB), setelah `etl_iseller_token_refresh` (01:00) |
| Sumber | iSeller API `https://sejutajiwamitra.isellershop.com/api/v2` (toko KSJ / Sejuta Jiwa, kopi keliling; 1 outlet = 1 rider) |
| Token | Variable `access_token_sejutajiwa_mitra` (ditulis ulang tiap hari oleh `etl_iseller_token_refresh`, tanpa fallback env) |
| Menulis | `transactions_riders_sjw_mitra` (header) dan `transactions_items_riders_sjw_mitra` (details), Data Lake only |

Ingestion harian order H-1. Berdiri sendiri: tidak ada rantai backfilling / fulfillment / cleaning / DWH.
Order yang sudah ada di Data Lake (cek per `order_id`) dilewati, jadi retry dan trigger ulang aman.

## Basis kode

Copy dari [`iseller_mitra_ingestion`](./iseller_mitra_ingestion.md) (format API iSeller sama untuk semua toko). Bedanya:

| Bagian | Mitra | Sejuta Jiwa Mitra |
|---|---|---|
| Tarik GetOrders | Per outlet x jendela 4 jam, tanpa paging | **Tanpa `outlet_id`**, jendela 12 jam, **paging `page` mulai 0** |
| `sales_type` | 7 kondisi payment + list produk SJW | Selalu `Sejuta Jiwa` (keputusan owner 2026-12-29) |
| Token | `access_token_mitra` (fallback env) | `access_token_sejutajiwa_mitra` (tanpa fallback) |
| Rantai | Memicu backfilling dst. | Tidak ada |

Logika promo / diskon / combo / split payment tetap sama dengan Mitra. Per 22-28 Des 2026 toko ini tidak punya promo,
diskon, combo, modifier, maupun split payment (1.018+ order, harga 8.000 / 10.000 / 12.000, Cash dan QRIS), jadi
hasilnya 0, tapi tetap benar kalau nanti ada.

## Kenapa tanpa outlet_id + paging (terukur 2026-12-29)

- GetOrders membalas **maks 200 order per panggilan**, juga kalau pakai `outlet_id`. Sisanya lewat param `page` yang
  **mulai dari 0** (tanpa `page` = page 0; `page=1` = halaman kedua). Mulai dari 1 kehilangan 200 order pertama.
- Paging berhenti di halaman berisi < 200 order. Halaman penuh tanpa order baru -> error (bukan berhenti diam-diam).
- Verifikasi:
  - 22-28 Des: tanpa outlet + paging = 1.150 order dalam 6 panggilan, **sama persis** dengan per outlet (452) + paging.
  - 1 Okt - 28 Des: jendela 12 jam vs 24 jam = 38.300 order, **set order_id sama persis**; 0 jendela gagal.
  - 9 Okt (hari tersibuk, 504 order per jendela 12 jam): semua 783 order per rider + paging ada di hasil pipeline.

## Trigger manual

Param `start_date`, `end_date`, `dry_run` (sama dengan Mitra). Rentang panjang aman: dry run 1 Okt - 28 Des
(178 jendela, 38.300 order, 75.917 details) selesai ±5 menit, akurasi header vs details 100%.

## Setup sebelum unpause

1. Tabel `transactions_riders_sjw_mitra` dan `transactions_items_riders_sjw_mitra` dibuat manual di DBeaver
   (skema = tabel Mitra; kolom ID `varchar(64)`, `outlet_code` `varchar(32)`, plus index `order_reference`).
2. `etl_iseller_token_refresh` versi 3 toko sudah jalan di prod, dan Variable `iseller_refresh_token_sejutajiwa_mitra` terisi.
3. Trigger manual dry run -> trigger manual tanpa dry run -> unpause.
