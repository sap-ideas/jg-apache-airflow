# iseller_token_refresh

| | |
|---|---|
| DAG | `etl_iseller_token_refresh` |
| Folder | `dags/iseller_token/iseller_token_refresh/` |
| Jadwal | `0 1 * * *` (01:00 WIB), sebelum semua pipeline iSeller (backfilling Pusat 01:50, ingestion Mitra 06:00) |
| Menulis | Airflow Variable `access_token_mitra` (dibaca ingestion / backfilling / fulfillment / cleaning Mitra) dan `iseller_refresh_token_mitra` (dipakai run berikutnya) |

Satu DAG untuk refresh token semua toko iSeller (kategori `iseller_token`); saat ini baru **Mitra**.
Mengganti update manual `access_token_mitra` tiap 14 hari. Tiap hari DAG ini menukar refresh token Mitra jadi access
token baru lewat OAuth iSeller, mengeceknya, lalu menimpa Variable.

## Alur

1. Credentials: `ISELLER_CLIENT_ID`, `ISELLER_CLIENT_SECRET` dari env (`.env`); refresh token terbaru dari Variable
   `iseller_refresh_token_mitra`.
2. `POST https://api.isellershop.com/oauth/token` dengan `grant_type=refresh_token`.
3. Validasi response: `access_token` ada dan `resource_url` = `https://janjijiwamitra.isellershop.com`
   (refresh token toko lain ditolak).
4. Refresh token baru dari response langsung disimpan ke `iseller_refresh_token_mitra` (paling awal, supaya tidak
   hilang walau step berikutnya gagal).
5. Cek access token baru: `GET /api/v2/getstoreinfo` harus HTTP 200.
6. `Variable.set("access_token_mitra", token_baru)` lewat Task SDK.
7. Email `[OK] ... berlaku s/d <tanggal>`. Gagal: email + Teams `[ALERT]`, `access_token_mitra` lama tidak disentuh.
   Env / Variable refresh token kosong = gagal tanpa retry; error lain di-retry 2x (refresh aman diulang).

Isi token / secret tidak pernah dicetak di log, email, atau Teams.

## Kenapa tiap hari

Access token hidup 14 hari (`expires_in` 1209599). Refresh harian berarti kalau suatu hari gagal, masih ada ±13 hari
untuk memperbaiki sebelum pipeline Mitra kena 401.

## Perilaku token iSeller (dites 2026-12-28)

- Tiap refresh, iSeller memberi refresh token baru, tapi **refresh token lama tetap berlaku**. Refresh token Mitra di
  notebook manual tidak berubah sejak 2025-03 dan tetap jalan. DAG tetap menyimpan dan memakai yang **terbaru**, supaya
  tidak kehilangan akses kalau suatu hari iSeller mematikan refresh token lama (grant ulang butuh `redirect_uri` +
  login admin toko).
- **Access token sebelumnya tetap hidup** setelah refresh baru (sampai umurnya habis). Refresh oleh DAG ini tidak
  mematikan token yang sedang dipakai pihak lain (mis. notebook manual).

## Trigger manual

`dry_run` (default mati): refresh + cek token baru (tetap memanggil iSeller), tapi kedua Variable **tidak** ditulis
dan tidak ada email / Teams.

## Setup

1. Isi `ISELLER_CLIENT_ID` dan `ISELLER_CLIENT_SECRET` di `.env` (lihat `.env.example`), recreate container supaya env
   terbaca.
2. Buat Variable `iseller_refresh_token_mitra` sekali (Admin → Variables) dengan refresh token Mitra, mis. dari notebook
   refresh token. Kalau Variable ini suatu saat hilang / rusak, isi ulang dengan cara yang sama.
3. Trigger manual `dry_run` → trigger manual tanpa `dry_run` → unpause.

Pusat dan Sejuta Jiwa Mitra belum ikut (Pusat menyusul setelah ingestion Pusat pindah ke Airflow; Sejuta Jiwa Mitra
menunggu refresh token pertama lewat grant OAuth).
