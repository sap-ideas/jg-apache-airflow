# iseller_token_refresh

| | |
|---|---|
| DAG | `etl_iseller_token_refresh` |
| Folder | `dags/iseller_token/iseller_token_refresh/` |
| Jadwal | `0 1 * * *` (01:00 WIB), sebelum semua pipeline iSeller (backfilling Pusat 01:50, ingestion Mitra 06:00) |
| Menulis | Per toko: Variable access token (dibaca pipeline toko itu) dan Variable refresh token (dipakai run berikutnya) |

Satu DAG untuk refresh token semua toko iSeller (kategori `iseller_token`). Mengganti update manual access token tiap
14 hari. Daftar toko ada di `pipelines/extract.py` (`STORES`):

| Toko | `resource_url` | Access token (ditimpa) | Refresh token (dibaca + ditimpa) |
|---|---|---|---|
| Janji Jiwa Mitra | `https://janjijiwamitra.isellershop.com` | `access_token_mitra` | `iseller_refresh_token_mitra` |
| Janji Jiwa Pusat | `https://janjijiwapusat.isellershop.com` | `access_token_pusat` | `iseller_refresh_token_pusat` |
| Sejuta Jiwa Mitra | `https://sejutajiwamitra.isellershop.com` | `access_token_sejutajiwa_mitra` | `iseller_refresh_token_sejutajiwa_mitra` |

`access_token_sejutajiwa_mitra` belum dibaca pipeline mana pun (ingestion Sejuta Jiwa Mitra belum ada); token tetap
di-refresh supaya siap dipakai. Menambah toko = tambah satu entri di `STORES` + isi Variable refresh token-nya.

## Alur

Credentials app (sekali): `ISELLER_CLIENT_ID`, `ISELLER_CLIENT_SECRET` dari env (`.env`; satu app OAuth untuk semua
toko). Kosong = gagal tanpa retry. Lalu per toko (toko gagal tidak menahan toko lain):

1. Refresh token terbaru dari Variable refresh token toko itu.
2. `POST https://api.isellershop.com/oauth/token` dengan `grant_type=refresh_token`.
3. Validasi response: `access_token` ada dan `resource_url` = toko itu (refresh token toko lain ditolak).
4. Refresh token baru dari response langsung disimpan ke Variable refresh token (paling awal, supaya tidak hilang
   walau step berikutnya gagal).
5. Cek access token baru: `GET /api/v2/getstoreinfo` harus HTTP 200.
6. `Variable.set(<access token toko>, token_baru)` lewat Task SDK.

Setelah semua toko: email `[OK] iSeller Token Refresh - 3 toko` dengan tabel status per toko. Ada toko gagal: email +
Teams `[ALERT]` (tabel per toko + error), access token toko itu tidak disentuh, task gagal; Airflow retry 2x mengulang
semua toko (refresh aman diulang). Isi token / secret tidak pernah dicetak di log, email, atau Teams.

## Kenapa tiap hari

Access token hidup 14 hari (`expires_in` 1209599). Refresh harian berarti kalau suatu hari gagal, masih ada ±13 hari
untuk memperbaiki sebelum pipeline kena 401.

## Perilaku token iSeller (dites 2026-12-28 Mitra, 2026-12-29 Pusat)

- Tiap refresh, iSeller memberi refresh token baru, tapi **refresh token lama tetap berlaku**. Refresh token Mitra di
  notebook manual tidak berubah sejak 2025-03 dan tetap jalan. DAG tetap menyimpan dan memakai yang **terbaru**, supaya
  tidak kehilangan akses kalau suatu hari iSeller mematikan refresh token lama (grant ulang butuh `redirect_uri` +
  login admin toko).
- **Access token sebelumnya tetap hidup** setelah refresh baru (sampai umurnya habis), di Mitra maupun Pusat. Refresh
  oleh DAG ini tidak mematikan token yang sedang dipakai pihak lain (mis. notebook / cron manual).
- Refresh token pertama sebuah toko hanya bisa didapat lewat grant OAuth di browser oleh admin toko
  (`https://isellershop.com/oauth/authorize?response_type=code&client_id=...&redirect_uri=https://jiwagroup.com/id/`,
  slash di akhir wajib), lalu `code` ditukar di `/oauth/token` dengan `grant_type=authorization_code`.

## Trigger manual

`dry_run` (default mati): refresh + cek token baru semua toko (tetap memanggil iSeller), tapi Variable **tidak**
ditulis dan tidak ada email / Teams.

## Setup

1. Isi `ISELLER_CLIENT_ID` dan `ISELLER_CLIENT_SECRET` di `.env` (lihat `.env.example`), recreate container supaya env
   terbaca.
2. Buat Variable refresh token tiap toko sekali (Admin → Variables): `iseller_refresh_token_mitra`,
   `iseller_refresh_token_pusat`, `iseller_refresh_token_sejutajiwa_mitra`. Kalau suatu saat hilang / rusak, isi ulang
   dengan refresh token toko itu (Mitra / Pusat: notebook refresh token, masih berlaku).
3. Trigger manual `dry_run` → trigger manual tanpa `dry_run` → unpause.
