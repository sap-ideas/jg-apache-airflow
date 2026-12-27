# Airflow ETL Pipeline - Data Team

Automated ETL pipelines untuk iSeller, KSJ Link riders mapping, dan maintenance — berjalan di Apache Airflow 3.4.0 dengan Docker Compose.

> Mau nambah/ubah pipeline setelah production live? Baca
> [`docs/CONTRIBUTING.md`](docs/CONTRIBUTING.md) dulu (git branch flow, local vs
> production). Untuk deploy/operate infra: [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md).

---

## Prerequisites

- **OS:** WSL2 Ubuntu 24.04 (atau Linux server)
- **Docker** & **Docker Compose** (v2+)
- Akses network ke database server `dblake.jiwa.prod` (MySQL), `db-ksj.jiwa.prod` (PostgreSQL), `db.jiwa.prod` (PostgreSQL)
- File `.env` terisi (lihat `.env.example`) — diserahkan terpisah di luar repo git, lihat [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md)

---

## Quick Start

```bash
# 1. Clone repo (kalau belum)
cd /root
git clone <repo-url> repository
cd repository

# 2. Siapkan .env (nilai asli diserahkan terpisah, lihat docs/DEPLOYMENT.md)
cp .env.example .env   # lalu isi semua value

# 3. Start Airflow (auto init kalau pertama kali)
./start_airflow.sh

# 4. Buka Web UI
#    URL  : http://localhost:8080
#    User : (sesuai _AIRFLOW_WWW_USER_USERNAME di .env)
#    Pass : (sesuai _AIRFLOW_WWW_USER_PASSWORD di .env)
```

Selesai. DAGs akan muncul di UI dalam beberapa menit.

---

## Management Commands

| Perintah | Fungsi |
|----------|--------|
| `./start_airflow.sh` | Start semua service + install dependencies |
| `./stop_airflow.sh` | Stop semua service |
| `./status_airflow.sh` | Cek status service & volumes |
| `./logs_airflow.sh` | Live log semua service |
| `./logs_airflow.sh airflow-scheduler` | Live log scheduler saja |
| `docker-compose restart airflow-scheduler airflow-apiserver airflow-dag-processor` | Restart service tertentu |

---

## Project Structure

```
repository/
├── .env                            # Environment variables (credentials, tokens)
├── docker-compose.yaml             # Docker stack definition
├── requirements.txt                # Python dependencies (auto-install)
├── start_airflow.sh                # Start script
├── stop_airflow.sh                 # Stop script
├── status_airflow.sh               # Status check
├── logs_airflow.sh                 # Log viewer
│
├── config/                         # DB config modules (mounted ke /opt/airflow/config)
│   ├── config_db_datawarehouse.py  #   MySQL Data Lake & Warehouse
│   ├── config_db_ksj_link.py       #   PostgreSQL KSJ Link
│   └── config_db_jiwaplus.py       #   PostgreSQL JiwaPlus (consumer app)
│
├── dags/                           # Airflow DAGs (mounted ke /opt/airflow/dags): dags/<kategori>/<folder DAG>/
│   ├── iseller_pusat/              # = panel "Folders" di UI Airflow
│   │   ├── iseller_pusat_ingestion/    # ETL iSeller Pusat (ingestion harian order H-1 ke Data Lake, awal rantai harian)
│   │   ├── iseller_pusat_fulfillment/  # ETL iSeller Pusat (backfill fulfillment ke Data Lake, tanpa redump DWH)
│   │   ├── iseller_pusat_backfilling/  # ETL iSeller Pusat (backfilling order yang tidak ada di Data Lake, tanpa redump DWH)
│   │   ├── iseller_pusat_intraday/     # ETL iSeller Pusat (data hari H tiap jam ke tabel intraday)
│   │   ├── iseller_pusat_dwh_summary_*/  # 9 DAG DWH Pusat (satu per tabel, dipicu rantai)
│   │   └── jiwaplus_dwh_summary_apps_*/  # 5 DAG APPS DWH (tabel *_apps_new dari Jiwa+, dipicu rantai)
│   ├── iseller_mitra/
│   │   ├── iseller_mitra_ingestion/    # ETL iSeller Mitra (ingestion harian order H-1 ke Data Lake, tanpa redump DWH)
│   │   ├── iseller_mitra_backfilling/  # ETL iSeller Mitra (backfilling order yang tidak ada di Data Lake, tanpa redump DWH)
│   │   ├── iseller_mitra_fulfillment/  # ETL iSeller Mitra (backfill fulfillment ke Data Lake, tanpa redump DWH)
│   │   └── iseller_mitra_cleaning/     # ETL iSeller Mitra (cleaning duplikat Data Lake + redump DWH)
│   ├── ksj_rider_operations/
│   │   ├── sjw_riders_mapping/         # KSJ Link riders↔hubs mapping + sync PostgreSQL
│   │   ├── sjw_riders_nik_mapping/     # Mapping rider_id↔NIK dari Excel KSJ di GCS
│   │   ├── f_hourly_rider_performance_tito/  # Performa rider per jam (check-in/out)
│   │   ├── f_rider_mangkal_summary/    # Deteksi sesi "mangkal" rider
│   │   └── f_ksj_ondemand_order_summary/  # Summary order on-demand KSJ
│   ├── app_analytics/
│   │   └── f_daily_ksj_app_user_session/  # Sesi user app JiwaPlus + KSJ
│   ├── landlord_revenue_sharing/
│   │   ├── api_integration_landlord_01065/  # Revenue sharing → API landlord Lippo Mall (01065)
│   │   ├── api_integration_landlord_00570/  # Revenue sharing → API landlord (00570, dipicu Asset)
│   │   ├── f_daily_estimated_income_per_store/  # Estimasi uang masuk harian per outlet (landlord)
│   │   └── landlord_dashboard_01165/  # Dashboard HTML 01165 → data_report.custom_menus (dipicu Asset)
│   └── maintenance/                #   Cleanup log & metadata Airflow
│
├── logs/                           # Runtime logs (auto-generated, gitignored)
├── plugins/                        # Modul shared (plugins/common/)
├── migrations/                     # SQL migration scripts
└── scripts/                        # Monitoring scripts
```

Rincian tiap DAG (DAG ID, jadwal, fungsi) ada di [`docs/pipelines/README.md`](docs/pipelines/README.md)
— dijaga sinkron dengan source code, jadi itu yang jadi rujukan utama, bukan file ini.

### Enable / Disable DAG

1. Login ke Airflow UI → http://localhost:8080
2. Cari DAG yang diinginkan
3. Toggle switch on/off
4. Untuk manual run: klik **Trigger DAG**

---

## Database Connections

Semua kredensial ada di `.env` (lihat bagian [Environment Variables](#environment-variables)
di bawah), dibaca sebagai environment variable oleh config module di `config/`.

| Database | Host | Module |
|----------|------|--------|
| MySQL Data Lake | `dblake.jiwa.prod` / `data_lake_jiwa` | `config_db_datawarehouse.py` |
| MySQL Data Warehouse | `dblake.jiwa.prod` / `data_warehouse_jiwa` | `config_db_datawarehouse.py` |
| PostgreSQL KSJ Link | `db-ksj.jiwa.prod` | `config_db_ksj_link.py` |
| PostgreSQL JiwaPlus | `db.jiwa.prod` | `config_db_jiwaplus.py` |

Config module di-load oleh DAGs menggunakan `importlib`:
```python
spec = importlib.util.spec_from_file_location("config", "/opt/airflow/config/config_db_datawarehouse.py")
```

---

## iSeller Pusat Pipeline — Detail

### Flow

```
01:50  backfilling (H-8..H-7)                         berdiri sendiri
04:30  ingestion H-1 ─gagal→ STOP
         └ok→ fulfillment (Data Lake) → 5 APPS DWH (Jiwa+) → 9 DWH Pusat (H-8..H-1):
              items → bundlings v1 → bundlings v2 → transactions → hourly → sales_type → items_sales_type
              → companywide → hourly_companywide
08:30  fulfillment (Data Lake) ─ada order jadi fulfilled→ 9 DWH Pusat
```

Fulfillment: detect unfulfilled orders di Data Lake → GetProducts + GetOrders → insert details + update
`fulfillment_status`. DWH ditulis DAG `etl_iseller_pusat_dwh_summary_*`, satu per tabel. Detail:
[`docs/pipelines/iseller_pusat_dwh_summary.md`](docs/pipelines/iseller_pusat_dwh_summary.md).

### API Token (`access_token_pusat`)

Pipeline ini membutuhkan API token iSeller yang **expired secara periodik** dan harus di-update manual.

**Lokasi token:** file `.env` di root project

```bash
# .env
access_token_pusat=YOUR_TOKEN_HERE
```

**Cara update token:**

1. Dapatkan token baru dari iSeller
2. Edit file `.env`, ganti value `access_token_pusat`
3. Restart Airflow supaya environment variable ter-load ulang:
   ```bash
   docker-compose restart airflow-scheduler airflow-apiserver airflow-dag-processor
   ```

**Kalau token expired saat pipeline berjalan:**
- Ingestion: rantai berhenti (fulfillment dan DWH tidak dipicu). Fulfillment: task gagal; di rantai 04:30 DWH tetap dipicu
- Email alert terkirim dengan daftar unfulfilled orders dan keterangan token expired
- Subject email: `[ALERT] ETL iSeller Pusat - STOPPED - API Token Expired (...)`

### Manual Run (Notebook)

File: `dags/iseller_pusat/iseller_pusat_fulfillment/manual_run_iseller_pusat_fulfillment.ipynb`

Parameter yang bisa diatur:

| Parameter | Type | Default | Keterangan |
|-----------|------|---------|------------|
| `AUTO_MODE` | bool | `False` | `True` = otomatis pakai kemarin, `False` = manual isi tanggal |
| `MANUAL_START_DATE` | str | - | Format `YYYY-MM-DD`, isi jika `AUTO_MODE = False` |
| `MANUAL_END_DATE` | str | - | Format `YYYY-MM-DD`, isi jika `AUTO_MODE = False` |
| `DRY_RUN` | bool | `True` | `True` = backfill jalan penuh tapi tidak menulis apa pun |

Notebook tidak me-redump DWH: setelah backfill memproses order, trigger manual `etl_iseller_pusat_dwh_summary_items`
dengan `trigger_next` dicentang.

---

## iSeller Mitra Fulfillment — Ringkas

DAG `etl_iseller_mitra_fulfillment` (dipicu backfilling, rantai harian Mitra): backfill order Mitra yang masih
unfulfilled lewat API iSeller ke Data Lake, **tanpa redump DWH**. Setelah selesai (sukses atau gagal) memicu
`etl_iseller_mitra_cleaning`, lalu 8 DAG DWH `etl_iseller_mitra_dwh_summary_*` (H-8 s/d H-1). Token: `access_token_mitra`.
Alur rantai: [`docs/pipelines/iseller_mitra_dwh_summary.md`](docs/pipelines/iseller_mitra_dwh_summary.md).

Manual run: **Trigger DAG w/ config** (isi `start_date`/`end_date`, pecah per bulan untuk periode
panjang) atau notebook `dags/iseller_mitra/iseller_mitra_fulfillment/manual_run_iseller_mitra_fulfillment.ipynb`.
Setelah backfill manual memproses order, re-dump DWH dengan trigger manual `etl_iseller_mitra_dwh_summary_items`
(centang `trigger_next` untuk ketujuh tabel). Detail lengkap: [`docs/pipelines/iseller_mitra_fulfillment.md`](docs/pipelines/iseller_mitra_fulfillment.md).

---

## Environment Variables

**Semua kredensial ada di `.env`** (di-gitignore, tidak pernah masuk repo). Template
lengkap dengan semua key ada di `.env.example` — copy jadi `.env` lalu isi nilainya.
`docker-compose.yaml` membaca semuanya lewat `${VAR}` — tidak ada credential yang
di-hardcode langsung di file itu.

| Variable | Keterangan |
|----------|------------|
| `AIRFLOW_UID` | User ID untuk container (default: `50000`, jangan diubah kecuali ada permission issue) |
| `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` | Login Web UI — **ganti password default sebelum deploy production** |
| `AIRFLOW__CORE__FERNET_KEY` | Key enkripsi Variables/Connections — harus sama persis di semua service, jangan diganti setelah production jalan |
| `access_token_pusat` | API token iSeller Pusat, dipakai DAG `iseller_pusat_ingestion`, `iseller_pusat_fulfillment`, `iseller_pusat_backfilling`, dan `iseller_pusat_intraday` (expired berkala, update manual atau via Airflow Variable; Variable didahulukan atas env var) |
| `access_token_mitra` | API token iSeller Mitra (dipakai DAG `iseller_mitra_ingestion`, `iseller_mitra_fulfillment` dan `iseller_mitra_backfilling` untuk tarik order, dan `iseller_mitra_cleaning` untuk tarik master bundling). Tidak ada / expired → DAG berhenti + alert email & Teams; update via Airflow Variable atau `.env`, lalu clear task |
| `POWER_AUTOMATE_TEAMS_WEBHOOK_URL` | Webhook Teams untuk notifikasi/alert |
| `GMAIL_SMTP_PASSWORD` | App password Gmail (`saputra.christabel20@gmail.com`) dipakai hampir semua DAG untuk kirim email report |
| `DB_LAKE_*`, `DB_WAREHOUSE_*` | Kredensial MySQL Data Lake & Data Warehouse |
| `KSJ_LINK_*` | Kredensial PostgreSQL KSJ Link |
| `JIWAPLUS_*` | Kredensial PostgreSQL JiwaPlus |

Detail lengkap soal secrets & Airflow Variables ada di [`docs/AIRFLOW_SECRETS_AND_VARIABLES.md`](docs/AIRFLOW_SECRETS_AND_VARIABLES.md).

---

## Troubleshooting

### DAG tidak muncul di UI

```bash
# Cek scheduler log untuk import error
docker-compose logs -f airflow-scheduler

# Restart scheduler
docker-compose restart airflow-scheduler
```

### Import error / module not found

```bash
# Re-install dependencies di kedua container
docker-compose exec airflow-apiserver pip install -r /opt/airflow/requirements.txt
docker-compose exec airflow-scheduler pip install -r /opt/airflow/requirements.txt

# Restart
docker-compose restart airflow-scheduler airflow-apiserver airflow-dag-processor
```

### Database connection error

```bash
# Test MySQL dari dalam container (pakai config module, bukan hardcode credential)
docker-compose exec airflow-scheduler python -c "
import sys
sys.path.insert(0, '/opt/airflow/config')
import mysql.connector
from config_db_datawarehouse import Config

conn = mysql.connector.connect(
    host=Config.hostname_lake, user=Config.username_lake,
    password=Config.password_lake, database=Config.db_lake,
)
print('Connected:', conn.is_connected())
conn.close()
"
```

### Permission error pada logs/dags

```bash
sudo chown -R 50000:0 logs/ dags/ plugins/ config/
```

### API Token expired (iSeller Pusat)

Gejala: Email alert `[ALERT] ... API Token Expired` atau error `401 Unauthorized` di log.

```bash
# 1. Update token di .env
nano .env
# Ganti value access_token_pusat

# 2. Restart supaya env variable ter-load
docker-compose restart airflow-scheduler airflow-apiserver airflow-dag-processor

# 3. Trigger ulang DAG dari UI atau CLI
docker-compose exec airflow-scheduler airflow dags trigger etl_iseller_pusat_fulfillment
```

### Container tidak mau start

```bash
# Cek Docker running
sudo service docker start

# Full reset (data Airflow metadata hilang, DAG history reset)
docker-compose down -v
./start_airflow.sh
```

---

## Tech Stack

| Component | Version |
|-----------|---------|
| Apache Airflow | 3.4.0 |
| Python | 3.11 |
| PostgreSQL (metadata) | 13 |
| MySQL (Data Lake & DWH) | Remote server |
| Docker Compose | 3.8 |
| Executor | LocalExecutor |

---

**Owner:** data-team
**Maintained by:** lahiardhan@jiwagroup.com
