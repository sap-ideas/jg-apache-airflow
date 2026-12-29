"""
Extract ingestion harian iSeller Sejuta Jiwa Mitra: token, order_id yang sudah ada di Data Lake, master produk,
dan GetOrders TANPA outlet_id per jendela 12 jam dengan paging.

Basis: iseller_mitra/iseller_mitra_ingestion/pipelines/extract.py. Bedanya cara tarik order (terukur 29 Des 2026 di toko ini):
- GetOrders membalas MAKS 200 order per panggilan (juga kalau pakai outlet_id). Sisanya lewat param `page` yang
  MULAI DARI 0 (page=1 = halaman kedua; tanpa page = page 0).
- Tanpa outlet_id + paging dari 0: 22-28 Des = 1.150 order dalam 6 panggilan, SAMA PERSIS dengan per outlet (452 outlet
  = rider) + paging. Jadi tidak perlu loop per outlet.
- Paging berhenti di halaman berisi < 200 order (has_next_item tidak dipakai: di Pusat field ini tercatat tidak andal).
"""

import datetime
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
import requests

from common.db_helpers import get_connection

BASE_URL = 'https://sejutajiwamitra.isellershop.com/api/v2'
API_TIMEOUT_SEC = 60
API_MAX_RETRIES = 5            # jeda antar percobaan 2, 4, 8, 16 detik (error sementara iSeller, mis. deadlock)
API_RETRY_BACKOFF_SEC = 2
FETCH_MAX_WORKERS = 5          # paralel antar jendela; halaman dalam 1 jendela ditarik berurutan
REFETCH_FAILED_WORKERS = 2     # jendela yang gagal diulang dengan beban lebih ringan
REFETCH_EMPTY_WORKERS = 3
WINDOW_HOURS = 12              # 2 jendela per hari; kelengkapan dijamin paging, bukan lebar jendela
GET_ORDERS_PAGE_CAP = 200      # maks order per panggilan GetOrders (terukur); halaman < cap = halaman terakhir
GET_ORDERS_MAX_PAGES = 500     # batas pengaman loop paging (500 x 200 = 100.000 order per jendela)
TOKEN_VARIABLE = "access_token_sejutajiwa_mitra"
EXISTING_CHECK_CHUNK = 20000     # order_id per query cek order existing (tabel tanpa index: 1 query = 1 full scan)
# Paging GetProducts tidak stabil (maks 500/page): di perbatasan page 1 produk bisa muncul 2x dan
# produk lain terlewat. Master ditarik 2x dengan perbatasan berbeda, digabung, lalu dedup product_id.
GET_PRODUCTS_PAGE_SIZES = (500, 499)
GET_PRODUCTS_MAX_PAGES = 200   # batas pengaman loop, paging berhenti di page kosong


class MissingAccessTokenError(Exception):
    """access_token_sejutajiwa_mitra tidak ada di Airflow Variable."""


class TokenExpiredError(Exception):
    """iSeller API membalas 401: token expired."""


def get_access_token():
    """Airflow Variable `access_token_sejutajiwa_mitra`, ditulis ulang tiap hari oleh etl_iseller_token_refresh (tanpa fallback env)."""
    from airflow.models import Variable  # type: ignore

    token = (Variable.get(TOKEN_VARIABLE, default_var="") or "").strip()
    if not token:
        raise MissingAccessTokenError(
            f"{TOKEN_VARIABLE} is empty. Set the Airflow Variable `{TOKEN_VARIABLE}` "
            "(it is written automatically by the DAG etl_iseller_token_refresh)."
        )
    return token


def _adjust_timezone(dt_str, offset_hours):
    dt = datetime.datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
    return (dt + datetime.timedelta(hours=offset_hours)).strftime("%Y-%m-%d %H:%M:%S")


def build_windows(start_date, end_date):
    """
    Jendela tarik 12 jam per hari untuk start_date..end_date (YYYY-MM-DD, inklusif), dalam UTC (offset -7) seperti API.
    Akhir jendela xx:59:59.999 (bukan xx:59:59): transaksi yang closed di xx:59:59,xxx jatuh di celah 1 detik
    antar jendela dan tidak ketarik (terbukti Mitra 11-13 Okt 2026).
    """
    first = datetime.datetime.strptime(start_date, "%Y-%m-%d").date()
    last = datetime.datetime.strptime(end_date, "%Y-%m-%d").date()
    windows = []
    for day_offset in range((last - first).days + 1):
        date_str = (first + datetime.timedelta(days=day_offset)).strftime("%Y-%m-%d")
        for start_hour in range(0, 24, WINDOW_HOURS):
            end_hour = start_hour + WINDOW_HOURS - 1
            start_dt = _adjust_timezone(f"{date_str} {start_hour:02}:00:00", -7)
            end_dt = _adjust_timezone(f"{date_str} {end_hour:02}:59:59", -7) + ".999"
            windows.append((start_dt, end_dt))
    return windows


def get_existing_order_ids(config_dw, order_ids):
    """
    Subset `order_ids` yang sudah ada di header Data Lake. Cek LANGSUNG per order_id, tanpa filter tanggal:
    order yang tersinkron telat ke iSeller bisa tertarik di window tanggal lain dari tanggal transaksinya,
    dan filter tanggal tidak akan menemukannya (11 order Go Food 19 Okt 2026 ter-insert 3x karena ini).
    """
    order_ids = list(order_ids)
    existing = set()
    conn = get_connection(config_dw, config_dw.db_resource)
    try:
        cursor = conn.cursor()
        for i in range(0, len(order_ids), EXISTING_CHECK_CHUNK):
            chunk = order_ids[i:i + EXISTING_CHECK_CHUNK]
            cursor.execute(
                "SELECT DISTINCT order_id FROM transactions_riders_sjw_mitra "
                "WHERE order_id IN (" + ",".join(["%s"] * len(chunk)) + ")",
                chunk,
            )
            existing.update(row[0] for row in cursor.fetchall())
        cursor.close()
    finally:
        conn.close()
    return existing


def _auth_headers(access_token):
    return {'Authorization': f'Bearer {access_token}', 'Content-Type': 'application/x-www-form-urlencoded'}


def _with_retry(fn):
    """Jalankan fn() dengan retry (error sementara iSeller, mis. deadlock, juga muncul di GetProducts/getstoreinfo). 401 tidak di-retry."""
    for attempt in range(API_MAX_RETRIES):
        try:
            return fn()
        except TokenExpiredError:
            raise
        except Exception:
            if attempt == API_MAX_RETRIES - 1:
                raise
            time.sleep(API_RETRY_BACKOFF_SEC ** (attempt + 1))


def get_master_products(access_token):
    """Master produk (non-combo) dari GetProducts: dipakai hanya sebagai bobot harga untuk membagi nilai combo."""
    frames = []
    for page_size in GET_PRODUCTS_PAGE_SIZES:
        frames += _get_products_pages(access_token, page_size)
    if not frames:
        raise ValueError("GetProducts returned no products")
    df = pd.concat(frames, ignore_index=True).drop_duplicates('product_id', keep='last')
    df = df[df['type'] != 'comboset'][['product_id', 'product_type', 'sku', 'name', 'type', 'taxable', 'price', 'sold_count', 'modified_date']]
    df = df[df['sku'] != '']
    df = df[df['price'] != 0]
    print(f"        Master products: {len(df):,}")
    return df


def _get_products_pages(access_token, page_size):
    """Semua page GetProducts untuk 1 page_size."""
    frames = []
    for page in range(1, GET_PRODUCTS_MAX_PAGES + 1):
        data = {'modified_after': '2023-01-01', 'track_inventory': 'FALSE',
                'page_size': page_size, 'page': page}

        def _call(data=data, page=page):
            resp = requests.post(f'{BASE_URL}/GetProducts', headers=_auth_headers(access_token), data=data,
                                 timeout=API_TIMEOUT_SEC)
            if resp.status_code == 401:
                raise TokenExpiredError("iSeller API returned 401 Unauthorized on GetProducts.")
            resp.raise_for_status()
            result = json.loads(resp.text)
            products = result.get('products') if isinstance(result, dict) else None
            if not isinstance(products, list):
                raise ValueError(f"GetProducts page {page}: response has no 'products' list: {resp.text[:200]}")
            return products

        products = _with_retry(_call)
        if not products:
            break
        frames.append(pd.DataFrame(products))
    else:
        raise ValueError(f"GetProducts still has more pages after {GET_PRODUCTS_MAX_PAGES} pages; the product master may be incomplete")
    return frames


def _fetch_page(access_token, start_dt, end_dt, page):
    """1 halaman GetOrders (tanpa outlet_id). Retry 5x; 401 langsung TokenExpiredError (tidak di-retry)."""
    data = {
        'created_after': start_dt,
        'created_before': end_dt,
        'timezone': '7',
        'includes': 'orderdetails, promotiondetails, transactions, discountdetails',
        'page': page,
    }
    for attempt in range(API_MAX_RETRIES):
        try:
            resp = requests.post(f'{BASE_URL}/GetOrders', headers=_auth_headers(access_token), data=data,
                                 timeout=API_TIMEOUT_SEC)
            if resp.status_code == 401:
                raise TokenExpiredError("iSeller API returned 401 Unauthorized on GetOrders.")
            resp.raise_for_status()
            result = resp.json()
            # API bisa balas 200 tapi isinya error (rate limit, deadlock, dll.) -> anggap gagal, coba lagi
            if result.get('status') is False or result.get('error_message'):
                raise ValueError(result.get('error_message'))
            orders = result.get('orders')
            if not isinstance(orders, list):
                raise ValueError(f"response has no 'orders' list: {resp.text[:200]}")
            return orders
        except TokenExpiredError:
            raise
        except Exception as e:
            if attempt == API_MAX_RETRIES - 1:
                raise Exception(f"FAILED {start_dt}~{end_dt} page {page}: {e}")
            time.sleep(API_RETRY_BACKOFF_SEC ** (attempt + 1))


def _fetch_window(access_token, start_dt, end_dt):
    """
    Semua order 1 jendela: page 0, 1, 2, ... sampai halaman berisi < GET_ORDERS_PAGE_CAP order.
    Halaman penuh yang tidak membawa order_id baru = paging tidak maju -> error (jangan diam-diam berhenti).
    """
    orders, seen = [], set()
    for page in range(GET_ORDERS_MAX_PAGES):
        batch = _fetch_page(access_token, start_dt, end_dt, page)
        new = [o for o in batch if o['order_id'] not in seen]
        seen.update(o['order_id'] for o in new)
        orders += new
        if len(batch) < GET_ORDERS_PAGE_CAP:
            return orders
        if not new:
            raise Exception(f"FAILED {start_dt}~{end_dt}: page {page} is full but has no new orders (paging is not advancing)")
    raise Exception(f"FAILED {start_dt}~{end_dt}: more than {GET_ORDERS_MAX_PAGES} pages; orders may be incomplete")


def fetch_all_orders(access_token, windows):
    """
    Tarik semua jendela (paralel antar jendela). Return (get_data, failed_calls):
      get_data[i]  = list order jendela ke-i, [] kalau 0 order, None kalau tetap gagal
      failed_calls = [(None, start_dt, end_dt, pesan_error)] untuk jendela yang TETAP gagal setelah semua retry.
    Jendela gagal TIDAK menghentikan run (hasil yang berhasil tetap dipakai); caller yang memutuskan.
    """
    print(f"        Total jendela: {len(windows):,} ({WINDOW_HOURS} jam, tanpa outlet_id, paging per {GET_ORDERS_PAGE_CAP})")
    get_data = [None] * len(windows)

    def _run(indices, workers):
        failed = {}
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(_fetch_window, access_token, *windows[i]): i for i in indices}
            for future in as_completed(futures):
                i = futures[future]
                try:
                    get_data[i] = future.result()
                except TokenExpiredError:
                    for f in futures:
                        f.cancel()
                    raise
                except Exception as e:
                    failed[i] = str(e)
        return failed

    failed = _run(range(len(windows)), FETCH_MAX_WORKERS)

    if failed:
        print(f"        Jendela gagal: {len(failed)} -> diulang dengan {REFETCH_FAILED_WORKERS} worker")
        failed = _run(sorted(failed), REFETCH_FAILED_WORKERS)

    # Jendela 0 order diulang sekali: kalau ternyata ada order, percobaan pertama gagal diam-diam.
    # Kalau re-fetch ini gagal, hasil awal ([] = 0 order) tetap dipakai.
    empty_idx = [i for i, orders in enumerate(get_data) if orders is not None and not orders]
    _run(empty_idx, REFETCH_EMPTY_WORKERS)
    recovered = sum(1 for i in empty_idx if get_data[i])
    print(f"        Jendela 0 order: {len(empty_idx):,} -> re-fetch memulihkan {recovered}")

    failed_calls = [(None, windows[i][0], windows[i][1], msg) for i, msg in sorted(failed.items())]
    return get_data, failed_calls
