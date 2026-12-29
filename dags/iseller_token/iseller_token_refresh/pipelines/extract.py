"""
Extract token refresh iSeller: per toko di STORES, tukar refresh token terbaru (Airflow Variable refresh_var) jadi
access token baru lewat OAuth iSeller, lalu cek access token baru itu ke API toko (getstoreinfo).

Tiap refresh iSeller memberi refresh token baru; DAG selalu menyimpan dan memakai yang terbaru (load.py), jadi tetap
jalan kalau suatu hari iSeller mematikan refresh token lama. Per 2026-12-28 (Mitra) dan 2026-12-29 (Pusat) refresh
token lama masih berlaku dan access token sebelumnya tetap hidup sampai umurnya habis (14 hari), jadi refresh tidak
mengganggu pemakai token lama (mis. notebook / cron manual). Variable refresh token diisi manual sekali per toko.
Isi token / secret tidak pernah dicetak.
"""

import os

import requests

TOKEN_URL = "https://api.isellershop.com/oauth/token"
API_TIMEOUT_SEC = 60
ENV_KEYS = ("ISELLER_CLIENT_ID", "ISELLER_CLIENT_SECRET")  # satu app OAuth untuk semua toko

# Toko yang di-refresh. access_var dibaca pipeline toko itu; refresh_var dipakai dan ditimpa DAG ini.
STORES = {
    "mitra": {
        "label": "Janji Jiwa Mitra",
        "store_url": "https://janjijiwamitra.isellershop.com",
        "access_var": "access_token_mitra",
        "refresh_var": "iseller_refresh_token_mitra",
    },
    "pusat": {
        "label": "Janji Jiwa Pusat",
        "store_url": "https://janjijiwapusat.isellershop.com",
        "access_var": "access_token_pusat",
        "refresh_var": "iseller_refresh_token_pusat",
    },
    "sejutajiwa_mitra": {
        "label": "Sejuta Jiwa Mitra",
        "store_url": "https://sejutajiwamitra.isellershop.com",
        "access_var": "access_token_sejutajiwa_mitra",
        "refresh_var": "iseller_refresh_token_sejutajiwa_mitra",
    },
}


class MissingCredentialError(Exception):
    """ENV_KEYS kosong di environment (.env) atau Variable refresh token sebuah toko kosong."""


def get_client_credentials():
    creds = {k: (os.environ.get(k) or "").strip() for k in ENV_KEYS}
    missing = [k for k, v in creds.items() if not v]
    if missing:
        raise MissingCredentialError(f"env kosong: {', '.join(missing)} (isi di .env, lalu recreate container Airflow)")
    return creds


def get_refresh_token(store):
    from airflow.models import Variable  # type: ignore

    token = (Variable.get(store["refresh_var"], default_var="") or "").strip()
    if not token:
        raise MissingCredentialError(f"Variable {store['refresh_var']} kosong (isi manual sekali dengan refresh token "
                                     f"{store['label']})")
    return token


def request_new_token(client, refresh_token):
    """POST grant_type=refresh_token. Return JSON response; HTTP != 200 -> RuntimeError."""
    resp = requests.post(TOKEN_URL, data={
        "grant_type": "refresh_token",
        "client_id": client["ISELLER_CLIENT_ID"],
        "client_secret": client["ISELLER_CLIENT_SECRET"],
        "refresh_token": refresh_token,
    }, timeout=API_TIMEOUT_SEC)
    if resp.status_code != 200:
        raise RuntimeError(f"refresh iSeller gagal: HTTP {resp.status_code} {resp.text[:300]}")
    return resp.json()


def check_access_token(store_url, access_token):
    """getstoreinfo toko dengan token baru. Return HTTP status (200 = token bisa dipakai)."""
    resp = requests.get(f"{store_url}/api/v2/getstoreinfo",
                        headers={"Authorization": f"Bearer {access_token}"}, timeout=API_TIMEOUT_SEC)
    return resp.status_code
