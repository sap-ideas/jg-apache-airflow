"""
Extract token refresh iSeller Mitra: tukar refresh token terbaru (Airflow Variable iseller_refresh_token_mitra) jadi
access token baru lewat OAuth iSeller, lalu cek access token baru itu ke API toko (getstoreinfo).

Tiap refresh iSeller memberi refresh token baru; DAG selalu menyimpan dan memakai yang terbaru (load.py), jadi tetap
jalan kalau suatu hari iSeller mematikan refresh token lama. Per 2026-12-28 refresh token lama masih berlaku dan
access token sebelumnya tetap hidup sampai umurnya habis (14 hari), jadi refresh tidak mengganggu pemakai token lama
(mis. notebook manual). Variable diisi manual sekali di awal. Isi token / secret tidak pernah dicetak.
"""

import os

import requests

TOKEN_URL = "https://api.isellershop.com/oauth/token"
STORE_URL = "https://janjijiwamitra.isellershop.com"
API_TIMEOUT_SEC = 60
ENV_KEYS = ("ISELLER_CLIENT_ID", "ISELLER_CLIENT_SECRET")
REFRESH_TOKEN_VARIABLE = "iseller_refresh_token_mitra"


class MissingCredentialError(Exception):
    """ENV_KEYS kosong di environment (.env) atau Variable REFRESH_TOKEN_VARIABLE kosong."""


def get_credentials():
    creds = {k: (os.environ.get(k) or "").strip() for k in ENV_KEYS}
    missing = [k for k, v in creds.items() if not v]
    if missing:
        raise MissingCredentialError(f"env kosong: {', '.join(missing)} (isi di .env, lalu recreate container Airflow)")
    from airflow.models import Variable  # type: ignore

    creds["refresh_token"] = (Variable.get(REFRESH_TOKEN_VARIABLE, default_var="") or "").strip()
    if not creds["refresh_token"]:
        raise MissingCredentialError(f"Variable {REFRESH_TOKEN_VARIABLE} kosong (isi manual sekali dengan refresh token "
                                     "Mitra, mis. dari notebook refresh token)")
    return creds


def request_new_token(creds):
    """POST grant_type=refresh_token. Return JSON response; HTTP != 200 -> RuntimeError."""
    resp = requests.post(TOKEN_URL, data={
        "grant_type": "refresh_token",
        "client_id": creds["ISELLER_CLIENT_ID"],
        "client_secret": creds["ISELLER_CLIENT_SECRET"],
        "refresh_token": creds["refresh_token"],
    }, timeout=API_TIMEOUT_SEC)
    if resp.status_code != 200:
        raise RuntimeError(f"refresh iSeller gagal: HTTP {resp.status_code} {resp.text[:300]}")
    return resp.json()


def check_access_token(access_token):
    """getstoreinfo toko Mitra dengan token baru. Return HTTP status (200 = token bisa dipakai)."""
    resp = requests.get(f"{STORE_URL}/api/v2/getstoreinfo",
                        headers={"Authorization": f"Bearer {access_token}"}, timeout=API_TIMEOUT_SEC)
    return resp.status_code
