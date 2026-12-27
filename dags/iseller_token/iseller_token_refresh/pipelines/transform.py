"""Transform token refresh iSeller Mitra: validasi response OAuth sebelum token baru disimpan."""

from extract import STORE_URL


def validate_token_response(payload):
    """Return (access_token, refresh_token atau "" kalau tidak dikirim, expires_in detik).
    Gagal validasi -> ValueError, Variable lama tidak disentuh."""
    access_token = (payload.get("access_token") or "").strip()
    if not access_token:
        raise ValueError(f"response refresh tanpa access_token (keys: {sorted(payload)})")
    resource_url = (payload.get("resource_url") or "").rstrip("/")
    if resource_url != STORE_URL:
        raise ValueError(f"resource_url {resource_url!r} bukan toko Mitra {STORE_URL!r}: refresh token milik toko lain")
    return access_token, (payload.get("refresh_token") or "").strip(), int(payload.get("expires_in") or 0)
