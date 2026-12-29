"""Transform token refresh iSeller: validasi response OAuth sebelum token baru disimpan."""


def validate_token_response(payload, store_url):
    """Return (access_token, refresh_token atau "" kalau tidak dikirim, expires_in detik).
    Gagal validasi -> ValueError, Variable toko itu tidak disentuh."""
    access_token = (payload.get("access_token") or "").strip()
    if not access_token:
        raise ValueError(f"response refresh tanpa access_token (keys: {sorted(payload)})")
    resource_url = (payload.get("resource_url") or "").rstrip("/")
    if resource_url != store_url:
        raise ValueError(f"resource_url {resource_url!r} bukan {store_url!r}: refresh token milik toko lain")
    return access_token, (payload.get("refresh_token") or "").strip(), int(payload.get("expires_in") or 0)
