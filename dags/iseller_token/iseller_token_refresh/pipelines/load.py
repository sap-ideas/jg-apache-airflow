"""Load token refresh iSeller Mitra: timpa Airflow Variable refresh token (dipakai run berikutnya) dan access token
(dibaca pipeline Mitra)."""

from extract import REFRESH_TOKEN_VARIABLE

VARIABLE_KEY = "access_token_mitra"


def _set_variable(key, value, dry_run):
    if dry_run:
        print(f"        DRY RUN: Variable {key} tidak ditulis")
        return
    from airflow.sdk import Variable  # Airflow 3: tulis lewat Task SDK (task tidak boleh akses metadata DB langsung)

    Variable.set(key, value)
    print(f"        Variable {key} diperbarui")


def save_refresh_token(refresh_token, dry_run=False):
    """Dipanggil paling awal setelah response valid, supaya refresh token terbaru tidak hilang walau step lain gagal."""
    if not refresh_token:
        print(f"        Response tanpa refresh_token: Variable {REFRESH_TOKEN_VARIABLE} tetap")
        return
    _set_variable(REFRESH_TOKEN_VARIABLE, refresh_token, dry_run)


def save_access_token(access_token, dry_run=False):
    _set_variable(VARIABLE_KEY, access_token, dry_run)
