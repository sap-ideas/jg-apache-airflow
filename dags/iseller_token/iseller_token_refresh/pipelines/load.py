"""Load token refresh iSeller: timpa Airflow Variable refresh token (dipakai run berikutnya) dan access token
(dibaca pipeline toko itu)."""


def _set_variable(key, value, dry_run):
    if dry_run:
        print(f"        DRY RUN: Variable {key} tidak ditulis")
        return
    from airflow.sdk import Variable  # Airflow 3: tulis lewat Task SDK (task tidak boleh akses metadata DB langsung)

    Variable.set(key, value)
    print(f"        Variable {key} diperbarui")


def save_refresh_token(store, refresh_token, dry_run=False):
    """Dipanggil paling awal setelah response valid, supaya refresh token terbaru tidak hilang walau step lain gagal."""
    if not refresh_token:
        print(f"        Response tanpa refresh_token: Variable {store['refresh_var']} tetap")
        return
    _set_variable(store["refresh_var"], refresh_token, dry_run)


def save_access_token(store, access_token, dry_run=False):
    _set_variable(store["access_var"], access_token, dry_run)
