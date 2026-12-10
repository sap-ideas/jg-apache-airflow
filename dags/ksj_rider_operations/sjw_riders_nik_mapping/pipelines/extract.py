"""
Extract: ambil file Excel KSJ dari Google Cloud Storage.

Power Automate menaruh `Database KSJ 2025.xlsx` di bucket `jiwa-reference-data`,
folder `rider-ksj-data`. File diunduh ke memori saja (tidak disimpan ke disk)
karena berisi NIK.

Env (dari `.env`):
  GCS_KEY            JSON service account, satu baris
  GCS_PROJECT_ID     project GCS
  GCS_BUCKET_NAME    mis. jiwa-reference-data
  GCS_BUCKET_FOLDER  mis. rider-ksj-data
  KSJ_EXCEL_NAME     opsional, default "Database KSJ 2025.xlsx"
  KSJ_MAX_SOURCE_AGE_HOURS  opsional, default 30
"""

import datetime as dt
import json
import os

from google.cloud import storage
from google.oauth2 import service_account

FILE_NAME = os.environ.get("KSJ_EXCEL_NAME", "Database KSJ 2025.xlsx")
MAX_AGE_HOURS = float(os.environ.get("KSJ_MAX_SOURCE_AGE_HOURS", "30"))


def get_ksj_excel_bytes():
    """Return (xlsx_bytes, info). Stop kalau file tidak ada atau sudah lebih tua dari MAX_AGE_HOURS."""
    creds = service_account.Credentials.from_service_account_info(json.loads(os.environ["GCS_KEY"]))
    client = storage.Client(project=os.environ["GCS_PROJECT_ID"], credentials=creds)
    bucket = client.bucket(os.environ["GCS_BUCKET_NAME"])
    prefix = os.environ["GCS_BUCKET_FOLDER"].rstrip("/") + "/"
    print(f"        bucket: {bucket.name} | folder: {prefix} | file: {FILE_NAME}")

    blobs = [b for b in client.list_blobs(bucket, prefix=prefix) if b.name.lower().endswith((".xlsx", ".xls"))]
    for b in sorted(blobs, key=lambda b: b.updated, reverse=True):
        print(f"          {b.name} | {b.size / 1024:,.0f} KB | updated {b.updated:%Y-%m-%d %H:%M} UTC")

    matches = [b for b in blobs if os.path.basename(b.name).strip().casefold() == FILE_NAME.casefold()]
    if not matches:
        raise RuntimeError(f"'{FILE_NAME}' tidak ada di {bucket.name}/{prefix}")
    blob = max(matches, key=lambda b: b.updated)

    age_h = (dt.datetime.now(dt.timezone.utc) - blob.updated).total_seconds() / 3600
    print(f"        dipakai: {blob.name} (update {blob.updated:%Y-%m-%d %H:%M} UTC, {age_h:.1f} jam lalu)")
    if age_h > MAX_AGE_HOURS:
        raise RuntimeError(
            f"file di GCS sudah {age_h:.0f} jam (batas {MAX_AGE_HOURS:.0f} jam). Cek Power Automate."
        )

    xlsx_bytes = blob.download_as_bytes()
    print(f"        terunduh {len(xlsx_bytes) / 1024:,.0f} KB (di memori)")

    info = {
        "file": blob.name,
        "updated_utc": f"{blob.updated:%Y-%m-%d %H:%M} UTC",
        "age_hours": f"{age_h:.1f}",
    }
    return xlsx_bytes, info
