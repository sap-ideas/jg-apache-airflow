"""
Master Orchestrator - iSeller token refresh (semua toko di extract.STORES: Mitra, Pusat, Sejuta Jiwa Mitra)

Flow per toko (toko gagal tidak menahan toko lain):
  1. Refresh token terbaru dari Variable refresh_var toko itu (client_id / client_secret dari .env, sekali untuk semua)
  2. Extract: POST /oauth/token (grant_type=refresh_token)
  3. Transform: validasi response (access_token ada, resource_url = toko itu)
  4. Load refresh token baru ke Variable refresh_var (paling awal, supaya tidak hilang)
  5. Cek access token baru ke getstoreinfo (harus 200)
  6. Load: Variable access_var ditimpa token baru
Setelah semua toko: email (tabel status per toko) + Teams (gagal saja). Ada toko gagal = task gagal (Airflow retry
mengulang semua toko; refresh aman diulang). Gagal sebelum step 4 = Variable toko itu tidak disentuh; gagal di step 5 =
hanya refresh token yang sudah diperbarui, access token toko itu tetap.

Isi token / secret tidak pernah dicetak atau dikirim di email / Teams.
"""

import os
import smtplib
import ssl
from email.mime.text import MIMEText
from html import escape as html_escape

import pendulum

from teams_report_iseller_token_refresh import post_teams_safe, send_teams_token_refresh_failed
from extract import (
    STORES,
    MissingCredentialError,
    check_access_token,
    get_client_credentials,
    get_refresh_token,
    request_new_token,
)
from transform import validate_token_response
from load import save_access_token, save_refresh_token

DEFAULT_DAG_ID = "etl_iseller_token_refresh"

SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587
SENDER_EMAIL = "saputra.christabel20@gmail.com"
RECEIVER_EMAIL = ["athens.jiwagroup@gmail.com", "lahia.ardhanlahia@gmail.com"]


def _fail_without_retry(message):
    """AirflowFailException (tanpa retry) kalau jalan di Airflow, selain itu RuntimeError."""
    try:
        from airflow.exceptions import AirflowFailException  # type: ignore
        return AirflowFailException(message)
    except ImportError:
        return RuntimeError(message)


def _now_wib():
    return pendulum.now("Asia/Jakarta")


def _send_email_safe(subject, title, title_color, body_html):
    """Email gagal tidak boleh menggagalkan task."""
    try:
        msg = MIMEText(f"""\
        <html><body style="font-family:Arial,sans-serif;color:#333;line-height:1.6;">
            <h2 style="color:{title_color};">{title}</h2>
            {body_html}
            <p style="color:#888;font-size:12px;">Best Regards,<br><strong>DatO</strong> ( Data autOmation )</p>
        </body></html>""", 'html')
        msg['Subject'] = subject
        msg['From'] = SENDER_EMAIL
        msg['To'] = ", ".join(RECEIVER_EMAIL)
        with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
            server.ehlo()
            server.starttls(context=ssl.create_default_context())
            server.ehlo()
            server.login(SENDER_EMAIL, os.getenv("GMAIL_SMTP_PASSWORD"))
            server.sendmail(SENDER_EMAIL, RECEIVER_EMAIL, msg.as_string())
        print(f"  Email sent: {subject}")
    except Exception as e:
        print(f"  WARNING: email gagal dikirim: {type(e).__name__}: {e}")


_TD = 'style="border:1px solid #ddd;padding:8px 12px;font-size:13px;"'
_TH = 'style="border:1px solid #ddd;padding:8px 12px;background-color:#4472C4;color:#fff;text-align:left;font-size:13px;"'


def _store_table(results, failures):
    rows = []
    for key, store in STORES.items():
        if key in results:
            status = f'OK, berlaku s/d {results[key]}'
        elif key in failures:
            status = f'<span style="color:#dc3545;">GAGAL</span>: {html_escape(failures[key][:300])}'
        else:
            status = "tidak dijalankan"
        rows.append(f'<tr><td {_TD}>{store["label"]}</td><td {_TD}><code>{store["access_var"]}</code></td>'
                    f'<td {_TD}>{status}</td></tr>')
    return (f'<table style="border-collapse:collapse;width:100%;"><tr><th {_TH}>Toko</th><th {_TH}>Variable</th>'
            f'<th {_TH}>Status</th></tr>{"".join(rows)}</table>')


def _fail_report(error_type, error_message, airflow_context, results=None, failures=None):
    dag_id = airflow_context["dag"].dag_id if airflow_context else DEFAULT_DAG_ID
    run_id = airflow_context["dag_run"].run_id if airflow_context else "n/a"
    table = _store_table(results or {}, failures or {}) if failures else ""
    _send_email_safe(
        f"[ALERT] iSeller Token Refresh - FAILED - {error_type}",
        f"iSeller Token Refresh - FAILED ({error_type})", "#dc3545",
        f'<p>Access token toko yang gagal <strong>tidak berubah</strong> (token lama tetap dipakai sampai umurnya '
        f'habis, maks 14 hari sejak terakhir di-refresh).</p>{table}'
        f'<div style="background:#f8d7da;border:1px solid #f5c6cb;color:#721c24;padding:15px;border-radius:5px;">'
        f'<pre style="white-space:pre-wrap;font-size:12px;">{html_escape(error_message)}</pre></div>'
        f'<p>Perbaiki lalu trigger manual DAG {dag_id}.</p>')
    post_teams_safe("failed", send_teams_token_refresh_failed, error_type=error_type, error_message=error_message,
                    dag_id=dag_id, run_id=run_id, executed_at_display=_now_wib().format("YYYY-MM-DD HH:mm:ss") + " WIB")


def _refresh_store(store, client, dry_run):
    """Refresh satu toko. Return tanggal berlaku access token baru (WIB). Gagal -> exception."""
    access_token, refresh_token, expires_in = validate_token_response(
        request_new_token(client, get_refresh_token(store)), store["store_url"])
    valid_until = _now_wib().add(seconds=expires_in).format("YYYY-MM-DD HH:mm") + " WIB"
    print(f"        Refresh OK, berlaku s/d {valid_until}")
    save_refresh_token(store, refresh_token, dry_run=dry_run)
    status = check_access_token(store["store_url"], access_token)
    if status != 200:
        raise RuntimeError(f"token baru ditolak getstoreinfo: HTTP {status}")
    print("        getstoreinfo HTTP 200")
    save_access_token(store, access_token, dry_run=dry_run)
    return valid_until


def run_all(dry_run=False, airflow_context=None, notify_failure=True):
    print("=" * 65)
    print("  iSeller token refresh" + ("  [DRY RUN]" if dry_run else ""))
    print("=" * 65)
    try:
        client = get_client_credentials()
    except MissingCredentialError as e:
        print(f"\n  CREDENTIAL TIDAK ADA: {e}")
        if not dry_run:
            _fail_report("MissingCredentialError", str(e), airflow_context)
        raise _fail_without_retry(f"Pipeline dihentikan: {e}")  # retry tidak akan menolong

    results, failures = {}, {}
    for i, (key, store) in enumerate(STORES.items(), 1):
        print(f"  [{i}/{len(STORES)}] {store['label']}...")
        try:
            results[key] = _refresh_store(store, client, dry_run)
        except Exception as e:
            failures[key] = f"{type(e).__name__}: {e}"
            print(f"        GAGAL: {failures[key]}")

    if failures:
        summary = "; ".join(f"{STORES[k]['label']}: {v}" for k, v in failures.items())
        if not dry_run and notify_failure:
            _fail_report(f"{len(failures)} toko gagal", summary, airflow_context, results, failures)
        raise RuntimeError(f"refresh gagal untuk {len(failures)} toko: {summary}")  # Airflow retry aman

    if dry_run:
        print("\n  DRY RUN selesai: Variable tidak ditulis, tidak ada email / Teams.")
    else:
        _send_email_safe(
            f"[OK] iSeller Token Refresh - {len(results)} toko",
            "iSeller Token Refresh - Completed", "#28a745",
            '<p>Access token tiap toko diperbarui (cek getstoreinfo: HTTP 200), refresh token terbaru disimpan ke '
            'Variable <code>iseller_refresh_token_*</code>.</p>' + _store_table(results, failures))
    return {"dry_run": dry_run, "valid_until": results}
