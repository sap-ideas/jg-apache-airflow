"""
Master Orchestrator - iSeller Mitra token refresh

Flow:
  1. Credentials: client_id / client_secret dari .env, refresh token terbaru dari Variable iseller_refresh_token_mitra
  2. Extract: POST /oauth/token (grant_type=refresh_token)
  3. Transform: validasi response (access_token ada, resource_url = toko Mitra)
  4. Load refresh token baru ke Variable iseller_refresh_token_mitra (paling awal, supaya tidak hilang)
  5. Cek access token baru ke getstoreinfo (harus 200)
  6. Load: Variable access_token_mitra ditimpa token baru
  7. Email (sukses / gagal) + Teams (gagal saja). Gagal sebelum step 4 = kedua Variable tidak disentuh;
     gagal di step 5 = hanya refresh token yang sudah diperbarui, access_token_mitra tetap.

Isi token / secret tidak pernah dicetak atau dikirim di email / Teams.
"""

import os
import smtplib
import ssl
from email.mime.text import MIMEText
from html import escape as html_escape

import pendulum

from teams_report_iseller_token_refresh import post_teams_safe, send_teams_token_refresh_failed
from extract import MissingCredentialError, check_access_token, get_credentials, request_new_token
from transform import validate_token_response
from load import VARIABLE_KEY, save_access_token, save_refresh_token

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


def _fail_report(error_type, error_message, airflow_context):
    dag_id = airflow_context["dag"].dag_id if airflow_context else DEFAULT_DAG_ID
    run_id = airflow_context["dag_run"].run_id if airflow_context else "n/a"
    _send_email_safe(
        f"[ALERT] iSeller Mitra Token Refresh - FAILED - {error_type}",
        f"iSeller Mitra Token Refresh - FAILED ({error_type})", "#dc3545",
        f'<p>Variable <code>{VARIABLE_KEY}</code> <strong>tidak berubah</strong> (token lama tetap dipakai sampai '
        f'umurnya habis, maks 14 hari sejak terakhir di-refresh).</p>'
        f'<div style="background:#f8d7da;border:1px solid #f5c6cb;color:#721c24;padding:15px;border-radius:5px;">'
        f'<pre style="white-space:pre-wrap;font-size:12px;">{html_escape(error_message)}</pre></div>'
        f'<p>Perbaiki lalu trigger manual DAG {dag_id}.</p>')
    post_teams_safe("failed", send_teams_token_refresh_failed, error_type=error_type, error_message=error_message,
                    dag_id=dag_id, run_id=run_id, executed_at_display=_now_wib().format("YYYY-MM-DD HH:mm:ss") + " WIB")


def run_all(dry_run=False, airflow_context=None, notify_failure=True):
    print("=" * 65)
    print("  iSeller Mitra token refresh" + ("  [DRY RUN]" if dry_run else ""))
    print("=" * 65)
    try:
        print("  [1/5] Credentials (.env + Variable refresh token)...")
        creds = get_credentials()
        print("  [2/5] Refresh token -> access token baru...")
        access_token, refresh_token, expires_in = validate_token_response(request_new_token(creds))
        valid_until = _now_wib().add(seconds=expires_in).format("YYYY-MM-DD HH:mm") + " WIB"
        print(f"        OK, berlaku s/d {valid_until}")
        print("  [3/5] Simpan refresh token terbaru...")
        save_refresh_token(refresh_token, dry_run=dry_run)
        print("  [4/5] Cek access token baru (getstoreinfo)...")
        status = check_access_token(access_token)
        if status != 200:
            raise RuntimeError(f"token baru ditolak getstoreinfo: HTTP {status}")
        print("        HTTP 200")
        print(f"  [5/5] Load ke Variable {VARIABLE_KEY}...")
        save_access_token(access_token, dry_run=dry_run)
    except MissingCredentialError as e:
        print(f"\n  CREDENTIAL TIDAK ADA: {e}")
        if not dry_run:
            _fail_report("MissingCredentialError", str(e), airflow_context)
        raise _fail_without_retry(f"Pipeline dihentikan: {e}")  # retry tidak akan menolong
    except Exception as e:
        print(f"\n  TOKEN REFRESH FAILED: {type(e).__name__}: {e}")
        if not dry_run and notify_failure:
            _fail_report(type(e).__name__, f"{type(e).__name__}: {e}", airflow_context)
        raise  # Airflow retry aman: refresh boleh diulang

    if dry_run:
        print("\n  DRY RUN selesai: Variable tidak ditulis, tidak ada email / Teams.")
    else:
        rt_note = ("disimpan ke Variable <code>iseller_refresh_token_mitra</code>" if refresh_token
                   else "tidak dikirim iSeller, Variable tetap")
        _send_email_safe(
            f"[OK] iSeller Mitra Token Refresh - berlaku s/d {valid_until}",
            "iSeller Mitra Token Refresh - Completed", "#28a745",
            f'<p>Variable <code>{VARIABLE_KEY}</code> diperbarui dengan access token baru '
            f'(cek getstoreinfo: HTTP 200). Berlaku s/d <strong>{valid_until}</strong>.</p>'
            f'<p>Refresh token terbaru: {rt_note}.</p>')
    return {"dry_run": dry_run, "valid_until": valid_until}
