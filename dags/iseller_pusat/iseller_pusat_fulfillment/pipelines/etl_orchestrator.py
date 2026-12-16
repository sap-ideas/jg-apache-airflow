"""
Master Orchestrator - iSeller Pusat Backfill Fulfillment (Data Lake only)

Flow:
  1. Backfill fulfillment: detect unfulfilled orders, re-pull from API, update Data Lake
  2. Email + Teams sesuai hasil: all fulfilled | hub sync required | Data Lake updated | token / error
DWH summary tidak di-redump di sini: DAG memicu DAG DWH lewat rantai (lihat dag_etl_iseller_pusat_fulfillment.py).
"""

import os
import sys
from html import escape as html_escape
import smtplib
import ssl
from email.mime.text import MIMEText

import pendulum

# When this file is parsed directly (without the DAG first adding sys.path),
# `pipeline_backfill_fulfillment` lives in this same `pipelines/` directory.
_PIPELINES_DIR = os.path.dirname(os.path.abspath(__file__))
if _PIPELINES_DIR not in sys.path:
    sys.path.insert(0, _PIPELINES_DIR)

_PUSAT_DAG_ROOT = os.path.dirname(_PIPELINES_DIR)
if _PUSAT_DAG_ROOT not in sys.path:
    sys.path.insert(0, _PUSAT_DAG_ROOT)

from teams_report_iseller_pusat_unfulfilled import (
    post_teams_safe,
    send_teams_pusat_all_fulfilled,
    send_teams_pusat_datalake_only,
    send_teams_pusat_backfill_failed,
    send_teams_pusat_hub_sync_required,
    send_teams_pusat_missing_access_token,
    send_teams_pusat_token_expired,
)

from pipeline_backfill_fulfillment import (
    MissingAccessTokenError,
    run_backfill_fulfillment,
    TokenExpiredError,
)


def _send_email_safe(label, fn, *args):
    """Email gagal (SMTP error) tidak boleh menggagalkan task: retry akan menjalankan ulang seluruh pipeline."""
    try:
        fn(*args)
    except Exception as e:
        print(f"  WARNING: email ({label}) gagal dikirim: {type(e).__name__}: {e}")


def _fail_without_retry(message):
    """AirflowFailException (tanpa retry) kalau jalan di Airflow, selain itu RuntimeError."""
    try:
        from airflow.exceptions import AirflowFailException  # type: ignore
        return AirflowFailException(message)
    except ImportError:
        return RuntimeError(message)


def _pusat_teams_meta(airflow_context):
    now_wib = pendulum.now("Asia/Jakarta").format("YYYY-MM-DD HH:mm:ss") + " WIB"
    if not airflow_context:
        return "etl_iseller_pusat_fulfillment", "n/a", now_wib
    return (
        airflow_context["dag"].dag_id,
        airflow_context["dag_run"].run_id,
        now_wib,
    )


def _send_all_fulfilled_email(start_date, end_date):
    """Send email when no unfulfilled orders found — Data Lake is clean."""
    html = f"""\
    <html>
    <body style="font-family:Arial,sans-serif;color:#333;line-height:1.6;">
        <h2 style="color:#28a745;">ETL iSeller Pusat - Data Lake Safe</h2>
        <p>Periode: <strong>{start_date}</strong> s/d <strong>{end_date}</strong></p>

        <div style="background-color:#d4edda;border:1px solid #c3e6cb;color:#155724;padding:15px;border-radius:5px;margin-bottom:20px;">
            <strong>Tidak ditemukan order yang unfulfilled.</strong><br><br>
            Semua order di Data Lake sudah berstatus <code>fulfilled</code>.<br>
            Data Lake tidak berubah — pipeline selesai.
        </div>

        <p style="color:#888;font-size:12px;">Best Regards,<br><strong>DatO</strong> ( Data autOmation )</p>
    </body>
    </html>"""

    subject = f"[OK] ETL iSeller Pusat - All Orders Fulfilled ({start_date} s/d {end_date})"

    port = 587
    smtp_server = "smtp.gmail.com"
    sender_email = "saputra.christabel20@gmail.com"
    receiver_email = ["athens.jiwagroup@gmail.com", "lahia.ardhanlahia@gmail.com"]
    password = os.getenv("GMAIL_SMTP_PASSWORD")

    msg = MIMEText(html, 'html')
    msg['Subject'] = subject
    msg['From'] = sender_email
    msg['To'] = ", ".join(receiver_email)

    context = ssl.create_default_context()
    with smtplib.SMTP(smtp_server, port) as server:
        server.ehlo()
        server.starttls(context=context)
        server.ehlo()
        server.login(sender_email, password)
        server.sendmail(sender_email, receiver_email, msg.as_string())

    print(f"\n  All-fulfilled email sent to: {', '.join(receiver_email)}")


def _send_hub_sync_required_email(start_date, end_date, still_unfulfilled_count):
    """API returned data but no orders became fulfilled — ask Hub Manager to sync, then re-run manual."""
    html = f"""\
    <html>
    <body style="font-family:Arial,sans-serif;color:#333;line-height:1.6;">
        <h2 style="color:#fd7e14;">ETL iSeller Pusat - STOPPED (Orders Masih Unfulfilled)</h2>
        <p>Periode: <strong>{start_date}</strong> s/d <strong>{end_date}</strong></p>

        <div style="background-color:#fff3cd;border:1px solid #ffc107;color:#856404;padding:15px;border-radius:5px;margin-bottom:20px;">
            <strong>Telah dilakukan tarikan data dari API iSeller</strong>, namun <strong>tidak ada satupun order</strong>
            yang dapat di-update menjadi fulfilled (<strong>Fulfilled: 0</strong>).<br><br>
            Saat ini masih ada <strong>{still_unfulfilled_count:,}</strong> order dengan status unfulfilled.<br><br>
            <strong>Pipeline dihentikan</strong> — Data Lake tidak berubah.
        </div>

        <div style="background-color:#f8f9fa;border-left:4px solid #4472C4;padding:12px 16px;margin-bottom:20px;">
            <strong>Tindakan yang diperlukan:</strong><br><br>
            Order-order tersebut masih belum fulfilled di sistem. Mohon <strong>segera hubungi Hub Manager</strong>
            untuk melakukan sync data agar order dapat fulfilled di iSeller, lalu <strong>jalankan ulang pipeline secara manual</strong>
            setelah data sudah sinkron.
        </div>

        <p style="color:#888;font-size:12px;">Best Regards,<br><strong>DatO</strong> ( Data autOmation )</p>
    </body>
    </html>"""

    subject = (
        f"[ACTION REQUIRED] iSeller Pusat — Orders Unfulfilled (Hub Sync) ({start_date} s/d {end_date})"
    )

    port = 587
    smtp_server = "smtp.gmail.com"
    sender_email = "saputra.christabel20@gmail.com"
    receiver_email = ["athens.jiwagroup@gmail.com", "lahia.ardhanlahia@gmail.com"]
    password = os.getenv("GMAIL_SMTP_PASSWORD")

    msg = MIMEText(html, 'html')
    msg['Subject'] = subject
    msg['From'] = sender_email
    msg['To'] = ", ".join(receiver_email)

    context = ssl.create_default_context()
    with smtplib.SMTP(smtp_server, port) as server:
        server.ehlo()
        server.starttls(context=context)
        server.ehlo()
        server.login(sender_email, password)
        server.sendmail(sender_email, receiver_email, msg.as_string())

    print(f"\n  Hub sync required email sent to: {', '.join(receiver_email)}")


def _send_missing_access_token_email(start_date, end_date):
    """Pipeline stopped: access_token_pusat missing (Variable or env)."""
    html = f"""\
    <html>
    <body style="font-family:Arial,sans-serif;color:#333;line-height:1.6;">
        <h2 style="color:#dc3545;">ETL iSeller Pusat - STOPPED (Access Token Not Set)</h2>
        <p>Periode: <strong>{start_date}</strong> s/d <strong>{end_date}</strong></p>

        <div style="background-color:#f8d7da;border:1px solid #f5c6cb;color:#721c24;padding:15px;border-radius:5px;margin-bottom:20px;">
            <strong>Pipeline dihentikan.</strong><br><br>
            Token iSeller Pusat (<code>access_token_pusat</code>) <strong>tidak ada atau kosong</strong>.<br><br>
            Prioritas konfigurasi: <strong>Airflow Variable</strong> <code>access_token_pusat</code> (disarankan — bisa di-update via UI),
            atau fallback environment variable <code>access_token_pusat</code> di container.<br><br>
            Backfill fulfillment tidak bisa dipanggil.<br><br>
            Set Variable di <strong>Admin → Variables</strong> atau set env di <code>.env</code> / Docker Compose, lalu jalankan ulang DAG.
        </div>

        <p style="color:#888;font-size:12px;">Best Regards,<br><strong>DatO</strong> ( Data autOmation )</p>
    </body>
    </html>"""

    subject = f"[ALERT] ETL iSeller Pusat - STOPPED - access_token_pusat Not Set ({start_date} s/d {end_date})"

    port = 587
    smtp_server = "smtp.gmail.com"
    sender_email = "saputra.christabel20@gmail.com"
    receiver_email = ["athens.jiwagroup@gmail.com", "lahia.ardhanlahia@gmail.com"]
    password = os.getenv("GMAIL_SMTP_PASSWORD")

    msg = MIMEText(html, 'html')
    msg['Subject'] = subject
    msg['From'] = sender_email
    msg['To'] = ", ".join(receiver_email)

    context = ssl.create_default_context()
    with smtplib.SMTP(smtp_server, port) as server:
        server.ehlo()
        server.starttls(context=context)
        server.ehlo()
        server.login(sender_email, password)
        server.sendmail(sender_email, receiver_email, msg.as_string())

    print(f"\n  Missing access token email sent to: {', '.join(receiver_email)}")


def _send_backfill_failed_email(start_date, end_date, error_message):
    """Generic backfill failure."""
    safe_msg = html_escape(error_message or "")

    html = f"""\
    <html>
    <body style="font-family:Arial,sans-serif;color:#333;line-height:1.6;">
        <h2 style="color:#dc3545;">ETL iSeller Pusat - STOPPED (Backfill Failed)</h2>
        <p>Periode: <strong>{start_date}</strong> s/d <strong>{end_date}</strong></p>

        <div style="background-color:#f8d7da;border:1px solid #f5c6cb;color:#721c24;padding:15px;border-radius:5px;margin-bottom:20px;">
            <strong>Pipeline dihentikan.</strong> Step backfill fulfillment gagal.<br><br>
            Periksa log task untuk detail.<br><br>
            <strong>Error:</strong><br><pre style="white-space:pre-wrap;font-size:12px;">{safe_msg}</pre>
        </div>

        <p style="color:#888;font-size:12px;">Best Regards,<br><strong>DatO</strong> ( Data autOmation )</p>
    </body>
    </html>"""

    subject = f"[ALERT] ETL iSeller Pusat - STOPPED - Backfill Error ({start_date} s/d {end_date})"

    port = 587
    smtp_server = "smtp.gmail.com"
    sender_email = "saputra.christabel20@gmail.com"
    receiver_email = ["athens.jiwagroup@gmail.com", "lahia.ardhanlahia@gmail.com"]
    password = os.getenv("GMAIL_SMTP_PASSWORD")

    msg = MIMEText(html, 'html')
    msg['Subject'] = subject
    msg['From'] = sender_email
    msg['To'] = ", ".join(receiver_email)

    context = ssl.create_default_context()
    with smtplib.SMTP(smtp_server, port) as server:
        server.ehlo()
        server.starttls(context=context)
        server.ehlo()
        server.login(sender_email, password)
        server.sendmail(sender_email, receiver_email, msg.as_string())

    print(f"\n  Backfill failed email sent to: {', '.join(receiver_email)}")


def _send_token_expired_email(start_date, end_date, df_unfulfilled):
    """Send alert email when pipeline is stopped due to expired API token."""
    th = 'style="border:1px solid #ddd;padding:8px 12px;background-color:#dc3545;color:#fff;text-align:left;font-size:13px;"'
    td = 'style="border:1px solid #ddd;padding:8px 12px;font-size:13px;"'
    td_r = 'style="border:1px solid #ddd;padding:8px 12px;font-size:13px;text-align:right;"'
    table = 'style="border-collapse:collapse;width:100%;font-family:Arial,sans-serif;margin-bottom:20px;"'

    unfulfilled_rows = ""
    if df_unfulfilled is not None and len(df_unfulfilled) > 0:
        for i, (_, row) in enumerate(df_unfulfilled.iterrows()):
            bg = ' style="background-color:#f2f2f2;"' if i % 2 == 0 else ""
            unfulfilled_rows += (
                f'<tr{bg}>'
                f'<td {td}>{row.get("date", "")}</td>'
                f'<td {td}>{row.get("outlet_code", "")}</td>'
                f'<td {td}>{row.get("order_id", "")}</td>'
                f'<td {td}>{row.get("order_reference", "")}</td>'
                f'<td {td}>{row.get("fulfillment_status", "")}</td>'
                f'<td {td_r}>{float(row.get("total_amount", 0)):,.0f}</td>'
                f'</tr>'
            )
        total_amount = df_unfulfilled['total_amount'].astype(float).sum()
    else:
        total_amount = 0

    count = len(df_unfulfilled) if df_unfulfilled is not None else 0

    html = f"""\
    <html>
    <body style="font-family:Arial,sans-serif;color:#333;line-height:1.6;">
        <h2 style="color:#dc3545;">ETL iSeller Pusat - STOPPED (API Token Expired)</h2>
        <p>Periode: <strong>{start_date}</strong> s/d <strong>{end_date}</strong></p>

        <div style="background-color:#f8d7da;border:1px solid #f5c6cb;color:#721c24;padding:15px;border-radius:5px;margin-bottom:20px;">
            <strong>Pipeline dihentikan.</strong><br>
            API Token iSeller Pusat (<code>access_token_pusat</code>) sudah <strong>expired</strong>.<br>
            Data unfulfilled orders <strong>tidak bisa diproses</strong>.<br><br>
            Segera update token di environment variable dan jalankan ulang pipeline.
        </div>

        <h3 style="color:#333;">Unfulfilled Orders ({count} orders, total: Rp {total_amount:,.0f})</h3>
        <table {table}>
            <tr>
                <th {th}>Date</th><th {th}>Outlet</th><th {th}>Order ID</th>
                <th {th}>Reference</th><th {th}>Status</th><th {th}>Amount</th>
            </tr>
            {unfulfilled_rows}
        </table>

        <p style="color:#888;font-size:12px;">Best Regards,<br><strong>DatO</strong> ( Data autOmation )</p>
    </body>
    </html>"""

    subject = f"[ALERT] ETL iSeller Pusat - STOPPED - API Token Expired ({start_date} s/d {end_date})"

    port = 587
    smtp_server = "smtp.gmail.com"
    sender_email = "saputra.christabel20@gmail.com"
    receiver_email = ["athens.jiwagroup@gmail.com", "lahia.ardhanlahia@gmail.com"]
    password = os.getenv("GMAIL_SMTP_PASSWORD")

    msg = MIMEText(html, 'html')
    msg['Subject'] = subject
    msg['From'] = sender_email
    msg['To'] = ", ".join(receiver_email)

    context = ssl.create_default_context()
    with smtplib.SMTP(smtp_server, port) as server:
        server.ehlo()
        server.starttls(context=context)
        server.ehlo()
        server.login(sender_email, password)
        server.sendmail(sender_email, receiver_email, msg.as_string())

    print(f"\n  Token expired alert email sent to: {', '.join(receiver_email)}")


def _send_datalake_only_email(start_date, end_date, backfill_stats):
    """Email setelah ada order yang jadi fulfilled: Data Lake di-update (DWH di-redump DAG DWH lewat rantai)."""
    th = 'style="border:1px solid #ddd;padding:8px 12px;background-color:#4472C4;color:#fff;text-align:left;font-size:13px;"'
    td = 'style="border:1px solid #ddd;padding:8px 12px;font-size:13px;"'
    td_r = 'style="border:1px solid #ddd;padding:8px 12px;font-size:13px;text-align:right;"'
    table = 'style="border-collapse:collapse;width:100%;font-family:Arial,sans-serif;margin-bottom:20px;"'
    bs = backfill_stats or {}

    html = f"""\
    <html>
    <body style="font-family:Arial,sans-serif;color:#333;line-height:1.6;">
        <h2 style="color:#28a745;">ETL iSeller Pusat - Fulfillment, Data Lake Updated</h2>
        <p>Periode: <strong>{start_date}</strong> s/d <strong>{end_date}</strong></p>

        <div style="background-color:#d4edda;border:1px solid #c3e6cb;color:#155724;padding:15px;border-radius:5px;margin-bottom:20px;">
            Backfill fulfillment ke Data Lake selesai.<br>
            DWH summary di-redump oleh DAG <code>etl_iseller_pusat_dwh_summary_*</code> yang dipicu setelah DAG ini.
        </div>

        <h3 style="color:#333;">Backfill Fulfillment</h3>
        <table {table}>
            <tr><th {th}>Metric</th><th {th}>Value</th></tr>
            <tr><td {td}>Orders Fulfilled</td><td {td_r}>{bs.get('total_fulfilled', 0):,}</td></tr>
            <tr style="background-color:#f2f2f2;"><td {td}>Fulfilled Amount</td><td {td_r}>Rp {float(bs.get('fulfilled_amount', 0) or 0):,.0f}</td></tr>
            <tr><td {td}>Orders Still Unfulfilled</td><td {td_r}>{bs.get('total_unfulfilled', 0):,}</td></tr>
            <tr style="background-color:#f2f2f2;"><td {td}>Unfulfilled Amount</td><td {td_r}>Rp {float(bs.get('unfulfilled_amount', 0) or 0):,.0f}</td></tr>
            <tr><td {td}>Detail Rows Dumped</td><td {td_r}>{bs.get('total_details_dumped', 0):,}</td></tr>
        </table>

        <p style="color:#888;font-size:12px;">Best Regards,<br><strong>DatO</strong> ( Data autOmation )</p>
    </body>
    </html>"""

    subject = f"[OK] ETL iSeller Pusat - Fulfillment, Data Lake Updated ({start_date} s/d {end_date})"

    port = 587
    smtp_server = "smtp.gmail.com"
    sender_email = "saputra.christabel20@gmail.com"
    receiver_email = ["athens.jiwagroup@gmail.com", "lahia.ardhanlahia@gmail.com"]
    password = os.getenv("GMAIL_SMTP_PASSWORD")

    msg = MIMEText(html, 'html')
    msg['Subject'] = subject
    msg['From'] = sender_email
    msg['To'] = ", ".join(receiver_email)

    context = ssl.create_default_context()
    with smtplib.SMTP(smtp_server, port) as server:
        server.ehlo()
        server.starttls(context=context)
        server.ehlo()
        server.login(sender_email, password)
        server.sendmail(sender_email, receiver_email, msg.as_string())

    print(f"\n  Data Lake updated email sent to: {', '.join(receiver_email)}")


def run_all(start_date, end_date, config_dw, dry_run=False, airflow_context=None):
    """
    Backfill fulfillment (Data Lake), lalu email + Teams sesuai hasil.

    Args:
        start_date: format YYYY-MM-DD
        end_date: format YYYY-MM-DD
        config_dw: DB config module
        dry_run: jika True, jalankan backfill tanpa menulis Data Lake, tanpa email/Teams.
                 Return {'_stopped': True, '_reason': 'dry_run', 'backfill': stats}; DataFrame hasil
                 (df_headers, df_details, ...) ada di stats['frames'].
        airflow_context: optional Airflow task context (for Teams metadata)

    Return dict dengan kunci 'backfill' (stats) kalau backfill selesai; total_fulfilled > 0 = Data Lake berubah.
    """
    if dry_run:
        stats = run_backfill_fulfillment(config_dw, start_date, end_date, dry_run=True)
        print()
        print("=" * 65)
        print("  DRY RUN selesai: Data Lake tidak ditulis, email & Teams tidak dikirim.")
        print("  DataFrame hasil ada di result['backfill']['frames'].")
        print("=" * 65)
        return {"_stopped": True, "_reason": "dry_run", "backfill": stats}

    dag_id, run_id, exec_at = _pusat_teams_meta(airflow_context)

    # ---- Backfill Fulfillment ----
    backfill_stats = None
    try:
        backfill_stats = run_backfill_fulfillment(config_dw, start_date, end_date)
    except MissingAccessTokenError as e:
        print(f"\n  access_token_pusat NOT SET — pipeline dihentikan.")
        print(f"  {e}")
        _send_email_safe("missing access token", _send_missing_access_token_email, start_date, end_date)
        post_teams_safe(
            "missing access token",
            send_teams_pusat_missing_access_token,
            period_start=start_date,
            period_end=end_date,
            dag_id=dag_id,
            run_id=run_id,
            executed_at_display=exec_at,
        )
        raise _fail_without_retry(f"Pipeline dihentikan: access_token_pusat tidak ada. {e}")
    except TokenExpiredError as e:
        print(f"\n  API TOKEN EXPIRED — pipeline dihentikan.")
        print(f"  {e}")
        _send_email_safe("token expired", _send_token_expired_email, start_date, end_date, e.df_unfulfilled)
        post_teams_safe(
            "token expired",
            send_teams_pusat_token_expired,
            period_start=start_date,
            period_end=end_date,
            df_unfulfilled=e.df_unfulfilled,
            dag_id=dag_id,
            run_id=run_id,
            executed_at_display=exec_at,
        )
        raise _fail_without_retry(f"Pipeline dihentikan: access_token_pusat expired. {e}")
    except Exception as e:
        print(f"\n  BACKFILL FAILED: {e}")
        backfill_exc = e
        backfill_stats = {
            'error': str(e),
            'error_type': type(e).__name__,
            'total_fulfilled': 0, 'total_unfulfilled': 0, 'total_details_dumped': 0,
        }

    if backfill_stats and backfill_stats.get('error'):
        err = backfill_stats['error']
        print("\n  Backfill error — pipeline dihentikan.")
        _send_email_safe("backfill failed", _send_backfill_failed_email, start_date, end_date, err)
        post_teams_safe(
            "backfill failed",
            send_teams_pusat_backfill_failed,
            period_start=start_date,
            period_end=end_date,
            error_message=str(err),
            error_type=backfill_stats.get('error_type', 'Exception'),
            dag_id=dag_id,
            run_id=run_id,
            executed_at_display=exec_at,
        )
        # Backfill idempoten (guard + transaksi atomik), jadi retry Airflow aman.
        raise backfill_exc

    if backfill_stats and 'error' not in backfill_stats and backfill_stats.get('no_unfulfilled_found'):
        print("\n  No unfulfilled orders found — Data Lake is clean.")
        print("  Data Lake tidak berubah. Pipeline selesai.")
        _send_email_safe("all fulfilled", _send_all_fulfilled_email, start_date, end_date)
        post_teams_safe(
            "all fulfilled",
            send_teams_pusat_all_fulfilled,
            period_start=start_date,
            period_end=end_date,
            dag_id=dag_id,
            run_id=run_id,
            executed_at_display=exec_at,
        )
        return {"_stopped": True, "_reason": "all_fulfilled"}

    if (
        backfill_stats and 'error' not in backfill_stats
        and backfill_stats.get('total_fulfilled', 0) == 0
        and backfill_stats.get('total_unfulfilled', 0) > 0
    ):
        print("\n  Tidak ada order yang menjadi fulfilled setelah tarikan API.")
        print("  Pipeline dihentikan — Hub Manager sync diperlukan. Data Lake tidak berubah.")
        _send_email_safe(
            "hub sync required", _send_hub_sync_required_email,
            start_date, end_date, backfill_stats['total_unfulfilled'],
        )
        post_teams_safe(
            "hub sync required",
            send_teams_pusat_hub_sync_required,
            period_start=start_date,
            period_end=end_date,
            still_unfulfilled_count=backfill_stats["total_unfulfilled"],
            total_amount=backfill_stats.get("unfulfilled_amount", 0.0),
            by_outlet=backfill_stats.get("unfulfilled_by_outlet", []),
            dag_id=dag_id,
            run_id=run_id,
            executed_at_display=exec_at,
        )
        return {"_stopped": True, "_reason": "no_progress_all_still_unfulfilled"}

    print()
    print("=" * 65)
    print(f"  Data Lake di-update: {backfill_stats['total_fulfilled']:,} order jadi fulfilled, "
          f"{backfill_stats['total_details_dumped']:,} details di-dump. DWH di-redump oleh DAG DWH (rantai).")
    print("=" * 65)
    _send_email_safe("datalake updated", _send_datalake_only_email, start_date, end_date, backfill_stats)
    post_teams_safe(
        "datalake updated",
        send_teams_pusat_datalake_only,
        period_start=start_date,
        period_end=end_date,
        backfill_stats=backfill_stats,
        dag_id=dag_id,
        run_id=run_id,
        executed_at_display=exec_at,
    )
    return {"_stopped": False, "_reason": "fulfilled", "backfill": backfill_stats}
