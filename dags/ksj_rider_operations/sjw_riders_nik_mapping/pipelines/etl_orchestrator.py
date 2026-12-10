"""
Master Orchestrator - Sejuta Jiwa rider_id <-> NIK mapping.

Flow:
  1. Extract: `Database KSJ 2025.xlsx` dari GCS (diisi Power Automate), stop kalau > 30 jam
  2. Transform: sheet "Data Rider" -> satu baris per rider_id (rider_id, nik, person_key, nik_check)
  3. Load: replace all `sejutajiwa_rider_nik_mapping` di Data Lake dan DWH
     (DELETE + INSERT satu transaksi per DB, guard < 50% isi lama)
  4. Email report (hanya jumlah, NIK tidak pernah dikirim)

Kalau salah satu DB gagal, DB lain tetap ditulis, lalu task di-raise supaya
Airflow retry (aman karena replace all).
"""

import logging
import os
import smtplib
import ssl
import time
from datetime import datetime
from email.mime.text import MIMEText

from pytz import timezone

from extract import get_ksj_excel_bytes
from transform import build_rider_nik_mapping
from load import TARGET_TABLE, load_to_datalake_and_dwh

DEFAULT_LOAD_DATA_BY = "NEXUS_AIRFLOW"


def _send_report_email(run_date, stats, error=None):
    """Send a concise HTML report (counts only, never NIK)."""
    th = 'style="border:1px solid #ddd;padding:8px 12px;background-color:#4472C4;color:#fff;text-align:left;font-size:13px;"'
    td = 'style="border:1px solid #ddd;padding:8px 12px;font-size:13px;"'
    td_r = 'style="border:1px solid #ddd;padding:8px 12px;font-size:13px;text-align:right;"'
    table = 'style="border-collapse:collapse;width:100%;font-family:Arial,sans-serif;margin-bottom:20px;"'

    if error:
        header_color = "#dc3545"
        title = "ETL Sejuta Jiwa Rider NIK Mapping - FAILED"
        error_html = f"""
        <div style="background-color:#f8d7da;border:1px solid #f5c6cb;color:#721c24;padding:15px;border-radius:5px;margin-bottom:20px;">
            <strong>Pipeline FAILED.</strong><br>
            <code>{error}</code>
        </div>
        """
    else:
        header_color = "#4472C4"
        title = "ETL Sejuta Jiwa Rider NIK Mapping - Completed"
        error_html = ""

    rows_html = ""
    for i, (label, value) in enumerate(stats.items()):
        bg = ' style="background-color:#f2f2f2;"' if i % 2 == 0 else ""
        rows_html += f'<tr{bg}><td {td}>{label}</td><td {td_r}>{value}</td></tr>'

    html = f"""\
    <html>
    <body style="font-family:Arial,sans-serif;color:#333;line-height:1.6;">
        <h2 style="color:{header_color};">{title}</h2>
        <p>Run date: <strong>{run_date}</strong></p>

        {error_html}

        <h3 style="color:#333;">Pipeline Stats</h3>
        <table {table}>
            <tr><th {th}>Metric</th><th {th}>Value</th></tr>
            {rows_html}
        </table>

        <p style="color:#888;font-size:12px;">Best Regards,<br><strong>DatO</strong> ( Data autOmation )</p>
    </body>
    </html>"""

    status_tag = "FAILED" if error else "REPORT"
    subject = f"[{status_tag}] ETL Sejuta Jiwa Rider NIK Mapping ({run_date})"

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

    print(f"\n  Report email sent to: {', '.join(receiver_email)}")


def run_all(config_dw, load_data_by=DEFAULT_LOAD_DATA_BY):
    """Full flow: GCS Excel -> rider_id/NIK mapping -> replace all in DL + DWH."""
    print("=" * 65)
    print(f"  ETL SEJUTA JIWA RIDER NIK MAPPING  |  target = {TARGET_TABLE}")
    print("=" * 65)

    total_start = time.time()
    run_date = datetime.now(timezone("Asia/Jakarta")).strftime("%Y-%m-%d %H:%M WIB")
    stats = {}

    try:
        # ---- STEP 1: EXTRACT ----
        print("\n  [1/3] EXTRACT")
        t0 = time.time()
        xlsx_bytes, file_info = get_ksj_excel_bytes()
        print(f"        ({time.time() - t0:.1f}s)")
        stats["source file (GCS)"] = file_info["file"]
        stats["source updated"] = f"{file_info['updated_utc']} ({file_info['age_hours']} jam lalu)"

        # ---- STEP 2: TRANSFORM ----
        print("\n  [2/3] TRANSFORM")
        t0 = time.time()
        df_map, t_stats = build_rider_nik_mapping(xlsx_bytes, load_data_by)
        print(f"        baris di sheet {t_stats['rows']:,} | tanpa rider id {t_stats['no_rider_id']:,}")
        print(f"        rider_id unik {t_stats['unique_rider_id']:,} | orang (NIK unik) {t_stats['unique_person']:,} "
              f"| NIK dengan 2+ rider_id {t_stats['person_with_2plus_rider_id']:,}")
        for k, v in t_stats["nik_check"].items():
            print(f"          nik_check {k:22s} {v:>7,}")
        print(f"        ({time.time() - t0:.1f}s)")

        stats["rows in sheet"] = f"{t_stats['rows']:,}"
        stats["rows without rider id"] = f"{t_stats['no_rider_id']:,}"
        stats["unique rider_id"] = f"{t_stats['unique_rider_id']:,}"
        for k, v in t_stats["nik_check"].items():
            stats[f"nik_check = {k}"] = f"{v:,}"
        stats["unique person (valid NIK)"] = f"{t_stats['unique_person']:,}"
        stats["NIK with 2+ rider_id"] = f"{t_stats['person_with_2plus_rider_id']:,}"

        # ---- STEP 3: LOAD ----
        print("\n  [3/3] LOAD (replace all)")
        t0 = time.time()
        results = load_to_datalake_and_dwh(config_dw, df_map)
        print(f"        ({time.time() - t0:.1f}s)")
        for label, r in results.items():
            stats[f"{r['db']}.{TARGET_TABLE} (-del/+ins)"] = r["msg"]

        total_elapsed = time.time() - total_start
        stats["total_time"] = f"{total_elapsed:.1f}s"
        print(f"\n  TOTAL TIME: {total_elapsed:.1f}s")
        print("=" * 65)

        failed = [label for label, r in results.items() if not r["ok"]]
        if failed:
            raise RuntimeError(
                f"load gagal di {', '.join(failed)}; data lama di target itu tetap utuh (rollback)"
            )

        try:
            _send_report_email(run_date, stats)
        except Exception as mail_err:
            logging.warning(f"Failed to send report email: {mail_err}")

        return {"status": "SUCCESS", "stats": stats}

    except Exception as e:
        print(f"\n  PIPELINE FAILED: {e}")
        stats["error"] = str(e)
        try:
            _send_report_email(run_date, stats, error=str(e))
        except Exception as mail_err:
            logging.warning(f"Failed to send failure email: {mail_err}")
        raise
