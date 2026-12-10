"""
Load: ganti seluruh isi `sejutajiwa_rider_nik_mapping` di Data Lake dan DWH.

Per database: DELETE + INSERT dalam satu transaksi, jadi kalau gagal di tengah
data lama tetap utuh (rollback). Kolom waktu (`load_data_at` di DL, `updated_at`
di DWH) tidak dikirim, diisi DEFAULT CURRENT_TIMESTAMP dari DB.
"""

from sqlalchemy import text
import sqlalchemy.types as types

from common.db_helpers import get_engine, get_engine_datalake

TARGET_TABLE = "sejutajiwa_rider_nik_mapping"
MIN_KEEP_RATIO = 0.5     # tolak kalau baris baru < 50% isi tabel sekarang (Excel rusak/terpotong)
DTYPES = {
    "rider_id": types.VARCHAR(20),
    "nik": types.VARCHAR(32),
    "person_key": types.VARCHAR(64),
    "nik_check": types.VARCHAR(32),
    "load_data_by": types.VARCHAR(100),
}


def replace_all(engine, df, table=TARGET_TABLE):
    """DELETE + INSERT dalam satu transaksi. Return (baris lama, baris baru)."""
    with engine.begin() as conn:
        old = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
        if old and len(df) < old * MIN_KEEP_RATIO:
            raise RuntimeError(
                f"baris baru {len(df):,} < {MIN_KEEP_RATIO:.0%} dari isi tabel sekarang {old:,}; tidak ditulis"
            )
        conn.execute(text(f"DELETE FROM {table}"))
        df.to_sql(table, con=conn, if_exists="append", index=False, dtype=DTYPES, chunksize=2000)
        new = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
        if new != len(df):
            raise RuntimeError(f"jumlah baris setelah insert {new:,} != {len(df):,}; rollback")
    return old, new


def load_to_datalake_and_dwh(config_dw, df):
    """Tulis ke DL dan DWH. Satu DB gagal tidak menghentikan DB lain.

    Return dict label -> {"db", "ok", "msg"}.
    """
    targets = {
        "datalake": (config_dw.db_resource, get_engine_datalake),
        "dwh": (config_dw.db_target, get_engine),
    }
    results = {}
    for label, (db_name, make_engine) in targets.items():
        engine = make_engine(config_dw)
        try:
            old, new = replace_all(engine, df)
            results[label] = {"db": db_name, "ok": True, "msg": f"-{old:,} / +{new:,}"}
        except Exception as e:
            results[label] = {"db": db_name, "ok": False, "msg": f"GAGAL: {type(e).__name__}: {str(e)[:200]}"}
        finally:
            engine.dispose()
        print(f"        {label:9s} {db_name}.{TARGET_TABLE}  {results[label]['msg']}")
    return results
