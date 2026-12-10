"""
Transform: sheet "Data Rider" -> satu baris per rider_id.

Kolom hasil = tabel `sejutajiwa_rider_nik_mapping`:
  rider_id    ID rider (spasi dibuang, huruf besar)
  nik         NO KTP 16 digit, atau NULL kalau tidak valid
  person_key  24 hex pertama HMAC-SHA256(NIK, PERSON_KEY_SECRET): ID orang stabil tanpa membuka NIK
  nik_check   ok / missing / typed_as_number / not_16_digits / conflict_several_nik
  load_data_by

Logika validasi NIK sama dengan notebook `sejutajiwa_rider_nik_mapping.ipynb`
(asalnya `nik_person_map.ipynb`). NIK tidak pernah di-print.

Env: PERSON_KEY_SECRET (base64), harus SAMA dengan secret `nik_person_map.ipynb`,
kalau beda semua person_key berubah.
"""

import base64
import hashlib
import hmac
import io
import os
import re

import openpyxl
import pandas as pd

SHEET = os.environ.get("KSJ_SHEET", "Data Rider")


def _person_key(key, nik16):
    return hmac.new(key, nik16.encode("utf-8"), hashlib.sha256).hexdigest()[:24]


def norm_id(v):
    """Satu ejaan per rider ID: tanpa spasi (termasuk non-breaking), huruf besar. 37071.0 -> 37071."""
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return re.sub(r"\s+", "", str(v).replace("\xa0", " ")).upper()


def check_nik(v):
    """Return (nik16 atau None, alasan)."""
    if v is None or str(v).strip() == "":
        return None, "missing"
    if isinstance(v, (int, float)):
        return None, "typed_as_number"      # Excel hanya simpan 15 digit, NIK 16 digit yang tersimpan sebagai angka sudah rusak
    digits = re.sub(r"\D", "", str(v))
    if len(digits) != 16:
        return None, "not_16_digits"
    return digits, "ok"


def build_rider_nik_mapping(xlsx_bytes, load_data_by):
    """Return (df_map, stats). Raise kalau sheet/kolom tidak ada atau checks gagal."""
    secret_b64 = os.environ.get("PERSON_KEY_SECRET", "")
    if not secret_b64:
        raise RuntimeError("PERSON_KEY_SECRET belum diisi di .env")
    key = base64.b64decode(secret_b64)

    wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes), read_only=True, data_only=True)
    print(f"        sheet di file: {wb.sheetnames}")
    sheet_name = next((s for s in wb.sheetnames if s.strip().casefold() == SHEET.strip().casefold()), None)
    if sheet_name is None:
        raise RuntimeError(f"sheet '{SHEET}' tidak ditemukan. Sheet yang ada: {', '.join(wb.sheetnames)}")
    print(f"        sheet dipakai: {sheet_name!r}")

    rows = wb[sheet_name].iter_rows(values_only=True)
    header = [str(h).strip().lower() if h is not None else "" for h in next(rows)]
    for need in ("rider id", "no ktp"):
        if need not in header:
            raise RuntimeError(f"kolom '{need}' tidak ada di header. Header: {[h for h in header if h]}")
    c_rid, c_nik = header.index("rider id"), header.index("no ktp")

    stats = {"rows": 0, "ok": 0, "missing": 0, "typed_as_number": 0, "not_16_digits": 0, "no_rider_id": 0}
    by_rider = {}       # rider_id -> {"nik": ..., "reason": ..., "conflict": bool}
    for r in rows:
        rid = norm_id(r[c_rid] if len(r) > c_rid else None)
        raw = r[c_nik] if len(r) > c_nik else None
        if not rid and (raw is None or str(raw).strip() == ""):
            continue                                    # baris kosong
        stats["rows"] += 1
        if not rid:
            stats["no_rider_id"] += 1
            continue
        nik, reason = check_nik(raw)
        stats[reason] += 1
        cur = by_rider.get(rid)
        if cur is None:
            by_rider[rid] = {"nik": nik, "reason": reason, "conflict": False}
        elif cur["nik"] and nik and cur["nik"] != nik:
            by_rider[rid] = {"nik": None, "reason": "conflict_several_nik", "conflict": True}   # satu rider_id, dua NIK beda
        elif not cur["conflict"] and not cur["nik"]:
            if nik:
                by_rider[rid] = {"nik": nik, "reason": "ok", "conflict": False}
            elif cur["reason"] == "missing" and reason != "missing":
                cur["reason"] = reason                  # alasan yang lebih spesifik menang atas "missing"
    wb.close()

    df_map = pd.DataFrame(
        [{"rider_id": rid,
          "nik": v["nik"],
          "person_key": _person_key(key, v["nik"]) if v["nik"] else None,
          "nik_check": v["reason"]}
         for rid, v in by_rider.items()],
        columns=["rider_id", "nik", "person_key", "nik_check"],
    ).sort_values("rider_id", ignore_index=True)

    # ---- checks: berhenti kalau ada yang tidak beres ----
    problems = []
    if df_map.empty:                                             problems.append("tabel kosong")
    if df_map["rider_id"].duplicated().any():                    problems.append("rider_id dobel")
    if (df_map["rider_id"].str.len() > 20).any():                problems.append("rider_id > 20 karakter")
    ok = df_map[df_map["nik_check"] == "ok"]
    if (ok["nik"].str.len() != 16).any() or not ok["nik"].str.isdigit().all():  problems.append("NIK ok tapi bukan 16 digit")
    if ok["nik"].isna().any() or ok["person_key"].isna().any():  problems.append("baris ok tanpa nik/person_key")
    if df_map.loc[df_map["nik_check"] != "ok", ["nik", "person_key"]].notna().any().any():  problems.append("baris tidak ok tapi ada nik/person_key")
    if problems:
        raise RuntimeError("checks gagal: " + "; ".join(problems))

    per_person = ok.groupby("person_key")["rider_id"].nunique()
    stats["unique_rider_id"] = len(df_map)
    stats["nik_check"] = df_map["nik_check"].value_counts().to_dict()
    stats["unique_person"] = len(per_person)
    stats["person_with_2plus_rider_id"] = int((per_person > 1).sum())

    df_map["load_data_by"] = load_data_by
    df_map = df_map.astype(object).where(df_map.notna(), None)      # NaN -> NULL
    return df_map, stats
