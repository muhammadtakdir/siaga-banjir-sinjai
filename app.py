#!/usr/bin/env python3
"""Siaga Banjir Sinjai — v2 server-backed (Flask + SQLite).

Peringatan dini banjir & bencana hidrometeorologi Kabupaten Sinjai:
peta 13 titik prioritas, prakiraan BMKG per kelurahan/kecamatan (di-cache 45 menit),
laporan warga 4 kategori dengan kompresi & validasi foto, verifikasi komunitas,
serta panel admin.

Jalankan (dev): PORT=8005 HOST=127.0.0.1 venv/bin/python app.py
Jalankan (prod): venv/bin/gunicorn --workers 1 --threads 4 --bind 127.0.0.1:8005 app:app
"""
import csv
import gzip
import hmac
import io
import ipaddress
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from functools import wraps
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import requests
from flask import Flask, Response, g, jsonify, render_template, request, send_from_directory, session
from flask.sessions import SecureCookieSessionInterface
from werkzeug.security import check_password_hash, generate_password_hash

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
UPLOAD_DIR = os.path.join(BASE_DIR, "uploads")
DB_PATH = os.path.join(DATA_DIR, "siaga_banjir.sqlite")

WITA = ZoneInfo("Asia/Makassar")
BMKG_URL = "https://api.bmkg.go.id/publik/prakiraan-cuaca?adm4={adm4}"
BMKG_UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
           "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")
# Catatan: API BMKG menolak User-Agent Python (403) — wajib pakai UA browser.
BMKG_CACHE_MINUTES = 45
BMKG_TIMEOUT = 15
BMKG_HOURLY_LIMIT = 16
ALLOWED_PHOTO_EXT = {"jpg", "jpeg", "png", "webp"}
# Ukuran file foto yang TERSIMPAN (setelah kompresi otomatis): 1 MB.
# Foto yang diunggah boleh sampai MAX_CONTENT_LENGTH (6 MB), lalu diproses/dikompres.
MAX_PHOTO_BYTES = 1 * 1024 * 1024
MAX_PHOTO_PIXELS = 16_000_000  # batasi resolusi maksimum agar worker hemat RAM (OOM safe)
MAX_JSON_BODY_BYTES = 32 * 1024  # batas ukuran payload JSON/form non-upload
MAX_PASSWORD_CHARS = 128
MAX_COMMENTS_PER_REPORT = 50
PHOTO_MAX_SIDE = 1600  # sisi terpanjang awal saat kompresi (lalu 1280, 1024)
UPLOAD_QUOTA_BYTES = 500 * 1024 * 1024  # kuota total folder uploads
MAX_NOTE_CHARS = 500
# Rate limit laporan warga: 5/jam per IP + 50/jam global (sliding window, in-memory).
RATE_LIMIT_PER_IP = 5
RATE_LIMIT_GLOBAL = 50
RATE_LIMIT_WINDOW_SECONDS = 3600
# Refresh paksa prakiraan: paling cepat 5 menit sekali (server-wide).
REFRESH_MIN_SECONDS = 300
CATEGORIES = {
    "banjir": "Banjir / Genangan",
    "pohon_tumbang": "Pohon Tumbang",
    "longsor": "Tanah Longsor",
    "jembatan_putus": "Jembatan Putus / Rusak",
}
CATEGORY_LEVELS = {
    "banjir": {
        "mata_kaki": "Mata kaki",
        "lutut": "Lutut",
        "pinggang": "Pinggang",
    },
    "pohon_tumbang": {
        "sebagian_jalan": "Menutup sebagian jalan",
        "total_jalan": "Menutup total jalan",
        "timpa_bangunan": "Menimpa rumah / kabel / kendaraan",
    },
    "longsor": {
        "kecil": "Longsor kecil / bahu jalan",
        "tutup_jalan": "Menutup badan jalan",
        "ancam_rumah": "Mengancam / menimpa permukiman",
    },
    "jembatan_putus": {
        "rusak_sebagian": "Rusak sebagian (terbatas)",
        "putus_total": "Putus total (tidak bisa dilalui)",
    },
}
LEVELS = CATEGORY_LEVELS["banjir"]
ALL_LEVELS = {k: v for grp in CATEGORY_LEVELS.values() for k, v in grp.items()}
REPORT_STATUSES = {"belum terverifikasi", "terverifikasi", "surut", "ditolak"}
STALE_HOURS_BY_CATEGORY = {
    "banjir": 24,
    "pohon_tumbang": 24,
    "longsor": 72,
    "jembatan_putus": 72,
}
ADMIN_ROLES = {"superadmin", "verifikator"}
MAX_COMMENT_CHARS = 300
MAX_AUTHOR_CHARS = 40
MAX_VERIFY_NOTE_CHARS = 200
# Batas kasar wilayah Kabupaten Sinjai (untuk validasi lokasi laporan custom)
SINJAI_BBOX = {"lat_min": -5.45, "lat_max": -4.95, "lon_min": 119.85, "lon_max": 120.55}


def _load_or_create_secret_key():
    env_key = os.environ.get("SECRET_KEY")
    if env_key:
        return env_key
    os.makedirs(DATA_DIR, exist_ok=True)
    key_path = os.path.join(DATA_DIR, ".secret_key")
    if os.path.exists(key_path):
        with open(key_path, "r", encoding="utf-8") as fh:
            val = fh.read().strip()
            if val:
                return val
    val = secrets.token_hex(32)
    try:
        fd = os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(val)
        return val
    except FileExistsError:
        with open(key_path, "r", encoding="utf-8") as fh:
            return fh.read().strip()


class _ProxyAwareSessionInterface(SecureCookieSessionInterface):
    """Aktifkan flag Secure pada cookie sesi saat diakses lewat HTTPS/proxy Tailscale."""

    def get_cookie_secure(self, flask_app):
        return _is_https_request() or bool(flask_app.config.get("SESSION_COOKIE_SECURE"))


app = Flask(__name__)
app.session_interface = _ProxyAwareSessionInterface()
app.logger.setLevel(logging.INFO)  # log audit laporan (IP klien) masuk ke journal
app.config["MAX_CONTENT_LENGTH"] = 6 * 1024 * 1024
app.config["SECRET_KEY"] = _load_or_create_secret_key()
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(hours=12)

_DUMMY_PASSWORD_HASH = generate_password_hash("siaga-banjir-dummy-constant-time")


@app.before_request
def limit_non_upload_payload():
    """Tolak payload JSON/form berukuran besar di endpoint non-upload untuk mencegah DoS RAM."""
    if request.method in ("POST", "PUT", "PATCH", "DELETE") and request.path != "/api/laporan":
        cl = request.content_length
        if cl is not None and cl > MAX_JSON_BODY_BYTES:
            return jsonify({"error": "Ukuran permintaan terlalu besar."}), 413
        if cl is None and len(request.get_data(cache=True)) > MAX_JSON_BODY_BYTES:
            return jsonify({"error": "Ukuran permintaan terlalu besar."}), 413

# ---------------------------------------------------------------------------
# Data titik prioritas — dari paket data awal terverifikasi + titik rawan
# longsor BPBD Sinjai (adm4 terverifikasi dari API BMKG).
# 5 kelurahan: risiko struktural banjir TINGGI (studi Garuda/Kemdiktisaintek).
# 2 jalan: langganan genangan (titik "perkiraan", koordinat pendekatan).
# 6 kecamatan: titik wakil wilayah rawan longsor & hujan tinggi (BPBD Sinjai).
# ---------------------------------------------------------------------------
POINTS = [
    {"id": "balangnipa", "name": "Kel. Balangnipa", "kecamatan": "Sinjai Utara",
     "lat": -5.1181523595, "lon": 120.2577949679, "risk": "TINGGI",
     "adm4": "73.07.05.1003", "kind": "kelurahan", "hazard_group": "banjir",
     "evidence": "Banjir Juli 2026 (air 40 cm–1 m); luapan Sungai Tangka."},
    {"id": "biringere", "name": "Kel. Biringere", "kecamatan": "Sinjai Utara",
     "lat": -5.1289169376, "lon": 120.2421170671, "risk": "TINGGI",
     "adm4": "73.07.05.1001", "kind": "kelurahan", "hazard_group": "banjir",
     "evidence": "Banjir Juli 2026; lokasi pengungsian banjir bandang Nov 2026."},
    {"id": "bongki", "name": "Kel. Bongki", "kecamatan": "Sinjai Utara",
     "lat": -5.107379597, "lon": 120.246023676, "risk": "TINGGI",
     "adm4": "73.07.05.1005", "kind": "kelurahan", "hazard_group": "banjir",
     "evidence": "Banjir Juli 2026; luapan Sungai Tangka + anak Sungai Bontompare."},
    {"id": "lappa", "name": "Kel. Lappa", "kecamatan": "Sinjai Utara",
     "lat": -5.1189523622, "lon": 120.2741297097, "risk": "TINGGI",
     "adm4": "73.07.05.1004", "kind": "kelurahan", "hazard_group": "banjir",
     "evidence": "Langganan banjir; Cappa Ujung & Kompleks PPI Lappa terendam "
                 "(Juni 2017); halaman Kantor Kelurahan Lappa pernah setinggi "
                 "lutut orang dewasa."},
    {"id": "samataring", "name": "Kel. Samataring", "kecamatan": "Sinjai Timur",
     "lat": -5.141798543, "lon": 120.2581673207, "risk": "TINGGI",
     "adm4": "73.07.03.1001", "kind": "kelurahan", "hazard_group": "banjir",
     "evidence": "Bahaya banjir kelas tinggi Sungai Mangottong di Sinjai Timur "
                 "(studi 2013); banjir besar 2006 dari luapan sungai ini."},
    {"id": "sudirman", "name": "Jl. Jenderal Sudirman", "kecamatan": "Kota Sinjai",
     "lat": -5.120, "lon": 120.251, "risk": "Langganan genangan",
     "adm4": None, "kind": "jalan", "approx": True, "hazard_group": "banjir",
     "evidence": "Ruas jalan langganan genangan (Media Center Sinjai / laporan "
                 "warga). Titik perkiraan."},
    {"id": "tondong", "name": "Jl. Tondong", "kecamatan": "Kota Sinjai",
     "lat": -5.125, "lon": 120.245, "risk": "Langganan genangan",
     "adm4": None, "kind": "jalan", "approx": True, "hazard_group": "banjir",
     "evidence": "Ruas jalan langganan genangan. Titik perkiraan."},
    {"id": "sinjai-barat", "name": "Kec. Sinjai Barat (Tassililu)", "kecamatan": "Sinjai Barat",
     "lat": -5.2122409736, "lon": 120.004521101, "risk": "Rawan longsor & banjir bandang",
     "adm4": "73.07.01.1001", "kind": "kecamatan", "hazard_group": "longsor",
     "evidence": "Banjir bandang 10 Nov 2026 & wilayah dataran tinggi rawan longsor (BPBD Sinjai). "
                 "Titik wakil: Kel. Tassililu. Termasuk 6 kecamatan diprediksi hujan tinggi–sangat tinggi Des 2026–Feb 2027."},
    {"id": "sinjai-tengah", "name": "Kec. Sinjai Tengah (Samaenre)", "kecamatan": "Sinjai Tengah",
     "lat": -5.1557174224, "lon": 120.1706897035, "risk": "Rawan longsor & banjir bandang",
     "adm4": "73.07.04.1001", "kind": "kecamatan", "hazard_group": "longsor",
     "evidence": "Banjir bandang 10 Nov 2026 (1 jembatan gantung rusak) & wilayah rawan longsor (BPBD Sinjai). "
                 "Titik wakil: Kel. Samaenre."},
    {"id": "tellulimpoe", "name": "Kec. Tellulimpoe (Mannanti)", "kecamatan": "Tellulimpoe",
     "lat": -5.2678241149, "lon": 120.2264694062, "risk": "Rawan longsor & 7 desa banjir Jul 2025",
     "adm4": "73.07.08.1001", "kind": "kecamatan", "hazard_group": "longsor",
     "evidence": "7 desa terendam Juli 2025 & wilayah rawan longsor (BPBD Sinjai). Titik wakil: Kel. Mannanti. "
                 "Termasuk 6 kecamatan diprediksi hujan tinggi–sangat tinggi Des 2026–Feb 2027."},
    {"id": "sinjai-borong", "name": "Kec. Sinjai Borong (Pasir Putih)", "kecamatan": "Sinjai Borong",
     "lat": -5.3238070435, "lon": 120.0638612392, "risk": "Rawan longsor",
     "adm4": "73.07.07.1001", "kind": "kecamatan", "hazard_group": "longsor",
     "evidence": "Wilayah dataran tinggi rawan longsor (BPBD Sinjai). Titik wakil: Kel. Pasir Putih. "
                 "Termasuk 6 kecamatan diprediksi hujan tinggi–sangat tinggi Des 2026–Feb 2027."},
    {"id": "bulupoddo", "name": "Kec. Bulupoddo (Tompobulu)", "kecamatan": "Bulupoddo",
     "lat": -5.1055985395, "lon": 120.0903733436, "risk": "Rawan longsor",
     "adm4": "73.07.06.2005", "kind": "kecamatan", "hazard_group": "longsor",
     "evidence": "Tebing rawan longsor menutup jalan (BPBD Sinjai, Dusun Bulo). Titik wakil: Desa Tompobulu. "
                 "Termasuk 6 kecamatan diprediksi hujan tinggi–sangat tinggi Des 2026–Feb 2027."},
    {"id": "sinjai-selatan", "name": "Kec. Sinjai Selatan (Aska)", "kecamatan": "Sinjai Selatan",
     "lat": -5.2053674246, "lon": 120.2231630169, "risk": "Rawan longsor",
     "adm4": "73.07.02.2004", "kind": "kecamatan", "hazard_group": "longsor",
     "evidence": "Wilayah rawan longsor menurut BPBD Sinjai. Titik wakil: Desa Aska. "
                 "Termasuk 6 kecamatan diprediksi hujan tinggi–sangat tinggi Des 2026–Feb 2027."},
]
POINTS_BY_ID = {p["id"]: p for p in POINTS}
BMKG_POINTS = [p for p in POINTS if p.get("adm4")]

TIMELINE = [
    {"date": "2006", "text": "Banjir besar akibat luapan Sungai Mangottong; kerugian dan "
     "korban jiwa di ibu kota kabupaten."},
    {"date": "Juni 2017", "text": "Puluhan rumah di Kelurahan Lappa dikepung banjir; luapan "
     "Sungai Tangka; Cappa Ujung & PPI Lappa terendam."},
    {"date": "5–6 Juli 2025", "text": "Banjir dan longsor di 8 kecamatan; 7 desa di 4 kecamatan "
     "terendam (Tellulimpoe, Sinjai Utara, Sinjai Timur, Sinjai Tengah)."},
    {"date": "19 Juli 2026", "text": "Hujan lebat; Sungai Tangka + anak Sungai Bontompare "
     "meluap; Balangnipa, Biringere, Bongki; air 40 cm–1 m; Rujab Bupati "
     "tergenang 40 cm."},
    {"date": "10 Nov 2026", "text": "Banjir bandang; Sungai Tangka meluap; Sinjai Barat, "
     "Sinjai Tengah, Sinjai Utara; air 1,5–3 m; satu jembatan gantung rusak di "
     "Sinjai Tengah. Angka pengungsi 1.200 jiwa/300 KK: satu sumber, perlu "
     "konfirmasi."},
    {"date": "7 Des 2026", "text": "Rakor kesiapsiagaan: 6 kecamatan diprediksi hujan "
     "tinggi–sangat tinggi Des 2026–Feb 2027 (Sinjai Barat, Sinjai Borong, "
     "Sinjai Selatan, Sinjai Tengah, Tellulimpoe, Bulupoddo; 151–500 mm)."},
]

RIVERS = [
    {"name": "Sungai Tangka", "text": "Berbatasan dengan Kab. Bone; meluap berulang kali dan "
     "merendam permukiman di Kota Sinjai (Lappa Juni 2017, Juli 2026)."},
    {"name": "Anak Sungai Bontompare", "text": "Meluap bersama Sungai Tangka pada Juli 2026."},
    {"name": "Sungai Mangottong", "text": "Bahaya kelas tinggi sebagian besar di Kec. Sinjai "
     "Timur; banjir besar 2006 disebabkan luapan sungai ini."},
]

# Aturan sederhana dan transparan untuk "risiko hari ini" dari prakiraan BMKG.
# Dihitung dari hujan maksimum hari ini (mm, 3-jaman). BUKAN pengukuran sensor.
RISK_RULE = ("Aturan sederhana: hujan maks. hari ini < 1 mm → Rendah; "
             "1–20 mm → Sedang; > 20 mm → Tinggi. Berdasarkan prakiraan BMKG, "
             "bukan pengukuran sensor.")


def risk_from_max_tp(max_tp):
    if max_tp is None:
        return None
    if max_tp < 1:
        return "Rendah"
    if max_tp <= 20:
        return "Sedang"
    return "Tinggi"


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
def get_db():
    if "db" not in g:
        g.db = sqlite3.connect(DB_PATH, timeout=5.0)
        g.db.execute("PRAGMA busy_timeout=5000")
        g.db.execute("PRAGMA foreign_keys=ON")
        g.db.row_factory = sqlite3.Row
    return g.db


@app.teardown_appcontext
def close_db(exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def init_db():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(UPLOAD_DIR, exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=5.0)
    try:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        db.execute("PRAGMA busy_timeout=5000")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("""CREATE TABLE IF NOT EXISTS reports (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            point_id TEXT,
            lat REAL NOT NULL,
            lon REAL NOT NULL,
            level TEXT NOT NULL,
            note TEXT,
            photo TEXT,
            status TEXT NOT NULL DEFAULT 'belum terverifikasi',
            created_at TEXT NOT NULL
        )""")
        existing_cols = {
            row[1] for row in db.execute("PRAGMA table_info(reports)").fetchall()
        }
        for col, col_type in (
            ("category", "TEXT NOT NULL DEFAULT 'banjir'"),
            ("verified_by", "TEXT"),
            ("verified_at", "TEXT"),
            ("verify_note", "TEXT"),
        ):
            if col not in existing_cols:
                db.execute(f"ALTER TABLE reports ADD COLUMN {col} {col_type}")

        db.execute("""CREATE TABLE IF NOT EXISTS bmkg_cache (
            adm4 TEXT PRIMARY KEY,
            fetched_at TEXT NOT NULL,
            payload TEXT NOT NULL
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS admins (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL,
            role TEXT NOT NULL DEFAULT 'verifikator',
            password_hash TEXT NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS report_votes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            report_id INTEGER NOT NULL,
            voter_key TEXT NOT NULL,
            vote INTEGER NOT NULL CHECK (vote IN (1, -1)),
            created_at TEXT NOT NULL,
            UNIQUE(report_id, voter_key),
            FOREIGN KEY(report_id) REFERENCES reports(id) ON DELETE CASCADE
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS report_comments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            report_id INTEGER NOT NULL,
            author_name TEXT NOT NULL DEFAULT 'Warga',
            body TEXT NOT NULL,
            body_norm TEXT NOT NULL,
            client_ip TEXT NOT NULL,
            is_hidden INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            FOREIGN KEY(report_id) REFERENCES reports(id) ON DELETE CASCADE
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS admin_audit_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            admin_id INTEGER,
            admin_username TEXT NOT NULL,
            action TEXT NOT NULL,
            target_type TEXT NOT NULL,
            target_id INTEGER,
            detail TEXT,
            created_at TEXT NOT NULL
        )""")
        db.execute("CREATE INDEX IF NOT EXISTS idx_reports_status_id ON reports(status, id DESC)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_reports_cat_status ON reports(category, status, id DESC)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_votes_report ON report_votes(report_id)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_comments_report ON report_comments(report_id, is_hidden, id)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_comments_norm ON report_comments(body_norm, created_at)")
        db.commit()
    finally:
        db.close()
    if os.name == "posix":
        try:
            os.chmod(DATA_DIR, 0o700)
        except OSError:
            pass
        for suffix in ("", "-wal", "-shm"):
            p = DB_PATH + suffix
            if os.path.exists(p):
                try:
                    os.chmod(p, 0o600)
                except OSError:
                    pass


# ---------------------------------------------------------------------------
# BMKG (Session reuse + single-flight + stale-while-revalidate + in-memory cache)
# ---------------------------------------------------------------------------
_bmkg_session = requests.Session()
_bmkg_session.headers.update({"User-Agent": BMKG_UA})

_forecast_cache_lock = threading.Lock()
_forecast_mem_cache = None
_bmkg_refresh_lock = threading.Lock()


def fetch_bmkg(adm4):
    """Tarik prakiraan BMKG untuk satu kode adm4. Kembalikan dict JSON."""
    resp = _bmkg_session.get(BMKG_URL.format(adm4=adm4), timeout=BMKG_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


def parse_dt_wita(item):
    """Parse tanggal/jam BMKG ke WITA. API mengembalikan ISO UTC
    ("2026-12-09T05:00:00Z"); ada juga local_datetime (WITA)."""
    dt_raw = item.get("datetime", "")
    try:
        dt = datetime.fromisoformat(dt_raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(WITA)
    except (ValueError, TypeError, AttributeError):
        pass
    for key, fmt in (("local_datetime", "%Y-%m-%d %H:%M:%S"),
                     ("datetime", "%Y-%m-%d %H:%M")):
        try:
            return datetime.strptime(item.get(key, ""), fmt).replace(tzinfo=WITA)
        except (ValueError, TypeError):
            continue
    return None


def _safe_float(val, digits=1):
    if val is None:
        return None
    try:
        return round(float(val), digits)
    except (TypeError, ValueError):
        return None


def _safe_int(val):
    if val is None:
        return None
    try:
        return int(round(float(val)))
    except (TypeError, ValueError):
        return None


def parse_forecast(payload):
    """Ubah payload BMKG menjadi entri per jam (maks 16 slot), hujan maks, & angin maks hari ini."""
    hourly = []
    today = datetime.now(WITA).date()
    max_tp_today = None
    max_ws_today = None
    try:
        groups = payload.get("data", [{}])[0].get("cuaca", [])
        for day_group in groups:
            for item in day_group:
                dt = parse_dt_wita(item)
                if dt is None:
                    continue
                tp = item.get("tp")
                try:
                    tp = float(tp) if tp is not None else 0.0
                except (TypeError, ValueError):
                    tp = 0.0
                ws = _safe_float(item.get("ws"), 1)
                wd_deg_raw = _safe_int(item.get("wd_deg"))
                wd_deg = (wd_deg_raw % 360) if wd_deg_raw is not None else None
                hu = _safe_int(item.get("hu"))
                tcc = _safe_int(item.get("tcc"))
                wd = (str(item.get("wd")).strip() if item.get("wd") else None)
                wd_to = (str(item.get("wd_to")).strip() if item.get("wd_to") else None)
                hourly.append({
                    "datetime": dt.strftime("%Y-%m-%d %H:%M"),
                    "weather_desc": item.get("weather_desc", "-"),
                    "t": item.get("t"),
                    "tp": tp,
                    "hu": hu,
                    "ws": ws,
                    "wd": wd,
                    "wd_deg": wd_deg,
                    "wd_to": wd_to,
                    "tcc": tcc,
                })
                if dt.date() == today:
                    max_tp_today = tp if max_tp_today is None else max(max_tp_today, tp)
                    if ws is not None:
                        max_ws_today = ws if max_ws_today is None else max(max_ws_today, ws)
    except (AttributeError, IndexError, KeyError):
        pass
    hourly.sort(key=lambda e: e["datetime"])
    return hourly[:BMKG_HOURLY_LIMIT], max_tp_today, max_ws_today


def _parse_iso_utc(ts):
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except (ValueError, TypeError):
        return None


def _build_forecast_items_from_rows(rows_by_adm4, now, mark_stale_if_expired=False):
    """Susun list item prakiraan dan hitung usia cache tertua."""
    items = []
    oldest_fetched_at = None
    any_expired = False

    for point in BMKG_POINTS:
        adm4 = point["adm4"]
        entry = rows_by_adm4.get(adm4)
        fetched_at = entry["fetched_at"] if entry else None
        payload = entry["payload"] if entry else None
        entry_stale = bool(entry.get("stale")) if entry else False

        if payload is None or fetched_at is None:
            expired = True
            any_expired = True
        else:
            age_min = (now - fetched_at).total_seconds() / 60.0
            expired = age_min >= BMKG_CACHE_MINUTES
            if expired:
                any_expired = True
            if oldest_fetched_at is None or fetched_at < oldest_fetched_at:
                oldest_fetched_at = fetched_at

        hourly, max_tp, max_ws = parse_forecast(payload) if payload else ([], None, None)
        items.append({
            "adm4": adm4,
            "name": point["name"],
            "kecamatan": point["kecamatan"],
            "hazard_group": point.get("hazard_group", "banjir"),
            "fetched_at_wita": (fetched_at.astimezone(WITA).strftime("%H:%M")
                                if fetched_at else None),
            "stale": bool(entry_stale or (mark_stale_if_expired and expired)),
            "hourly": hourly,
            "max_tp_today": max_tp,
            "max_ws_today": max_ws,
            "risk_today": risk_from_max_tp(max_tp),
        })

    if any(rows_by_adm4.get(p["adm4"], {}).get("fetched_at") is None for p in BMKG_POINTS):
        oldest_fetched_at = None
        any_expired = True

    return items, oldest_fetched_at, any_expired


def _refresh_bmkg_sync(force=False):
    """Tarik data BMKG yang kedaluwarsa/kosong lalu perbarui SQLite & cache memori.
    Harus dipanggil sambil memegang _bmkg_refresh_lock."""
    global _forecast_mem_cache
    db = sqlite3.connect(DB_PATH, timeout=5.0)
    db.execute("PRAGMA busy_timeout=5000")
    db.row_factory = sqlite3.Row
    rows_by_adm4 = {}
    tried_count = 0
    failed_count = 0
    try:
        for row in db.execute("SELECT adm4, fetched_at, payload FROM bmkg_cache"):
            fetched_dt = _parse_iso_utc(row["fetched_at"])
            try:
                payload = json.loads(row["payload"])
            except (json.JSONDecodeError, TypeError):
                payload = None
            rows_by_adm4[row["adm4"]] = {
                "fetched_at": fetched_dt,
                "payload": payload,
                "stale": False,
            }

        for point in BMKG_POINTS:
            adm4 = point["adm4"]
            existing = rows_by_adm4.get(adm4)
            now = datetime.now(timezone.utc)
            need_fetch = (force or not existing or existing["payload"] is None
                          or existing["fetched_at"] is None)
            if not need_fetch:
                age_min = (now - existing["fetched_at"]).total_seconds() / 60.0
                if age_min >= BMKG_CACHE_MINUTES:
                    need_fetch = True
            if not need_fetch:
                continue

            if tried_count > 0:
                time.sleep(1)  # jeda antar permintaan (batas ±60/menit), skip di akhir
            tried_count += 1
            try:
                payload = fetch_bmkg(adm4)
                fetch_ts = datetime.now(timezone.utc)
                db.execute(
                    "INSERT INTO bmkg_cache (adm4, fetched_at, payload) VALUES (?, ?, ?) "
                    "ON CONFLICT(adm4) DO UPDATE SET fetched_at=excluded.fetched_at, "
                    "payload=excluded.payload",
                    (adm4, fetch_ts.isoformat(), json.dumps(payload)),
                )
                db.commit()
                rows_by_adm4[adm4] = {
                    "fetched_at": fetch_ts,
                    "payload": payload,
                    "stale": False,
                }
            except Exception as exc:
                failed_count += 1
                app.logger.warning("Gagal tarik BMKG %s: %s", adm4, exc)
                if existing and existing["payload"] is not None:
                    rows_by_adm4[adm4] = {
                        "fetched_at": existing["fetched_at"],
                        "payload": existing["payload"],
                        "stale": True,
                    }
                else:
                    rows_by_adm4[adm4] = {
                        "fetched_at": None,
                        "payload": None,
                        "stale": True,
                    }
    finally:
        db.close()

    now_after = datetime.now(timezone.utc)
    today_wita = now_after.astimezone(WITA).date().isoformat()
    items, oldest, _ = _build_forecast_items_from_rows(
        rows_by_adm4, now_after, mark_stale_if_expired=False
    )
    with _forecast_cache_lock:
        _forecast_mem_cache = {
            "items": items,
            "day_wita": today_wita,
            "oldest_fetched_at": oldest,
        }
    app.logger.info(
        "BMKG refresh selesai: tried=%d failed=%d force=%s",
        tried_count, failed_count, force,
    )


def _trigger_bg_bmkg_refresh(force=False):
    """Jalankan refresh BMKG di background thread (non-blocking, single-flight)."""
    if not _bmkg_refresh_lock.acquire(blocking=False):
        return False

    def _runner():
        try:
            _refresh_bmkg_sync(force=force)
        except Exception as exc:
            app.logger.exception("Error background refresh BMKG: %s", exc)
        finally:
            _bmkg_refresh_lock.release()

    try:
        t = threading.Thread(target=_runner, name="bmkg-refresh", daemon=True)
        t.start()
        return True
    except Exception:
        _bmkg_refresh_lock.release()
        raise


def _get_forecasts_with_status(force_refresh=False):
    """Kembalikan (items, refreshing) dengan pola stale-while-revalidate."""
    global _forecast_mem_cache
    now = datetime.now(timezone.utc)
    today_wita = now.astimezone(WITA).date().isoformat()

    # 1. Fast path: in-memory cache hit pada hari WITA yang sama
    cached_items = None
    cached_expired = False
    with _forecast_cache_lock:
        if _forecast_mem_cache is not None and _forecast_mem_cache["day_wita"] == today_wita:
            cached_items = _forecast_mem_cache["items"]
            oldest = _forecast_mem_cache["oldest_fetched_at"]
            cached_expired = (
                oldest is None
                or (now - oldest).total_seconds() / 60.0 >= BMKG_CACHE_MINUTES
            )

    if cached_items is not None:
        if force_refresh or cached_expired:
            triggered = _trigger_bg_bmkg_refresh(force=force_refresh)
            refreshing = triggered or _bmkg_refresh_lock.locked()
            if cached_expired:
                return [dict(it, stale=True) for it in cached_items], refreshing
            return [dict(it) for it in cached_items], refreshing
        return [dict(it) for it in cached_items], False

    # 2. Warm path: load 1 query dari SQLite (mis. setelah restart atau ganti hari WITA)
    db = get_db()
    rows = db.execute("SELECT adm4, fetched_at, payload FROM bmkg_cache").fetchall()
    rows_by_adm4 = {}
    for row in rows:
        try:
            payload = json.loads(row["payload"])
        except (json.JSONDecodeError, TypeError):
            payload = None
        rows_by_adm4[row["adm4"]] = {
            "fetched_at": _parse_iso_utc(row["fetched_at"]),
            "payload": payload,
            "stale": False,
        }

    all_present = all(
        rows_by_adm4.get(p["adm4"], {}).get("payload") is not None
        for p in BMKG_POINTS
    )
    if all_present:
        items, oldest, any_expired = _build_forecast_items_from_rows(
            rows_by_adm4, now, mark_stale_if_expired=True
        )
        with _forecast_cache_lock:
            _forecast_mem_cache = {
                "items": items,
                "day_wita": today_wita,
                "oldest_fetched_at": oldest,
            }
        refreshing = False
        if force_refresh or any_expired:
            triggered = _trigger_bg_bmkg_refresh(force=force_refresh)
            refreshing = triggered or _bmkg_refresh_lock.locked()
        return [dict(it) for it in items], refreshing

    # 3. Cold start: ada adm4 belum tersimpan di SQLite — tarik sinkron (single-flight)
    with _bmkg_refresh_lock:
        recheck = None
        with _forecast_cache_lock:
            if _forecast_mem_cache is not None and _forecast_mem_cache["day_wita"] == today_wita:
                recheck = _forecast_mem_cache["items"]
        if recheck is None or force_refresh:
            _refresh_bmkg_sync(force=force_refresh)
        with _forecast_cache_lock:
            items = _forecast_mem_cache["items"] if _forecast_mem_cache else []
    return [dict(it) for it in items], False


def get_forecasts(force_refresh=False):
    """Kembalikan prakiraan 5 kelurahan risiko tinggi."""
    items, _ = _get_forecasts_with_status(force_refresh=force_refresh)
    return items


# ---------------------------------------------------------------------------
# Hardening: rate limit laporan, magic bytes foto, kuota upload, kompresi & strip EXIF
# ---------------------------------------------------------------------------
_TRUSTED_PROXY_ADDRS = {"127.0.0.1", "::1"}


def _parse_valid_ip(raw):
    """Validasi string alamat IP dengan ipaddress agar tidak bisa dipalsukan teks bebas."""
    s = (raw or "").strip()
    if not s or len(s) > 64:
        return None
    if s.startswith("[") and "]" in s:
        s = s[1:s.index("]")]
    try:
        return str(ipaddress.ip_address(s))
    except ValueError:
        return None


def _is_https_request():
    """Deteksi koneksi HTTPS langsung maupun di belakang reverse proxy Tailscale lokal."""
    if request.is_secure:
        return True
    remote = _parse_valid_ip(request.remote_addr) or ""
    if remote in _TRUSTED_PROXY_ADDRS:
        xfp = request.headers.get("X-Forwarded-Proto", "")
        if xfp and xfp.split(",")[-1].strip().lower() == "https":
            return True
        host_only = (request.host or "").split(":")[0].lower()
        if host_only.endswith(".ts.net"):
            return True
    return False


def get_client_ip():
    """IP klien untuk rate limit. Ambil entri paling kanan X-Forwarded-For bila
    berasal dari loopback proxy lokal agar header palsu dari klien tidak dipercaya."""
    remote = _parse_valid_ip(request.remote_addr) or ""
    if remote in _TRUSTED_PROXY_ADDRS:
        xff = request.headers.get("X-Forwarded-For", "")
        if xff:
            rightmost = _parse_valid_ip(xff.split(",")[-1])
            if rightmost:
                return rightmost
    return remote or "unknown"


_rate_lock = threading.Lock()
_rate_per_ip = {}
_rate_global = deque()


def _prune_old(dq, now):
    cutoff = now - RATE_LIMIT_WINDOW_SECONDS
    while dq and dq[0] <= cutoff:
        dq.popleft()


def _has_report_capacity(ip, now):
    """Pembersihan & pengecekan kapasitas sliding window (harus pegang _rate_lock)."""
    _prune_old(_rate_global, now)
    if len(_rate_per_ip) > 100:
        stale_ips = []
        for k, kdq in _rate_per_ip.items():
            _prune_old(kdq, now)
            if not kdq:
                stale_ips.append(k)
        for k in stale_ips:
            del _rate_per_ip[k]

    dq = _rate_per_ip.get(ip)
    if dq is not None:
        _prune_old(dq, now)
        if not dq:
            del _rate_per_ip[ip]
            dq = None

    if ((dq is not None and len(dq) >= RATE_LIMIT_PER_IP)
            or len(_rate_global) >= RATE_LIMIT_GLOBAL):
        return False, dq
    return True, dq


def peek_report_rate_limit(ip):
    """Cek kuota laporan tanpa memotong jatah (dipakai sebelum membaca file upload)."""
    now = time.time()
    with _rate_lock:
        ok, _ = _has_report_capacity(ip, now)
        return ok


def consume_report_rate_limit(ip):
    """Sliding window in-memory. True bila masih boleh (dan mencatat pemakaian), False bila penuh."""
    now = time.time()
    with _rate_lock:
        ok, dq = _has_report_capacity(ip, now)
        if not ok:
            return False
        if dq is None:
            dq = deque()
            _rate_per_ip[ip] = dq
        dq.append(now)
        _rate_global.append(now)
        return True


check_report_rate_limit = consume_report_rate_limit


_refresh_lock = threading.Lock()
_last_force_refresh = None  # time.monotonic() saat refresh paksa terakhir
_upload_lock = threading.Lock()
_photo_proc_lock = threading.Lock()


MIN_PHOTO_SIDE = 64
MAX_PHOTO_ASPECT = 10.0
_EXPECTED_PIL_FORMAT = {
    "jpg": "JPEG",
    "jpeg": "JPEG",
    "png": "PNG",
    "webp": "WEBP",
}
_MALICIOUS_PAYLOAD_RE = re.compile(
    rb"(?:<\?php|<\?=\s|<script\b|</script>|<!doctype\s+html|<html\b|<svg\b|"
    rb"#!/bin/|#!/usr/bin/|base64_decode\s*\(|javascript:)",
    re.I,
)


def photo_matches_ext(data, ext):
    """Cek magic bytes: isi file harus cocok dengan ekstensinya."""
    if ext in ("jpg", "jpeg"):
        return data[:3] == b"\xff\xd8\xff"
    if ext == "png":
        return data[:8] == b"\x89PNG\r\n\x1a\n"
    if ext == "webp":
        return len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP"
    return False


def _validate_photo_bytes(data, ext):
    """Pengecekan cepat byte mentah sebelum didekode Pillow."""
    if not photo_matches_ext(data, ext):
        return False, "Isi file tidak sesuai format foto.", "magic_mismatch"

    if _MALICIOUS_PAYLOAD_RE.search(data):
        return (
            False,
            "File foto ditolak karena mengandung pola skrip/konten mencurigakan.",
            "embedded_script_signature",
        )

    if ext == "png":
        iend_idx = data.rfind(b"\x00\x00\x00\x00IEND")
        if iend_idx == -1 or (len(data) - (iend_idx + 12)) > 128:
            return (
                False,
                "Struktur file PNG tidak valid atau terdapat data tambahan mencurigakan.",
                "png_trailing_payload",
            )
    return True, None, None


def validate_photo_security(data, ext):
    """Deteksi file palsu, polyglot skrip, rusak, animasi, atau gambar sintetis.
    Kembalikan (ok, err_msg, log_reason)."""
    ok_bytes, err_msg, log_reason = _validate_photo_bytes(data, ext)
    if not ok_bytes:
        return False, err_msg, log_reason

    try:
        from PIL import Image
    except ImportError:
        return True, None, None

    Image.MAX_IMAGE_PIXELS = MAX_PHOTO_PIXELS
    expected_fmt = _EXPECTED_PIL_FORMAT.get(ext)
    try:
        with Image.open(io.BytesIO(data)) as vimg:
            if expected_fmt and vimg.format != expected_fmt:
                return False, "Format internal file tidak cocok dengan ekstensi foto.", "format_mismatch"
            vimg.verify()
    except Exception:
        return False, "File foto rusak atau bukan file gambar yang valid.", "corrupt_or_forged"

    try:
        with Image.open(io.BytesIO(data)) as img:
            img.load()
            if getattr(img, "is_animated", False) or getattr(img, "n_frames", 1) > 1:
                return False, "File animasi tidak diperbolehkan, unggah foto statis.", "animated_image"
            w, h = img.size
            if w < MIN_PHOTO_SIDE or h < MIN_PHOTO_SIDE:
                return False, "Resolusi foto terlalu kecil, unggah foto asli.", "too_small"
            if max(w / h, h / w) > MAX_PHOTO_ASPECT:
                return False, "Rasio ukuran gambar tidak wajar.", "extreme_aspect"
            extrema = img.convert("RGB").getextrema()
            if all(lo == hi for lo, hi in extrema):
                return (
                    False,
                    "Gambar polos satu warna tidak diterima, unggah foto kejadian asli.",
                    "flat_synthetic_image",
                )
    except Exception:
        return False, "File foto gagal diproses sebagai gambar asli.", "decode_failed"

    return True, None, None


def validate_and_process_photo(data, ext):
    """Validasi struktur gambar serta strip EXIF/kompresi dalam SATU kali decode + lock
    agar hemat RAM (mencegah OOM DoS pada upload paralel)."""
    ok_bytes, err_msg, log_reason = _validate_photo_bytes(data, ext)
    if not ok_bytes:
        return False, None, ext, err_msg, log_reason

    try:
        from PIL import Image, ImageOps
    except ImportError:
        if len(data) > MAX_PHOTO_BYTES:
            return False, None, ext, "Ukuran foto maksimal 1 MB.", "too_large"
        return True, data, ext, None, None

    with _photo_proc_lock:
        Image.MAX_IMAGE_PIXELS = MAX_PHOTO_PIXELS
        expected_fmt = _EXPECTED_PIL_FORMAT.get(ext)
        try:
            with Image.open(io.BytesIO(data)) as vimg:
                if expected_fmt and vimg.format != expected_fmt:
                    return (
                        False, None, ext,
                        "Format internal file tidak cocok dengan ekstensi foto.",
                        "format_mismatch",
                    )
                vimg.verify()
        except Exception:
            return (
                False, None, ext,
                "File foto rusak atau bukan file gambar yang valid.",
                "corrupt_or_forged",
            )

        try:
            with Image.open(io.BytesIO(data)) as img:
                img.load()
                if getattr(img, "is_animated", False) or getattr(img, "n_frames", 1) > 1:
                    return (
                        False, None, ext,
                        "File animasi tidak diperbolehkan, unggah foto statis.",
                        "animated_image",
                    )
                w, h = img.size
                if w < MIN_PHOTO_SIDE or h < MIN_PHOTO_SIDE:
                    return (
                        False, None, ext,
                        "Resolusi foto terlalu kecil, unggah foto asli.",
                        "too_small",
                    )
                if max(w / h, h / w) > MAX_PHOTO_ASPECT:
                    return (
                        False, None, ext,
                        "Rasio ukuran gambar tidak wajar.",
                        "extreme_aspect",
                    )
                extrema = img.convert("RGB").getextrema()
                if all(lo == hi for lo, hi in extrema):
                    return (
                        False, None, ext,
                        "Gambar polos satu warna tidak diterima, unggah foto kejadian asli.",
                        "flat_synthetic_image",
                    )
                transposed = ImageOps.exif_transpose(img)
                result = _compress_loaded_image(transposed, len(data), ext)
        except Exception:
            return (
                False, None, ext,
                "File foto gagal diproses sebagai gambar asli.",
                "decode_failed",
            )

    if result is None:
        return (
            False, None, ext,
            "Foto terlalu besar dan tidak bisa dikompres di bawah 1 MB.",
            "compress_limit",
        )
    out_bytes, final_ext = result
    return True, out_bytes, final_ext, None, None


def uploads_total_bytes():
    """Total ukuran file di folder uploads (untuk kuota 500 MB)."""
    total = 0
    try:
        with os.scandir(UPLOAD_DIR) as entries:
            for entry in entries:
                try:
                    if entry.is_file(follow_symlinks=False):
                        total += entry.stat(follow_symlinks=False).st_size
                except OSError:
                    continue
    except OSError:
        return 0
    return total


def pillow_available():
    try:
        import PIL  # noqa: F401
        return True
    except ImportError:
        return False


_PHOTO_QUALITY_JPEG = (85, 70, 55, 40)
_PHOTO_QUALITY_WEBP = (80, 65, 50, 40)
_PHOTO_SIDES = (1600, 1280, 1024)


def _encode_photo(img, fmt, quality=None):
    """Encode satu percobaan ke bytes tanpa metadata EXIF. JPEG selalu RGB."""
    from PIL import Image

    buf = io.BytesIO()
    save_img = img
    if fmt == "JPEG":
        if save_img.mode in ("RGBA", "LA", "P"):
            if save_img.mode == "P":
                save_img = save_img.convert("RGBA")
            bg = Image.new("RGB", save_img.size, (255, 255, 255))
            bg.paste(save_img, mask=save_img.split()[-1])
            save_img = bg
        elif save_img.mode != "RGB":
            save_img = save_img.convert("RGB")
        save_img.save(buf, "JPEG", quality=quality, optimize=True)
    elif fmt == "WEBP":
        save_img.save(buf, "WEBP", quality=quality, method=4)
    elif fmt == "PNG":
        save_img.save(buf, "PNG", optimize=True)
    return buf.getvalue()


def _resized(img, max_side):
    from PIL import Image

    if max(img.size) <= max_side:
        return img
    scale = max_side / max(img.size)
    return img.resize((max(1, int(img.width * scale)),
                       max(1, int(img.height * scale))), Image.LANCZOS)


def _compress_loaded_image(img, orig_size, ext):
    """Strip EXIF dan kompres objek Image Pillow yang sudah di-transpose."""
    if orig_size <= MAX_PHOTO_BYTES:
        base = _resized(img, PHOTO_MAX_SIDE)
        if ext == "png":
            out = _encode_photo(base, "PNG")
            if len(out) <= MAX_PHOTO_BYTES:
                return out, "png"
        elif ext == "webp":
            out = _encode_photo(base, "WEBP", quality=80)
            if len(out) <= MAX_PHOTO_BYTES:
                return out, "webp"
        else:
            out = _encode_photo(base, "JPEG", quality=85)
            if len(out) <= MAX_PHOTO_BYTES:
                return out, ext

    # Lazy resize: buat satu ukuran per iterasi agar tidak menumpuk di RAM.
    if ext == "png":
        for side in _PHOTO_SIDES:
            variant = _resized(img, side)
            out = _encode_photo(variant, "PNG")
            if len(out) <= MAX_PHOTO_BYTES:
                return out, "png"
        for side in _PHOTO_SIDES:
            variant = _resized(img, side)
            for q in _PHOTO_QUALITY_JPEG:
                out = _encode_photo(variant, "JPEG", quality=q)
                if len(out) <= MAX_PHOTO_BYTES:
                    return out, "jpg"
        return None

    if ext == "webp":
        for side in _PHOTO_SIDES:
            variant = _resized(img, side)
            for q in _PHOTO_QUALITY_WEBP:
                out = _encode_photo(variant, "WEBP", quality=q)
                if len(out) <= MAX_PHOTO_BYTES:
                    return out, "webp"
        return None

    # jpg/jpeg
    for side in _PHOTO_SIDES:
        variant = _resized(img, side)
        for q in _PHOTO_QUALITY_JPEG:
            out = _encode_photo(variant, "JPEG", quality=q)
            if len(out) <= MAX_PHOTO_BYTES:
                return out, ext
    return None


def process_photo(data, ext):
    """Strip EXIF dan pastikan ukuran foto <= MAX_PHOTO_BYTES (1 MB) dengan
    lazy resize agar hemat RAM. Kembalikan (bytes, ext) atau None bila gagal."""
    try:
        from PIL import Image, ImageOps
    except ImportError:
        return None

    with _photo_proc_lock:
        Image.MAX_IMAGE_PIXELS = MAX_PHOTO_PIXELS
        try:
            with Image.open(io.BytesIO(data)) as img:
                img.load()
                transposed = ImageOps.exif_transpose(img)
                return _compress_loaded_image(transposed, len(data), ext)
        except Exception:
            return None


# ---------------------------------------------------------------------------
# Voting, komentar anti-spam/iklan, & autentikasi admin
# ---------------------------------------------------------------------------
_VID_RE = re.compile(r"^[0-9a-f]{32}$")
_vote_rate_lock = threading.Lock()
_vote_per_ip = {}
_vote_new_per_ip_report = {}

_comment_rate_lock = threading.Lock()
_comment_per_ip = {}
_comment_global = deque()

_login_rate_lock = threading.Lock()
_login_fail_per_ip = {}
_login_fail_per_user = {}
_LOGIN_IP_MAX_FAIL = 5
_LOGIN_USER_MAX_FAIL = 8
_LOGIN_WINDOW_SEC = 900

_CTRL_BIDI_RE = re.compile(
    r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff]"
)


def sanitize_text(raw, allow_newlines=False):
    """Bersihkan karakter kontrol/BiDi override dan rapikan spasi."""
    txt = _CTRL_BIDI_RE.sub("", str(raw or ""))
    if allow_newlines:
        txt = txt.replace("\r\n", "\n").replace("\r", "\n")
        lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in txt.split("\n")]
        return "\n".join(lines).strip()
    return " ".join(txt.split()).strip()

_URL_RE = re.compile(
    r"(?:https?://|www\.|wa\.me/|t\.me/|bit\.ly/|tinyurl\.com/|linktr\.ee/|s\.id/|shorturl)",
    re.I,
)
_DOMAIN_RE = re.compile(
    r"\b[a-z0-9-]{2,}\.(?:com|net|org|id|co|xyz|site|online|shop|store|link|info|biz|vip|app|me|ly|gg|tv|io|cc|top|click|pro|icu|fun|live)\b",
    re.I,
)
_PHONE_RE = re.compile(r"(?:\+?62|0)8\d{7,12}|\d{10,}")
_SPAM_WORD_RE = re.compile(
    r"\b(?:slot|slot88|gacor|maxwin|togel|judi|judol|casino|zeus|scatter|"
    r"pinjol|galbay|gestun|pelangsing|pembesar|deposit|withdraw|diskon|promo|endorse)\b",
    re.I,
)
_SPAM_PHRASES = (
    "jp paus",
    "dana cepat",
    "open bo",
    "obat kuat",
    "gratis ongkir",
    "klik link",
    "daftar sekarang",
    "bonus new member",
    "hubungi wa",
    "chat wa",
    "cek bio",
    "cek profil",
    "open order",
    "ready stock",
    "murah meriah",
    "jual beli",
)


def _prune_window(dq, now, window_sec):
    cutoff = now - window_sec
    while dq and dq[0] <= cutoff:
        dq.popleft()


def _sweep_rate_dict(mapping, now, window_sec, threshold=200):
    if len(mapping) <= threshold:
        return
    empty_keys = []
    for k, dq in mapping.items():
        _prune_window(dq, now, window_sec)
        if not dq:
            empty_keys.append(k)
    for k in empty_keys:
        del mapping[k]


def _get_visitor_id():
    vid = request.cookies.get("sb_vid", "")
    return vid if _VID_RE.match(vid) else None


def _check_vote_rate_limit(ip, report_id, is_new_vote):
    now = time.time()
    with _vote_rate_lock:
        _sweep_rate_dict(_vote_per_ip, now, 3600)
        _sweep_rate_dict(_vote_new_per_ip_report, now, 3600)
        dq = _vote_per_ip.get(ip)
        if dq is not None:
            _prune_window(dq, now, 3600)
            if not dq:
                del _vote_per_ip[ip]
                dq = None
        if dq is not None and len(dq) >= 40:
            return False

        nr_key = (ip, report_id)
        nr_dq = None
        if is_new_vote:
            nr_dq = _vote_new_per_ip_report.get(nr_key)
            if nr_dq is not None:
                _prune_window(nr_dq, now, 3600)
                if not nr_dq:
                    del _vote_new_per_ip_report[nr_key]
                    nr_dq = None
            if nr_dq is not None and len(nr_dq) >= 3:
                return False

        if dq is None:
            dq = deque()
            _vote_per_ip[ip] = dq
        dq.append(now)

        if is_new_vote:
            if nr_dq is None:
                nr_dq = deque()
                _vote_new_per_ip_report[nr_key] = nr_dq
            nr_dq.append(now)
        return True


def normalize_comment(text):
    """Normalisasi komentar untuk deteksi duplikat (huruf kecil, tanpa tanda baca,
    karakter berulang >2 diringkas)."""
    lowered = re.sub(r"[^a-z0-9\s]", " ", (text or "").lower())
    collapsed = " ".join(lowered.split())
    return re.sub(r"(.)\1{2,}", r"\1\1", collapsed)


def _contains_ad_or_link(text, field_label="Teks"):
    if _URL_RE.search(text) or _DOMAIN_RE.search(text):
        return f"{field_label} tidak boleh berisi tautan atau domain."
    compact_digits = re.sub(r"(?<=\d)[\s.\-()]+(?=\d)", "", text)
    if _PHONE_RE.search(compact_digits):
        return f"{field_label} tidak boleh berisi nomor HP/WA atau deretan angka panjang."
    lowered = text.lower()
    if _SPAM_WORD_RE.search(text) or any(phrase in lowered for phrase in _SPAM_PHRASES):
        return f"{field_label} terdeteksi mengandung kata promosi/iklan/judi."
    return None


def validate_comment_input(author_raw, body_raw, honeypot_raw):
    """Validasi komentar & filter anti-spam/anti-iklan. Kembalikan (author, body, body_norm, err)."""
    if sanitize_text(honeypot_raw):
        return None, None, None, "Permintaan tidak valid."

    author = sanitize_text(author_raw) or "Warga"
    body = sanitize_text(body_raw)

    if len(author) > MAX_AUTHOR_CHARS:
        return None, None, None, f"Nama maksimal {MAX_AUTHOR_CHARS} karakter."
    if len(body) < 3 or len(body) > MAX_COMMENT_CHARS:
        return None, None, None, f"Komentar harus 3–{MAX_COMMENT_CHARS} karakter."
    if re.search(r"(.)\1{7,}", body.lower()):
        return None, None, None, "Komentar tidak valid (karakter berulang berlebihan)."

    non_space = re.sub(r"\s+", "", body)
    alnum_cnt = sum(c.isalnum() for c in non_space)
    if alnum_cnt < 3 or (len(non_space) > 0 and alnum_cnt / len(non_space) < 0.3):
        return None, None, None, "Komentar terlalu banyak simbol."

    for field, lbl in ((body, "Komentar"), (author, "Nama")):
        ad_err = _contains_ad_or_link(field, lbl)
        if ad_err:
            return None, None, None, ad_err

    body_norm = normalize_comment(body)
    if len(body_norm) < 3:
        return None, None, None, "Komentar tidak valid."
    return author, body, body_norm, None


def _check_comment_rate_limit(ip):
    """Cooldown 15 dtk, maks 5/10 mnt & 15/jam per IP, maks 100/jam global."""
    now = time.time()
    with _comment_rate_lock:
        _prune_window(_comment_global, now, 3600)
        _sweep_rate_dict(_comment_per_ip, now, 3600, threshold=100)

        dq = _comment_per_ip.get(ip)
        if dq is not None:
            _prune_window(dq, now, 3600)
            if not dq:
                del _comment_per_ip[ip]
                dq = None

        if dq:
            if now - dq[-1] < 15:
                return False, "Tunggu 15 detik sebelum mengirim komentar lagi."
            recent_10m = sum(1 for ts in dq if ts > now - 600)
            if recent_10m >= 5 or len(dq) >= 15:
                return False, "Terlalu banyak komentar dari perangkat Anda, coba lagi nanti."

        if len(_comment_global) >= 100:
            return False, "Batas komentar sementara tercapai, coba lagi nanti."

        if dq is None:
            dq = deque()
            _comment_per_ip[ip] = dq
        dq.append(now)
        _comment_global.append(now)
        return True, None


def _is_rate_bucket_ok(mapping, key, limit, now, window_sec):
    dq = mapping.get(key)
    if dq is not None:
        _prune_window(dq, now, window_sec)
        if not dq:
            del mapping[key]
            return True
        if len(dq) >= limit:
            return False
    return True


def _check_login_rate_limit(ip, username=None):
    now = time.time()
    with _login_rate_lock:
        _sweep_rate_dict(_login_fail_per_ip, now, _LOGIN_WINDOW_SEC)
        _sweep_rate_dict(_login_fail_per_user, now, _LOGIN_WINDOW_SEC)
        if not _is_rate_bucket_ok(_login_fail_per_ip, ip, _LOGIN_IP_MAX_FAIL, now, _LOGIN_WINDOW_SEC):
            return False
        if username and not _is_rate_bucket_ok(
            _login_fail_per_user, username, _LOGIN_USER_MAX_FAIL, now, _LOGIN_WINDOW_SEC
        ):
            return False
        return True


def _record_login_failure(ip, username=None):
    now = time.time()
    with _login_rate_lock:
        for mapping, key in ((_login_fail_per_ip, ip), (_login_fail_per_user, username)):
            if not key:
                continue
            dq = mapping.setdefault(key, deque())
            _prune_window(dq, now, _LOGIN_WINDOW_SEC)
            dq.append(now)


def _clear_login_user_failures(username):
    if not username:
        return
    with _login_rate_lock:
        _login_fail_per_user.pop(username, None)


def _get_csrf_token():
    tok = session.get("csrf_token")
    if not tok:
        tok = secrets.token_hex(24)
        session["csrf_token"] = tok
    return tok


def _verify_same_origin():
    expected_hosts = {request.host}
    remote = _parse_valid_ip(request.remote_addr) or ""
    if remote in _TRUSTED_PROXY_ADDRS:
        xfh = request.headers.get("X-Forwarded-Host", "")
        if xfh:
            last_host = xfh.split(",")[-1].strip()
            if last_host:
                expected_hosts.add(last_host)
    origin = request.headers.get("Origin")
    if origin:
        return urlparse(origin).netloc in expected_hosts
    referer = request.headers.get("Referer")
    if referer:
        return urlparse(referer).netloc in expected_hosts
    return True


def _verify_csrf():
    if not _verify_same_origin():
        return False
    expected = session.get("csrf_token") or ""
    sent = request.headers.get("X-CSRF-Token") or request.form.get("csrf_token") or ""
    if not sent and request.is_json:
        payload = request.get_json(silent=True) or {}
        if isinstance(payload, dict):
            sent = str(payload.get("csrf_token") or "")
    return bool(expected and sent and hmac.compare_digest(expected, sent))


def _admin_pw_sig(password_hash):
    """Sidik jari HMAC dari password_hash untuk membatalkan sesi lama saat password diganti."""
    key = str(app.config["SECRET_KEY"]).encode("utf-8")
    return hmac.new(key, (password_hash or "").encode("utf-8"), "sha256").hexdigest()[:16]


def _current_admin():
    admin_id = session.get("admin_id")
    pw_sig = session.get("admin_pw_sig") or ""
    if not admin_id or not pw_sig:
        return None
    db = get_db()
    row = db.execute(
        "SELECT id, username, name, role, password_hash, is_active FROM admins WHERE id = ?",
        (admin_id,),
    ).fetchone()
    if (not row or not row["is_active"]
            or not hmac.compare_digest(_admin_pw_sig(row["password_hash"]), pw_sig)):
        session.pop("admin_id", None)
        session.pop("admin_pw_sig", None)
        return None
    return {
        "id": row["id"],
        "username": row["username"],
        "name": row["name"],
        "role": row["role"],
    }


def admin_required(superadmin_only=False):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            admin = _current_admin()
            if not admin:
                return jsonify({"error": "Silakan login sebagai admin."}), 401
            if superadmin_only and admin["role"] != "superadmin":
                return jsonify({"error": "Khusus superadmin."}), 403
            g.admin = admin
            return fn(*args, **kwargs)
        return wrapper
    return decorator


def _log_audit(db, admin_user, action, target_type, target_id=None, detail=None):
    db.execute(
        "INSERT INTO admin_audit_logs (admin_id, admin_username, action, target_type, target_id, detail, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            admin_user.get("id") if admin_user else None,
            admin_user.get("username") if admin_user else "unknown",
            action,
            target_type,
            target_id,
            detail,
            datetime.now(WITA).isoformat(timespec="seconds"),
        ),
    )


def _serialize_reports(db, rows, visitor_key=None):
    """Lengkapi list laporan dengan vote & komentar secara batch (tanpa N+1)."""
    report_ids = [r["id"] for r in rows]
    votes_map = {}
    my_votes = {}
    comments_map = {}

    if report_ids:
        placeholders = ",".join("?" for _ in report_ids)
        for vr in db.execute(
            f"SELECT report_id, "
            f"SUM(CASE WHEN vote = 1 THEN 1 ELSE 0 END) AS up_cnt, "
            f"SUM(CASE WHEN vote = -1 THEN 1 ELSE 0 END) AS down_cnt "
            f"FROM report_votes WHERE report_id IN ({placeholders}) GROUP BY report_id",
            report_ids,
        ):
            votes_map[vr["report_id"]] = (vr["up_cnt"] or 0, vr["down_cnt"] or 0)

        if visitor_key:
            for mv in db.execute(
                f"SELECT report_id, vote FROM report_votes "
                f"WHERE voter_key = ? AND report_id IN ({placeholders})",
                [visitor_key] + report_ids,
            ):
                my_votes[mv["report_id"]] = mv["vote"]

        for cr in db.execute(
            f"SELECT id, report_id, author_name, body, created_at FROM report_comments "
            f"WHERE is_hidden = 0 AND report_id IN ({placeholders}) ORDER BY id ASC",
            report_ids,
        ):
            comments_map.setdefault(cr["report_id"], []).append({
                "id": cr["id"],
                "author_name": cr["author_name"],
                "body": cr["body"],
                "created_at": cr["created_at"],
            })

    now_wita = datetime.now(WITA)
    out = []
    for r in rows:
        d = dict(r)
        rid = d["id"]
        up_cnt, down_cnt = votes_map.get(rid, (0, 0))
        cmts = comments_map.get(rid, [])
        cat = d.get("category") or "banjir"
        d["category"] = cat
        d["category_label"] = CATEGORIES.get(cat, cat)
        d["level_label"] = ALL_LEVELS.get(d["level"], d["level"])
        d["photo_url"] = ("/uploads/" + d["photo"]) if d.get("photo") else None
        point = POINTS_BY_ID.get(d.get("point_id") or "")
        d["point_name"] = point["name"] if point else "Lokasi lain"
        d["up_count"] = up_cnt
        d["down_count"] = down_cnt
        d["my_vote"] = my_votes.get(rid, 0)
        d["comments"] = cmts
        d["comments_count"] = len(cmts)

        age_hours = 0.0
        try:
            cdt = datetime.fromisoformat(d["created_at"])
            if cdt.tzinfo is None:
                cdt = cdt.replace(tzinfo=WITA)
            age_hours = max(0.0, (now_wita - cdt).total_seconds() / 3600.0)
        except (TypeError, ValueError):
            pass
        stale_hours = STALE_HOURS_BY_CATEGORY.get(cat, 24)
        d["age_hours"] = round(age_hours, 1)
        d["stale_threshold_hours"] = stale_hours
        d["is_stale"] = (d["status"] == "belum terverifikasi" and age_hours >= stale_hours)
        d["is_old_active"] = (d["status"] == "terverifikasi" and age_hours >= stale_hours * 2)
        out.append(d)
    return out


# ---------------------------------------------------------------------------
# Cache headers & Gzip compression
# ---------------------------------------------------------------------------
_COMPRESSIBLE_MIMETYPES = {
    "text/html",
    "application/json",
    "text/css",
    "application/javascript",
    "text/javascript",
    "image/svg+xml",
}


_CSP_POLICY = (
    "default-src 'self'; "
    "img-src 'self' data: blob: https://tile.openstreetmap.org; "
    "script-src 'self' 'unsafe-inline'; "
    "style-src 'self' 'unsafe-inline'; "
    "connect-src 'self'; "
    "object-src 'none'; "
    "base-uri 'self'; "
    "form-action 'self'; "
    "frame-ancestors 'none'"
)


_UPLOAD_CSP_POLICY = (
    "default-src 'none'; "
    "img-src 'self'; "
    "style-src 'unsafe-inline'; "
    "frame-ancestors 'none'"
)


@app.after_request
def add_headers_and_compress(response):
    path = request.path
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    if path == "/admin" or path.startswith("/api/admin/"):
        response.headers.setdefault("Referrer-Policy", "same-origin")
    else:
        response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault("Permissions-Policy", "geolocation=(self), camera=(), microphone=()")

    if path.startswith("/uploads/"):
        response.headers["Content-Security-Policy"] = _UPLOAD_CSP_POLICY
    else:
        response.headers.setdefault("Content-Security-Policy", _CSP_POLICY)

    is_https = _is_https_request()
    if is_https:
        response.headers.setdefault("Strict-Transport-Security", "max-age=31536000")
        raw_cookies = response.headers.getlist("Set-Cookie")
        if raw_cookies:
            updated_cookies = [
                c if "secure" in c.lower() else f"{c}; Secure"
                for c in raw_cookies
            ]
            response.headers.setlist("Set-Cookie", updated_cookies)

    if path in ("/", "/admin", "/api/csrf") or path.startswith("/api/admin/"):
        response.headers["Cache-Control"] = "no-store, private"

    if response.status_code == 200:
        if path.startswith("/uploads/"):
            response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
        elif path == "/favicon.ico" or path == "/static/favicon.svg" or path.startswith("/static/vendor/"):
            response.headers["Cache-Control"] = "public, max-age=2592000"
        elif path == "/api/points":
            response.headers["Cache-Control"] = "public, max-age=3600"
        elif path in ("/api/forecast", "/api/laporan"):
            response.headers["Cache-Control"] = "no-cache"

        accept_enc = request.headers.get("Accept-Encoding", "").lower()
        if ("gzip" in accept_enc
                and "Content-Encoding" not in response.headers
                and response.mimetype in _COMPRESSIBLE_MIMETYPES):
            response.direct_passthrough = False
            raw = response.get_data()
            if len(raw) >= 512:
                compressed = gzip.compress(raw, compresslevel=5)
                if len(compressed) < len(raw):
                    response.set_data(compressed)
                    response.headers["Content-Encoding"] = "gzip"
                    response.headers["Content-Length"] = str(len(compressed))
                    response.vary.add("Accept-Encoding")
                    response.headers.pop("ETag", None)
    return response


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    og = {
        "title": "Siaga Banjir Sinjai — Peta Risiko Banjir & Longsor",
        "description": "Peta risiko banjir & wilayah rawan longsor Kabupaten Sinjai — prakiraan BMKG dan laporan warga.",
    }
    laporan_raw = (request.args.get("laporan") or "").strip()
    if laporan_raw.isdigit():
        db = get_db()
        rep = db.execute(
            "SELECT id, category, point_id, level, status, note FROM reports "
            "WHERE id = ? AND status != 'ditolak'",
            (int(laporan_raw),),
        ).fetchone()
        if rep:
            cat = rep["category"] or "banjir"
            cat_label = CATEGORIES.get(cat, cat)
            point = POINTS_BY_ID.get(rep["point_id"] or "")
            point_name = point["name"] if point else "Lokasi lain"
            level_label = ALL_LEVELS.get(rep["level"], rep["level"])
            og["title"] = f"[{cat_label}] {point_name} — Siaga Banjir Sinjai"
            desc = f"Kondisi: {level_label} · Status: {rep['status']}"
            if rep["note"]:
                snippet = " ".join(rep["note"].split())[:120]
                desc += f" — {snippet}"
            desc += " — Bantu konfirmasi Benar/Salah di lokasi."
            og["description"] = desc

    return render_template(
        "index.html",
        points=POINTS,
        timeline=TIMELINE,
        rivers=RIVERS,
        levels=LEVELS,
        categories=CATEGORIES,
        category_levels=CATEGORY_LEVELS,
        sinjai_bbox=SINJAI_BBOX,
        risk_rule=RISK_RULE,
        csrf_token=_get_csrf_token(),
        og=og,
    )


@app.route("/favicon.ico")
def favicon():
    return send_from_directory(
        os.path.join(BASE_DIR, "static"),
        "favicon.svg",
        mimetype="image/svg+xml",
    )


@app.route("/api/csrf")
def api_csrf():
    return jsonify({"csrf_token": _get_csrf_token()})


@app.route("/health")
def health():
    return jsonify({"status": "ok"})


@app.route("/api/points")
def api_points():
    return jsonify(POINTS)


@app.route("/api/forecast")
def api_forecast():
    global _last_force_refresh
    force = request.args.get("refresh") == "1"
    if force:
        # Refresh paksa paling cepat 5 menit sekali; kalau belum, sajikan cache.
        now = time.monotonic()
        with _refresh_lock:
            if (_last_force_refresh is not None
                    and now - _last_force_refresh < REFRESH_MIN_SECONDS):
                force = False
            else:
                _last_force_refresh = now
    items, refreshing = _get_forecasts_with_status(force_refresh=force)
    return jsonify({
        "source": "BMKG api.bmkg.go.id/publik/prakiraan-cuaca",
        "cache_minutes": BMKG_CACHE_MINUTES,
        "risk_rule": RISK_RULE,
        "generated_at_wita": datetime.now(WITA).strftime("%d %b %Y %H:%M WITA"),
        "refreshing": refreshing,
        "items": items,
    })


@app.route("/api/laporan")
def api_laporan():
    db = get_db()
    rows = db.execute(
        "SELECT * FROM reports WHERE status != 'ditolak' ORDER BY id DESC LIMIT 50"
    ).fetchall()
    return jsonify(_serialize_reports(db, rows, visitor_key=_get_visitor_id()))


@app.route("/api/laporan/<int:report_id>/vote", methods=["POST"])
def api_laporan_vote(report_id):
    if not _verify_csrf():
        return jsonify({"error": "Sesi halaman tidak valid, muat ulang halaman lalu coba lagi."}), 403
    data = request.get_json(silent=True) or {}
    try:
        vote = int(data.get("vote"))
    except (TypeError, ValueError):
        return jsonify({"error": "Pilihan vote tidak valid."}), 400
    if vote not in (1, -1):
        return jsonify({"error": "Pilihan vote harus 1 atau -1."}), 400

    db = get_db()
    rep = db.execute(
        "SELECT id FROM reports WHERE id = ? AND status != 'ditolak'",
        (report_id,),
    ).fetchone()
    if not rep:
        return jsonify({"error": "Laporan tidak ditemukan."}), 404

    vid = _get_visitor_id()
    created_vid = False
    if not vid:
        vid = uuid.uuid4().hex
        created_vid = True

    existing = db.execute(
        "SELECT id, vote FROM report_votes WHERE report_id = ? AND voter_key = ?",
        (report_id, vid),
    ).fetchone()

    client_ip = get_client_ip()
    if not _check_vote_rate_limit(client_ip, report_id, is_new_vote=(existing is None)):
        return jsonify({"error": "Terlalu banyak voting, coba lagi nanti."}), 429

    now_str = datetime.now(WITA).isoformat(timespec="seconds")
    if existing is None:
        try:
            db.execute(
                "INSERT INTO report_votes (report_id, voter_key, vote, created_at) VALUES (?, ?, ?, ?)",
                (report_id, vid, vote, now_str),
            )
            my_vote = vote
        except sqlite3.IntegrityError:
            db.execute(
                "UPDATE report_votes SET vote = ?, created_at = ? WHERE report_id = ? AND voter_key = ?",
                (vote, now_str, report_id, vid),
            )
            my_vote = vote
    elif existing["vote"] == vote:
        db.execute("DELETE FROM report_votes WHERE id = ?", (existing["id"],))
        my_vote = 0
    else:
        db.execute(
            "UPDATE report_votes SET vote = ?, created_at = ? WHERE id = ?",
            (vote, now_str, existing["id"]),
        )
        my_vote = vote
    db.commit()

    agg = db.execute(
        "SELECT SUM(CASE WHEN vote = 1 THEN 1 ELSE 0 END) AS up_cnt, "
        "SUM(CASE WHEN vote = -1 THEN 1 ELSE 0 END) AS down_cnt "
        "FROM report_votes WHERE report_id = ?",
        (report_id,),
    ).fetchone()

    resp = jsonify({
        "ok": True,
        "report_id": report_id,
        "up_count": agg["up_cnt"] or 0,
        "down_count": agg["down_cnt"] or 0,
        "my_vote": my_vote,
    })
    if created_vid:
        resp.set_cookie(
            "sb_vid",
            vid,
            max_age=31536000,
            httponly=True,
            samesite="Lax",
            secure=_is_https_request(),
        )
    return resp


@app.route("/api/laporan/<int:report_id>/komentar", methods=["POST"])
def api_laporan_comment(report_id):
    if not request.is_json:
        return jsonify({"error": "Format permintaan harus JSON."}), 400
    if not _verify_csrf():
        return jsonify({"error": "Sesi halaman tidak valid, muat ulang halaman lalu coba lagi."}), 403

    db = get_db()
    rep = db.execute(
        "SELECT id FROM reports WHERE id = ? AND status != 'ditolak'",
        (report_id,),
    ).fetchone()
    if not rep:
        return jsonify({"error": "Laporan tidak ditemukan."}), 404

    cmt_total = db.execute(
        "SELECT COUNT(*) FROM report_comments WHERE report_id = ? AND is_hidden = 0",
        (report_id,),
    ).fetchone()[0]
    if cmt_total >= MAX_COMMENTS_PER_REPORT:
        return jsonify({"error": "Komentar pada laporan ini sudah mencapai batas maksimal."}), 400

    payload = request.get_json(silent=True) or {}
    author_raw = (payload.get("author_name") or "") if payload else ""
    body_raw = (payload.get("body") or "") if payload else ""
    honeypot_raw = (payload.get("website") or "") if payload else ""

    author, body, body_norm, err = validate_comment_input(author_raw, body_raw, honeypot_raw)
    if err:
        return jsonify({"error": err}), 400

    client_ip = get_client_ip()
    allowed, rate_err = _check_comment_rate_limit(client_ip)
    if not allowed:
        return jsonify({"error": rate_err}), 429

    now_dt = datetime.now(WITA)
    cutoff_24h = (now_dt - timedelta(hours=24)).isoformat(timespec="seconds")
    cutoff_1h = (now_dt - timedelta(hours=1)).isoformat(timespec="seconds")

    dup_report = db.execute(
        "SELECT 1 FROM report_comments "
        "WHERE report_id = ? AND body_norm = ? AND is_hidden = 0 AND created_at >= ? LIMIT 1",
        (report_id, body_norm, cutoff_24h),
    ).fetchone()
    if dup_report:
        return jsonify({"error": "Komentar serupa sudah pernah dikirim di laporan ini."}), 409

    dup_ip = db.execute(
        "SELECT 1 FROM report_comments "
        "WHERE client_ip = ? AND body_norm = ? AND is_hidden = 0 AND created_at >= ? LIMIT 1",
        (client_ip, body_norm, cutoff_1h),
    ).fetchone()
    if dup_ip:
        return jsonify({"error": "Anda baru saja mengirim komentar yang sama."}), 409

    created_str = now_dt.isoformat(timespec="seconds")
    cur = db.execute(
        "INSERT INTO report_comments (report_id, author_name, body, body_norm, client_ip, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        (report_id, author, body, body_norm, client_ip, created_str),
    )
    db.commit()
    return jsonify({
        "ok": True,
        "comment": {
            "id": cur.lastrowid,
            "author_name": author,
            "body": body,
            "created_at": created_str,
        },
    }), 201


# ---------------------------------------------------------------------------
# Routes Admin
# ---------------------------------------------------------------------------
@app.route("/admin")
def admin_page():
    admin = _current_admin()
    return render_template(
        "admin.html",
        admin=admin,
        csrf_token=_get_csrf_token(),
        statuses=sorted(REPORT_STATUSES),
        categories=CATEGORIES,
    )


@app.route("/api/admin/login", methods=["POST"])
def api_admin_login():
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid, muat ulang halaman."}), 403

    payload = request.get_json(silent=True) or {}
    username = sanitize_text(payload.get("username") or "").lower()
    password = payload.get("password") or ""
    if not isinstance(password, str) or not username or not password:
        return jsonify({"error": "Username dan password wajib diisi."}), 400
    if len(password) > MAX_PASSWORD_CHARS or len(username) > 64:
        return jsonify({"error": "Username atau password tidak valid."}), 400

    client_ip = get_client_ip()
    if not _check_login_rate_limit(client_ip, username):
        return jsonify({"error": "Terlalu banyak percobaan login gagal, coba lagi 15 menit lagi."}), 429

    db = get_db()
    row = db.execute(
        "SELECT id, username, name, role, password_hash, is_active FROM admins WHERE username = ?",
        (username,),
    ).fetchone()
    target_hash = row["password_hash"] if row else _DUMMY_PASSWORD_HASH
    pw_ok = check_password_hash(target_hash, password)
    if not row or not row["is_active"] or not pw_ok:
        _record_login_failure(client_ip, username)
        app.logger.warning("Login admin gagal untuk '%s' dari %s", username, client_ip)
        _log_audit(
            db,
            {"id": row["id"] if row else None, "username": username[:32]},
            "login_failed",
            "admin",
            row["id"] if row else None,
            f"ip={client_ip}",
        )
        db.commit()
        return jsonify({"error": "Username atau password salah."}), 401

    _clear_login_user_failures(username)
    session.clear()
    session.permanent = True
    session["admin_id"] = row["id"]
    session["admin_pw_sig"] = _admin_pw_sig(row["password_hash"])
    session["csrf_token"] = secrets.token_hex(24)
    _log_audit(db, dict(row), "login", "admin", row["id"], f"ip={client_ip}")
    db.commit()
    return jsonify({
        "ok": True,
        "csrf_token": session["csrf_token"],
        "admin": {
            "id": row["id"],
            "username": row["username"],
            "name": row["name"],
            "role": row["role"],
        },
    })


@app.route("/api/admin/logout", methods=["POST"])
def api_admin_logout():
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid."}), 403
    session.pop("admin_id", None)
    session.pop("admin_pw_sig", None)
    session["csrf_token"] = secrets.token_hex(24)
    return jsonify({"ok": True, "csrf_token": session["csrf_token"]})


def _query_filtered_reports(db, status_filter, category_filter, limit=100):
    where_clauses = []
    params = []
    if status_filter != "all" and status_filter in REPORT_STATUSES:
        where_clauses.append("status = ?")
        params.append(status_filter)
    if category_filter != "all" and category_filter in CATEGORIES:
        where_clauses.append("category = ?")
        params.append(category_filter)

    where_sql = (" WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
    params.append(limit)
    rows = db.execute(
        f"SELECT * FROM reports{where_sql} ORDER BY id DESC LIMIT ?",
        params,
    ).fetchall()
    return _serialize_reports(db, rows, visitor_key=None)


def _csv_safe(val):
    """Lindungi sel teks dari CSV formula injection tanpa mengubah angka koordinat."""
    if val is None:
        return ""
    s = sanitize_text(str(val), allow_newlines=False)
    if not s:
        return ""
    triggers = ("=", "+", "-", "@", "|", "\t", "\r", "\n")
    if s[0] in triggers or s.lstrip()[0] in triggers:
        return "'" + s
    return s


@app.route("/api/admin/reports")
@admin_required()
def api_admin_reports():
    status_filter = (request.args.get("status") or "all").strip()
    category_filter = (request.args.get("category") or "all").strip()
    db = get_db()

    counts = {s: 0 for s in REPORT_STATUSES}
    total = 0
    if category_filter != "all" and category_filter in CATEGORIES:
        count_rows = db.execute(
            "SELECT status, COUNT(*) AS cnt FROM reports WHERE category = ? GROUP BY status",
            (category_filter,),
        )
    else:
        count_rows = db.execute("SELECT status, COUNT(*) AS cnt FROM reports GROUP BY status")
    for row in count_rows:
        cnt = row["cnt"] or 0
        total += cnt
        if row["status"] in counts:
            counts[row["status"]] = cnt
    counts["all"] = total

    return jsonify({
        "counts": counts,
        "reports": _query_filtered_reports(db, status_filter, category_filter, limit=100),
    })


@app.route("/api/admin/reports.csv")
@admin_required()
def api_admin_reports_csv():
    status_filter = (request.args.get("status") or "all").strip()
    category_filter = (request.args.get("category") or "all").strip()
    db = get_db()
    reports = _query_filtered_reports(db, status_filter, category_filter, limit=1000)

    buf = io.StringIO()
    buf.write("\ufeff")  # UTF-8 BOM agar Excel langsung membaca karakter UTF-8 dengan benar
    writer = csv.writer(buf)
    writer.writerow([
        "id", "waktu_wita", "jenis_kejadian", "lokasi", "kondisi", "status",
        "lat", "lon", "benar", "salah", "jumlah_komentar", "keterangan",
        "diverifikasi_oleh", "waktu_verifikasi", "catatan_petugas", "tautan_peta",
    ])
    for r in reports:
        writer.writerow([
            r["id"],
            _csv_safe(r["created_at"]),
            _csv_safe(r["category_label"]),
            _csv_safe(r["point_name"]),
            _csv_safe(r["level_label"]),
            _csv_safe(r["status"]),
            r["lat"],
            r["lon"],
            r["up_count"],
            r["down_count"],
            r["comments_count"],
            _csv_safe(r.get("note")),
            _csv_safe(r.get("verified_by")),
            _csv_safe(r.get("verified_at")),
            _csv_safe(r.get("verify_note")),
            f"https://www.google.com/maps?q={r['lat']},{r['lon']}",
        ])

    _log_audit(
        db, g.admin, "export_csv", "reports", None,
        f"status={status_filter} category={category_filter} rows={len(reports)}",
    )
    db.commit()

    fname = f"siaga-banjir-laporan-{datetime.now(WITA).strftime('%Y%m%d-%H%M')}.csv"
    return Response(
        buf.getvalue(),
        mimetype="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.route("/api/admin/reports/<int:report_id>/status", methods=["POST"])
@admin_required()
def api_admin_report_status(report_id):
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid."}), 403
    payload = request.get_json(silent=True) or {}
    new_status = (payload.get("status") or "").strip()
    verify_note = sanitize_text(payload.get("verify_note") or "")

    if new_status not in REPORT_STATUSES:
        return jsonify({"error": "Status tidak valid."}), 400
    if len(verify_note) > MAX_VERIFY_NOTE_CHARS:
        return jsonify({"error": f"Catatan maksimal {MAX_VERIFY_NOTE_CHARS} karakter."}), 400

    db = get_db()
    rep = db.execute("SELECT id FROM reports WHERE id = ?", (report_id,)).fetchone()
    if not rep:
        return jsonify({"error": "Laporan tidak ditemukan."}), 404

    now_str = datetime.now(WITA).isoformat(timespec="seconds")
    db.execute(
        "UPDATE reports SET status = ?, verified_by = ?, verified_at = ?, verify_note = ? WHERE id = ?",
        (new_status, g.admin["name"], now_str, verify_note or None, report_id),
    )
    _log_audit(
        db,
        g.admin,
        f"set_status:{new_status}",
        "report",
        report_id,
        verify_note or None,
    )
    db.commit()
    return jsonify({
        "ok": True,
        "id": report_id,
        "status": new_status,
        "verified_by": g.admin["name"],
        "verified_at": now_str,
        "verify_note": verify_note or None,
    })


@app.route("/api/admin/reports/<int:report_id>", methods=["DELETE"])
@admin_required()
def api_admin_report_delete(report_id):
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid."}), 403

    db = get_db()
    rep = db.execute("SELECT id, photo, point_id FROM reports WHERE id = ?", (report_id,)).fetchone()
    if not rep:
        return jsonify({"error": "Laporan tidak ditemukan."}), 404

    photo_name = rep["photo"]
    db.execute("DELETE FROM reports WHERE id = ?", (report_id,))
    _log_audit(db, g.admin, "delete_report", "report", report_id, rep["point_id"])
    db.commit()

    if photo_name and _PHOTO_RE.match(photo_name):
        try:
            os.remove(os.path.join(UPLOAD_DIR, photo_name))
        except OSError:
            pass
    return jsonify({"ok": True})


@app.route("/api/admin/comments/<int:comment_id>", methods=["DELETE"])
@admin_required()
def api_admin_comment_delete(comment_id):
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid."}), 403

    db = get_db()
    row = db.execute(
        "SELECT id, report_id, author_name FROM report_comments WHERE id = ?",
        (comment_id,),
    ).fetchone()
    if not row:
        return jsonify({"error": "Komentar tidak ditemukan."}), 404

    db.execute("DELETE FROM report_comments WHERE id = ?", (comment_id,))
    _log_audit(
        db,
        g.admin,
        "delete_comment",
        "comment",
        comment_id,
        f"report={row['report_id']} author={row['author_name']}",
    )
    db.commit()
    return jsonify({"ok": True})


@app.route("/api/admin/change-password", methods=["POST"])
@admin_required()
def api_admin_change_password():
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid."}), 403
    payload = request.get_json(silent=True) or {}
    current_pw = payload.get("current_password") or ""
    new_pw = payload.get("new_password") or ""
    if (not isinstance(current_pw, str) or not isinstance(new_pw, str)
            or len(current_pw) > MAX_PASSWORD_CHARS
            or len(new_pw) < 8 or len(new_pw) > MAX_PASSWORD_CHARS):
        return jsonify({"error": f"Password baru harus 8–{MAX_PASSWORD_CHARS} karakter."}), 400

    db = get_db()
    row = db.execute("SELECT password_hash FROM admins WHERE id = ?", (g.admin["id"],)).fetchone()
    if not row or not check_password_hash(row["password_hash"], current_pw):
        return jsonify({"error": "Password lama tidak sesuai."}), 400

    new_hash = generate_password_hash(new_pw)
    db.execute(
        "UPDATE admins SET password_hash = ? WHERE id = ?",
        (new_hash, g.admin["id"]),
    )
    session["admin_pw_sig"] = _admin_pw_sig(new_hash)
    _log_audit(db, g.admin, "change_password", "admin", g.admin["id"])
    db.commit()
    return jsonify({"ok": True})


@app.route("/api/admin/users")
@admin_required(superadmin_only=True)
def api_admin_users_list():
    db = get_db()
    rows = db.execute(
        "SELECT id, username, name, role, is_active, created_at FROM admins ORDER BY id ASC"
    ).fetchall()
    return jsonify([dict(r) for r in rows])


@app.route("/api/admin/users", methods=["POST"])
@admin_required(superadmin_only=True)
def api_admin_users_create():
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid."}), 403
    payload = request.get_json(silent=True) or {}
    username = sanitize_text(payload.get("username") or "").lower()
    name = sanitize_text(payload.get("name") or "")
    role = (payload.get("role") or "verifikator").strip()
    password = payload.get("password") or ""

    if not re.match(r"^[a-z0-9_]{3,32}$", username):
        return jsonify({"error": "Username harus 3–32 karakter (huruf kecil, angka, _)."}), 400
    if len(name) < 2 or len(name) > 60:
        return jsonify({"error": "Nama harus 2–60 karakter."}), 400
    if role not in ADMIN_ROLES:
        return jsonify({"error": "Peran tidak valid."}), 400
    if not isinstance(password, str) or len(password) < 8 or len(password) > MAX_PASSWORD_CHARS:
        return jsonify({"error": f"Password harus 8–{MAX_PASSWORD_CHARS} karakter."}), 400

    db = get_db()
    try:
        cur = db.execute(
            "INSERT INTO admins (username, name, role, password_hash, is_active, created_at)"
            " VALUES (?, ?, ?, ?, 1, ?)",
            (username, name, role, generate_password_hash(password),
             datetime.now(WITA).isoformat(timespec="seconds")),
        )
        _log_audit(db, g.admin, "create_admin", "admin", cur.lastrowid, f"{username} ({role})")
        db.commit()
    except sqlite3.IntegrityError:
        return jsonify({"error": "Username sudah digunakan."}), 409
    return jsonify({"ok": True, "id": cur.lastrowid}), 201


@app.route("/api/admin/users/<int:admin_id>/toggle", methods=["POST"])
@admin_required(superadmin_only=True)
def api_admin_users_toggle(admin_id):
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid."}), 403
    if admin_id == g.admin["id"]:
        return jsonify({"error": "Tidak dapat menonaktifkan akun sendiri."}), 400

    db = get_db()
    row = db.execute("SELECT id, username, is_active FROM admins WHERE id = ?", (admin_id,)).fetchone()
    if not row:
        return jsonify({"error": "Admin tidak ditemukan."}), 404

    new_active = 0 if row["is_active"] else 1
    db.execute("UPDATE admins SET is_active = ? WHERE id = ?", (new_active, admin_id))
    _log_audit(db, g.admin, f"toggle_active:{new_active}", "admin", admin_id, row["username"])
    db.commit()
    return jsonify({"ok": True, "is_active": new_active})


@app.route("/api/admin/users/<int:admin_id>/reset-password", methods=["POST"])
@admin_required(superadmin_only=True)
def api_admin_users_reset_pw(admin_id):
    if not _verify_csrf():
        return jsonify({"error": "Token sesi tidak valid."}), 403
    payload = request.get_json(silent=True) or {}
    new_pw = payload.get("password") or ""
    if not isinstance(new_pw, str) or len(new_pw) < 8 or len(new_pw) > MAX_PASSWORD_CHARS:
        return jsonify({"error": f"Password baru harus 8–{MAX_PASSWORD_CHARS} karakter."}), 400

    db = get_db()
    row = db.execute("SELECT id, username FROM admins WHERE id = ?", (admin_id,)).fetchone()
    if not row:
        return jsonify({"error": "Admin tidak ditemukan."}), 404

    db.execute(
        "UPDATE admins SET password_hash = ? WHERE id = ?",
        (generate_password_hash(new_pw), admin_id),
    )
    _log_audit(db, g.admin, "reset_password", "admin", admin_id, row["username"])
    db.commit()
    return jsonify({"ok": True})


_PHOTO_RE = re.compile(r"^[0-9a-f]{32}\.(jpg|jpeg|png|webp)$")


@app.route("/uploads/<filename>")
def serve_upload(filename):
    if not _PHOTO_RE.match(filename):
        return jsonify({"error": "tidak ditemukan"}), 404
    return send_from_directory(UPLOAD_DIR, filename)


@app.route("/api/laporan", methods=["POST"])
def api_laporan_create():
    if not _verify_csrf():
        return jsonify({"error": "Sesi halaman tidak valid, muat ulang halaman lalu coba lagi."}), 403
    client_ip = get_client_ip()
    if not peek_report_rate_limit(client_ip):
        return jsonify({"error": "Terlalu banyak laporan, coba lagi nanti."}), 429

    app.logger.info("laporan dari %s (remote=%s xff=%s)", client_ip,
                    request.remote_addr, request.headers.get("X-Forwarded-For", "-"))

    if sanitize_text(request.form.get("website") or ""):
        return jsonify({"error": "Permintaan tidak valid."}), 400

    category = (request.form.get("category") or "banjir").strip()
    point_id = (request.form.get("point_id") or "").strip()
    level = (request.form.get("level") or "").strip()
    note = sanitize_text(request.form.get("note") or "", allow_newlines=True)
    lat_raw = (request.form.get("lat") or "").strip()
    lon_raw = (request.form.get("lon") or "").strip()

    if category not in CATEGORIES:
        return jsonify({"error": "Jenis laporan tidak valid."}), 400
    if level not in CATEGORY_LEVELS[category]:
        return jsonify({"error": "Kondisi / tingkat kejadian tidak valid."}), 400
    if len(note) > MAX_NOTE_CHARS:
        return jsonify({"error": "Keterangan maksimal 500 karakter."}), 400
    if note:
        if re.search(r"(.)\1{9,}", note.lower()):
            return jsonify({"error": "Keterangan tidak valid (karakter berulang berlebihan)."}), 400
        note_spam_err = _contains_ad_or_link(note, "Keterangan")
        if note_spam_err:
            return jsonify({"error": note_spam_err}), 400

    if point_id and point_id != "custom":
        point = POINTS_BY_ID.get(point_id)
        if not point:
            return jsonify({"error": "Titik tidak dikenal."}), 400
        lat, lon = point["lat"], point["lon"]
    else:
        # Lokasi custom: wajib tandai di peta, harus di dalam wilayah Sinjai.
        try:
            lat = round(float(lat_raw), 6)
            lon = round(float(lon_raw), 6)
        except (TypeError, ValueError):
            return jsonify({"error": "Tandai lokasi di peta terlebih dahulu."}), 400
        if not (SINJAI_BBOX["lat_min"] <= lat <= SINJAI_BBOX["lat_max"]
                and SINJAI_BBOX["lon_min"] <= lon <= SINJAI_BBOX["lon_max"]):
            return jsonify({"error": "Lokasi di luar wilayah Kabupaten Sinjai."}), 400
        point_id = "custom"

    photo_data = None
    photo_ext = None
    photo = request.files.get("photo")
    if photo and photo.filename:
        photo_ext = photo.filename.rsplit(".", 1)[-1].lower() if "." in photo.filename else ""
        if photo_ext not in ALLOWED_PHOTO_EXT:
            return jsonify({"error": "Foto harus berformat JPG, PNG, atau WebP."}), 400
        photo_data = photo.read()
        if not photo_data:
            return jsonify({"error": "File foto kosong."}), 400
        ok_sec, processed_data, final_ext, sec_err, sec_reason = validate_and_process_photo(
            photo_data, photo_ext
        )
        if not ok_sec:
            app.logger.warning(
                "Upload foto mencurigakan ditolak dari %s (reason=%s, ext=%s, bytes=%d)",
                client_ip, sec_reason, photo_ext, len(photo_data),
            )
            return jsonify({"error": sec_err}), 400
        photo_data = processed_data
        photo_ext = final_ext

    # Potong kuota rate limit hanya setelah semua validasi & pemrosesan foto lolos.
    if not consume_report_rate_limit(client_ip):
        return jsonify({"error": "Terlalu banyak laporan, coba lagi nanti."}), 429

    photo_name = None
    if photo_data is not None:
        with _upload_lock:
            if uploads_total_bytes() + len(photo_data) > UPLOAD_QUOTA_BYTES:
                return jsonify({"error": "Kuota foto penuh, silakan kirim laporan tanpa foto."}), 413
            photo_name = uuid.uuid4().hex + "." + photo_ext
            with open(os.path.join(UPLOAD_DIR, photo_name), "wb") as fh:
                fh.write(photo_data)

    db = get_db()
    try:
        cur = db.execute(
            "INSERT INTO reports (category, point_id, lat, lon, level, note, photo, status, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, 'belum terverifikasi', ?)",
            (category, point_id, lat, lon, level, note or None, photo_name,
             datetime.now(WITA).isoformat(timespec="seconds")))
        db.commit()
    except Exception:
        if photo_name:
            try:
                os.remove(os.path.join(UPLOAD_DIR, photo_name))
            except OSError:
                pass
        raise
    return jsonify({"ok": True, "id": cur.lastrowid}), 201


init_db()

if __name__ == "__main__":
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "8005"))
    app.run(host=host, port=port, threaded=True)
