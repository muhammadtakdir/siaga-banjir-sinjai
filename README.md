# Siaga Banjir (Sinjai & Luwu Utara)

Aplikasi peringatan dini banjir, longsor, dan pelaporan warga berbasis Flask + SQLite + Capacitor Android (FCM) dengan **satu codebase terpadu** dan profil wilayah (`regions/`).

## Instance Produksi & Profil Wilayah

Pemilihan wilayah dikontrol lewat environment variable `SIAGA_REGION` (atau file `data/region.txt`):
- **`sinjai`** (`regions/sinjai.json`): 13 titik prioritas Kab. Sinjai (port default `8005`, root path `/`).
- **`luwu-utara`** (`regions/luwu_utara.json`): 13 titik prioritas Kab. Luwu Utara (port default `8008`, subpath `/luwu-utara`).

## Fitur Utama

1. **Prakiraan BMKG + Pembanding Open-Meteo & Poller Latar 24/7**
   - Prakiraan BMKG per kelurahan/kecamatan (`api.bmkg.go.id`, cache SQLite + memori 45 menit, reuse koneksi HTTPS).
   - Lapisan pembanding Open-Meteo (`api.open-meteo.com`, CC BY 4.0, cache 60 menit).
   - Background poller otomatis menyegarkan data BMKG & Open-Meteo secara berkala meski belum ada pengunjung, sehingga pemantauan kenaikan risiko berjalan 24/7.
   - Sinkronisasi otomatis di frontend mengikuti jam ponsel, perpindahan tab, dan status visibilitas layar.

2. **Analisa Cuaca AI & Asisten Tanya-Jawab**
   - Analisa cuaca otomatis di atas dashboard memakai fingerprint risiko (otomatis dibuat ulang bila tingkat risiko berubah; fallback ke kesimpulan berbasis aturan bila API AI tidak terjangkau).
   - Pengaturan API/model AI dan nomor darurat dapat diubah langsung oleh `superadmin` di `/admin` (otomatis mereset cache analisa AI saat disimpan).

3. **Notifikasi Push Terpadu (Web Push PWA + FCM APK Android)**
   - Pemicu notifikasi otomatis & manual:
     1. Kenaikan risiko hujan BMKG (Sedang/Tinggi) & lonjakan hujan lebat Open-Meteo.
     2. Laporan warga yang baru diverifikasi admin (`terverifikasi`).
     3. Laporan terverifikasi yang berubah status menjadi `surut` / tertangani.
     4. Siaran / pengumuman darurat manual dari panel admin (**Admin → Siaran & Push**).
   - Mendukung Web Push (`pywebpush` + VAPID, subpath-aware) maupun Firebase Cloud Messaging HTTP v1 API (`/api/push/fcm/register` & `/api/push/fcm/unregister`) untuk aplikasi Android Capacitor.

4. **Peta Interaktif, Laporan Warga, & Lapisan Evakuasi BPBD**
   - Leaflet self-hosted (`static/vendor/leaflet/`), laporan 4 kategori dengan kompresi & validasi foto ketat (16 MP, strip EXIF, anti-polyglot), voting komunitas `Benar`/`Salah`, komentar anti-spam, serta lapisan titik evakuasi resmi BPBD yang dikelola admin.

5. **Build APK Android via GitHub Actions**
   - Proyek Capacitor untuk Sinjai (`mobile/sinjai/`) dan Luwu Utara (`mobile/luwu-utara/`) dibangun otomatis oleh `.github/workflows/build-apk.yml`. Lihat panduan lengkap di [mobile/README.md](mobile/README.md).

## Instalasi & Menjalankan Lokal

Prasyarat: **Python 3.10+** dan `pip`.

```bash
python -m venv venv
venv/bin/pip install -r requirements.txt

# Jalankan mode Sinjai (port 8005)
SIAGA_REGION=sinjai venv/bin/python app.py

# Atau mode Luwu Utara (port 8008, subpath /luwu-utara)
SIAGA_REGION=luwu-utara venv/bin/python app.py
```

## Pengelolaan Admin & Backup

- Buat/reset akun admin: `SIAGA_REGION=sinjai venv/bin/python manage_admin.py`
- Backup harian SQLite & uploads: `./backup.sh`
- Untuk mengaktifkan notifikasi APK (FCM), letakkan file Service Account Firebase di `data/firebase-sa.json` (mode `0600`) atau atur env `FIREBASE_SERVICE_ACCOUNT_PATH`.

## Kontak

Dibuat oleh `m.takdir@mail.go.id`.
