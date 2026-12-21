# Siaga Banjir Sinjai

Aplikasi web peringatan dini banjir dan pemantauan bencana hidrometeorologi Kabupaten Sinjai berbasis Flask dan SQLite. Aplikasi ini menggabungkan peta titik prioritas, prakiraan cuaca BMKG per wilayah, pelaporan warga dari lapangan, verifikasi komunitas, dan panel moderasi admin yang responsif di ponsel maupun desktop.

## Daftar Isi

- [Fitur Utama](#fitur-utama)
- [Cakupan Data dan Aturan Risiko](#cakupan-data-dan-aturan-risiko)
- [Arsitektur dan Keamanan](#arsitektur-dan-keamanan)
- [Struktur Direktori](#struktur-direktori)
- [Instalasi Lokal](#instalasi-lokal)
- [Pengelolaan Akun Admin](#pengelolaan-akun-admin)
- [Deployment Produksi](#deployment-produksi)
- [Pencadangan Data](#pencadangan-data)
- [Kredit dan Kontak](#kredit-dan-kontak)

## Fitur Utama

1. **Prakiraan Cuaca BMKG (Cache dan Background Refresh)**
   - Menarik prakiraan cuaca 3-jaman (curah hujan, suhu, kelembaban, kecepatan dan arah angin, serta tutupan awan) dari `api.bmkg.go.id` untuk 11 titik wilayah resmi (`adm4`) di Kabupaten Sinjai: 5 kelurahan rawan banjir dan 6 kecamatan dataran tinggi rawan longsor.
   - Menggunakan pola *stale-while-revalidate* dengan cache SQLite 45 menit dan cache memori *in-process* agar halaman tetap cepat dimuat tanpa menunggu panggilan API eksternal.

2. **Peta Interaktif 13 Titik Prioritas (Leaflet Self-Hosted)**
   - Aset Leaflet 1.9.4 disimpan secara lokal di `static/vendor/leaflet/` agar tidak bergantung pada CDN pihak ketiga.
   - Menampilkan 5 kelurahan berisiko tinggi banjir, 2 ruas jalan langganan genangan, 6 wilayah kecamatan rawan longsor/banjir bandang, serta pin laporan warga secara langsung.
   - Penanda laporan dibedakan warnanya antara laporan belum terverifikasi (berdasarkan kategori kejadian) dan laporan terverifikasi.

3. **Formulir Laporan Warga Mobile-Friendly**
   - Mendukung 4 kategori kejadian: Banjir / Genangan, Pohon Tumbang, Tanah Longsor, dan Jembatan Putus / Rusak.
   - Pemilihan lokasi melalui tombol GPS perangkat (validasi batas koordinat Kabupaten Sinjai), penandaan pin geser langsung di peta, atau daftar titik prioritas.
   - Kompresi foto otomatis di browser sebelum diunggah (HTML5 Canvas JPEG) untuk menghemat kuota dan mempercepat pengiriman pada sinyal lemah.

4. **Verifikasi Komunitas, Anti-Spam, dan Berbagi Tautan**
   - Warga di sekitar lokasi dapat memberikan suara **Benar** atau **Salah** serta menambahkan komentar perkembangan terkini (misalnya informasi air mulai surut).
   - Komentar dan keterangan laporan dilengkapi filter anti-tautan/domain, anti-nomor telepon massal, deteksi kata promosi/judi, pengecekan duplikat, *honeypot*, dan pembatasan laju permintaan (*rate limit*).
   - Setiap laporan memiliki tautan permanen (`/?laporan=<id>#laporan-<id>`) beserta tombol salin tautan dan bagikan langsung ke WhatsApp.

5. **Panel Admin dan Verifikator (`/admin`)**
   - Mendukung peran `superadmin` dan `verifikator` untuk mengubah status laporan (`belum terverifikasi`, `terverifikasi`, `surut`, `ditolak`), menambahkan catatan petugas, menghapus laporan/komentar, dan melihat lokasi di Google Maps.
   - Dilengkapi notifikasi pembaruan otomatis tiap 30 detik, penanda laporan baru (`BARU`), penanda laporan lama (`> 24 jam` / `> 72 jam`), serta ekspor data ke format CSV.

6. **Navigasi Responsif (Top Navbar Desktop dan Bottom Navbar Ponsel)**
   - Tampilan dibagi ke dalam 5 tab terstruktur (**Peta**, **Cuaca**, **Lapor**, **Laporan**, **Info**) untuk memudahkan navigasi tanpa menggulir panjang.
   - Pada perangkat ponsel (`<= 639px`), bilah navigasi otomatis berpindah menjadi *bottom navbar* tetap dengan tombol **Lapor** menonjol di posisi tengah, sedangkan pada layar laptop/desktop tetap tampil sebagai menu bar di bagian atas.

## Cakupan Data dan Aturan Risiko

- **5 Kelurahan Risiko Banjir Tinggi:** Kel. Balangnipa, Kel. Biringere, Kel. Bongki, Kel. Lappa (Sinjai Utara), dan Kel. Samataring (Sinjai Timur).
- **2 Ruas Jalan Langganan Genangan:** Jl. Jenderal Sudirman dan Jl. Tondong (titik perkiraan).
- **6 Wilayah Rawan Longsor dan Banjir Bandang (Titik Wakil Kecamatan):** Sinjai Barat (Kel. Tassililu), Sinjai Tengah (Kel. Samaenre), Tellulimpoe (Kel. Mannanti), Sinjai Borong (Kel. Pasir Putih), Bulupoddo (Desa Tompobulu), dan Sinjai Selatan (Desa Aska).
- **Sungai Pemicu dan Riwayat:** Data sungai pemicu (Sungai Tangka, Anak Sungai Bontompare, Sungai Mangottong) dan catatan historis banjir Kabupaten Sinjai dirender dari server.
- **Aturan Risiko Harian BMKG:**
  - Hujan maksimum hari ini `< 1 mm`: **Rendah**
  - Hujan maksimum hari ini `1 - 20 mm`: **Sedang**
  - Hujan maksimum hari ini `> 20 mm`: **Tinggi**
  - Indikator ini dihitung dari prakiraan hujan BMKG, bukan pembacaan sensor fisik lapangan.
- **Nomor Darurat:** 113 (Damkar) dan 119 (PSC).

## Arsitektur dan Keamanan

Aplikasi dibangun ringkas dengan stack standar: **Python + Flask + Gunicorn (`gthread`) + SQLite (`WAL` mode) + Pillow**. Lapisan pengamanan yang diterapkan mencakup:

- **Perlindungan Sesi dan CSRF:** Token CSRF per sesi diverifikasi dengan `hmac.compare_digest` bersama pengecekan `Origin`/`Referer` pada seluruh endpoint perubahan data publik dan admin. Cookie sesi memakai atribut `HttpOnly`, `SameSite=Lax`, serta `Secure` + `Strict-Transport-Security` pada koneksi HTTPS.
- **Pembatalan Sesi Otomatis:** Token sesi admin terikat pada sidik jari *hash* kata sandi; pergantian atau reset kata sandi otomatis menggugurkan sesi lama di perangkat lain.
- **Anti-Brute-Force Login:** Pembatasan gagal login per IP dan per username, pembatasan panjang kata sandi, pengecekan *dummy hash* untuk mencegah enumerasi username melalui waktu respons, dan pencatatan ke `admin_audit_logs`.
- **Proxy dan IP Spoofing:** `X-Forwarded-For` hanya dipercaya saat koneksi berasal dari loopback proxy lokal (`127.0.0.1` / `::1`) dengan membaca entri paling kanan dan memvalidasinya melalui modul `ipaddress`.
- **Validasi Keamanan Foto Upload:** Verifikasi *magic bytes*, pemindaian signature polyglot/skrip HTML/PHP/SVG, pengecekan akhir chunk `IEND` PNG, batas maksimum piksel (`16 MP`) + penguncian pemrosesan gambar tunggal untuk mencegah lonjakan memori (*OOM DoS*), penolakan animasi/gambar polos sintetis, serta *re-encoding* melalui Pillow untuk menghapus seluruh metadata EXIF/GPS.
- **Sanitasi Input dan Ekspor CSV:** Pembersihan karakter kontrol Unicode/BiDi, batas ukuran payload non-upload (32 KB), filter anti-iklan/phishing pada laporan dan komentar, serta pencegahan *CSV formula injection* pada file ekspor.
- **Header Keamanan HTTP:** `Content-Security-Policy` ketat (termasuk kebijakan `default-src 'none'` khusus direktori `/uploads/`), `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: strict-origin-when-cross-origin` pada halaman publik (`same-origin` di panel admin), dan `Permissions-Policy`.

## Struktur Direktori

```text
siaga-banjir-sinjai/
├── app.py                  # Aplikasi utama Flask, API, keamanan, dan akses SQLite
├── manage_admin.py         # Utilitas CLI untuk membuat/reset/daftar akun admin
├── backup.sh               # Skrip backup harian SQLite (backup API) + folder uploads
├── requirements.txt        # Dependensi Python
├── README.md               # Dokumentasi proyek
├── static/
│   ├── favicon.svg         # Ikon aplikasi
│   └── vendor/
│       └── leaflet/        # Aset Leaflet 1.9.4 self-hosted
├── templates/
│   ├── index.html          # Antarmuka peta publik, prakiraan BMKG, dan form warga
│   └── admin.html          # Panel moderasi admin dan verifikator
├── data/                   # Dibuat saat runtime (database SQLite & secret key, diabaikan Git)
└── uploads/                # Dibuat saat runtime (foto laporan warga terkompresi, diabaikan Git)
```

## Instalasi Lokal

Prasyarat: **Python 3.10+** dan `pip`.

1. Clone repositori dan masuk ke direktori proyek:
   ```bash
   git clone https://github.com/muhammadtakdir/siaga-banjir-sinjai.git
   cd siaga-banjir-sinjai
   ```

2. Buat virtual environment dan pasang dependensi:
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

3. Buat akun admin awal sebelum membuka panel `/admin`:
   ```bash
   python3 manage_admin.py create admin "Petugas BPBD" --role superadmin
   ```

4. Jalankan server pengembangan lokal:
   ```bash
   PORT=8005 HOST=127.0.0.1 venv/bin/python app.py
   ```
   Akses peta publik di `http://127.0.0.1:8005/` dan panel admin di `http://127.0.0.1:8005/admin`.

## Pengelolaan Akun Admin

Gunakan `manage_admin.py` untuk administrasi dari terminal server:

```bash
# Tambah akun superadmin atau verifikator (password acak dibuatkan bila --password tidak diisi)
venv/bin/python manage_admin.py create namauser "Nama Petugas" --role verifikator

# Reset kata sandi admin
venv/bin/python manage_admin.py reset-password namauser

# Lihat seluruh akun terdaftar
venv/bin/python manage_admin.py list
```

Catatan: Akun tambahan dengan peran `verifikator` atau `superadmin` juga dapat dibuat dan dinonaktifkan langsung melalui tab **Akun & Keamanan** di `/admin` oleh pengguna `superadmin`.

## Deployment Produksi

Disarankan menjalankan Gunicorn terikat hanya ke `127.0.0.1:8005` di belakang reverse proxy HTTPS (seperti Nginx, Caddy, atau Tailscale Serve/Funnel):

```bash
venv/bin/gunicorn \
  --workers 1 \
  --threads 4 \
  --bind 127.0.0.1:8005 \
  --timeout 30 \
  --graceful-timeout 15 \
  --keep-alive 5 \
  app:app
```

Gunakan `--workers 1` dengan `--threads 4` agar cache prakiraan BMKG *in-memory* dan mekanisme *rate-limit* terbagi konsisten di satu proses dengan penggunaan memori yang ringan (`~50 MB` RAM). Disarankan juga mengatur `SECRET_KEY` melalui environment variable bila menjalankan deployment terkelola, atau membiarkan aplikasi membuat `data/.secret_key` otomatis dengan izin `0600`.

## Pencadangan Data

Jangan menyalin file `.sqlite` secara langsung dengan `cp` saat server aktif karena berisiko inkonsistensi WAL. Gunakan `backup.sh` yang memanfaatkan SQLite Online Backup API dan `PRAGMA integrity_check`:

```bash
chmod +x backup.sh
./backup.sh
```

Secara default, arsip `.tar.gz` beserta salinan folder `uploads/` disimpan di `~/backups/siaga-banjir/` dengan izin file ketat (`0600`) dan retensi otomatis 7 hari terakhir. Anda dapat menyesuaikannya melalui variabel lingkungan `APP_DIR` dan `BACKUP_DIR`.

## Kredit dan Kontak

Dibuat oleh **m.takdir@mail.go.id** untuk kesiapsiagaan dan antisipasi banjir di Kabupaten Sinjai.
