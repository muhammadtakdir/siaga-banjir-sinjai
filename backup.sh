#!/bin/bash
# Backup harian Siaga Banjir Sinjai — database (via SQLite backup API) + foto.
# Dijadwalkan systemd timer pukul 18:00 WITA.
# JANGAN salin mentah file sqlite yang sedang dipakai (raw cp berisiko korup).
set -euo pipefail
umask 077

APP_DIR="${APP_DIR:-$(cd "$(dirname "$0")" && pwd)}"
DB="$APP_DIR/data/siaga_banjir.sqlite"
UPLOADS="$APP_DIR/uploads"
BACKUP_DIR="${BACKUP_DIR:-$HOME/backups/siaga-banjir}"
DATE="$(TZ=Asia/Makassar date +%Y%m%d)"
ARCHIVE="siaga-banjir-$DATE.tar.gz"
LOG="$BACKUP_DIR/backup.log"

mkdir -p "$BACKUP_DIR"
chmod 700 "$BACKUP_DIR"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# 1. Salinan database yang konsisten via SQLite backup API + integrity_check.
python3 - "$DB" "$TMP/siaga_banjir.sqlite" <<'PYEOF'
import sqlite3, sys
src_path, dst_path = sys.argv[1], sys.argv[2]
src = sqlite3.connect(f"file:{src_path}?mode=ro", uri=True)
dst = sqlite3.connect(dst_path)
src.backup(dst)
src.close()
row = dst.execute("PRAGMA integrity_check").fetchone()
print("integrity_check:", row[0])
assert row[0] == "ok", "integrity_check gagal"
dst.close()
PYEOF

# 2. Foto laporan (apa adanya; file yang kebetulan sedang ditulis saat backup
#    bisa tidak lengkap — database yang jadi sumber kebenaran).
mkdir -p "$TMP/uploads"
cp -a "$UPLOADS/." "$TMP/uploads/" 2>/dev/null || true

# 3. Arsip + penanda latest (agar penyalin tidak perlu menebak nama file).
tar -czf "$BACKUP_DIR/$ARCHIVE" -C "$TMP" siaga_banjir.sqlite uploads
chmod 600 "$BACKUP_DIR/$ARCHIVE"
ln -sf "$ARCHIVE" "$BACKUP_DIR/siaga-banjir-latest.tar.gz"

# 4. Retensi lokal: 7 hari terakhir saja (pola tanggal 20YYMMDD).
find "$BACKUP_DIR" -maxdepth 1 -name 'siaga-banjir-20*.tar.gz' -mtime +6 -delete

# 5. Log.
SIZE="$(stat -c%s "$BACKUP_DIR/$ARCHIVE")"
echo "$(TZ=Asia/Makassar date '+%F %T WITA') backup OK $ARCHIVE ${SIZE} bytes" >> "$LOG"
chmod 600 "$LOG"
echo "OK $ARCHIVE ${SIZE} bytes"
