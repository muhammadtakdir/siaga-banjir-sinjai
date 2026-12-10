#!/usr/bin/env python3
"""CLI pengelola akun admin Siaga Banjir Sinjai."""
import argparse
import re
import secrets
import sqlite3
import sys
from datetime import datetime

from werkzeug.security import generate_password_hash

import app as sb_app


def _connect():
    sb_app.init_db()
    conn = sqlite3.connect(sb_app.DB_PATH, timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


def cmd_create(args):
    username = args.username.strip().lower()
    if not re.match(r"^[a-z0-9_]{3,32}$", username):
        print("Error: username harus 3-32 karakter (huruf kecil, angka, _).", file=sys.stderr)
        return 1
    name = sb_app.sanitize_text(args.name)
    if len(name) < 2 or len(name) > 60:
        print("Error: nama harus 2-60 karakter.", file=sys.stderr)
        return 1
    if args.role not in sb_app.ADMIN_ROLES:
        print("Error: role harus superadmin atau verifikator.", file=sys.stderr)
        return 1

    generated = False
    password = args.password
    if not password:
        password = secrets.token_urlsafe(10)
        generated = True
    elif len(password) < 8 or len(password) > sb_app.MAX_PASSWORD_CHARS:
        print(f"Error: password harus 8-{sb_app.MAX_PASSWORD_CHARS} karakter.", file=sys.stderr)
        return 1

    conn = _connect()
    try:
        conn.execute(
            "INSERT INTO admins (username, name, role, password_hash, is_active, created_at)"
            " VALUES (?, ?, ?, ?, 1, ?)",
            (
                username,
                name,
                args.role,
                generate_password_hash(password),
                datetime.now(sb_app.WITA).isoformat(timespec="seconds"),
            ),
        )
        conn.commit()
    except sqlite3.IntegrityError:
        print(f"Admin '{username}' sudah ada.", file=sys.stderr)
        return 2
    finally:
        conn.close()

    print(f"Admin dibuat: username={username} role={args.role}")
    if generated:
        print(f"Password awal (simpan segera): {password}")
    return 0


def cmd_reset_password(args):
    username = args.username.strip().lower()
    generated = False
    password = args.password
    if not password:
        password = secrets.token_urlsafe(10)
        generated = True
    elif len(password) < 8 or len(password) > sb_app.MAX_PASSWORD_CHARS:
        print(f"Error: password harus 8-{sb_app.MAX_PASSWORD_CHARS} karakter.", file=sys.stderr)
        return 1

    conn = _connect()
    try:
        cur = conn.execute(
            "UPDATE admins SET password_hash = ? WHERE username = ?",
            (generate_password_hash(password), username),
        )
        conn.commit()
        if cur.rowcount == 0:
            print(f"Error: admin '{username}' tidak ditemukan.", file=sys.stderr)
            return 1
    finally:
        conn.close()

    print(f"Password untuk '{username}' berhasil direset.")
    if generated:
        print(f"Password baru: {password}")
    return 0


def cmd_list(_args):
    conn = _connect()
    try:
        rows = conn.execute(
            "SELECT id, username, name, role, is_active, created_at FROM admins ORDER BY id ASC"
        ).fetchall()
    finally:
        conn.close()

    if not rows:
        print("Belum ada akun admin.")
        return 0
    for r in rows:
        st = "aktif" if r["is_active"] else "nonaktif"
        print(f"[{r['id']}] {r['username']} | {r['name']} | {r['role']} | {st} | {r['created_at']}")
    return 0


def main():
    parser = argparse.ArgumentParser(description="Kelola akun admin Siaga Banjir")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_create = sub.add_parser("create", help="Buat akun admin baru")
    p_create.add_argument("username")
    p_create.add_argument("name")
    p_create.add_argument("--role", default="verifikator", choices=["superadmin", "verifikator"])
    p_create.add_argument("--password", default=None)
    p_create.set_defaults(func=cmd_create)

    p_reset = sub.add_parser("reset-password", help="Reset password admin")
    p_reset.add_argument("username")
    p_reset.add_argument("--password", default=None)
    p_reset.set_defaults(func=cmd_reset_password)

    p_list = sub.add_parser("list", help="Tampilkan daftar admin")
    p_list.set_defaults(func=cmd_list)

    args = parser.parse_args()
    raise SystemExit(args.func(args))


if __name__ == "__main__":
    main()
