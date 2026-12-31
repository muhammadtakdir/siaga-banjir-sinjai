# Proyek APK Android Siaga Banjir (Capacitor + FCM)

Direktori ini berisi dua proyek Android berbasis Capacitor yang terhubung langsung ke server produksi masing-masing dan mendukung notifikasi **Firebase Cloud Messaging (FCM)** di latar belakang:

- `mobile/sinjai/` — `id.sinjaikab.siagabanjir` (`https://testingserver.tail5343f3.ts.net:10000`)
- `mobile/luwu-utara/` — `id.luwuutara.siagabanjir` (`https://testingserver.tail5343f3.ts.net/luwu-utara/`)

## 1. Menyiapkan GitHub Secrets untuk Build APK

Di GitHub repository → **Settings → Secrets and variables → Actions**, tambahkan secret berikut:

| Nama Secret | Wajib | Keterangan |
|---|---|---|
| `GOOGLE_SERVICES_JSON_BASE64` | Ya | Isi file `google-services.json` proyek Firebase `siaga-banjir-7514b` yang di-encode Base64 |
| `ANDROID_KEYSTORE_BASE64` | Opsional (untuk Release APK) | File `.jks` / `.keystore` signing Android yang di-encode Base64 |
| `KEYSTORE_PASSWORD` | Jika pakai keystore | Password keystore |
| `KEY_ALIAS` | Jika pakai keystore | Alias key di dalam keystore |
| `KEY_PASSWORD` | Jika pakai keystore | Password alias key |

### Encode `google-services.json` ke Base64
- Linux / macOS:
  ```bash
  base64 -w 0 google-services.json
  ```
- Windows PowerShell:
  ```powershell
  [Convert]::ToBase64String([IO.File]::ReadAllBytes("google-services.json")) | Set-Clipboard
  ```

### Membuat Keystore Release Android (Sekali Saja)
```bash
keytool -genkeypair -v -keystore siaga-banjir-release.jks -keyalg RSA -keysize 2048 -validity 10000 -alias siagabanjir
```
Simpan file `siaga-banjir-release.jks` di tempat aman (jangan di-commit ke Git), lalu encode Base64 ke `ANDROID_KEYSTORE_BASE64`. Jika secret keystore belum diisi, workflow tetap menghasilkan **Debug APK** untuk pengujian.

## 2. Memicu Build APK di GitHub Actions
1. Buka tab **Actions** di GitHub → pilih **Build Android APK** → klik **Run workflow** (bisa pilih `all`, `sinjai`, atau `luwu-utara`).
2. Atau push tag Git berawalan `apk-v*` (misal `git tag apk-v1.0.0 && git push origin apk-v1.0.0`) untuk otomatis membangun APK sekaligus menerbitkan **GitHub Release**.

## 3. Mengaktifkan Push FCM di Server
Unduh file **Service Account JSON** dari Firebase Console (**Project Settings → Service accounts → Generate new private key**) untuk proyek `siaga-banjir-7514b`, lalu simpan ke server:
```bash
chmod 600 ~/apps/siaga-banjir/data/firebase-sa.json
```
Kedua layanan (`siaga-banjir` dan `siaga-banjir-luwu-utara`) dikonfigurasi membaca file tersebut secara otomatis. Status kesiapan FCM dapat dilihat langsung pada panel **Admin → tab Siaran & Push**.
