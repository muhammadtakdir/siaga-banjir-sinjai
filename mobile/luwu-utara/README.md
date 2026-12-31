# Proyek APK Siaga Banjir (Capacitor)

Dua proyek, pola sama:
- siaga-banjir-apk/            -> id.sinjaikab.siagabanjir, memuat https://testingserver.tail5343f3.ts.net:10000
- siaga-banjir-luwu-utara-apk/ -> id.luwuutara.siagabanjir, memuat https://testingserver.tail5343f3.ts.net/luwu-utara/

Isi penting:
- capacitor.config.json      : ID, nama, alamat server aplikasi
- android/app/google-services.json : Firebase proyek siaga-banjir-7514b (kedua aplikasi)
- package.json               : plugin push-notifications + geolocation
- www/index.html             : layar muat awal (isi aplikasi dari server)

Pembangunan APK direncanakan lewat GitHub Actions (Gradle tidak jalan di VM muser).
node_modules tidak disertakan; jalankan npm install sebelum cap sync.
