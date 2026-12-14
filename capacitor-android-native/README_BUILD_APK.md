# Panduan Build APK Android (Mode Hotspot Tanpa Internet Otomatis)

Folder `capacitor-android-native/` berisi implementasi **Native Java AndroidBridge & DirectGroupPlugin** agar fitur **1 HP Hotspot/Wi-Fi Direct (MASTER) + Banyak HP Client Konek Otomatis (tanpa internet)** berjalan penuh di APK Android.

---

## 1. Inisialisasi Project Android Capacitor
Jalankan di terminal root proyek:

```bash
npm install
npm run build
npm install @capacitor/core @capacitor/cli @capacitor/android
npx cap add android
```

---

## 2. Pasang File Native Java & AndroidManifest
Salin file dari `capacitor-android-native/` ke folder `android/` hasil `npx cap add android` (atau jalankan `node scripts/setup-android-native.mjs`):

1. `capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/MainActivity.java`
   → `android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/MainActivity.java`
2. `capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/DirectGroupPlugin.java`
   → `android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/DirectGroupPlugin.java`
3. `capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/TacticalAndroidBridge.java`
   → `android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/TacticalAndroidBridge.java`
4. `capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/AndroidUdpBridge.java`
   → `android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/AndroidUdpBridge.java`
5. `capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/ForegroundPTTService.java`
   → `android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/ForegroundPTTService.java`
6. `capacitor-android-native/AndroidManifest.xml`
   → `android/app/src/main/AndroidManifest.xml`

> Seluruh kode native menggunakan Java Android SDK standar (tanpa ketergantungan Kotlin atau library eksternal Gradle tambahan) dan `minSdkVersion >= 24`.

---

## 3. Sinkronisasi & Build APK
```bash
npx cap sync android
npx cap open android
```
Di **Android Studio**, pilih **Build → Build Bundle(s) / APK(s) → Build APK(s)** (atau jalankan `./gradlew assembleDebug` di folder `android/`).

---

## 4. Cara Pakai di Lapangan (100% Tanpa Internet)
1. **HP Master:** Nyalakan **Hotspot Portable** (tidak perlu paket data/internet). Buka APK → pilih **OFFLINE HOTSPOT** → **MASTER** → isi Passcode Harian & Callsign → masuk saluran. Aplikasi otomatis menyalakan server lokal (`WS :8080` & `UDP Discovery :8888`).
2. **HP Client (maks. 20 HP):** Sambungkan Wi-Fi HP ke Hotspot Master → buka APK → pilih **OFFLINE HOTSPOT** → **CLIENT** → isi Passcode Harian yang sama & Callsign → tekan masuk.
3. **Koneksi Otomatis:** Client otomatis mendeteksi IP Master lewat UDP Broadcast `:8888` / DHCP Gateway dan langsung tersambung ke saluran suara WebRTC tanpa perlu scan QR atau ketik IP.
