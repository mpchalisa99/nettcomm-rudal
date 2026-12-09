# Panduan Build APK Android (Mode Hotspot Tanpa Internet Otomatis)

Folder `capacitor-android-native/` berisi implementasi **Native Kotlin AndroidBridge** agar fitur **1 HP Hotspot (MASTER) + Banyak HP Client Konek Otomatis (tanpa internet)** berjalan penuh di APK Android.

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

## 2. Pasang File Native Kotlin & AndroidManifest
Salin 4 file dari `capacitor-android-native/` ke folder `android/` hasil `npx cap add android`:

1. `capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/MainActivity.kt`
   → `android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/MainActivity.kt`
   *(hapus `MainActivity.java` bawaan jika ada agar tidak bentrok)*
2. `capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/TacticalAndroidBridge.kt`
   → `android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/TacticalAndroidBridge.kt`
3. `capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/ForegroundPTTService.kt`
   → `android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/ForegroundPTTService.kt`
4. `capacitor-android-native/AndroidManifest.xml`
   → `android/app/src/main/AndroidManifest.xml`

> Pastikan `android/app/build.gradle` sudah mengaktifkan Kotlin (`id 'org.jetbrains.kotlin.android'` atau `apply plugin: 'kotlin-android'`) dan `minSdkVersion >= 24`.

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
