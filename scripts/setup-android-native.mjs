import fs from 'node:fs';
import path from 'node:path';

const rootDir = process.cwd();
const androidDir = path.join(rootDir, 'android');
const nativeSrcDir = path.join(rootDir, 'capacitor-android-native');
const pkgPath = path.join('id', 'tniau', 'subdisrudal', 'tacticalptt');

if (!fs.existsSync(androidDir)) {
  console.error('Folder android/ tidak ditemukan. Jalankan "npx cap add android" terlebih dahulu.');
  process.exit(1);
}

const androidJavaTargetDir = path.join(androidDir, 'app', 'src', 'main', 'java', pkgPath);
fs.mkdirSync(androidJavaTargetDir, { recursive: true });

// 1. Hapus MainActivity.java bawaan Capacitor agar tidak bentrok dengan MainActivity.kt
const oldJavaMain = path.join(androidJavaTargetDir, 'MainActivity.java');
if (fs.existsSync(oldJavaMain)) {
  fs.unlinkSync(oldJavaMain);
  console.log('Removed default MainActivity.java');
}

// 2. Salin 3 file Kotlin + AndroidManifest.xml
const filesToCopy = [
  {
    from: path.join(nativeSrcDir, 'java', pkgPath, 'MainActivity.kt'),
    to: path.join(androidJavaTargetDir, 'MainActivity.kt'),
  },
  {
    from: path.join(nativeSrcDir, 'java', pkgPath, 'TacticalAndroidBridge.kt'),
    to: path.join(androidJavaTargetDir, 'TacticalAndroidBridge.kt'),
  },
  {
    from: path.join(nativeSrcDir, 'java', pkgPath, 'ForegroundPTTService.kt'),
    to: path.join(androidJavaTargetDir, 'ForegroundPTTService.kt'),
  },
  {
    from: path.join(nativeSrcDir, 'AndroidManifest.xml'),
    to: path.join(androidDir, 'app', 'src', 'main', 'AndroidManifest.xml'),
  },
];

for (const item of filesToCopy) {
  if (!fs.existsSync(item.from)) {
    console.error(`File sumber tidak ditemukan: ${item.from}`);
    process.exit(1);
  }
  fs.copyFileSync(item.from, item.to);
  console.log(`Copied -> ${path.relative(rootDir, item.to)}`);
}

// 3. Aktifkan Kotlin Gradle plugin di android/build.gradle
const rootGradlePath = path.join(androidDir, 'build.gradle');
if (fs.existsSync(rootGradlePath)) {
  let rootGradle = fs.readFileSync(rootGradlePath, 'utf8');
  if (!rootGradle.includes('kotlin-gradle-plugin')) {
    rootGradle = rootGradle.replace(
      /(dependencies\s*\{[\s\S]*?classpath\s+['"]com\.android\.tools\.build:gradle:[^'"]+['"])/,
      `$1\n        classpath 'org.jetbrains.kotlin:kotlin-gradle-plugin:2.0.21'`
    );
    fs.writeFileSync(rootGradlePath, rootGradle, 'utf8');
    console.log('Patched android/build.gradle with kotlin-gradle-plugin:2.0.21');
  }
}

// 4. Aktifkan plugin kotlin-android & samakan jvmTarget di android/app/build.gradle
const appGradlePath = path.join(androidDir, 'app', 'build.gradle');
if (fs.existsSync(appGradlePath)) {
  let appGradle = fs.readFileSync(appGradlePath, 'utf8');
  if (!appGradle.includes("kotlin-android") && !appGradle.includes("org.jetbrains.kotlin.android")) {
    appGradle = appGradle.replace(
      /apply plugin:\s*['"]com\.android\.application['"]/,
      `apply plugin: 'com.android.application'\napply plugin: 'kotlin-android'`
    );
  }

  const allGradleText =
    appGradle +
    (fs.existsSync(path.join(androidDir, 'app', 'capacitor.build.gradle'))
      ? fs.readFileSync(path.join(androidDir, 'app', 'capacitor.build.gradle'), 'utf8')
      : '');
  const jvmTarget = allGradleText.includes('VERSION_21') ? '21' : '17';

  if (!appGradle.includes('kotlinOptions')) {
    appGradle = appGradle.replace(
      /android\s*\{/,
      `android {\n    kotlinOptions {\n        jvmTarget = '${jvmTarget}'\n    }`
    );
  }

  fs.writeFileSync(appGradlePath, appGradle, 'utf8');
  console.log(`Patched android/app/build.gradle (kotlin-android, jvmTarget=${jvmTarget})`);
}

console.log('Native Android Hotspot Bridge setup complete!');
