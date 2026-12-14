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

// 1. Hapus seluruh file Kotlin (.kt) yang tersisa agar :app:compileDebugKotlin tidak dipicu / gagal
const androidJavaRootDir = path.join(androidDir, 'app', 'src', 'main', 'java');
function removeStrayKotlinFiles(dir) {
  if (!fs.existsSync(dir)) return;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      removeStrayKotlinFiles(fullPath);
    } else if (entry.isFile() && entry.name.endsWith('.kt')) {
      fs.unlinkSync(fullPath);
      console.log(`Removed stray Kotlin file -> ${path.relative(rootDir, fullPath)}`);
    }
  }
}
removeStrayKotlinFiles(androidJavaRootDir);

// 2. Salin seluruh file Java native (MainActivity.java, DirectGroupPlugin.java, dll) + AndroidManifest.xml
const filesToCopy = [
  {
    from: path.join(nativeSrcDir, 'java', pkgPath, 'MainActivity.java'),
    to: path.join(androidJavaTargetDir, 'MainActivity.java'),
  },
  {
    from: path.join(nativeSrcDir, 'java', pkgPath, 'DirectGroupPlugin.java'),
    to: path.join(androidJavaTargetDir, 'DirectGroupPlugin.java'),
  },
  {
    from: path.join(nativeSrcDir, 'java', pkgPath, 'TacticalAndroidBridge.java'),
    to: path.join(androidJavaTargetDir, 'TacticalAndroidBridge.java'),
  },
  {
    from: path.join(nativeSrcDir, 'java', pkgPath, 'AndroidUdpBridge.java'),
    to: path.join(androidJavaTargetDir, 'AndroidUdpBridge.java'),
  },
  {
    from: path.join(nativeSrcDir, 'java', pkgPath, 'ForegroundPTTService.java'),
    to: path.join(androidJavaTargetDir, 'ForegroundPTTService.java'),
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

// 2b. Pastikan seluruh permission wajib Wi-Fi Direct & Audio terinjeksi di AndroidManifest.xml
const manifestTargetPath = path.join(androidDir, 'app', 'src', 'main', 'AndroidManifest.xml');
const requiredPermissions = [
  'android.permission.ACCESS_WIFI_STATE',
  'android.permission.CHANGE_WIFI_STATE',
  'android.permission.ACCESS_FINE_LOCATION',
  'android.permission.ACCESS_COARSE_LOCATION',
  'android.permission.NEARBY_WIFI_DEVICES',
  'android.permission.INTERNET',
  'android.permission.RECORD_AUDIO',
];
if (fs.existsSync(manifestTargetPath)) {
  let manifestXml = fs.readFileSync(manifestTargetPath, 'utf8');
  for (const perm of requiredPermissions) {
    if (!manifestXml.includes(perm)) {
      manifestXml = manifestXml.replace(
        /<application\b/,
        `    <uses-permission android:name="${perm}" />\n\n    <application`
      );
      console.log(`Injected permission -> ${perm}`);
    }
  }
  fs.writeFileSync(manifestTargetPath, manifestXml, 'utf8');
}

// 3. Salin custom APK launcher icon PNGs ke res/mipmap-* dan hapus adaptive XML bawaan agar icon persis tampil di HP
const resSourceDir = path.join(nativeSrcDir, 'res');
const androidResDir = path.join(androidDir, 'app', 'src', 'main', 'res');
if (fs.existsSync(resSourceDir)) {
  const densities = ['mipmap-mdpi', 'mipmap-hdpi', 'mipmap-xhdpi', 'mipmap-xxhdpi', 'mipmap-xxxhdpi'];
  for (const density of densities) {
    const srcDensityDir = path.join(resSourceDir, density);
    const dstDensityDir = path.join(androidResDir, density);
    if (!fs.existsSync(srcDensityDir)) continue;
    fs.mkdirSync(dstDensityDir, { recursive: true });
    for (const fileName of ['ic_launcher.png', 'ic_launcher_round.png']) {
      const srcFile = path.join(srcDensityDir, fileName);
      if (fs.existsSync(srcFile)) {
        fs.copyFileSync(srcFile, path.join(dstDensityDir, fileName));
        console.log(`Copied Icon -> ${path.relative(rootDir, path.join(dstDensityDir, fileName))}`);
      }
    }
    const oldForeground = path.join(dstDensityDir, 'ic_launcher_foreground.png');
    if (fs.existsSync(oldForeground)) {
      fs.unlinkSync(oldForeground);
    }
  }

  const anydpiDir = path.join(androidResDir, 'mipmap-anydpi-v26');
  for (const xmlName of ['ic_launcher.xml', 'ic_launcher_round.xml']) {
    const xmlPath = path.join(anydpiDir, xmlName);
    if (fs.existsSync(xmlPath)) {
      fs.unlinkSync(xmlPath);
      console.log(`Removed default adaptive XML -> ${path.relative(rootDir, xmlPath)}`);
    }
  }
}

console.log('Native Android Java DirectGroup & Custom APK Icon setup complete!');
