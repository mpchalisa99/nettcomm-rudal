import directGroupPluginCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/DirectGroupPlugin.kt?raw';
import tacticalBridgeCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/TacticalAndroidBridge.kt?raw';
import androidUdpBridgeCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/AndroidUdpBridge.kt?raw';
import foregroundServiceCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/ForegroundPTTService.kt?raw';
import mainActivityCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/MainActivity.kt?raw';
import androidManifestCode from '../../capacitor-android-native/AndroidManifest.xml?raw';

export interface CapacitorNativeSourceFile {
  id: string;
  title: string;
  targetPath: string;
  code: string;
}

export const CAPACITOR_NATIVE_FILES: CapacitorNativeSourceFile[] = [
  {
    id: 'directGroup',
    title: 'DirectGroupPlugin.kt',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/DirectGroupPlugin.kt',
    code: directGroupPluginCode,
  },
  {
    id: 'bridge',
    title: 'TacticalAndroidBridge.kt',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/TacticalAndroidBridge.kt',
    code: tacticalBridgeCode,
  },
  {
    id: 'udpBridge',
    title: 'AndroidUdpBridge.kt',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/AndroidUdpBridge.kt',
    code: androidUdpBridgeCode,
  },
  {
    id: 'service',
    title: 'ForegroundPTTService.kt',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/ForegroundPTTService.kt',
    code: foregroundServiceCode,
  },
  {
    id: 'main',
    title: 'MainActivity.kt',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/MainActivity.kt',
    code: mainActivityCode,
  },
  {
    id: 'manifest',
    title: 'AndroidManifest.xml',
    targetPath: 'android/app/src/main/AndroidManifest.xml',
    code: androidManifestCode,
  },
];
