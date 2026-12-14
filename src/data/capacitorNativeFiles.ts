import directGroupPluginCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/DirectGroupPlugin.java?raw';
import tacticalBridgeCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/TacticalAndroidBridge.java?raw';
import androidUdpBridgeCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/AndroidUdpBridge.java?raw';
import foregroundServiceCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/ForegroundPTTService.java?raw';
import mainActivityCode from '../../capacitor-android-native/java/id/tniau/subdisrudal/tacticalptt/MainActivity.java?raw';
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
    title: 'DirectGroupPlugin.java',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/DirectGroupPlugin.java',
    code: directGroupPluginCode,
  },
  {
    id: 'bridge',
    title: 'TacticalAndroidBridge.java',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/TacticalAndroidBridge.java',
    code: tacticalBridgeCode,
  },
  {
    id: 'udpBridge',
    title: 'AndroidUdpBridge.java',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/AndroidUdpBridge.java',
    code: androidUdpBridgeCode,
  },
  {
    id: 'service',
    title: 'ForegroundPTTService.java',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/ForegroundPTTService.java',
    code: foregroundServiceCode,
  },
  {
    id: 'main',
    title: 'MainActivity.java',
    targetPath: 'android/app/src/main/java/id/tniau/subdisrudal/tacticalptt/MainActivity.java',
    code: mainActivityCode,
  },
  {
    id: 'manifest',
    title: 'AndroidManifest.xml',
    targetPath: 'android/app/src/main/AndroidManifest.xml',
    code: androidManifestCode,
  },
];
