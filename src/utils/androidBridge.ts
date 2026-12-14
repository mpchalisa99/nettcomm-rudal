/**
 * NATIVE ANDROID CAPACITOR BRIDGE ADAPTER
 * =======================================
 * Menyediakan antarmuka TypeScript aman untuk memanggil `window.AndroidBridge`
 * (JavascriptInterface Kotlin/Java di APK Android Capacitor):
 *  - Local WebSocket Signaling Server (port 8080) & UDP Discovery Responder (port 8888)
 *  - Auto-Discovery IP Master melalui Wi-Fi DHCP Gateway / UDP Broadcast LAN
 *  - Foreground Service Anti-Putus agar mikrofon, VOX, dan WebRTC tetap aktif saat layar terkunci / MINI mode
 */

export type ConnectionMode = 'OFFLINE_HOTSPOT' | 'ONLINE_INTERNET';
export type OfflineTransportType = 'HOTSPOT' | 'WIFI_DIRECT';
export type NetworkRole = 'MASTER' | 'CLIENT';

export const LOCAL_WS_SIGNALING_PORT = 8080;
export const LOCAL_UDP_DISCOVERY_PORT = 8888;
export const DEFAULT_HOTSPOT_GATEWAY_IP = '192.168.43.1';
export const DEFAULT_WIFI_DIRECT_GO_IP = '192.168.49.1';
export const STORAGE_OFFLINE_TRANSPORT_KEY = 'diskomlekau_offline_transport_v1';

export interface WifiDirectPeerInfo {
  deviceName: string;
  deviceAddress: string;
  status: number;
  statusLabel: string;
  isGroupOwner: boolean;
}

export interface WifiDirectState {
  supported: boolean;
  p2pEnabled: boolean;
  hasPermission: boolean;
  isDiscovering: boolean;
  isConnected: boolean;
  isGroupOwner: boolean;
  groupOwnerAddress: string;
  localDeviceName: string;
  peers: WifiDirectPeerInfo[];
  statusMessage: string;
}

export const INITIAL_WIFI_DIRECT_STATE: WifiDirectState = {
  supported: false,
  p2pEnabled: false,
  hasPermission: false,
  isDiscovering: false,
  isConnected: false,
  isGroupOwner: false,
  groupOwnerAddress: '',
  localDeviceName: '',
  peers: [],
  statusMessage: 'Membutuhkan APK Android (nyalakan Wi-Fi saja tanpa Hotspot).',
};

export interface TacticalAndroidBridge {
  /**
   * Menyalakan Local WebSocket Signaling Server (port 8080) & UDP Discovery Responder (port 8888)
   * pada perangkat Android MASTER saat mode OFFLINE HOTSPOT / WI-FI DIRECT aktif.
   * Dapat mengembalikan IP lokal Master (string), status boolean, atau JSON string.
   */
  startLocalMasterServer?: (
    wsPort: number,
    udpPort: number
  ) => string | boolean | void | Promise<string | boolean | void>;

  /** Menghentikan server signaling lokal saat EMERGENCY CLEAR atau pindah mode */
  stopLocalMasterServer?: () => void | Promise<void>;

  /**
   * Mendeteksi IP lokal HP MASTER secara otomatis melalui Wi-Fi Direct Group Owner (192.168.49.1),
   * DHCP Gateway (mis. 192.168.43.1), atau UDP Broadcast probe pada port 8888.
   */
  discoverMasterIp?: () => string | null | undefined | Promise<string | null | undefined>;

  /** Opsional: membaca IPv4 antarmuka Wi-Fi Hotspot / Wi-Fi Direct / LAN perangkat saat ini */
  getLocalHotspotIp?: () => string | null | undefined | Promise<string | null | undefined>;

  /**
   * Menjalankan Android Foreground Service (MICROPHONE + MEDIA_PLAYBACK + WAKE_LOCK + WIFI_LOCK)
   * agar PTT/VOX & WebRTC tidak dimatikan OS saat layar terkunci atau mode MINI.
   */
  startForegroundPTTService?: (
    callsign: string,
    connectionMode: ConnectionMode,
    role: NetworkRole
  ) => void | boolean | Promise<void | boolean>;

  /** Menghentikan Foreground Service secara bersih saat EMERGENCY CLEAR ditekan */
  stopForegroundPTTService?: () => void | Promise<void>;

  /** Wi-Fi Direct (WifiP2pManager) — koneksi langsung 2 HP tanpa Hotspot manual */
  isWifiDirectSupported?: () => boolean;
  startWifiDirectDiscovery?: () => string | Promise<string>;
  stopWifiDirectDiscovery?: () => void;
  connectWifiDirectPeer?: (deviceAddress: string, preferGroupOwner: boolean) => string | Promise<string>;
  createWifiDirectGroup?: () => string | Promise<string>;
  disconnectWifiDirect?: () => string | Promise<string>;
  getWifiDirectState?: () => string | Promise<string>;
}

declare global {
  interface Window {
    AndroidBridge?: TacticalAndroidBridge;
    Capacitor?: {
      isNativePlatform?: () => boolean;
      getPlatform?: () => string;
      registerPlugin?: <T = unknown>(pluginName: string) => T;
      Plugins?: Record<string, unknown>;
    };
  }
}

export interface MasterServerStartResult {
  nativeBridgeAvailable: boolean;
  started: boolean;
  reportedIp: string | null;
  wsUrl: string;
  message: string;
}

export interface MasterIpDiscoveryResult {
  nativeBridgeAvailable: boolean;
  ip: string | null;
  source: 'ANDROID_BRIDGE' | 'SUBNET_GATEWAY' | 'MANUAL' | 'DEFAULT_FALLBACK';
  message: string;
}

const IPV4_REGEX =
  /^(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)$/;

/**
 * Validasi & normalisasi input alamat IPv4 / hostname LAN (menolak skema berbahaya / karakter liar).
 */
export function sanitizeLanIpAddress(raw: string | null | undefined): string | null {
  if (!raw || typeof raw !== 'string') return null;
  let cleaned = raw.trim();
  cleaned = cleaned.replace(/^wss?:\/\//i, '');
  cleaned = cleaned.replace(/^https?:\/\//i, '');
  cleaned = cleaned.split('/')[0] || '';
  cleaned = cleaned.split(':')[0] || '';
  cleaned = cleaned.trim();

  if (cleaned === 'localhost' || IPV4_REGEX.test(cleaned)) {
    return cleaned;
  }
  return null;
}

/**
 * Mengekstrak IPv4 LAN privat (192.168.x.x / 10.x.x.x / 172.16-31.x.x) dari string/JSON bridge.
 */
function extractIpFromBridgeValue(value: unknown): string | null {
  if (typeof value !== 'string') return null;
  const trimmed = value.trim();
  if (!trimmed) return null;

  const direct = sanitizeLanIpAddress(trimmed);
  if (direct && direct !== '0.0.0.0') return direct;

  try {
    const parsed = JSON.parse(trimmed) as { ip?: string; host?: string; masterIp?: string };
    const candidate = parsed.masterIp || parsed.ip || parsed.host;
    const valid = sanitizeLanIpAddress(candidate);
    if (valid && valid !== '0.0.0.0') return valid;
  } catch {
    // Bukan JSON — coba regex ekstraksi IPv4
  }

  const match = trimmed.match(
    /\b((?:192\.168|10\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01]))\.\d{1,3}\.\d{1,3})\b/
  );
  return match ? match[1] : null;
}

export function hasAndroidBridge(): boolean {
  if (typeof window === 'undefined') return false;
  return Boolean(window.AndroidBridge && typeof window.AndroidBridge === 'object');
}

export function isCapacitorNativePlatform(): boolean {
  if (typeof window === 'undefined') return false;
  try {
    return Boolean(window.Capacitor?.isNativePlatform?.() || hasAndroidBridge());
  } catch {
    return hasAndroidBridge();
  }
}

export function deriveGatewayFromLocalIp(localIp: string | null | undefined): string {
  const valid = sanitizeLanIpAddress(localIp);
  if (!valid || valid === 'localhost' || valid === '127.0.0.1') {
    return DEFAULT_HOTSPOT_GATEWAY_IP;
  }
  const parts = valid.split('.');
  if (parts.length === 4) {
    return `${parts[0]}.${parts[1]}.${parts[2]}.1`;
  }
  return DEFAULT_HOTSPOT_GATEWAY_IP;
}

/**
 * Memanggil `window.AndroidBridge?.startLocalMasterServer(8080, 8888)` untuk MASTER Offline.
 */
export async function invokeStartLocalMasterServer(
  wsPort: number = LOCAL_WS_SIGNALING_PORT,
  udpPort: number = LOCAL_UDP_DISCOVERY_PORT
): Promise<MasterServerStartResult> {
  const wsUrl = `ws://127.0.0.1:${wsPort}`;
  if (typeof window === 'undefined' || !window.AndroidBridge?.startLocalMasterServer) {
    return {
      nativeBridgeAvailable: false,
      started: false,
      reportedIp: null,
      wsUrl,
      message:
        'Browser standar terdeteksi (tanpa AndroidBridge). Mode server Hotspot/Wi-Fi Direct penuh membutuhkan APK Android Capacitor; fallback WebSocket lokal/QR P2P tetap siap.',
    };
  }

  try {
    const rawResult = await Promise.resolve(
      window.AndroidBridge.startLocalMasterServer(wsPort, udpPort)
    );
    let reportedIp = extractIpFromBridgeValue(rawResult);
    if (!reportedIp && window.AndroidBridge.getLocalHotspotIp) {
      const ipRes = await Promise.resolve(window.AndroidBridge.getLocalHotspotIp());
      reportedIp = extractIpFromBridgeValue(ipRes);
    }
    const explicitlyFailed = rawResult === false || rawResult === 'ERROR';
    return {
      nativeBridgeAvailable: true,
      started: !explicitlyFailed,
      reportedIp,
      wsUrl,
      message: explicitlyFailed
        ? `Gagal menyalakan server lokal port ${wsPort}/${udpPort}.`
        : `Server WS :${wsPort} & UDP Discovery :${udpPort} AKTIF`,
    };
  } catch {
    return {
      nativeBridgeAvailable: true,
      started: false,
      reportedIp: null,
      wsUrl,
      message: `Bridge native gagal memulai server lokal port ${wsPort}.`,
    };
  }
}

export function invokeStopLocalMasterServer(): void {
  try {
    window.AndroidBridge?.stopLocalMasterServer?.();
  } catch {
    // Abaikan error teardown native
  }
}

/**
 * Membaca IP lokal hotspot / Wi-Fi Direct dari AndroidBridge jika tersedia.
 */
export async function invokeGetLocalHotspotIp(): Promise<string | null> {
  if (typeof window === 'undefined' || !window.AndroidBridge?.getLocalHotspotIp) {
    return null;
  }
  try {
    const res = await Promise.resolve(window.AndroidBridge.getLocalHotspotIp());
    return extractIpFromBridgeValue(res);
  } catch {
    return null;
  }
}

/**
 * Auto-discovery IP Master untuk CLIENT Offline via `window.AndroidBridge?.discoverMasterIp()`.
 */
export async function invokeDiscoverMasterIp(
  fallbackLocalIp?: string | null
): Promise<MasterIpDiscoveryResult> {
  if (typeof window !== 'undefined' && window.AndroidBridge?.discoverMasterIp) {
    try {
      const raw = await Promise.resolve(window.AndroidBridge.discoverMasterIp());
      const ip = extractIpFromBridgeValue(raw);
      if (ip) {
        return {
          nativeBridgeAvailable: true,
          ip,
          source: 'ANDROID_BRIDGE',
          message: `IP Master ditemukan otomatis via AndroidBridge (${ip})`,
        };
      }
      const gw = deriveGatewayFromLocalIp(fallbackLocalIp);
      return {
        nativeBridgeAvailable: true,
        ip: gw,
        source: 'SUBNET_GATEWAY',
        message: `UDP Discovery belum merespons — memakai DHCP Gateway ${gw}`,
      };
    } catch {
      const gw = deriveGatewayFromLocalIp(fallbackLocalIp);
      return {
        nativeBridgeAvailable: true,
        ip: gw,
        source: 'DEFAULT_FALLBACK',
        message: `Discovery gagal — fallback ke gateway ${gw} (atau gunakan Input IP Manual)`,
      };
    }
  }

  const gw = fallbackLocalIp
    ? deriveGatewayFromLocalIp(fallbackLocalIp)
    : DEFAULT_HOTSPOT_GATEWAY_IP;
  return {
    nativeBridgeAvailable: false,
    ip: gw,
    source: fallbackLocalIp ? 'SUBNET_GATEWAY' : 'DEFAULT_FALLBACK',
    message:
      'Auto-discovery native membutuhkan APK Android. Gunakan IP Gateway default atau Input IP Manual.',
  };
}

/**
 * Mengaktifkan Android Foreground Service agar mikrofon, VOX, dan WebRTC tetap hidup di background.
 */
export function invokeStartForegroundPTTService(
  callsign: string,
  connectionMode: ConnectionMode,
  role: NetworkRole
): boolean {
  if (typeof window === 'undefined' || !window.AndroidBridge?.startForegroundPTTService) {
    return false;
  }
  try {
    window.AndroidBridge.startForegroundPTTService(
      callsign.trim().toUpperCase() || 'UNIT',
      connectionMode,
      role
    );
    return true;
  } catch {
    return false;
  }
}

/**
 * Menghentikan Android Foreground Service saat EMERGENCY CLEAR ditekan.
 */
export function invokeStopForegroundPTTService(): boolean {
  if (typeof window === 'undefined' || !window.AndroidBridge?.stopForegroundPTTService) {
    return false;
  }
  try {
    window.AndroidBridge.stopForegroundPTTService();
    return true;
  } catch {
    return false;
  }
}

// -----------------------------------------------------------------------------
// Wi-Fi Direct Helpers (WifiP2pManager)
// -----------------------------------------------------------------------------
function parseWifiDirectActionResult(raw: unknown, fallbackMsg: string): { ok: boolean; message: string } {
  if (typeof raw === 'string') {
    try {
      const parsed = JSON.parse(raw) as { ok?: boolean; message?: string };
      return {
        ok: Boolean(parsed.ok),
        message: parsed.message || fallbackMsg,
      };
    } catch {
      return { ok: true, message: raw || fallbackMsg };
    }
  }
  return { ok: false, message: fallbackMsg };
}

export async function invokeGetWifiDirectState(): Promise<WifiDirectState> {
  if (typeof window === 'undefined' || !window.AndroidBridge?.getWifiDirectState) {
    return {
      ...INITIAL_WIFI_DIRECT_STATE,
      statusMessage: hasAndroidBridge()
        ? 'Bridge APK versi lama — rebuild APK dengan AndroidBridge terbaru untuk Wi-Fi Direct.'
        : 'Mode Browser terdeteksi — fitur Wi-Fi Direct langsung (tanpa Hotspot) aktif di APK Android.',
    };
  }
  try {
    const raw = await Promise.resolve(window.AndroidBridge.getWifiDirectState());
    if (typeof raw === 'string') {
      const parsed = JSON.parse(raw) as Partial<WifiDirectState>;
      return {
        supported: Boolean(parsed.supported),
        p2pEnabled: Boolean(parsed.p2pEnabled),
        hasPermission: Boolean(parsed.hasPermission),
        isDiscovering: Boolean(parsed.isDiscovering),
        isConnected: Boolean(parsed.isConnected),
        isGroupOwner: Boolean(parsed.isGroupOwner),
        groupOwnerAddress: sanitizeLanIpAddress(parsed.groupOwnerAddress) || '',
        localDeviceName: typeof parsed.localDeviceName === 'string' ? parsed.localDeviceName : '',
        peers: Array.isArray(parsed.peers) ? parsed.peers : [],
        statusMessage:
          typeof parsed.statusMessage === 'string'
            ? parsed.statusMessage
            : 'Siap memindai Wi-Fi Direct.',
      };
    }
  } catch {
    // Fallback
  }
  return INITIAL_WIFI_DIRECT_STATE;
}

export async function invokeStartWifiDirectDiscovery(): Promise<{ ok: boolean; message: string }> {
  if (typeof window === 'undefined' || !window.AndroidBridge?.startWifiDirectDiscovery) {
    return {
      ok: false,
      message: 'Scan Wi-Fi Direct membutuhkan APK Android (nyalakan Wi-Fi di kedua HP).',
    };
  }
  try {
    const raw = await Promise.resolve(window.AndroidBridge.startWifiDirectDiscovery());
    return parseWifiDirectActionResult(raw, 'Memindai perangkat Wi-Fi Direct...');
  } catch {
    return { ok: false, message: 'Gagal menjalankan scan Wi-Fi Direct.' };
  }
}

export function invokeStopWifiDirectDiscovery(): void {
  try {
    window.AndroidBridge?.stopWifiDirectDiscovery?.();
  } catch {
    // Ignore
  }
}

export async function invokeConnectWifiDirectPeer(
  deviceAddress: string,
  preferGroupOwner: boolean
): Promise<{ ok: boolean; message: string }> {
  if (typeof window === 'undefined' || !window.AndroidBridge?.connectWifiDirectPeer) {
    return { ok: false, message: 'Koneksi Wi-Fi Direct hanya berjalan di APK Android.' };
  }
  try {
    const raw = await Promise.resolve(
      window.AndroidBridge.connectWifiDirectPeer(deviceAddress, preferGroupOwner)
    );
    return parseWifiDirectActionResult(raw, 'Mengirim permintaan sambung Wi-Fi Direct...');
  } catch {
    return { ok: false, message: 'Gagal menyambung ke perangkat Wi-Fi Direct.' };
  }
}

export async function invokeCreateWifiDirectGroup(): Promise<{ ok: boolean; message: string }> {
  if (typeof window === 'undefined' || !window.AndroidBridge?.createWifiDirectGroup) {
    return { ok: false, message: 'Grup Wi-Fi Direct hanya berjalan di APK Android.' };
  }
  try {
    const raw = await Promise.resolve(window.AndroidBridge.createWifiDirectGroup());
    return parseWifiDirectActionResult(raw, 'Membentuk grup Wi-Fi Direct...');
  } catch {
    return { ok: false, message: 'Gagal membentuk grup Wi-Fi Direct.' };
  }
}

export async function invokeDisconnectWifiDirect(): Promise<{ ok: boolean; message: string }> {
  if (typeof window === 'undefined' || !window.AndroidBridge?.disconnectWifiDirect) {
    return { ok: false, message: 'Wi-Fi Direct tidak aktif.' };
  }
  try {
    const raw = await Promise.resolve(window.AndroidBridge.disconnectWifiDirect());
    return parseWifiDirectActionResult(raw, 'Wi-Fi Direct diputus.');
  } catch {
    return { ok: false, message: 'Gagal memutus Wi-Fi Direct.' };
  }
}
