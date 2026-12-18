/**
 * LIGHTWEIGHT DIRECT WI-FI SYMMETRIC TX/RX ENGINE (UDP PORT 8765)
 * ===============================================================
 * - Wraps native Capacitor plugin `DirectGroup` (`DirectGroupPlugin.java` -> WifiP2pManager + UDP :8765)
 * - No WebSocket ServerSocket, no succession polling, no blocking overlays
 * - Host ("BUAT GRUP") brings up 192.168.49.1; Joiner ("GABUNG GRUP") joins 192.168.49.x
 * - Any phone can TX (AES-256-GCM encrypted UDP) and RX (`onAudioRx`) symmetrically
 */

import {
  PASSCODE_HARIAN,
  buildClusterSecret,
  decryptBinaryPacketAesGcm,
  encryptBinaryPacketAesGcm,
  getOrComputeClusterTag,
  getOrDeriveTacticalAesKey,
} from './tacticalCrypto';
import { bytesToBase64, base64ToBytes, PttFloorLockState, PttQueueEntry } from './udpMeshService';

export const DIRECT_GROUP_PORT = 8765;
export const DIRECT_GROUP_GO_IP = '192.168.49.1';
const DIRECT_PRESENCE_INTERVAL_MS = 2500;
const DIRECT_PEER_STALE_MS = 9000;

const DG_ENVELOPE_MAGIC = 0x06;
const DG_TYPE_PRESENCE = 0x12;
const DG_TYPE_AUDIO_FEC = 0x14;
const DG_TYPE_CONTROL = 0x15;
const DG_TYPE_CHAT = 0x16;

const MULAW_BIAS = 0x84;
const MULAW_CLIP = 32635;
const MULAW_SEG_END = [0xff, 0x1ff, 0x3ff, 0x7ff, 0xfff, 0x1fff, 0x3fff, 0x7fff];
const MULAW_DECODE_TABLE = new Int16Array(256);
for (let i = 0; i < 256; i++) {
  const uval = ~i & 0xff;
  const sign = uval & 0x80;
  const exp = (uval & 0x70) >> 4;
  const mant = uval & 0x0f;
  const t = (((mant << 3) + MULAW_BIAS) << exp) - MULAW_BIAS;
  MULAW_DECODE_TABLE[i] = sign !== 0 ? -t : t;
}

function encodePcm16ToMulaw(pcmBuffer: ArrayBuffer): Uint8Array {
  const pcm16 = new Int16Array(pcmBuffer);
  const out = new Uint8Array(pcm16.length);
  for (let i = 0; i < pcm16.length; i++) {
    let sample = pcm16[i];
    let sign = 0;
    if (sample < 0) {
      sample = -sample;
      sign = 0x80;
    }
    if (sample > MULAW_CLIP) sample = MULAW_CLIP;
    sample += MULAW_BIAS;
    let seg = 0;
    while (seg < 8 && sample > MULAW_SEG_END[seg]) seg++;
    if (seg >= 8) {
      out[i] = (0x7f ^ sign) & 0xff;
    } else {
      const mant = (sample >> (seg + 3)) & 0x0f;
      out[i] = (((seg << 4) | mant) ^ sign ^ 0xff) & 0xff;
    }
  }
  return out;
}

function decodeMulawToPcm16Buffer(mulawBytes: Uint8Array): ArrayBuffer {
  const pcm16 = new Int16Array(mulawBytes.length);
  for (let i = 0; i < mulawBytes.length; i++) {
    pcm16[i] = MULAW_DECODE_TABLE[mulawBytes[i]];
  }
  return pcm16.buffer;
}

export type DirectGroupModeRole = 'IDLE' | 'MASTER' | 'CLIENT';
export type DirectGroupTransportMode = 'NONE' | 'WIFI_DIRECT' | 'HOTSPOT_LAN';

export interface DirectGroupRosterMember {
  id: string;
  callsign: string;
  ip?: string;
  channel?: number;
  joinedAt: number;
  batteryLevel: number;
  rank: number;
  speaking: boolean;
  role: 'MASTER' | 'CLIENT';
  lastSeenAt: number;
}

export interface DirectGroupStateSnapshot {
  active: boolean;
  transportMode: DirectGroupTransportMode;
  role: DirectGroupModeRole;
  isConnecting: boolean;
  isConnected: boolean;
  errorAlert: string | null;
  groupOwnerIp: string;
  localIp: string;
  port: number;
  channel: number;
  masterId: string | null;
  masterCallsign: string | null;
  statusMessage: string;
  roster: DirectGroupRosterMember[];
  nativePluginAvailable: boolean;
}

export interface DirectGroupAudioEvent {
  channel: number;
  seq: number;
  pcmBuffer: ArrayBuffer;
  senderId: string;
  callsign: string;
}

export interface DirectGroupControlEvent {
  id: string;
  senderId: string;
  callsign: string;
  channel: number;
  action: 'PTT_START' | 'PTT_STOP' | 'COMM_MODE_SYNC' | 'TALK_ALL';
  commMode?: 'PTT' | 'CONFERENCE';
  talkAllActive?: boolean;
  timestamp: number;
}

export interface DirectGroupChatEvent {
  id: string;
  senderId: string;
  callsign: string;
  channel: number;
  text: string;
  timestamp: number;
}

export interface DirectGroupCallbacks {
  myId: string;
  myCallsign: string;
  getChannel: () => number;
  getPasscode: () => string;
  getSpeaking: () => boolean;
  getBatteryLevel: () => number;
  onStateChanged: (snapshot: DirectGroupStateSnapshot) => void;
  onRosterSynced: (
    roster: DirectGroupRosterMember[],
    pttLock: PttFloorLockState | null,
    pttQueue: PttQueueEntry[]
  ) => void;
  onAudioFrame: (ev: DirectGroupAudioEvent) => void;
  onControlEvent: (ev: DirectGroupControlEvent) => void;
  onChatEvent: (ev: DirectGroupChatEvent) => void;
  onErrorAlert?: (message: string) => void;
  onPeerRosterUpdated?: (peers: Array<{ ip: string; callsign: string }>) => void;
}

interface NativePluginListenerHandle {
  remove: () => Promise<void>;
}

interface NativeDirectGroupPlugin {
  checkPermissions?: () => Promise<{ granted: boolean; wifiDirectSupported: boolean }>;
  requestDirectPermissions?: () => Promise<{ granted: boolean }>;
  getGroupState?: () => Promise<Record<string, unknown>>;
  autoConnectOffline?: (options: {
    channelName: string;
    passcode: string;
    stationId?: string;
  }) => Promise<Record<string, unknown>>;
  startHotspotLan?: (options: {
    channelName: string;
    passcode: string;
    stationId?: string;
  }) => Promise<Record<string, unknown>>;
  stopHotspotLan?: () => Promise<Record<string, unknown>>;
  createMasterGroup?: (options: {
    channelName: string;
    passcode: string;
    stationId?: string;
  }) => Promise<Record<string, unknown>>;
  joinMasterGroup?: (options: {
    channelName: string;
    passcode: string;
    stationId?: string;
  }) => Promise<Record<string, unknown>>;
  leaveGroup?: () => Promise<Record<string, unknown>>;
  sendPacket?: (options: {
    data?: string;
    text?: string;
    stationId?: string;
    channelName?: string;
  }) => Promise<{ ok?: boolean; success?: boolean; port?: number; targetIp?: string; txCount?: number; rxCount?: number }>;
  startNativeTx?: (options: {
    stationId: string;
    channel: string;
  }) => Promise<{ success?: boolean; active?: boolean; txCount?: number; rxCount?: number; message?: string }>;
  stopNativeTx?: () => Promise<{ success?: boolean; active?: boolean; txCount?: number; rxCount?: number }>;
  addListener?: (
    eventName: string,
    listenerFunc: (data: Record<string, unknown>) => void
  ) => NativePluginListenerHandle;
}

function registerCapacitorPlugin<T>(pluginName: string): T | null {
  if (typeof window === 'undefined' || !window.Capacitor) return null;
  try {
    if (typeof window.Capacitor.registerPlugin === 'function') {
      const reg = window.Capacitor.registerPlugin<T>(pluginName);
      if (reg) return reg;
    }
  } catch {
    // Fallback to registered Plugins map
  }
  const existing = window.Capacitor.Plugins?.[pluginName];
  if (existing) return existing as T;

  // Fallback stub if plugin is not registered on web
  return {
    addListener: (_eventName: string, _listenerFunc: (data: Record<string, unknown>) => void): NativePluginListenerHandle => {
      return {
        remove: async () => {},
      };
    },
  } as unknown as T;
}

export const directGroupPluginProxy = (): NativeDirectGroupPlugin | null =>
  registerCapacitorPlugin<NativeDirectGroupPlugin>('DirectGroup');

export function hasNativeDirectGroupPlugin(): boolean {
  if (typeof window === 'undefined') return false;
  return Boolean(
    window.Capacitor?.isNativePlatform?.() &&
      (directGroupPluginProxy()?.createMasterGroup || window.Capacitor?.Plugins?.DirectGroup)
  );
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

function extractNativeErrorMessage(err: unknown): string {
  if (typeof err === 'string' && err.trim()) return err.trim();
  if (err && typeof err === 'object') {
    const rec = err as { message?: unknown; errorMessage?: unknown };
    if (typeof rec.message === 'string' && rec.message.trim()) return rec.message.trim();
    if (typeof rec.errorMessage === 'string' && rec.errorMessage.trim()) return rec.errorMessage.trim();
  }
  return 'Aktifkan Wi-Fi dan Lokasi (GPS) HP terlebih dahulu';
}

class DirectGroupManager {
  private callbacks: DirectGroupCallbacks | null = null;
  private isActive = false;
  private transportMode: DirectGroupTransportMode = 'NONE';
  private role: DirectGroupModeRole = 'IDLE';
  private isConnecting = false;
  private isConnected = false;
  private errorAlert: string | null = null;
  private errorAlertTimer: number | null = null;

  private cachedChannel = 12;
  private cachedPasscode = PASSCODE_HARIAN;
  private groupOwnerIp = DIRECT_GROUP_GO_IP;
  private localIp = '';
  private masterId: string | null = null;
  private masterCallsign: string | null = null;
  private statusMessage = 'Siap Wi-Fi Direct P2P (:8765)';

  private peersById = new Map<string, DirectGroupRosterMember>();
  private bcFallback: BroadcastChannel | null = null;
  private presenceTimer: number | null = null;
  private txAudioSeq = 0;
  private prevMulawTx: { seq: number; channel: number; bytes: Uint8Array; ts: number } | null = null;
  private seenIds = new Set<string>();
  private seenAudioSeqBySender = new Map<string, number>();
  private txChain: Promise<void> = Promise.resolve();
  private rxChain: Promise<void> = Promise.resolve();
  private sessionGen = 0;
  private nativeEventListenerAttached = false;
  private nativeListenerHandles: NativePluginListenerHandle[] = [];

  attach(callbacks: DirectGroupCallbacks): void {
    this.callbacks = callbacks;
    this.cachedChannel = callbacks.getChannel();
    this.cachedPasscode = callbacks.getPasscode() || PASSCODE_HARIAN;
    if (!this.nativeEventListenerAttached && typeof window !== 'undefined') {
      window.addEventListener('tacticalDirectGroupEvent', this.onNativeDirectGroupEvent);
      this.nativeEventListenerAttached = true;
      const plugin = directGroupPluginProxy();
      if (plugin?.addListener && this.nativeListenerHandles.length === 0) {
        try {
          const audioHandle = plugin.addListener('onAudioRx', (payload) => {
            if (payload?.type === 'DUALCOMM_AUDIO') return;
            if (typeof payload?.text === 'string' && payload.text.startsWith('DUALCOMM_AUDIO|')) return;
            const b64 = typeof payload?.data === 'string' ? payload.data : '';
            if (b64 && this.isActive) {
              this.enqueueIncomingEncryptedBase64(b64);
            }
          });
          if (audioHandle && typeof audioHandle.remove === 'function') {
            this.nativeListenerHandles.push(audioHandle);
          }

          const peerHandle = plugin.addListener('onPeerUpdated', (payload) => {
            if (!this.callbacks) return;
            const rawPeers = Array.isArray(payload?.peers) ? payload.peers : [];
            if (payload?.isConnected === true || rawPeers.length > 0) {
              this.isActive = true;
            }
            if (!this.isActive) return;
            this.handleNativePeersUpdated(payload || {});
          });
          if (peerHandle && typeof peerHandle.remove === 'function') {
            this.nativeListenerHandles.push(peerHandle);
          }

          const stateHandle = plugin.addListener('onStateChanged', (payload) => {
            if (!this.callbacks || !payload) return;
            if (payload.isConnected === true || payload.active === true) {
              this.isActive = true;
            }
            if (!this.isActive) return;
            this.applyNativeState(payload);
          });
          if (stateHandle && typeof stateHandle.remove === 'function') {
            this.nativeListenerHandles.push(stateHandle);
          }

          const p2pStatusHandle = plugin.addListener('onP2pStatusChanged', (payload) => {
            if (!this.callbacks || !payload) return;
            if (payload.isConnected === true || payload.active === true) {
              this.isActive = true;
            }
            if (!this.isActive) return;
            this.applyNativeState(payload);
          });
          if (p2pStatusHandle && typeof p2pStatusHandle.remove === 'function') {
            this.nativeListenerHandles.push(p2pStatusHandle);
          }
        } catch {
          // Ignore listener attach error
        }
      }
    }
  }

  ingestExternalPeers(payload: Record<string, unknown>): void {
    const rawPeers = Array.isArray(payload?.peers) ? payload.peers : [];
    if (payload?.isConnected === true || rawPeers.length > 0) {
      this.isActive = true;
    }
    if (!this.isActive) return;
    this.handleNativePeersUpdated(payload || {});
  }

  ingestExternalStatus(payload: Record<string, unknown>): void {
    if (!payload) return;
    if (payload.isConnected === true || payload.active === true) {
      this.isActive = true;
    }
    if (payload.active === false && payload.isConnected === false && payload.role === 'IDLE') {
      this.isActive = false;
      this.transportMode = 'NONE';
      this.isConnected = false;
      this.isConnecting = false;
      this.role = 'IDLE';
      this.peersById.clear();
      this.callbacks?.onRosterSynced([], null, []);
      this.emitState();
      return;
    }
    if (!this.isActive) return;
    this.applyNativeState(payload);
  }

  detach(): void {
    if (this.nativeEventListenerAttached && typeof window !== 'undefined') {
      window.removeEventListener('tacticalDirectGroupEvent', this.onNativeDirectGroupEvent);
      this.nativeEventListenerAttached = false;
    }
    if (this.nativeListenerHandles.length > 0) {
      for (const handle of this.nativeListenerHandles) {
        void handle.remove().catch(() => {});
      }
      this.nativeListenerHandles = [];
    }
    this.callbacks = null;
  }

  private onNativeDirectGroupEvent = (ev: Event): void => {
    const detail = (ev as CustomEvent<Record<string, unknown>>).detail;
    if (!detail || !this.isActive || !this.callbacks) return;
    this.applyNativeState(detail);
  };

  private applyNativeState(detail: Record<string, unknown>): void {
    const incomingTransport = String(detail.transportMode || '').trim().toUpperCase();
    if (incomingTransport === 'HOTSPOT_LAN' || incomingTransport === 'WIFI_DIRECT') {
      this.transportMode = incomingTransport;
    }

    const goIp = String(detail.groupOwnerAddress || detail.ip || '').trim();
    if (goIp && goIp !== '0.0.0.0') {
      this.groupOwnerIp = goIp;
    }

    const reportedLocalIp = String(detail.localIp || '').trim();
    if (reportedLocalIp && reportedLocalIp !== '0.0.0.0') {
      this.localIp = reportedLocalIp;
    }

    const nativeConnected = detail.isConnected === true;
    const isGroupOwner = detail.isGroupOwner === true;
    const nativeRole = String(detail.role || '').trim().toUpperCase();

    if (typeof detail.isConnected === 'boolean') {
      this.isConnected = nativeConnected;
      if (nativeConnected) {
        this.isConnecting = false;
      } else if (detail.isScanning === true || nativeRole === 'SCANNING') {
        this.isConnecting = true;
      }
    }

    // Tetapkan peran HANYA dari konfirmasi WifiP2pInfo nyata (HOST vs CLIENT), jangan menebak sebelum groupFormed
    if (nativeConnected) {
      if (isGroupOwner || nativeRole === 'MASTER') {
        this.role = 'MASTER';
        this.masterId = this.callbacks?.myId || null;
        this.masterCallsign = this.callbacks?.myCallsign || null;
        if (!this.localIp) {
          this.localIp = this.groupOwnerIp || DIRECT_GROUP_GO_IP;
        }
      } else {
        this.role = 'CLIENT';
      }
    } else if (nativeRole === 'CLIENT') {
      this.role = 'CLIENT';
    } else if (nativeRole === 'MASTER_PENDING') {
      this.role = 'MASTER';
      this.isConnecting = true;
      this.isConnected = false;
    } else if (nativeRole === 'SCANNING' || nativeRole === 'IDLE') {
      this.role = 'IDLE';
    }

    if (typeof detail.statusMessage === 'string' && detail.statusMessage.trim()) {
      const rosterCount = this.getRosterList().length;
      if (rosterCount > 0 && nativeConnected) {
        this.statusMessage = `TERHUBUNG (${rosterCount + 1} HP) • SIAP TX/RX`;
      } else {
        this.statusMessage = detail.statusMessage.trim();
      }
    }

    this.emitState();
  }

  private handleNativePeersUpdated(payload: Record<string, unknown>): void {
    if (!this.isActive || !this.callbacks) return;
    const rawPeers = Array.isArray(payload.peers)
      ? (payload.peers as Array<{
          ip?: unknown;
          stationId?: unknown;
          callsign?: unknown;
          channel?: unknown;
          role?: unknown;
        }>)
      : [];

    const now = Date.now();
    const incomingNativeIds = new Set<string>();
    const currentChannelStr = String(this.cachedChannel);

    for (const raw of rawPeers) {
      const peerIp = String(raw?.ip || '').trim();
      if (!peerIp || peerIp === this.localIp) continue;
      const peerChannelRaw = String(raw?.channel || '').replace(/[^0-9]/g, '');
      if (peerChannelRaw && peerChannelRaw !== currentChannelStr) continue;

      const rawName = String(raw?.stationId || raw?.callsign || '').trim().toUpperCase();
      const callsign = (rawName || `UNIT-${peerIp.split('.').pop() || 'P2P'}`).slice(0, 14);
      const nativeRole: 'MASTER' | 'CLIENT' =
        String(raw?.role || '').toUpperCase() === 'MASTER' || peerIp === DIRECT_GROUP_GO_IP
          ? 'MASTER'
          : 'CLIENT';

      // Cocokkan dengan entri presence terenkripsi agar satu HP tidak muncul ganda di slot #02/#03
      let matchedExistingKey: string | null = null;
      for (const [key, member] of this.peersById.entries()) {
        if (
          member.ip === peerIp ||
          (member.callsign === callsign && !key.startsWith('p2p-'))
        ) {
          matchedExistingKey = key;
          break;
        }
      }

      if (matchedExistingKey) {
        const existing = this.peersById.get(matchedExistingKey)!;
        this.peersById.set(matchedExistingKey, {
          ...existing,
          callsign,
          ip: peerIp,
          channel: this.cachedChannel,
          role: nativeRole,
          lastSeenAt: now,
        });
        // Hapus alias p2p- lama bila sudah digabung ke ID perangkat
        const aliasId = `p2p-${peerIp}`;
        if (matchedExistingKey !== aliasId) {
          this.peersById.delete(aliasId);
        }
        incomingNativeIds.add(matchedExistingKey);
      } else {
        const nativeId = `p2p-${peerIp}`;
        const existing = this.peersById.get(nativeId);
        this.peersById.set(nativeId, {
          id: nativeId,
          callsign,
          ip: peerIp,
          channel: this.cachedChannel,
          joinedAt: existing?.joinedAt ?? now,
          batteryLevel: existing?.batteryLevel ?? 100,
          rank: 1,
          speaking: existing?.speaking ?? false,
          role: nativeRole,
          lastSeenAt: now,
        });
        incomingNativeIds.add(nativeId);
      }

      if (nativeRole === 'MASTER') {
        this.masterCallsign = callsign;
        this.groupOwnerIp = peerIp;
      }
    }

    // Bersihkan peer native-only yang sudah tidak dilaporkan oleh beacon UDP
    for (const key of Array.from(this.peersById.keys())) {
      if (key.startsWith('p2p-') && !incomingNativeIds.has(key)) {
        this.peersById.delete(key);
      }
    }

    const roster = this.getRosterList();
    if (roster.length > 0) {
      this.isConnected = true;
      this.isConnecting = false;
      this.statusMessage = `TERHUBUNG (${roster.length + 1} HP) • SIAP TX/RX`;
    } else if (this.isConnected) {
      this.statusMessage = 'TERHUBUNG • MENUNGGU REKAN...';
    }

    this.callbacks?.onRosterSynced(roster, null, []);
    this.emitState();
  }

  async createMasterGroup(channel: number, passcode: string): Promise<void> {
    if (!this.callbacks) return;
    this.resetTransport();
    const myGen = ++this.sessionGen;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.transportMode = 'WIFI_DIRECT';
    this.role = 'MASTER';
    this.isConnecting = true;
    this.isConnected = false;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.groupOwnerIp = DIRECT_GROUP_GO_IP;
    this.localIp = '';
    this.masterId = this.callbacks.myId;
    this.masterCallsign = this.callbacks.myCallsign;
    this.peersById.clear();
    this.seenAudioSeqBySender.clear();
    this.statusMessage = 'MEMBENTUK GRUP (HP-1 INDUK)...';
    this.setupTransportLoops();
    this.emitState();

    void this.warmCrypto();

    const isPluginAvail = typeof window !== 'undefined' && (window.Capacitor as any)?.isPluginAvailable?.('DirectGroup');
    if (!isPluginAvail && window.Capacitor?.isNativePlatform?.()) {
      this.statusMessage = 'Plugin DirectGroup belum terpasang di APK';
      this.emitState();
      return;
    }

    const plugin = directGroupPluginProxy();
    if (plugin?.createMasterGroup) {
      try {
        const res = await plugin.createMasterGroup({
          channelName: `CH${channel}`,
          passcode: this.cachedPasscode,
          stationId: this.callbacks.myCallsign,
        });
        if (myGen !== this.sessionGen || !this.isActive) return;
        if (res && res.success === false && typeof res.message === 'string') {
          this.abortWithNativeError(res.message);
          return;
        }
        this.applyNativeState(res || {});
      } catch (err) {
        if (myGen !== this.sessionGen || !this.isActive) return;
        this.abortWithNativeError(extractNativeErrorMessage(err));
        return;
      }
    } else {
      this.role = 'MASTER';
      this.localIp = DIRECT_GROUP_GO_IP;
      this.isConnected = true;
      this.isConnecting = false;
      this.statusMessage = `TERHUBUNG • MENUNGGU REKAN...`;
      this.emitState();
    }

    this.sendPresencePacket();
  }

  async joinMasterGroup(channel: number, passcode: string): Promise<void> {
    if (!this.callbacks) return;
    this.resetTransport();
    this.sessionGen += 1;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.transportMode = 'WIFI_DIRECT';
    this.role = 'IDLE';
    this.isConnecting = true;
    this.isConnected = false;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.groupOwnerIp = DIRECT_GROUP_GO_IP;
    this.localIp = '';
    this.masterId = null;
    this.masterCallsign = null;
    this.peersById.clear();
    this.seenAudioSeqBySender.clear();
    this.statusMessage = `MENCARI REKAN (CH ${String(channel).padStart(2, '0')})...`;
    this.setupTransportLoops();
    this.emitState();

    void this.warmCrypto();

    const isPluginAvail = typeof window !== 'undefined' && (window.Capacitor as any)?.isPluginAvailable?.('DirectGroup');
    if (!isPluginAvail && window.Capacitor?.isNativePlatform?.()) {
      this.statusMessage = 'Plugin DirectGroup belum terpasang di APK';
      this.emitState();
      return;
    }

    const plugin = directGroupPluginProxy();
    if (plugin?.joinMasterGroup) {
      try {
        const res = await plugin.joinMasterGroup({
          channelName: `CH${channel}`,
          passcode: this.cachedPasscode,
          stationId: this.callbacks.myCallsign,
        });
        if (res && res.success === false && typeof res.message === 'string') {
          this.abortWithNativeError(res.message);
          return;
        }
        this.applyNativeState(res || {});
      } catch (err) {
        this.abortWithNativeError(extractNativeErrorMessage(err));
        return;
      }
    } else {
      this.role = 'CLIENT';
      this.isConnected = true;
      this.isConnecting = false;
      this.statusMessage = `Siap TX/RX P2P (:${DIRECT_GROUP_PORT})`;
      this.emitState();
    }

    this.sendPresencePacket();
  }

  async autoConnectOffline(channel: number, passcode: string): Promise<void> {
    if (!this.callbacks) return;
    this.resetTransport();
    const myGen = ++this.sessionGen;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.transportMode = 'WIFI_DIRECT';
    this.role = 'IDLE';
    this.isConnecting = true;
    this.isConnected = false;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.groupOwnerIp = DIRECT_GROUP_GO_IP;
    this.localIp = '';
    this.masterId = null;
    this.masterCallsign = null;
    this.peersById.clear();
    this.seenAudioSeqBySender.clear();
    this.statusMessage = 'MENCARI REKAN...';
    this.setupTransportLoops();
    this.emitState();

    void this.warmCrypto();

    const isNative = Boolean(typeof window !== 'undefined' && window.Capacitor?.isNativePlatform?.());
    const isPluginAvail = typeof window !== 'undefined' && (window.Capacitor as any)?.isPluginAvailable?.('DirectGroup');
    if (!isPluginAvail && isNative) {
      this.statusMessage = 'Plugin DirectGroup belum terpasang di APK';
      this.emitState();
      return;
    }

    const plugin = directGroupPluginProxy();
    if (plugin?.autoConnectOffline) {
      try {
        const res = await plugin.autoConnectOffline({
          channelName: `CH${channel}`,
          passcode: this.cachedPasscode,
          stationId: this.callbacks.myCallsign,
        });
        if (myGen !== this.sessionGen || !this.isActive) return;
        if (res && res.success === false && typeof res.message === 'string') {
          this.abortWithNativeError(res.message);
          return;
        }
        if (res) {
          this.applyNativeState(res);
        }
      } catch (err) {
        if (myGen !== this.sessionGen || !this.isActive) return;
        this.abortWithNativeError(extractNativeErrorMessage(err));
        return;
      }
      this.sendPresencePacket();
      return;
    }

    // Fallback Web Preview saja (jika dijalankan di browser non-APK)
    await new Promise((r) => setTimeout(r, 5000));
    if (myGen !== this.sessionGen || !this.isActive) return;
    if (!this.isConnected && this.peersById.size === 0) {
      this.role = 'MASTER';
      this.localIp = DIRECT_GROUP_GO_IP;
      this.isConnected = true;
      this.isConnecting = false;
      this.statusMessage = 'TERHUBUNG • MENUNGGU REKAN...';
      this.emitState();
    }
    this.sendPresencePacket();
  }

  async startHotspotLan(channel: number, passcode: string): Promise<void> {
    if (!this.callbacks) return;
    this.resetTransport();
    const myGen = ++this.sessionGen;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.transportMode = 'HOTSPOT_LAN';
    this.role = 'CLIENT';
    this.isConnecting = false;
    this.isConnected = true;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.groupOwnerIp = '';
    this.localIp = '';
    this.masterId = null;
    this.masterCallsign = null;
    this.peersById.clear();
    this.seenAudioSeqBySender.clear();
    this.statusMessage = 'Hotspot / LAN aktif — mencari rekan...';
    this.setupTransportLoops();
    this.emitState();

    void this.warmCrypto();

    const plugin = directGroupPluginProxy();
    if (plugin?.startHotspotLan) {
      try {
        const res = await plugin.startHotspotLan({
          channelName: `CH${channel}`,
          passcode: this.cachedPasscode,
          stationId: this.callbacks.myCallsign,
        });
        if (myGen !== this.sessionGen || !this.isActive) return;
        if (res && res.success === false && typeof res.message === 'string') {
          this.abortWithNativeError(res.message);
          return;
        }
        if (res) {
          this.applyNativeState(res);
        }
      } catch (err) {
        if (myGen !== this.sessionGen || !this.isActive) return;
        this.abortWithNativeError(extractNativeErrorMessage(err));
        return;
      }
    }

    this.sendPresencePacket();
  }

  async stopHotspotLan(): Promise<void> {
    this.sessionGen += 1;
    this.isActive = false;
    this.transportMode = 'NONE';
    this.role = 'IDLE';
    this.isConnecting = false;
    this.isConnected = false;
    this.localIp = '';
    this.groupOwnerIp = '';
    this.masterId = null;
    this.masterCallsign = null;
    this.peersById.clear();
    this.seenAudioSeqBySender.clear();
    this.resetTransport();

    const plugin = directGroupPluginProxy();
    if (plugin?.stopHotspotLan) {
      try {
        await plugin.stopHotspotLan();
      } catch {
        // Ignore native cleanup errors
      }
    }

    this.statusMessage = 'Mode Hotspot / LAN nonaktif';
    this.callbacks?.onRosterSynced([], null, []);
    this.emitState();
  }

  async leaveGroup(): Promise<void> {
    this.sessionGen += 1;
    this.isActive = false;
    this.transportMode = 'NONE';
    this.role = 'IDLE';
    this.isConnecting = false;
    this.isConnected = false;
    this.localIp = '';
    this.masterId = null;
    this.masterCallsign = null;
    this.peersById.clear();
    this.seenAudioSeqBySender.clear();
    this.resetTransport();

    const plugin = directGroupPluginProxy();
    if (plugin?.leaveGroup) {
      try {
        await plugin.leaveGroup();
      } catch {
        // Ignore native cleanup errors
      }
    }

    this.statusMessage = 'Siap Wi-Fi Direct P2P (:8765)';
    this.callbacks?.onRosterSynced([], null, []);
    this.emitState();
  }

  updateSessionCredentials(channel: number, passcode: string, callsign?: string): void {
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    if (this.callbacks && callsign) {
      this.callbacks.myCallsign = callsign;
    }
    void this.warmCrypto();
    if (this.isActive) {
      this.sendPresencePacket();
    }
  }

  getSnapshot(): DirectGroupStateSnapshot {
    const list = this.getRosterList();
    return {
      active: this.isActive,
      transportMode: this.transportMode,
      role: this.role,
      isConnecting: this.isConnecting,
      isConnected: this.isConnected,
      errorAlert: this.errorAlert,
      groupOwnerIp: this.groupOwnerIp,
      localIp: this.localIp,
      port: DIRECT_GROUP_PORT,
      channel: this.cachedChannel,
      masterId: this.masterId,
      masterCallsign: this.masterCallsign,
      statusMessage: this.statusMessage,
      roster: Array.isArray(list) ? list : [],
      nativePluginAvailable: hasNativeDirectGroupPlugin(),
    };
  }

  dismissErrorAlert(): void {
    this.clearErrorAlertSilent();
    this.emitState();
  }

  private clearErrorAlertSilent(): void {
    if (this.errorAlertTimer !== null) {
      window.clearTimeout(this.errorAlertTimer);
      this.errorAlertTimer = null;
    }
    this.errorAlert = null;
  }

  private abortWithNativeError(message: string): void {
    this.sessionGen += 1;
    this.isActive = false;
    this.transportMode = 'NONE';
    this.role = 'IDLE';
    this.isConnecting = false;
    this.isConnected = false;
    this.resetTransport();
    this.statusMessage = message;
    this.errorAlert = message;
    if (this.errorAlertTimer !== null) {
      window.clearTimeout(this.errorAlertTimer);
    }
    this.errorAlertTimer = window.setTimeout(() => {
      this.errorAlertTimer = null;
      this.errorAlert = null;
      this.emitState();
    }, 6500);
    this.emitState();
    this.callbacks?.onErrorAlert?.(message);
  }

  sendAudioFrame(channel: number, pcmBuffer: ArrayBuffer, externalSeq?: number): void {
    if (!this.isActive || !this.callbacks) return;
    if (pcmBuffer.byteLength < 2) return;
    const ch = Math.max(1, Math.min(255, channel));
    const seqNum = externalSeq !== undefined ? externalSeq & 0xffff : this.txAudioSeq & 0xffff;
    this.txAudioSeq = (seqNum + 1) & 0xffff;

    const curMulaw = encodePcm16ToMulaw(pcmBuffer);
    if (curMulaw.length === 0) return;

    const now = Date.now();
    const prev = this.prevMulawTx;
    const canPiggyback =
      Boolean(prev) &&
      prev!.channel === ch &&
      prev!.bytes.length === curMulaw.length &&
      now - prev!.ts <= 250 &&
      ((seqNum - prev!.seq + 65536) & 0xffff) === 1;

    const idBytes = textEncoder.encode(this.callbacks.myId.slice(0, 24));
    const csBytes = textEncoder.encode(this.callbacks.myCallsign.slice(0, 16));
    const headerLen = 7 + idBytes.byteLength + csBytes.byteLength;
    const totalLen = headerLen + curMulaw.length + (canPiggyback ? prev!.bytes.length : 0);

    const pkt = new Uint8Array(totalLen);
    pkt[0] = DG_TYPE_AUDIO_FEC;
    pkt[1] = ch;
    pkt[2] = (seqNum >> 8) & 0xff;
    pkt[3] = seqNum & 0xff;
    pkt[4] = canPiggyback ? 1 : 0;
    pkt[5] = idBytes.byteLength;
    pkt.set(idBytes, 6);
    pkt[6 + idBytes.byteLength] = csBytes.byteLength;
    pkt.set(csBytes, 7 + idBytes.byteLength);
    pkt.set(curMulaw, headerLen);
    if (canPiggyback && prev) {
      pkt.set(prev.bytes, headerLen + curMulaw.length);
    }

    this.prevMulawTx = { seq: seqNum, channel: ch, bytes: curMulaw, ts: now };
    this.enqueueEncryptedSend(pkt);
  }

  sendControl(
    channel: number,
    action: 'PTT_START' | 'PTT_STOP' | 'COMM_MODE_SYNC' | 'TALK_ALL',
    extra?: { commMode?: 'PTT' | 'CONFERENCE'; talkAllActive?: boolean }
  ): void {
    if (!this.isActive || !this.callbacks) return;
    const now = Date.now();
    const id = `${this.callbacks.myId}-${action}-${now}-${Math.random().toString(36).slice(2, 6)}`;
    const jsonBytes = textEncoder.encode(
      JSON.stringify({
        id,
        senderId: this.callbacks.myId,
        callsign: this.callbacks.myCallsign,
        channel,
        action,
        commMode: extra?.commMode,
        talkAllActive: extra?.talkAllActive,
        timestamp: now,
      })
    );
    const pkt = new Uint8Array(1 + jsonBytes.byteLength);
    pkt[0] = DG_TYPE_CONTROL;
    pkt.set(jsonBytes, 1);
    this.enqueueEncryptedSend(pkt);
  }

  sendChat(channel: number, text: string, msgId?: string): void {
    if (!this.isActive || !this.callbacks) return;
    const trimmed = text.trim();
    if (!trimmed) return;
    const id = msgId || `${this.callbacks.myId}-dgchat-${Date.now()}`;
    const jsonBytes = textEncoder.encode(
      JSON.stringify({
        id,
        senderId: this.callbacks.myId,
        callsign: this.callbacks.myCallsign,
        channel,
        text: trimmed,
        timestamp: Date.now(),
      })
    );
    const pkt = new Uint8Array(1 + jsonBytes.byteLength);
    pkt[0] = DG_TYPE_CHAT;
    pkt.set(jsonBytes, 1);
    this.enqueueEncryptedSend(pkt);
  }

  private setupTransportLoops(): void {
    if (!this.bcFallback && typeof BroadcastChannel !== 'undefined') {
      try {
        const bc = new BroadcastChannel('dualcomm_direct_group_udp_v1');
        bc.onmessage = (ev) => {
          const data = ev.data as { b64?: string; fromId?: string } | undefined;
          if (!data?.b64 || data.fromId === this.callbacks?.myId) return;
          this.enqueueIncomingEncryptedBase64(data.b64);
        };
        this.bcFallback = bc;
      } catch {
        this.bcFallback = null;
      }
    }

    if (this.presenceTimer === null) {
      this.presenceTimer = window.setInterval(() => {
        if (!this.isActive || !this.callbacks) return;
        this.pruneStalePeers();
        this.sendPresencePacket();
      }, DIRECT_PRESENCE_INTERVAL_MS);
    }
  }

  private sendPresencePacket(): void {
    if (!this.isActive || !this.callbacks) return;
    const jsonBytes = textEncoder.encode(
      JSON.stringify({
        senderId: this.callbacks.myId,
        callsign: this.callbacks.myCallsign,
        channel: this.cachedChannel,
        speaking: this.callbacks.getSpeaking(),
        role: this.role === 'MASTER' ? 'MASTER' : 'CLIENT',
        timestamp: Date.now(),
      })
    );
    const pkt = new Uint8Array(1 + jsonBytes.byteLength);
    pkt[0] = DG_TYPE_PRESENCE;
    pkt.set(jsonBytes, 1);
    this.enqueueEncryptedSend(pkt);
  }

  private pruneStalePeers(): void {
    const now = Date.now();
    let changed = false;
    for (const [id, peer] of this.peersById.entries()) {
      if (now - peer.lastSeenAt > DIRECT_PEER_STALE_MS) {
        this.peersById.delete(id);
        changed = true;
      }
    }
    if (changed && this.callbacks) {
      const roster = this.getRosterList();
      this.callbacks.onRosterSynced(roster, null, []);
      this.emitState();
    }
  }

  private getRosterList(): DirectGroupRosterMember[] {
    const list: DirectGroupRosterMember[] = [];
    for (const p of this.peersById.values()) {
      if (p.channel === undefined || p.channel === this.cachedChannel) {
        list.push({ ...p });
      }
    }
    list.sort((a, b) => a.callsign.localeCompare(b.callsign));
    return list;
  }

  private async warmCrypto(): Promise<void> {
    const secret = buildClusterSecret(this.cachedPasscode, this.cachedChannel);
    await Promise.all([
      getOrDeriveTacticalAesKey(secret),
      getOrComputeClusterTag(secret),
    ]);
  }

  private enqueueEncryptedSend(innerPacket: Uint8Array): void {
    if (!this.isActive) return;
    const gen = this.sessionGen;
    const secret = buildClusterSecret(this.cachedPasscode, this.cachedChannel);
    this.txChain = this.txChain
      .then(async () => {
        if (!this.isActive || gen !== this.sessionGen) return;
        await this.encryptAndSendImmediate(innerPacket, secret);
      })
      .catch(() => {});
  }

  private async encryptAndSendImmediate(
    innerPacket: Uint8Array,
    secretOverride?: string
  ): Promise<void> {
    const secret = secretOverride || buildClusterSecret(this.cachedPasscode, this.cachedChannel);
    const encrypted = await encryptBinaryPacketAesGcm(innerPacket, secret);
    if (!encrypted) return;

    const envelope = new Uint8Array(1 + encrypted.byteLength);
    envelope[0] = DG_ENVELOPE_MAGIC;
    envelope.set(encrypted, 1);
    const b64 = bytesToBase64(envelope);

    const plugin = directGroupPluginProxy();
    if (plugin?.sendPacket) {
      try {
        void plugin.sendPacket({
          data: b64,
          stationId: this.callbacks?.myCallsign,
          channelName: `CH${this.cachedChannel}`,
        });
      } catch {
        // Ignore UDP queue error
      }
    }

    if (this.bcFallback && this.callbacks) {
      try {
        this.bcFallback.postMessage({
          b64,
          fromId: this.callbacks.myId,
        });
      } catch {
        // Ignore BroadcastChannel error
      }
    }
  }

  private enqueueIncomingEncryptedBase64(b64: string): void {
    const bytes = base64ToBytes(b64);
    if (bytes) {
      this.enqueueIncomingEncryptedBytes(bytes);
    }
  }

  private enqueueIncomingEncryptedBytes(envelope: Uint8Array): void {
    if (!this.isActive || !this.callbacks) return;
    if (envelope.byteLength < 33 || envelope[0] !== DG_ENVELOPE_MAGIC) return;

    const gen = this.sessionGen;
    const secret = buildClusterSecret(this.cachedPasscode, this.cachedChannel);
    const cipherPayload = envelope.subarray(1);

    this.rxChain = this.rxChain
      .then(async () => {
        if (!this.isActive || !this.callbacks || gen !== this.sessionGen) return;
        const plain = await decryptBinaryPacketAesGcm(cipherPayload, secret);
        if (!plain || plain.byteLength < 2) return;
        if (!this.isActive || !this.callbacks || gen !== this.sessionGen) return;
        this.handleDecryptedPacket(plain);
      })
      .catch(() => {});
  }

  private handleDecryptedPacket(bytes: Uint8Array): void {
    if (!this.isActive || !this.callbacks) return;
    const type = bytes[0];
    const now = Date.now();

    if (type === DG_TYPE_PRESENCE) {
      try {
        const data = JSON.parse(textDecoder.decode(bytes.subarray(1))) as {
          senderId?: string;
          callsign?: string;
          channel?: number;
          speaking?: boolean;
          role?: 'MASTER' | 'CLIENT';
        };
        const senderId = String(data.senderId || '').trim();
        if (!senderId || senderId === this.callbacks.myId) return;
        if (Number(data.channel) !== this.cachedChannel) return;

        const senderCs = String(data.callsign || senderId).toUpperCase().slice(0, 14);
        const remoteRole = data.role === 'MASTER' ? 'MASTER' : 'CLIENT';
        if (remoteRole === 'MASTER') {
          this.masterId = senderId;
          this.masterCallsign = senderCs;
          this.isConnected = true;
          this.isConnecting = false;
        }

        // Gabungkan jika sebelumnya sudah tercatat sebagai p2p-<ip> dari beacon UDP native
        let existingIp: string | undefined;
        for (const [key, peer] of this.peersById.entries()) {
          if (key.startsWith('p2p-') && peer.callsign === senderCs) {
            existingIp = peer.ip;
            this.peersById.delete(key);
          }
        }
        const prevEntry = this.peersById.get(senderId);

        this.peersById.set(senderId, {
          id: senderId,
          callsign: senderCs,
          ip: prevEntry?.ip || existingIp || (remoteRole === 'MASTER' ? this.groupOwnerIp : undefined),
          channel: this.cachedChannel,
          joinedAt: prevEntry?.joinedAt ?? now,
          batteryLevel: 100,
          rank: 1,
          speaking: Boolean(data.speaking),
          role: remoteRole,
          lastSeenAt: now,
        });
        const roster = this.getRosterList();
        if (roster.length > 0) {
          this.isConnected = true;
          this.isConnecting = false;
          this.statusMessage = `TERHUBUNG (${roster.length + 1} HP) • SIAP TX/RX`;
        }
        this.callbacks.onRosterSynced(roster, null, []);
        this.emitState();
      } catch {
        // Ignore malformed presence
      }
      return;
    }

    if (type === DG_TYPE_AUDIO_FEC) {
      if (bytes.byteLength < 10) return;
      const ch = bytes[1];
      if (ch !== this.cachedChannel) return;
      const curSeq = ((bytes[2] << 8) | bytes[3]) & 0xffff;
      const hasPrev = bytes[4] === 1;
      const idLen = bytes[5];
      if (7 + idLen >= bytes.byteLength) return;
      const senderId = textDecoder.decode(bytes.subarray(6, 6 + idLen));
      if (!senderId || senderId === this.callbacks.myId) return;

      // Deduplicate broadcast + GO relay dual delivery
      const prevSeq = this.seenAudioSeqBySender.get(senderId);
      if (prevSeq === curSeq) return;
      this.seenAudioSeqBySender.set(senderId, curSeq);

      const csLen = bytes[6 + idLen];
      const headerLen = 7 + idLen + csLen;
      if (headerLen >= bytes.byteLength) return;
      const callsign = textDecoder.decode(bytes.subarray(7 + idLen, headerLen)) || 'UNIT';
      const payloadLen = bytes.byteLength - headerLen;
      if (hasPrev && (payloadLen < 2 || payloadLen % 2 !== 0)) return;
      const frameLen = hasPrev ? payloadLen >> 1 : payloadLen;
      if (frameLen <= 0) return;

      this.isConnected = true;
      this.isConnecting = false;

      const curMulaw = bytes.subarray(headerLen, headerLen + frameLen);
      this.callbacks.onAudioFrame({
        channel: ch,
        seq: curSeq,
        pcmBuffer: decodeMulawToPcm16Buffer(curMulaw),
        senderId,
        callsign,
      });
      return;
    }

    if (type === DG_TYPE_CONTROL) {
      try {
        const data = JSON.parse(textDecoder.decode(bytes.subarray(1))) as DirectGroupControlEvent;
        if (!data.senderId || data.senderId === this.callbacks.myId) return;
        if (Number(data.channel) !== this.cachedChannel) return;
        if (this.seenIds.has(data.id)) return;
        this.markSeen(data.id);
        this.callbacks.onControlEvent(data);
      } catch {
        // Ignore
      }
      return;
    }

    if (type === DG_TYPE_CHAT) {
      try {
        const data = JSON.parse(textDecoder.decode(bytes.subarray(1))) as DirectGroupChatEvent;
        if (!data.senderId || data.senderId === this.callbacks.myId) return;
        if (Number(data.channel) !== this.cachedChannel) return;
        if (this.seenIds.has(data.id)) return;
        this.markSeen(data.id);
        this.callbacks.onChatEvent(data);
      } catch {
        // Ignore
      }
    }
  }

  private markSeen(id: string): void {
    this.seenIds.add(id);
    if (this.seenIds.size > 200) {
      const oldest = this.seenIds.values().next().value;
      if (oldest) this.seenIds.delete(oldest);
    }
  }

  private resetTransport(): void {
    if (this.presenceTimer !== null) {
      window.clearInterval(this.presenceTimer);
      this.presenceTimer = null;
    }
    if (this.bcFallback) {
      try {
        this.bcFallback.close();
      } catch {
        // Ignore
      }
      this.bcFallback = null;
    }
  }

  private emitState(): void {
    this.callbacks?.onStateChanged(this.getSnapshot());
  }
}

export const directGroupManager = new DirectGroupManager();
