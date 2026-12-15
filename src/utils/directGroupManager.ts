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

export interface DirectGroupRosterMember {
  id: string;
  callsign: string;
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
  role: DirectGroupModeRole;
  isConnecting: boolean;
  isConnected: boolean;
  errorAlert: string | null;
  groupOwnerIp: string;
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
  createMasterGroup?: (options: { channelName: string; passcode: string }) => Promise<Record<string, unknown>>;
  joinMasterGroup?: (options: { channelName: string; passcode: string }) => Promise<Record<string, unknown>>;
  leaveGroup?: () => Promise<Record<string, unknown>>;
  sendPacket?: (options: {
    data?: string;
    text?: string;
  }) => Promise<{ ok: boolean; port: number; targetIp: string }>;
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

const directGroupPluginProxy = (): NativeDirectGroupPlugin | null =>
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
  private role: DirectGroupModeRole = 'IDLE';
  private isConnecting = false;
  private isConnected = false;
  private errorAlert: string | null = null;
  private errorAlertTimer: number | null = null;

  private cachedChannel = 12;
  private cachedPasscode = PASSCODE_HARIAN;
  private groupOwnerIp = DIRECT_GROUP_GO_IP;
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
  private nativeAudioListenerHandle: NativePluginListenerHandle | null = null;

  attach(callbacks: DirectGroupCallbacks): void {
    this.callbacks = callbacks;
    this.cachedChannel = callbacks.getChannel();
    this.cachedPasscode = callbacks.getPasscode() || PASSCODE_HARIAN;
    if (!this.nativeEventListenerAttached && typeof window !== 'undefined') {
      window.addEventListener('tacticalDirectGroupEvent', this.onNativeDirectGroupEvent);
      this.nativeEventListenerAttached = true;
      const plugin = directGroupPluginProxy();
      if (plugin?.addListener && !this.nativeAudioListenerHandle) {
        try {
          const handle = plugin.addListener('onAudioRx', (payload) => {
            const b64 = typeof payload?.data === 'string' ? payload.data : '';
            if (b64 && this.isActive) {
              this.enqueueIncomingEncryptedBase64(b64);
            }
          });
          if (handle && typeof handle.remove === 'function') {
            this.nativeAudioListenerHandle = handle;
          }
          plugin.addListener('onPeerUpdated', (payload) => {
            const count = Number(payload?.count || 1);
            const peers = (payload?.peers as Array<{ ip: string; callsign: string }>) || [];
            if (this.callbacks?.onPeerRosterUpdated) {
              this.callbacks.onPeerRosterUpdated(peers);
            }
            this.statusMessage = `TERHUBUNG (${count} HP) • SIAP TX/RX`;
            this.isConnected = true;
            this.isConnecting = false;
            this.emitState();
          });
        } catch {
          // Ignore listener attach error
        }
      }
    }
  }

  detach(): void {
    if (this.nativeEventListenerAttached && typeof window !== 'undefined') {
      window.removeEventListener('tacticalDirectGroupEvent', this.onNativeDirectGroupEvent);
      this.nativeEventListenerAttached = false;
    }
    if (this.nativeAudioListenerHandle) {
      void this.nativeAudioListenerHandle.remove().catch(() => {});
      this.nativeAudioListenerHandle = null;
    }
    this.callbacks = null;
  }

  private onNativeDirectGroupEvent = (ev: Event): void => {
    const detail = (ev as CustomEvent<Record<string, unknown>>).detail;
    if (!detail || !this.isActive || !this.callbacks) return;

    const goIp = String(detail.groupOwnerAddress || '').trim();
    if (goIp && goIp !== '0.0.0.0') {
      this.groupOwnerIp = goIp;
    }
    if (typeof detail.isConnected === 'boolean') {
      this.isConnected = detail.isConnected;
      if (detail.isConnected) {
        this.isConnecting = false;
      }
    }
    if (typeof detail.statusMessage === 'string' && detail.statusMessage.trim()) {
      this.statusMessage = detail.statusMessage;
    }
    this.emitState();
  };

  async createMasterGroup(channel: number, passcode: string): Promise<void> {
    if (!this.callbacks) return;
    this.resetTransport();
    this.sessionGen += 1;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.role = 'MASTER';
    this.isConnecting = false;
    this.isConnected = true;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.groupOwnerIp = DIRECT_GROUP_GO_IP;
    this.masterId = this.callbacks.myId;
    this.masterCallsign = this.callbacks.myCallsign;
    this.peersById.clear();
    this.seenAudioSeqBySender.clear();
    this.statusMessage = `MASTER P2P aktif (${DIRECT_GROUP_GO_IP}:${DIRECT_GROUP_PORT})`;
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
        });
        const reportedIp = String(res?.groupOwnerAddress || res?.ip || DIRECT_GROUP_GO_IP);
        this.groupOwnerIp = reportedIp || DIRECT_GROUP_GO_IP;
        this.isConnected = true;
        this.isConnecting = false;
        this.statusMessage = `MASTER P2P aktif (${this.groupOwnerIp}:${DIRECT_GROUP_PORT})`;
        this.emitState();
      } catch (err) {
        this.abortWithNativeError(extractNativeErrorMessage(err));
        return;
      }
    }

    this.sendPresencePacket();
  }

  async joinMasterGroup(channel: number, passcode: string): Promise<void> {
    if (!this.callbacks) return;
    this.resetTransport();
    this.sessionGen += 1;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.role = 'CLIENT';
    this.isConnecting = true;
    this.isConnected = false;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.groupOwnerIp = DIRECT_GROUP_GO_IP;
    this.masterId = null;
    this.masterCallsign = null;
    this.peersById.clear();
    this.seenAudioSeqBySender.clear();
    this.statusMessage = `Menyambung P2P (${DIRECT_GROUP_GO_IP}:${DIRECT_GROUP_PORT})...`;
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
        });
        const reportedIp = String(res?.groupOwnerAddress || res?.ip || DIRECT_GROUP_GO_IP);
        if (reportedIp) this.groupOwnerIp = reportedIp;
        this.isConnected = Boolean(res?.isConnected);
        this.isConnecting = !this.isConnected;
        this.statusMessage = this.isConnected
          ? `Terhubung P2P (${this.groupOwnerIp}:${DIRECT_GROUP_PORT})`
          : `Memindai grup P2P (CH ${String(channel).padStart(2, '0')})...`;
        this.emitState();
      } catch (err) {
        this.abortWithNativeError(extractNativeErrorMessage(err));
        return;
      }
    } else {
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
    this.sessionGen += 1;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.role = 'CLIENT';
    this.isConnecting = true;
    this.isConnected = false;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.statusMessage = 'MENCARI REKAN...';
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
        });
        if (res && res.success === false && typeof res.message === 'string') {
          this.abortWithNativeError(res.message);
          return;
        }
      } catch (err) {
        // ignore join error for scan phase
      }
    }

    await new Promise((r) => setTimeout(r, 2500));

    if (this.isActive && !this.isConnected) {
      this.role = 'MASTER';
      this.statusMessage = 'MEMBENTUK GRUP OFFLINE...';
      this.emitState();
      if (plugin?.createMasterGroup) {
        try {
          const res = await plugin.createMasterGroup({
            channelName: `CH${channel}`,
            passcode: this.cachedPasscode,
          });
          if (res && res.success === false && typeof res.message === 'string') {
            this.abortWithNativeError(res.message);
            return;
          }
          const reportedIp = String(res?.groupOwnerAddress || res?.ip || DIRECT_GROUP_GO_IP);
          this.groupOwnerIp = reportedIp || DIRECT_GROUP_GO_IP;
          this.isConnected = true;
          this.isConnecting = false;
          this.statusMessage = 'TERHUBUNG • SIAP TX/RX';
          this.emitState();
        } catch (err) {
          this.abortWithNativeError(extractNativeErrorMessage(err));
          return;
        }
      }
    } else if (this.isConnected) {
      this.statusMessage = 'TERHUBUNG • SIAP TX/RX';
      this.emitState();
    }

    this.sendPresencePacket();
  }

  async leaveGroup(): Promise<void> {
    this.sessionGen += 1;
    this.isActive = false;
    this.role = 'IDLE';
    this.isConnecting = false;
    this.isConnected = false;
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
      role: this.role,
      isConnecting: this.isConnecting,
      isConnected: this.isConnected,
      errorAlert: this.errorAlert,
      groupOwnerIp: this.groupOwnerIp,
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
        void plugin.sendPacket({ data: b64 });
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

        this.peersById.set(senderId, {
          id: senderId,
          callsign: senderCs,
          channel: this.cachedChannel,
          joinedAt: now,
          batteryLevel: 100,
          rank: 1,
          speaking: Boolean(data.speaking),
          role: remoteRole,
          lastSeenAt: now,
        });
        const roster = this.getRosterList();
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
