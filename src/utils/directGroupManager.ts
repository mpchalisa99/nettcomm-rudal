/**
 * ZERO-HOTSPOT SELF-HEALING OFFLINE DIRECT GROUP ENGINE
 * ====================================================
 * - Wraps native Capacitor plugin `DirectGroup` (`DirectGroupPlugin.java` -> WifiP2pManager)
 * - Star-Relay Audio & Signaling Hub on port 8765 (`192.168.49.1:8765` for Clients, `127.0.0.1:8765` for Master)
 * - Full AES-256-GCM encryption bound to (Channel + Passcode)
 * - 1,500 ms Keep-Alive Heartbeat + Encrypted PEER_ROSTER broadcast every 1,500 ms
 * - Deterministic Succession (earliest joinedAt -> highest batteryLevel -> id)
 * - Zero-Touch Auto-Takeover on Master Exit (Rank #1 < 500ms createMasterGroup; Rank >= 2 wait 2000ms then retry every 1500ms)
 * - Split-Brain Guard (lower-ranked group immediately calls removeGroup() & joins higher-ranked Master)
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
export const DIRECT_GROUP_HEARTBEAT_MS = 1500;
export const DIRECT_GROUP_RANK1_TAKEOVER_DELAY_MS = 220;
export const DIRECT_GROUP_CLIENT_WAIT_MS = 2000;
export const DIRECT_GROUP_CLIENT_RETRY_MS = 1500;
export const DIRECT_GROUP_MASTER_SILENCE_TIMEOUT_MS = 4800;
export const DIRECT_GROUP_SESSION_CACHE_KEY = 'dualcomm_direct_group_session_v1';

const DG_ENVELOPE_MAGIC = 0x06;
const DG_TYPE_ROSTER = 0x11;
const DG_TYPE_KEEPALIVE = 0x12;
const DG_TYPE_MASTER_EXIT = 0x13;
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
  isAutoTakeoverMaster: boolean;
  isConnecting: boolean;
  isConnected: boolean;
  takeoverBanner: string | null;
  errorAlert: string | null;
  groupOwnerIp: string;
  port: number;
  channel: number;
  masterId: string | null;
  masterCallsign: string | null;
  masterEpoch: number;
  myRank: number;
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
}

interface NativePluginListenerHandle {
  remove: () => Promise<void>;
}

interface NativeDirectGroupPlugin {
  checkPermissions?: () => Promise<{ granted: boolean; wifiDirectSupported: boolean }>;
  requestDirectPermissions?: () => Promise<{ granted: boolean }>;
  getGroupState?: () => Promise<Record<string, unknown>>;
  createMasterGroup?: (options: {
    channelName: string;
    passcode: string;
    deviceId: string;
    callsign: string;
    joinedAt: number;
    batteryLevel: number;
    epoch: number;
  }) => Promise<Record<string, unknown>>;
  joinMasterGroup?: (options: {
    channelName: string;
    passcode: string;
    deviceId: string;
    callsign: string;
    joinedAt: number;
    batteryLevel: number;
  }) => Promise<Record<string, unknown>>;
  leaveGroup?: (options?: { forTakeover?: boolean }) => Promise<Record<string, unknown>>;
  sendPacket?: (options: {
    data?: string;
    text?: string;
    targetIp?: string;
    port?: number;
  }) => Promise<{ ok: boolean; port: number; targetIp: string }>;
  addListener?: (
    eventName: string,
    listenerFunc: (data: Record<string, unknown>) => void
  ) => Promise<NativePluginListenerHandle>;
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
  return (existing as T | undefined) || null;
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

/**
 * Deterministic succession comparator required by spec:
 * 1) Earliest join timestamp (`joinedAt` ASC)
 * 2) Highest battery percentage (`batteryLevel` DESC)
 * 3) Peer ID ascending (`id` ASC)
 */
export function compareSuccessionRank(
  a: { id: string; joinedAt: number; batteryLevel: number },
  b: { id: string; joinedAt: number; batteryLevel: number }
): number {
  if (a.joinedAt !== b.joinedAt) return a.joinedAt - b.joinedAt;
  const batA = Math.max(0, Math.min(100, Math.round(a.batteryLevel)));
  const batB = Math.max(0, Math.min(100, Math.round(b.batteryLevel)));
  if (batB !== batA) return batB - batA;
  return a.id.localeCompare(b.id);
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
  private isAutoTakeoverMaster = false;
  private isConnecting = false;
  private isConnected = false;
  private manualLeaveFlag = false;
  private takeoverInProgress = false;
  private takeoverBanner: string | null = null;
  private errorAlert: string | null = null;
  private errorAlertTimer: number | null = null;

  private cachedChannel = 12;
  private cachedPasscode = PASSCODE_HARIAN;
  private groupOwnerIp = DIRECT_GROUP_GO_IP;
  private masterId: string | null = null;
  private masterCallsign: string | null = null;
  private masterEpoch = 1;
  private selfJoinedAt = Date.now();
  private statusMessage = 'Siap Wi-Fi Direct Zero-Hotspot';

  private peersById = new Map<string, DirectGroupRosterMember>();
  private pttLock: PttFloorLockState | null = null;
  private pttQueue: PttQueueEntry[] = [];

  private ws: WebSocket | null = null;
  private bcFallback: BroadcastChannel | null = null;
  private heartbeatTimer: number | null = null;
  private watchdogTimer: number | null = null;
  private wsReconnectTimer: number | null = null;
  private takeoverTimers: number[] = [];
  private lastMasterRxAt = 0;
  private txAudioSeq = 0;
  private prevMulawTx: { seq: number; channel: number; bytes: Uint8Array; ts: number } | null = null;
  private seenIds = new Set<string>();
  private txChain: Promise<void> = Promise.resolve();
  private rxChain: Promise<void> = Promise.resolve();
  private sessionGen = 0;
  private nativeEventListenerAttached = false;
  private nativePacketListenerHandle: NativePluginListenerHandle | null = null;

  attach(callbacks: DirectGroupCallbacks): void {
    this.callbacks = callbacks;
    this.cachedChannel = callbacks.getChannel();
    this.cachedPasscode = callbacks.getPasscode() || PASSCODE_HARIAN;
    if (!this.nativeEventListenerAttached && typeof window !== 'undefined') {
      window.addEventListener('tacticalDirectGroupEvent', this.onNativeDirectGroupEvent);
      this.nativeEventListenerAttached = true;
      const plugin = directGroupPluginProxy();
      if (plugin?.addListener && !this.nativePacketListenerHandle) {
        void plugin
          .addListener('directGroupPacket', (payload) => {
            const b64 = typeof payload?.data === 'string' ? payload.data : '';
            if (b64 && this.isActive) {
              this.enqueueIncomingEncryptedBase64(b64);
            }
          })
          .then((handle) => {
            this.nativePacketListenerHandle = handle;
          })
          .catch(() => {});
      }
    }
  }

  detach(): void {
    if (this.nativeEventListenerAttached && typeof window !== 'undefined') {
      window.removeEventListener('tacticalDirectGroupEvent', this.onNativeDirectGroupEvent);
      this.nativeEventListenerAttached = false;
    }
    if (this.nativePacketListenerHandle) {
      void this.nativePacketListenerHandle.remove().catch(() => {});
      this.nativePacketListenerHandle = null;
    }
    this.callbacks = null;
  }

  private onNativeDirectGroupEvent = (ev: Event): void => {
    const detail = (ev as CustomEvent<Record<string, unknown>>).detail;
    if (!detail || !this.isActive || !this.callbacks) return;

    const evtName = String(detail.event || '');
    const goIp = String(detail.groupOwnerAddress || '').trim();
    if (goIp && goIp !== '0.0.0.0') {
      this.groupOwnerIp = goIp;
    }

    if (evtName === 'SPLIT_BRAIN_DEMOTE') {
      const winningCallsign = String(detail.winningCallsign || 'MASTER');
      void this.handleSplitBrainDemotion(winningCallsign);
      return;
    }

    if (evtName === 'MASTER_LOST' && !this.manualLeaveFlag && this.role === 'CLIENT') {
      this.triggerAutoTakeover('Koneksi Wi-Fi Direct Master terputus');
      return;
    }

    if (
      (evtName === 'CONNECTED' || evtName === 'CLIENT_CONNECTED' || evtName === 'GROUP_CREATED') &&
      this.role === 'CLIENT'
    ) {
      this.connectStarRelaySocket(this.groupOwnerIp || DIRECT_GROUP_GO_IP);
    }
  };

  async ensurePermissionsPrompt(): Promise<boolean> {
    const plugin = directGroupPluginProxy();
    if (!plugin) return true;
    try {
      const status = await plugin.checkPermissions?.();
      if (status?.granted) return true;
      const req = await plugin.requestDirectPermissions?.();
      return Boolean(req?.granted);
    } catch {
      return false;
    }
  }

  async createMasterGroup(channel: number, passcode: string): Promise<void> {
    if (!this.callbacks) return;
    this.resetTimersAndSockets();
    this.sessionGen += 1;
    this.manualLeaveFlag = false;
    this.takeoverInProgress = false;
    this.takeoverBanner = null;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.role = 'MASTER';
    this.isAutoTakeoverMaster = false;
    this.isConnecting = true;
    this.isConnected = false;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.groupOwnerIp = DIRECT_GROUP_GO_IP;
    this.masterId = this.callbacks.myId;
    this.masterCallsign = this.callbacks.myCallsign;
    this.masterEpoch = Math.max(1, this.masterEpoch);
    this.selfJoinedAt = Date.now();
    this.peersById.clear();
    this.pttLock = null;
    this.pttQueue = [];
    this.statusMessage = `Membentuk grup P2P MASTER (CH ${String(channel).padStart(2, '0')} • :${DIRECT_GROUP_PORT})...`;
    this.saveSessionCache();
    this.emitState();

    await this.warmCrypto();

    const plugin = directGroupPluginProxy();
    if (plugin?.createMasterGroup) {
      try {
        const res = await plugin.createMasterGroup({
          channelName: `CH${channel}`,
          passcode: this.cachedPasscode,
          deviceId: this.callbacks.myId,
          callsign: this.callbacks.myCallsign,
          joinedAt: this.selfJoinedAt,
          batteryLevel: this.callbacks.getBatteryLevel(),
          epoch: this.masterEpoch,
        });
        const reportedIp = String(res.groupOwnerAddress || res.ip || DIRECT_GROUP_GO_IP);
        this.groupOwnerIp = reportedIp || DIRECT_GROUP_GO_IP;
      } catch (err) {
        const msg = extractNativeErrorMessage(err);
        this.abortWithNativeError(msg);
        return;
      }
    }

    this.setupTransportLoops();
    this.connectStarRelaySocket('127.0.0.1');
    this.isConnecting = false;
    this.isConnected = true;
    this.statusMessage = `MASTER P2P aktif (${this.groupOwnerIp}:${DIRECT_GROUP_PORT})`;
    this.emitState();
    this.broadcastPeerRoster();
  }

  async joinMasterGroup(channel: number, passcode: string): Promise<void> {
    if (!this.callbacks) return;
    this.resetTimersAndSockets();
    this.sessionGen += 1;
    this.manualLeaveFlag = false;
    this.takeoverInProgress = false;
    this.takeoverBanner = null;
    this.clearErrorAlertSilent();
    this.isActive = true;
    this.role = 'CLIENT';
    this.isAutoTakeoverMaster = false;
    this.isConnecting = true;
    this.isConnected = false;
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    this.groupOwnerIp = DIRECT_GROUP_GO_IP;
    this.masterId = null;
    this.masterCallsign = null;
    this.selfJoinedAt = Date.now();
    this.lastMasterRxAt = Date.now();
    this.peersById.clear();
    this.pttLock = null;
    this.pttQueue = [];
    this.statusMessage = `Memindai grup DUAL-COMM (CH ${String(channel).padStart(2, '0')})...`;
    this.saveSessionCache();
    this.emitState();

    await this.warmCrypto();

    const plugin = directGroupPluginProxy();
    if (plugin?.joinMasterGroup) {
      try {
        const res = await plugin.joinMasterGroup({
          channelName: `CH${channel}`,
          passcode: this.cachedPasscode,
          deviceId: this.callbacks.myId,
          callsign: this.callbacks.myCallsign,
          joinedAt: this.selfJoinedAt,
          batteryLevel: this.callbacks.getBatteryLevel(),
        });
        const reportedIp = String(res.groupOwnerAddress || res.ip || '');
        if (reportedIp) this.groupOwnerIp = reportedIp;
        if (Boolean(res.isConnected)) {
          this.connectStarRelaySocket(this.groupOwnerIp || DIRECT_GROUP_GO_IP);
        }
      } catch (err) {
        const msg = extractNativeErrorMessage(err);
        this.abortWithNativeError(msg);
        return;
      }
    } else {
      // Browser/PWA dev fallback via BroadcastChannel + optional loopback WS
      this.isConnected = true;
      this.isConnecting = false;
      this.statusMessage = `CLIENT terhubung ke Star-Relay :${DIRECT_GROUP_PORT}`;
    }

    this.setupTransportLoops();
    this.connectStarRelaySocket(this.groupOwnerIp || DIRECT_GROUP_GO_IP);
    this.emitState();
  }

  async leaveGroup(isManualExit = true): Promise<void> {
    this.manualLeaveFlag = isManualExit;
    if (this.isActive && this.role === 'MASTER' && this.callbacks) {
      const exitPayload = textEncoder.encode(
        JSON.stringify({
          masterId: this.callbacks.myId,
          callsign: this.callbacks.myCallsign,
          channel: this.cachedChannel,
          epoch: this.masterEpoch,
          timestamp: Date.now(),
        })
      );
      const pkt = new Uint8Array(1 + exitPayload.byteLength);
      pkt[0] = DG_TYPE_MASTER_EXIT;
      pkt.set(exitPayload, 1);
      await this.encryptAndSendImmediate(pkt);
      await this.encryptAndSendImmediate(pkt);
    }

    this.sessionGen += 1;
    this.isActive = false;
    this.role = 'IDLE';
    this.isAutoTakeoverMaster = false;
    this.isConnecting = false;
    this.isConnected = false;
    this.takeoverInProgress = false;
    this.takeoverBanner = null;
    this.peersById.clear();
    this.pttLock = null;
    this.pttQueue = [];
    this.resetTimersAndSockets();

    if (isManualExit) {
      this.clearSessionCache();
    }

    const plugin = directGroupPluginProxy();
    if (plugin?.leaveGroup) {
      try {
        await plugin.leaveGroup({ forTakeover: !isManualExit });
      } catch {
        // Ignore native cleanup errors
      }
    }

    this.statusMessage = 'Keluar dari grup Wi-Fi Direct.';
    this.emitState();
  }

  updateSessionCredentials(channel: number, passcode: string, callsign?: string): void {
    this.cachedChannel = channel;
    this.cachedPasscode = (passcode || PASSCODE_HARIAN).trim().toUpperCase();
    if (this.callbacks && callsign) {
      this.callbacks.myCallsign = callsign;
    }
    this.saveSessionCache();
    void this.warmCrypto();
    if (this.isActive) {
      this.sendKeepAliveHeartbeat();
      if (this.role === 'MASTER') {
        this.broadcastPeerRoster();
      }
    }
  }

  getSnapshot(): DirectGroupStateSnapshot {
    const sortedRoster = this.getSortedRoster();
    const myRank = this.computeMyRank(sortedRoster);
    return {
      active: this.isActive,
      role: this.role,
      isAutoTakeoverMaster: this.isAutoTakeoverMaster,
      isConnecting: this.isConnecting,
      isConnected: this.isConnected,
      takeoverBanner: this.takeoverBanner,
      errorAlert: this.errorAlert,
      groupOwnerIp: this.groupOwnerIp,
      port: DIRECT_GROUP_PORT,
      channel: this.cachedChannel,
      masterId: this.masterId,
      masterCallsign: this.masterCallsign,
      masterEpoch: this.masterEpoch,
      myRank,
      statusMessage: this.statusMessage,
      roster: sortedRoster,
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
    this.isAutoTakeoverMaster = false;
    this.isConnecting = false;
    this.isConnected = false;
    this.takeoverInProgress = false;
    this.takeoverBanner = null;
    this.resetTimersAndSockets();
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
    if (this.pttLock && this.pttLock.ownerId === this.callbacks.myId) {
      this.pttLock.lastActivityTs = now;
    }

    this.enqueueEncryptedSend(pkt);
  }

  sendControl(
    channel: number,
    action: 'PTT_START' | 'PTT_STOP' | 'COMM_MODE_SYNC' | 'TALK_ALL',
    extra?: { commMode?: 'PTT' | 'CONFERENCE'; talkAllActive?: boolean }
  ): void {
    if (!this.isActive || !this.callbacks) return;
    const now = Date.now();
    if (action === 'PTT_START' || action === 'PTT_STOP') {
      this.applyFloorControl(this.callbacks.myId, this.callbacks.myCallsign, action, now);
    }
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

  // -------------------------------------------------------------------------
  // Transport, Keep-Alive & Encrypted PEER_ROSTER (1,500 ms)
  // -------------------------------------------------------------------------
  private setupTransportLoops(): void {
    if (!this.bcFallback && typeof BroadcastChannel !== 'undefined') {
      try {
        const bc = new BroadcastChannel('dualcomm_direct_group_star_v1');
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

    if (this.heartbeatTimer === null) {
      this.heartbeatTimer = window.setInterval(() => {
        if (!this.isActive || !this.callbacks) return;
        this.sendKeepAliveHeartbeat();
        if (this.role === 'MASTER') {
          this.broadcastPeerRoster();
        }
      }, DIRECT_GROUP_HEARTBEAT_MS);
    }

    if (this.watchdogTimer === null) {
      this.watchdogTimer = window.setInterval(() => {
        this.tickWatchdog();
      }, 450);
    }
  }

  private connectStarRelaySocket(hostIp: string): void {
    if (!this.isActive || !this.callbacks) return;
    const targetHost = hostIp || DIRECT_GROUP_GO_IP;
    const url = `ws://${targetHost}:${DIRECT_GROUP_PORT}`;

    if (
      this.ws &&
      (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) &&
      this.ws.url === url
    ) {
      return;
    }

    if (this.ws) {
      try {
        this.ws.onopen = null;
        this.ws.onmessage = null;
        this.ws.onerror = null;
        this.ws.onclose = null;
        this.ws.close();
      } catch {
        // Ignore
      }
      this.ws = null;
    }

    const gen = this.sessionGen;
    try {
      const ws = new WebSocket(url);
      ws.binaryType = 'arraybuffer';
      this.ws = ws;

      ws.onopen = () => {
        if (!this.isActive || gen !== this.sessionGen) {
          ws.close();
          return;
        }
        this.isConnecting = false;
        this.isConnected = true;
        this.lastMasterRxAt = Date.now();
        if (this.role === 'CLIENT') {
          this.takeoverInProgress = false;
          this.takeoverBanner = null;
          this.statusMessage = `CLIENT terhubung ke Star-Relay (${targetHost}:${DIRECT_GROUP_PORT})`;
        } else if (this.role === 'MASTER') {
          this.takeoverBanner = null;
          this.statusMessage = this.isAutoTakeoverMaster
            ? `MASTER (AUTO-TAKEOVER) aktif (${this.groupOwnerIp}:${DIRECT_GROUP_PORT})`
            : `MASTER P2P aktif (${this.groupOwnerIp}:${DIRECT_GROUP_PORT})`;
        }
        this.sendKeepAliveHeartbeat();
        if (this.role === 'MASTER') {
          this.broadcastPeerRoster();
        }
        this.emitState();
      };

      ws.onmessage = (ev) => {
        if (!this.isActive || gen !== this.sessionGen) return;
        if (ev.data instanceof ArrayBuffer) {
          this.enqueueIncomingEncryptedBytes(new Uint8Array(ev.data));
        } else if (typeof ev.data === 'string') {
          this.enqueueIncomingEncryptedBase64(ev.data);
        } else if (ev.data instanceof Blob) {
          ev.data.arrayBuffer().then((buf) => {
            if (this.isActive && gen === this.sessionGen) {
              this.enqueueIncomingEncryptedBytes(new Uint8Array(buf));
            }
          }).catch(() => {});
        }
      };

      ws.onclose = () => {
        if (!this.isActive || gen !== this.sessionGen) return;
        this.isConnected = false;
        if (this.role === 'CLIENT' && !this.manualLeaveFlag && !this.takeoverInProgress) {
          this.triggerAutoTakeover('WebSocket Master terputus');
        } else if (this.role === 'MASTER') {
          // Master WebView loopback reconnect
          this.scheduleWsReconnect('127.0.0.1', 500);
        }
      };

      ws.onerror = () => {
        if (!this.isActive || gen !== this.sessionGen) return;
        if (this.role === 'CLIENT' && !this.manualLeaveFlag && !this.takeoverInProgress) {
          if (this.isConnected) {
            this.triggerAutoTakeover('Saluran Master hilang');
          } else {
            this.scheduleWsReconnect(targetHost, 1200);
          }
        }
      };
    } catch {
      if (this.role === 'CLIENT' && !this.manualLeaveFlag) {
        this.scheduleWsReconnect(targetHost, 1200);
      }
    }
  }

  private scheduleWsReconnect(hostIp: string, delayMs: number): void {
    if (this.wsReconnectTimer !== null) {
      window.clearTimeout(this.wsReconnectTimer);
    }
    this.wsReconnectTimer = window.setTimeout(() => {
      this.wsReconnectTimer = null;
      if (this.isActive && !this.manualLeaveFlag) {
        this.connectStarRelaySocket(hostIp);
      }
    }, delayMs);
  }

  private sendKeepAliveHeartbeat(): void {
    if (!this.isActive || !this.callbacks) return;
    const jsonBytes = textEncoder.encode(
      JSON.stringify({
        senderId: this.callbacks.myId,
        callsign: this.callbacks.myCallsign,
        channel: this.cachedChannel,
        joinedAt: this.selfJoinedAt,
        batteryLevel: this.callbacks.getBatteryLevel(),
        speaking: this.callbacks.getSpeaking(),
        role: this.role === 'MASTER' ? 'MASTER' : 'CLIENT',
        epoch: this.masterEpoch,
        timestamp: Date.now(),
      })
    );
    const pkt = new Uint8Array(1 + jsonBytes.byteLength);
    pkt[0] = DG_TYPE_KEEPALIVE;
    pkt.set(jsonBytes, 1);
    this.enqueueEncryptedSend(pkt);
  }

  private broadcastPeerRoster(): void {
    if (!this.isActive || !this.callbacks || this.role !== 'MASTER') return;
    const now = Date.now();
    if (this.pttLock && now - this.pttLock.lastActivityTs > 2600) {
      this.pttLock = null;
    }

    const sortedRoster = this.getSortedRoster();
    this.saveSessionCache(sortedRoster);

    const jsonBytes = textEncoder.encode(
      JSON.stringify({
        masterId: this.callbacks.myId,
        masterCallsign: this.callbacks.myCallsign,
        masterEpoch: this.masterEpoch,
        channel: this.cachedChannel,
        roster: sortedRoster,
        pttLock: this.pttLock,
        pttQueue: this.pttQueue,
        timestamp: now,
      })
    );
    const pkt = new Uint8Array(1 + jsonBytes.byteLength);
    pkt[0] = DG_TYPE_ROSTER;
    pkt.set(jsonBytes, 1);
    this.enqueueEncryptedSend(pkt);
    this.callbacks.onRosterSynced(sortedRoster, this.pttLock, this.pttQueue);
    this.emitState();
  }

  private getSortedRoster(): DirectGroupRosterMember[] {
    const now = Date.now();
    const list: DirectGroupRosterMember[] = [];
    for (const p of this.peersById.values()) {
      if ((p.channel === undefined || p.channel === this.cachedChannel) && p.role === 'CLIENT') {
        list.push({ ...p });
      }
    }
    list.sort(compareSuccessionRank);
    return list.map((m, idx) => ({
      ...m,
      rank: idx + 1,
      lastSeenAt: m.lastSeenAt || now,
    }));
  }

  private computeMyRank(roster: DirectGroupRosterMember[]): number {
    if (!this.callbacks) return 1;
    if (this.role === 'MASTER') return 0;

    const candidates = roster
      .filter((m) => m.id !== this.masterId && m.role === 'CLIENT')
      .map((m) => ({
        id: m.id,
        joinedAt: m.joinedAt,
        batteryLevel: m.batteryLevel,
      }));

    if (!candidates.some((c) => c.id === this.callbacks!.myId)) {
      candidates.push({
        id: this.callbacks.myId,
        joinedAt: this.selfJoinedAt,
        batteryLevel: this.callbacks.getBatteryLevel(),
      });
    }
    candidates.sort(compareSuccessionRank);
    const idx = candidates.findIndex((c) => c.id === this.callbacks!.myId);
    return idx >= 0 ? idx + 1 : 1;
  }

  // -------------------------------------------------------------------------
  // Zero-Touch Auto-Takeover & Split-Brain Guard
  // -------------------------------------------------------------------------
  private tickWatchdog(): void {
    if (!this.isActive || !this.callbacks) return;
    const now = Date.now();

    // Prune stale peers (missed >3 keep-alives)
    let pruned = false;
    for (const [id, peer] of this.peersById.entries()) {
      if (now - peer.lastSeenAt > DIRECT_GROUP_MASTER_SILENCE_TIMEOUT_MS) {
        this.peersById.delete(id);
        if (this.pttLock?.ownerId === id) {
          this.pttLock = null;
        }
        pruned = true;
      }
    }
    if (pruned) {
      this.emitState();
    }

    if (
      this.role === 'CLIENT' &&
      !this.manualLeaveFlag &&
      !this.takeoverInProgress &&
      this.masterId &&
      now - this.lastMasterRxAt >= DIRECT_GROUP_MASTER_SILENCE_TIMEOUT_MS
    ) {
      this.triggerAutoTakeover('Heartbeat Master tidak merespons');
    }
  }

  private triggerAutoTakeover(reason: string): void {
    if (!this.isActive || !this.callbacks || this.manualLeaveFlag || this.takeoverInProgress) {
      return;
    }

    this.takeoverInProgress = true;
    this.isConnected = false;
    this.takeoverBanner = 'MASTER KELUAR — MENGALIHKAN KENDALI JARING...';
    this.statusMessage = `${reason} • Mengevaluasi suksesi otomatis...`;

    const deadMasterId = this.masterId;
    if (deadMasterId) {
      this.peersById.delete(deadMasterId);
      if (this.pttLock?.ownerId === deadMasterId) {
        this.pttLock = null;
      }
    }

    const cachedRoster = this.getSortedRoster();
    const myRank = this.computeMyRank(cachedRoster);
    this.emitState();

    // Bersihkan timer takeover lama
    this.clearTakeoverTimers();

    if (myRank <= 1) {
      // RANK #1: Segera removeGroup() lalu createMasterGroup() dalam < 500 ms!
      void this.executeRank1Takeover();
      return;
    }

    // RANK #2+: Tunggu 2.000 ms untuk memberi waktu Rank #1 membangun grup P2P baru,
    // lalu jalankan joinMasterGroup() dengan retry tiap 1.500 ms hingga terhubung!
    this.statusMessage = `Rank #${myRank} menunggu Master baru (${DIRECT_GROUP_CLIENT_WAIT_MS / 1000}s)...`;
    this.emitState();

    const waitTimer = window.setTimeout(() => {
      if (!this.isActive || this.manualLeaveFlag || !this.takeoverInProgress) return;
      this.executeLowerRankRejoinLoop(myRank, 0);
    }, DIRECT_GROUP_CLIENT_WAIT_MS);
    this.takeoverTimers.push(waitTimer);
  }

  private async executeRank1Takeover(): Promise<void> {
    if (!this.isActive || !this.callbacks || this.manualLeaveFlag) return;
    const ch = this.cachedChannel;
    const pass = this.cachedPasscode || PASSCODE_HARIAN;
    const plugin = directGroupPluginProxy();

    try {
      if (plugin?.leaveGroup) {
        await plugin.leaveGroup({ forTakeover: true });
      }
    } catch {
      // Continue takeover within 500ms budget
    }

    const promoteTimer = window.setTimeout(async () => {
      if (!this.isActive || !this.callbacks || this.manualLeaveFlag) return;

      this.role = 'MASTER';
      this.isAutoTakeoverMaster = true;
      this.masterId = this.callbacks.myId;
      this.masterCallsign = this.callbacks.myCallsign;
      this.masterEpoch = Math.max(1, this.masterEpoch) + 1;
      this.groupOwnerIp = DIRECT_GROUP_GO_IP;

      if (plugin?.createMasterGroup) {
        try {
          const res = await plugin.createMasterGroup({
            channelName: `CH${ch}`,
            passcode: pass,
            deviceId: this.callbacks.myId,
            callsign: this.callbacks.myCallsign,
            joinedAt: this.selfJoinedAt,
            batteryLevel: this.callbacks.getBatteryLevel(),
            epoch: this.masterEpoch,
          });
          const ip = String(res.groupOwnerAddress || DIRECT_GROUP_GO_IP);
          this.groupOwnerIp = ip || DIRECT_GROUP_GO_IP;
        } catch {
          // Keep going with Star-Relay binding
        }
      }

      this.connectStarRelaySocket('127.0.0.1');
      this.isConnected = true;
      this.isConnecting = false;
      this.takeoverInProgress = false;
      this.takeoverBanner = null;
      this.statusMessage = `MASTER (AUTO-TAKEOVER) aktif (${this.groupOwnerIp}:${DIRECT_GROUP_PORT})`;
      this.broadcastPeerRoster();
      this.emitState();
    }, DIRECT_GROUP_RANK1_TAKEOVER_DELAY_MS);
    this.takeoverTimers.push(promoteTimer);
  }

  private executeLowerRankRejoinLoop(myRank: number, attempt: number): void {
    if (!this.isActive || !this.callbacks || this.manualLeaveFlag || !this.takeoverInProgress) {
      return;
    }
    const ch = this.cachedChannel;
    const pass = this.cachedPasscode || PASSCODE_HARIAN;
    const plugin = directGroupPluginProxy();

    this.statusMessage = `Menghubungkan ke Master baru (percobaan #${attempt + 1})...`;
    this.emitState();

    if (plugin?.joinMasterGroup) {
      void plugin
        .joinMasterGroup({
          channelName: `CH${ch}`,
          passcode: pass,
          deviceId: this.callbacks.myId,
          callsign: this.callbacks.myCallsign,
          joinedAt: this.selfJoinedAt,
          batteryLevel: this.callbacks.getBatteryLevel(),
        })
        .catch(() => {});
    }
    this.connectStarRelaySocket(DIRECT_GROUP_GO_IP);

    // Jika Rank #1 tidak pernah muncul setelah ~5 percobaan (7.5s), cadangan Rank #2 naik otomatis
    if (attempt >= 5 && myRank <= 2) {
      void this.executeRank1Takeover();
      return;
    }

    const retryTimer = window.setTimeout(() => {
      if (!this.isActive || this.manualLeaveFlag || !this.takeoverInProgress) return;
      if (this.isConnected && this.ws?.readyState === WebSocket.OPEN) {
        this.takeoverInProgress = false;
        this.takeoverBanner = null;
        this.emitState();
        return;
      }
      this.executeLowerRankRejoinLoop(myRank, attempt + 1);
    }, DIRECT_GROUP_CLIENT_RETRY_MS);
    this.takeoverTimers.push(retryTimer);
  }

  private async handleSplitBrainDemotion(winningCallsign: string): Promise<void> {
    if (!this.isActive || !this.callbacks || this.role !== 'MASTER') return;
    const plugin = directGroupPluginProxy();
    this.takeoverBanner = 'MASTER KELUAR — MENGALIHKAN KENDALI JARING...';
    this.statusMessage = `Split-Brain Guard: bergabung ke Master ${winningCallsign}...`;
    this.role = 'CLIENT';
    this.isAutoTakeoverMaster = false;
    this.isConnected = false;
    this.emitState();

    try {
      await plugin?.leaveGroup?.({ forTakeover: true });
    } catch {
      // Ignore
    }

    const timer = window.setTimeout(() => {
      if (!this.isActive || !this.callbacks || this.manualLeaveFlag) return;
      void this.joinMasterGroup(this.cachedChannel, this.cachedPasscode);
    }, 650);
    this.takeoverTimers.push(timer);
  }

  // -------------------------------------------------------------------------
  // Encryption, Framing & Packet Processing
  // -------------------------------------------------------------------------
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

    let sentOverWs = false;
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      try {
        this.ws.send(envelope);
        sentOverWs = true;
      } catch {
        // Ignore transient WS send error
      }
    }

    if (!sentOverWs) {
      const plugin = directGroupPluginProxy();
      if (plugin?.sendPacket) {
        try {
          void plugin.sendPacket({
            data: bytesToBase64(envelope),
            targetIp: this.role === 'MASTER' ? '127.0.0.1' : this.groupOwnerIp || DIRECT_GROUP_GO_IP,
            port: DIRECT_GROUP_PORT,
          });
        } catch {
          // Ignore native UDP fallback error
        }
      }
    }

    if (this.bcFallback && this.callbacks) {
      try {
        this.bcFallback.postMessage({
          b64: bytesToBase64(envelope),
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

    if (type === DG_TYPE_ROSTER) {
      try {
        const data = JSON.parse(textDecoder.decode(bytes.subarray(1))) as {
          masterId?: string;
          masterCallsign?: string;
          masterEpoch?: number;
          channel?: number;
          roster?: DirectGroupRosterMember[];
          pttLock?: PttFloorLockState | null;
          pttQueue?: PttQueueEntry[];
        };
        if (Number(data.channel) !== this.cachedChannel) return;
        const remoteMasterId = String(data.masterId || '').trim();
        const remoteMasterCs = String(data.masterCallsign || 'MASTER').toUpperCase();
        const remoteEpoch = Number(data.masterEpoch) || 1;
        if (!remoteMasterId) return;

        // Split-brain resolution if another MASTER broadcasts on same Channel+Passcode
        if (this.role === 'MASTER' && remoteMasterId !== this.callbacks.myId) {
          const remoteCandidate = data.roster?.find((r) => r.id === remoteMasterId);
          const remoteJoined = remoteCandidate?.joinedAt ?? now;
          const remoteBat = remoteCandidate?.batteryLevel ?? 100;
          const remoteWins =
            compareSuccessionRank(
              { id: remoteMasterId, joinedAt: remoteJoined, batteryLevel: remoteBat },
              {
                id: this.callbacks.myId,
                joinedAt: this.selfJoinedAt,
                batteryLevel: this.callbacks.getBatteryLevel(),
              }
            ) < 0;
          if (remoteWins) {
            void this.handleSplitBrainDemotion(remoteMasterCs);
          }
          return;
        }

        if (remoteMasterId === this.callbacks.myId) return;

        this.masterId = remoteMasterId;
        this.masterCallsign = remoteMasterCs;
        this.masterEpoch = remoteEpoch;
        this.lastMasterRxAt = now;
        this.pttLock = data.pttLock || null;
        this.pttQueue = Array.isArray(data.pttQueue) ? data.pttQueue : [];
        this.takeoverInProgress = false;
        this.takeoverBanner = null;
        this.isConnected = true;
        this.isConnecting = false;

        // Merge Master & ordered Client roster into session cache
        this.peersById.set(remoteMasterId, {
          id: remoteMasterId,
          callsign: remoteMasterCs,
          channel: this.cachedChannel,
          joinedAt: 0,
          batteryLevel: 100,
          rank: 0,
          speaking: this.pttLock?.ownerId === remoteMasterId,
          role: 'MASTER',
          lastSeenAt: now,
        });

        if (Array.isArray(data.roster)) {
          for (const entry of data.roster) {
            if (!entry?.id || entry.id === this.callbacks.myId) continue;
            this.peersById.set(entry.id, {
              ...entry,
              channel: entry.channel ?? this.cachedChannel,
              lastSeenAt: now,
            });
          }
        }

        const synced = this.getSortedRoster();
        this.saveSessionCache(synced);
        this.callbacks.onRosterSynced(synced, this.pttLock, this.pttQueue);
        this.emitState();
      } catch {
        // Ignore malformed roster
      }
      return;
    }

    if (type === DG_TYPE_KEEPALIVE) {
      try {
        const data = JSON.parse(textDecoder.decode(bytes.subarray(1))) as {
          senderId?: string;
          callsign?: string;
          channel?: number;
          joinedAt?: number;
          batteryLevel?: number;
          speaking?: boolean;
          role?: 'MASTER' | 'CLIENT';
          epoch?: number;
        };
        const senderId = String(data.senderId || '').trim();
        if (!senderId || senderId === this.callbacks.myId) return;
        if (Number(data.channel) !== this.cachedChannel) return;

        const senderCs = String(data.callsign || senderId).toUpperCase().slice(0, 14);
        const joinedAt = typeof data.joinedAt === 'number' ? data.joinedAt : now;
        const battery = typeof data.batteryLevel === 'number' ? data.batteryLevel : 100;
        const remoteRole = data.role === 'MASTER' ? 'MASTER' : 'CLIENT';

        if (this.role === 'MASTER' && remoteRole === 'MASTER') {
          const remoteWins =
            compareSuccessionRank(
              { id: senderId, joinedAt, batteryLevel: battery },
              {
                id: this.callbacks.myId,
                joinedAt: this.selfJoinedAt,
                batteryLevel: this.callbacks.getBatteryLevel(),
              }
            ) < 0;
          if (remoteWins) {
            void this.handleSplitBrainDemotion(senderCs);
          }
          return;
        }

        if (remoteRole === 'MASTER') {
          this.masterId = senderId;
          this.masterCallsign = senderCs;
          this.lastMasterRxAt = now;
        }

        const existing = this.peersById.get(senderId);
        this.peersById.set(senderId, {
          id: senderId,
          callsign: senderCs,
          channel: this.cachedChannel,
          joinedAt: existing ? Math.min(existing.joinedAt, joinedAt) : joinedAt,
          batteryLevel: battery,
          rank: existing?.rank || 1,
          speaking: Boolean(data.speaking),
          role: remoteRole,
          lastSeenAt: now,
        });
        this.emitState();
      } catch {
        // Ignore malformed keepalive
      }
      return;
    }

    if (type === DG_TYPE_MASTER_EXIT) {
      try {
        const data = JSON.parse(textDecoder.decode(bytes.subarray(1))) as {
          masterId?: string;
          channel?: number;
        };
        if (Number(data.channel) !== this.cachedChannel) return;
        if (this.role === 'CLIENT' && !this.manualLeaveFlag) {
          this.triggerAutoTakeover('MASTER_EXIT diterima');
        }
      } catch {
        if (this.role === 'CLIENT' && !this.manualLeaveFlag) {
          this.triggerAutoTakeover('MASTER_EXIT diterima');
        }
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
      const csLen = bytes[6 + idLen];
      const headerLen = 7 + idLen + csLen;
      if (headerLen >= bytes.byteLength) return;
      const callsign = textDecoder.decode(bytes.subarray(7 + idLen, headerLen)) || 'UNIT';
      const payloadLen = bytes.byteLength - headerLen;
      if (hasPrev && (payloadLen < 2 || payloadLen % 2 !== 0)) return;
      const frameLen = hasPrev ? payloadLen >> 1 : payloadLen;
      if (frameLen <= 0) return;

      if (senderId === this.masterId) {
        this.lastMasterRxAt = now;
      }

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

        if (data.action === 'PTT_START' || data.action === 'PTT_STOP') {
          this.applyFloorControl(data.senderId, data.callsign, data.action, now);
        }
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

  private applyFloorControl(
    senderId: string,
    callsign: string,
    action: 'PTT_START' | 'PTT_STOP',
    now: number
  ): void {
    if (action === 'PTT_START') {
      if (!this.pttLock || this.pttLock.ownerId === senderId || now - this.pttLock.lastActivityTs > 2600) {
        this.pttLock = {
          ownerId: senderId,
          ownerCallsign: callsign,
          lockSince: now,
          lastActivityTs: now,
        };
        this.pttQueue = this.pttQueue.filter((q) => q.id !== senderId);
      } else if (!this.pttQueue.some((q) => q.id === senderId)) {
        this.pttQueue = [...this.pttQueue.slice(0, 7), { id: senderId, callsign, requestedAt: now }];
      }
    } else if (action === 'PTT_STOP') {
      if (this.pttLock?.ownerId === senderId) {
        this.pttLock = null;
      }
      this.pttQueue = this.pttQueue.filter((q) => q.id !== senderId);
    }
  }

  private markSeen(id: string): void {
    this.seenIds.add(id);
    if (this.seenIds.size > 200) {
      const oldest = this.seenIds.values().next().value;
      if (oldest) this.seenIds.delete(oldest);
    }
  }

  private saveSessionCache(roster?: DirectGroupRosterMember[]): void {
    try {
      sessionStorage.setItem(
        DIRECT_GROUP_SESSION_CACHE_KEY,
        JSON.stringify({
          channel: this.cachedChannel,
          passcode: this.cachedPasscode,
          roster: roster || this.getSortedRoster(),
        })
      );
    } catch {
      // Ignore storage quota errors
    }
  }

  private clearSessionCache(): void {
    try {
      sessionStorage.removeItem(DIRECT_GROUP_SESSION_CACHE_KEY);
    } catch {
      // Ignore
    }
  }

  private clearTakeoverTimers(): void {
    for (const id of this.takeoverTimers) {
      window.clearTimeout(id);
    }
    this.takeoverTimers = [];
  }

  private resetTimersAndSockets(): void {
    this.clearTakeoverTimers();
    if (this.heartbeatTimer !== null) {
      window.clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.watchdogTimer !== null) {
      window.clearInterval(this.watchdogTimer);
      this.watchdogTimer = null;
    }
    if (this.wsReconnectTimer !== null) {
      window.clearTimeout(this.wsReconnectTimer);
      this.wsReconnectTimer = null;
    }
    if (this.ws) {
      try {
        this.ws.onopen = null;
        this.ws.onmessage = null;
        this.ws.onerror = null;
        this.ws.onclose = null;
        this.ws.close();
      } catch {
        // Ignore
      }
      this.ws = null;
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
