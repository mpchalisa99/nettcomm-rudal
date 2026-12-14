/**
 * ZERO-CONFIG AUTO-MASTER & FAILOVER UDP MESH SERVICE (OFFLINE LAN / WI-FI DIRECT)
 * ===============================================================================
 * Menggabungkan UDP multicast/broadcast (`window.AndroidUDP` + fallback `BroadcastChannel`)
 * dengan pemilihan Master otomatis 100% Zero-Config, Heartbeat Master 1.000 ms,
 * Auto-Failover deterministik 3.000 ms (<1 detik takeover), Anti-Split-Brain,
 * dan Enkripsi AES-256-GCM penuh terikat ke (Passcode + Channel ID).
 *
 * Format Wire Terenkripsi:
 *  - Outer Envelope: `0x06` + `[clusterTag(4B) | iv(12B) | AES-256-GCM(innerPacket) + authTag(16B)]`
 *  - Inner Packets (setelah dekripsi AES-256-GCM terverifikasi):
 *    - `0x01`: Peer Heartbeat `{ id, deviceId, callsign, channel, speaking, batteryLevel, joinedAt, role, timestamp }`
 *    - `0x02`: Raw PCM16 Audio (legacy compatible)
 *    - `0x03`: Pop-up Chat `{ id, callsign, channel, text, msgId, timestamp }`
 *    - `0x04`: Kontrol PTT Eksklusif `{ id, senderId, callsign, channel, action, timestamp }`
 *    - `0x05`: G.711 u-law + Piggyback FEC 1-frame Audio (`[0x05, ch, seqH, seqL, hasPrev, ...cur, ...prev]`)
 *    - `0x07`: Election & Master Coordination `{ kind: 'MASTER_PROBE' | 'MASTER_CLAIM' | 'MASTER_HEARTBEAT' | 'PEER_LEAVE', ... }`
 */

import {
  PASSCODE_HARIAN,
  buildClusterSecret,
  decryptBinaryPacketAesGcm,
  encryptBinaryPacketAesGcm,
  getOrComputeClusterTag,
  getOrDeriveTacticalAesKey,
} from './tacticalCrypto';

export const UDP_HEADER_HEARTBEAT = 0x01;
export const UDP_HEADER_AUDIO = 0x02;
export const UDP_HEADER_CHAT = 0x03;
export const UDP_HEADER_CONTROL = 0x04;
export const UDP_HEADER_AUDIO_FEC = 0x05;
export const UDP_HEADER_ENCRYPTED_ENVELOPE = 0x06;
export const UDP_HEADER_ELECTION = 0x07;

export const UDP_DISCOVERY_WINDOW_MS = 2000;
export const UDP_MASTER_HEARTBEAT_INTERVAL_MS = 1000;
export const UDP_MASTER_FAILOVER_TIMEOUT_MS = 3000;
export const UDP_HEARTBEAT_INTERVAL_MS = 1500;
export const UDP_PEER_TIMEOUT_MS = 4500;
export const UDP_MAX_GRID_USERS = 20;

export type AutoNetRole = 'PROBING' | 'MASTER' | 'CLIENT';

export interface PttQueueEntry {
  id: string;
  callsign: string;
  requestedAt: number;
}

export interface PttFloorLockState {
  ownerId: string;
  ownerCallsign: string;
  lockSince: number;
  lastActivityTs: number;
}

export interface UdpElectionStatus {
  role: AutoNetRole;
  masterId: string | null;
  masterCallsign: string | null;
  masterEpoch: number;
  channel: number;
  peerCount: number;
  discoveryStartedAt: number;
  failoverCount: number;
  lastFailoverReason?: string;
}

export interface UdpMasterSyncPayload {
  masterId: string;
  masterCallsign: string;
  masterEpoch: number;
  pttLock: PttFloorLockState | null;
  pttQueue: PttQueueEntry[];
  fromFailover: boolean;
}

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

export interface AndroidUdpNativeBridge {
  sendBroadcast: (base64Data: string) => void;
  getLocalIpAddress?: () => string;
}

declare global {
  interface Window {
    AndroidUDP?: AndroidUdpNativeBridge;
    onUdpPacket?: (base64Data: string, senderIp: string) => void;
  }
}

export interface UdpMeshPeer {
  id: string;
  deviceId: string;
  callsign: string;
  ip: string;
  channel: number;
  speaking: boolean;
  speakingUntil: number;
  lastHeartbeatTs: number;
  role: 'MASTER' | 'CLIENT';
  batteryLevel: number;
  joinedAt: number;
}

export interface UdpMeshAudioEvent {
  channelNumber: number;
  seqNum: number;
  pcmBuffer: ArrayBuffer;
  senderIp: string;
  senderId: string;
  senderCallsign: string;
}

export interface UdpMeshChatEvent {
  id: string;
  senderId: string;
  callsign: string;
  channel: number;
  text: string;
  timestamp: number;
  senderIp: string;
}

export interface UdpMeshControlEvent {
  id: string;
  senderId: string;
  callsign: string;
  channel: number;
  action: 'PTT_START' | 'PTT_STOP';
  timestamp: number;
  senderIp: string;
}

export interface UdpMeshStartConfig {
  myId: string;
  myCallsign: string;
  getChannel: () => number;
  getSpeaking: () => boolean;
  getPasscode?: () => string;
  getBatteryLevel?: () => number;
  onPeersChanged: (peers: UdpMeshPeer[]) => void;
  onAudioPacket: (event: UdpMeshAudioEvent) => void;
  onChatPacket: (event: UdpMeshChatEvent) => void;
  onControlPacket?: (event: UdpMeshControlEvent) => void;
  onElectionStateChanged?: (status: UdpElectionStatus) => void;
  onMasterSyncState?: (sync: UdpMasterSyncPayload) => void;
}

interface ElectionCandidate {
  id: string;
  callsign: string;
  batteryLevel: number;
  joinedAt: number;
}

interface ElectionPacketPayload {
  kind: 'MASTER_PROBE' | 'MASTER_CLAIM' | 'MASTER_HEARTBEAT' | 'PEER_LEAVE';
  senderId: string;
  callsign: string;
  channel: number;
  masterId?: string;
  masterCallsign?: string;
  masterEpoch?: number;
  batteryLevel?: number;
  joinedAt?: number;
  timestamp?: number;
  peers?: Array<{
    id: string;
    callsign: string;
    ip: string;
    channel: number;
    speaking: boolean;
    role: 'MASTER' | 'CLIENT';
    batteryLevel: number;
    joinedAt: number;
  }>;
  pttLock?: PttFloorLockState | null;
  pttQueue?: PttQueueEntry[];
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export function bytesToBase64(bytes: Uint8Array): string {
  const CHUNK_SIZE = 0x4000;
  let binary = '';
  for (let i = 0; i < bytes.length; i += CHUNK_SIZE) {
    const slice = bytes.subarray(i, Math.min(i + CHUNK_SIZE, bytes.length));
    binary += String.fromCharCode(...slice);
  }
  return btoa(binary);
}

export function base64ToBytes(base64Data: string): Uint8Array | null {
  try {
    const clean = base64Data.replace(/\s+/g, '');
    if (!clean) return null;
    const binary = atob(clean);
    const out = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) {
      out[i] = binary.charCodeAt(i);
    }
    return out;
  } catch {
    return null;
  }
}

export function hasAndroidUdpBridge(): boolean {
  return (
    typeof window !== 'undefined' &&
    Boolean(window.AndroidUDP && typeof window.AndroidUDP.sendBroadcast === 'function')
  );
}

function computeVirtualFallbackIp(myId: string): string {
  let h = 2166136261;
  for (let i = 0; i < myId.length; i++) {
    h ^= myId.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  const octet = 20 + ((h >>> 0) % 210);
  return `192.168.1.${octet}`;
}

function compareCandidates(a: ElectionCandidate, b: ElectionCandidate): number {
  const batA = Math.max(0, Math.min(100, Math.round(a.batteryLevel)));
  const batB = Math.max(0, Math.min(100, Math.round(b.batteryLevel)));
  if (batB !== batA) return batB - batA;
  if (a.joinedAt !== b.joinedAt) return a.joinedAt - b.joinedAt;
  return a.id.localeCompare(b.id);
}

class UdpMeshService {
  private isRunning = false;
  private config: UdpMeshStartConfig | null = null;
  private peersById = new Map<string, UdpMeshPeer>();
  private peerIdByIp = new Map<string, string>();
  private selfIps = new Set<string>(['127.0.0.1', '0.0.0.0']);
  private virtualFallbackIp = '192.168.1.50';

  private heartbeatTimer: number | null = null;
  private masterHeartbeatTimer: number | null = null;
  private pruneTimer: number | null = null;
  private watchdogTimer: number | null = null;
  private discoveryTimer: number | null = null;
  private probeRetryTimers: number[] = [];
  private failoverGraceTimer: number | null = null;

  private fallbackChannel: BroadcastChannel | null = null;
  private seenChatIds = new Set<string>();
  private seenControlIds = new Set<string>();
  private txAudioSeq = 0;
  private prevMulawTx: { seq: number; channel: number; bytes: Uint8Array; ts: number } | null = null;
  private lastRxSeqByPeer = new Map<string, number>();

  // Auto-Election & Failover State
  private autoRole: AutoNetRole = 'PROBING';
  private activeMasterId: string | null = null;
  private activeMasterCallsign: string | null = null;
  private activeMasterEpoch = 0;
  private lastMasterHeartbeatTs = 0;
  private selfJoinedAt = Date.now();
  private discoveryStartedAt = Date.now();
  private failoverCount = 0;
  private lastFailoverReason: string | undefined;
  private pttLock: PttFloorLockState | null = null;
  private pttQueue: PttQueueEntry[] = [];

  // Strict FIFO crypto queues so async AES-GCM preserves audio frame order & avoids races
  private txEncryptChain: Promise<void> = Promise.resolve();
  private rxDecryptChain: Promise<void> = Promise.resolve();
  private sessionGeneration = 0;

  start(config: UdpMeshStartConfig): void {
    this.stop();
    this.sessionGeneration += 1;
    this.config = config;
    this.isRunning = true;
    this.virtualFallbackIp = computeVirtualFallbackIp(config.myId);
    this.peersById.clear();
    this.peerIdByIp.clear();
    this.seenChatIds.clear();
    this.seenControlIds.clear();
    this.prevMulawTx = null;
    this.lastRxSeqByPeer.clear();

    try {
      const localIp = window.AndroidUDP?.getLocalIpAddress?.();
      if (localIp && typeof localIp === 'string') {
        this.selfIps.add(localIp.trim());
      }
    } catch {
      // Ignore optional bridge error
    }

    window.onUdpPacket = (base64Data: string, senderIp: string) => {
      this.enqueueIncomingPacket(base64Data, senderIp || '');
    };

    if (!hasAndroidUdpBridge() && typeof BroadcastChannel !== 'undefined') {
      try {
        const bc = new BroadcastChannel('dualcomm_udp_mesh_sim_v1');
        bc.onmessage = (ev) => {
          const data = ev.data as { b64?: string; ip?: string; fromId?: string } | undefined;
          if (!data || !data.b64 || data.fromId === this.config?.myId) return;
          this.enqueueIncomingPacket(data.b64, data.ip || '192.168.1.99');
        };
        this.fallbackChannel = bc;
      } catch {
        this.fallbackChannel = null;
      }
    }

    this.warmCurrentClusterCrypto();
    this.beginDiscoveryElection();

    this.heartbeatTimer = window.setInterval(() => {
      this.sendHeartbeat();
    }, UDP_HEARTBEAT_INTERVAL_MS);

    this.masterHeartbeatTimer = window.setInterval(() => {
      if (this.autoRole === 'MASTER') {
        this.sendMasterHeartbeat();
      }
    }, UDP_MASTER_HEARTBEAT_INTERVAL_MS);

    this.pruneTimer = window.setInterval(() => {
      this.pruneStalePeers();
    }, 800);

    this.watchdogTimer = window.setInterval(() => {
      this.tickWatchdog();
    }, 250);
  }

  stop(): void {
    this.isRunning = false;
    this.sessionGeneration += 1;
    this.clearDiscoveryTimers();

    if (this.heartbeatTimer !== null) {
      window.clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.masterHeartbeatTimer !== null) {
      window.clearInterval(this.masterHeartbeatTimer);
      this.masterHeartbeatTimer = null;
    }
    if (this.pruneTimer !== null) {
      window.clearInterval(this.pruneTimer);
      this.pruneTimer = null;
    }
    if (this.watchdogTimer !== null) {
      window.clearInterval(this.watchdogTimer);
      this.watchdogTimer = null;
    }
    if (this.fallbackChannel) {
      try {
        this.fallbackChannel.close();
      } catch {
        // Ignore
      }
      this.fallbackChannel = null;
    }
    if (typeof window !== 'undefined' && window.onUdpPacket) {
      window.onUdpPacket = undefined;
    }

    this.peersById.clear();
    this.peerIdByIp.clear();
    this.lastRxSeqByPeer.clear();
    this.prevMulawTx = null;
    this.pttLock = null;
    this.pttQueue = [];
    this.activeMasterId = null;
    this.activeMasterCallsign = null;
    this.activeMasterEpoch = 0;
    this.autoRole = 'PROBING';
    this.config = null;
  }

  restartElectionForChannel(): void {
    if (!this.isRunning || !this.config) return;
    this.peersById.clear();
    this.peerIdByIp.clear();
    this.lastRxSeqByPeer.clear();
    this.prevMulawTx = null;
    this.pttLock = null;
    this.pttQueue = [];
    this.emitPeers();
    this.warmCurrentClusterCrypto();
    this.beginDiscoveryElection();
  }

  sendGracefulLeave(): void {
    if (!this.isRunning || !this.config) return;
    const ch = this.config.getChannel();
    this.sendElectionPacket({
      kind: 'PEER_LEAVE',
      senderId: this.config.myId,
      callsign: this.config.myCallsign,
      channel: ch,
      masterId: this.activeMasterId || undefined,
      masterEpoch: this.activeMasterEpoch,
      timestamp: Date.now(),
    });
  }

  getElectionStatus(): UdpElectionStatus {
    return {
      role: this.autoRole,
      masterId: this.activeMasterId,
      masterCallsign: this.activeMasterCallsign,
      masterEpoch: this.activeMasterEpoch,
      channel: this.config?.getChannel() || 1,
      peerCount: this.peersById.size,
      discoveryStartedAt: this.discoveryStartedAt,
      failoverCount: this.failoverCount,
      lastFailoverReason: this.lastFailoverReason,
    };
  }

  resetAudioTxState(): void {
    this.prevMulawTx = null;
  }

  updateIdentity(myId: string, myCallsign: string): void {
    if (!this.config) return;
    this.config.myId = myId;
    this.config.myCallsign = myCallsign;
    this.virtualFallbackIp = computeVirtualFallbackIp(myId);
    if (this.autoRole === 'MASTER') {
      this.activeMasterId = myId;
      this.activeMasterCallsign = myCallsign;
      this.emitElectionStatus();
      this.sendMasterHeartbeat();
    }
    this.refreshSelfIp();
    this.sendHeartbeat();
  }

  registerSelfIp(ip?: string | null): void {
    const clean = (ip || '').trim();
    if (clean) {
      this.selfIps.add(clean);
    }
  }

  private getCurrentClusterSecret(): string {
    const pass = this.config?.getPasscode?.() || PASSCODE_HARIAN;
    const ch = this.config?.getChannel() || 1;
    return buildClusterSecret(pass, ch);
  }

  private getSelfBatteryLevel(): number {
    const raw = this.config?.getBatteryLevel?.();
    if (typeof raw === 'number' && Number.isFinite(raw)) {
      return Math.max(0, Math.min(100, Math.round(raw)));
    }
    return 100;
  }

  private warmCurrentClusterCrypto(): void {
    const secret = this.getCurrentClusterSecret();
    void getOrDeriveTacticalAesKey(secret);
    void getOrComputeClusterTag(secret);
  }

  private clearDiscoveryTimers(): void {
    if (this.discoveryTimer !== null) {
      window.clearTimeout(this.discoveryTimer);
      this.discoveryTimer = null;
    }
    if (this.failoverGraceTimer !== null) {
      window.clearTimeout(this.failoverGraceTimer);
      this.failoverGraceTimer = null;
    }
    for (const id of this.probeRetryTimers) {
      window.clearTimeout(id);
    }
    this.probeRetryTimers = [];
  }

  private beginDiscoveryElection(): void {
    if (!this.isRunning || !this.config) return;
    this.clearDiscoveryTimers();

    const now = Date.now();
    this.autoRole = 'PROBING';
    this.activeMasterId = null;
    this.activeMasterCallsign = null;
    this.activeMasterEpoch = 0;
    this.lastMasterHeartbeatTs = now;
    this.selfJoinedAt = now;
    this.discoveryStartedAt = now;
    this.emitElectionStatus();

    const sendProbe = () => {
      if (!this.isRunning || !this.config || this.autoRole !== 'PROBING') return;
      this.sendElectionPacket({
        kind: 'MASTER_PROBE',
        senderId: this.config.myId,
        callsign: this.config.myCallsign,
        channel: this.config.getChannel(),
        batteryLevel: this.getSelfBatteryLevel(),
        joinedAt: this.selfJoinedAt,
        timestamp: Date.now(),
      });
    };

    sendProbe();
    this.probeRetryTimers.push(window.setTimeout(sendProbe, 600));
    this.probeRetryTimers.push(window.setTimeout(sendProbe, 1250));

    this.discoveryTimer = window.setTimeout(() => {
      this.discoveryTimer = null;
      if (!this.isRunning || !this.config || this.autoRole !== 'PROBING') return;
      this.resolveDeterministicElection(false, 'Discovery window elapsed (no active Master)');
    }, UDP_DISCOVERY_WINDOW_MS);
  }

  private resolveDeterministicElection(isFailover: boolean, reason: string): void {
    if (!this.isRunning || !this.config) return;
    const ch = this.config.getChannel();
    const candidates: ElectionCandidate[] = [
      {
        id: this.config.myId,
        callsign: this.config.myCallsign,
        batteryLevel: this.getSelfBatteryLevel(),
        joinedAt: this.selfJoinedAt,
      },
    ];

    for (const peer of this.peersById.values()) {
      if (peer.channel === ch) {
        candidates.push({
          id: peer.id,
          callsign: peer.callsign,
          batteryLevel: peer.batteryLevel,
          joinedAt: peer.joinedAt,
        });
      }
    }

    candidates.sort(compareCandidates);
    const winner = candidates[0];

    if (!winner || winner.id === this.config.myId) {
      this.promoteSelfToMaster(isFailover, reason);
      return;
    }

    this.autoRole = 'CLIENT';
    this.activeMasterId = winner.id;
    this.activeMasterCallsign = winner.callsign;
    this.lastMasterHeartbeatTs = Date.now() - (UDP_MASTER_FAILOVER_TIMEOUT_MS - 700);
    if (isFailover) {
      this.failoverCount += 1;
      this.lastFailoverReason = reason;
    }
    this.emitElectionStatus();

    if (this.failoverGraceTimer !== null) {
      window.clearTimeout(this.failoverGraceTimer);
    }
    this.failoverGraceTimer = window.setTimeout(() => {
      this.failoverGraceTimer = null;
      if (!this.isRunning || !this.config) return;
      if (this.autoRole === 'CLIENT' && this.activeMasterId === winner.id) {
        const currentPeer = this.peersById.get(winner.id);
        if (!currentPeer || currentPeer.role !== 'MASTER') {
          this.peersById.delete(winner.id);
          this.emitPeers();
          this.resolveDeterministicElection(true, `Backup promotion after ${winner.callsign} silent`);
        }
      }
    }, 750);
  }

  private promoteSelfToMaster(isFailover: boolean, reason: string): void {
    if (!this.isRunning || !this.config) return;
    this.clearDiscoveryTimers();
    const now = Date.now();
    this.autoRole = 'MASTER';
    this.activeMasterId = this.config.myId;
    this.activeMasterCallsign = this.config.myCallsign;
    this.activeMasterEpoch = Math.max(this.activeMasterEpoch, 0) + 1;
    this.lastMasterHeartbeatTs = now;

    if (isFailover) {
      this.failoverCount += 1;
      this.lastFailoverReason = reason;
    }

    let peersUpdated = false;
    for (const peer of this.peersById.values()) {
      if (peer.role === 'MASTER') {
        peer.role = 'CLIENT';
        peersUpdated = true;
      }
    }
    if (peersUpdated) {
      this.emitPeers();
    }

    this.emitElectionStatus();

    const sendClaim = () => {
      if (!this.isRunning || !this.config || this.autoRole !== 'MASTER') return;
      this.sendElectionPacket({
        kind: 'MASTER_CLAIM',
        senderId: this.config.myId,
        callsign: this.config.myCallsign,
        channel: this.config.getChannel(),
        masterId: this.config.myId,
        masterCallsign: this.config.myCallsign,
        masterEpoch: this.activeMasterEpoch,
        batteryLevel: this.getSelfBatteryLevel(),
        joinedAt: this.selfJoinedAt,
        peers: this.buildSerializedPeerList(),
        pttLock: this.pttLock,
        pttQueue: this.pttQueue,
        timestamp: Date.now(),
      });
    };

    sendClaim();
    window.setTimeout(sendClaim, 80);
    this.sendMasterHeartbeat();

    this.config.onMasterSyncState?.({
      masterId: this.config.myId,
      masterCallsign: this.config.myCallsign,
      masterEpoch: this.activeMasterEpoch,
      pttLock: this.pttLock,
      pttQueue: [...this.pttQueue],
      fromFailover: isFailover,
    });
  }

  private demoteSelfToClient(
    masterId: string,
    masterCallsign: string,
    masterEpoch: number,
    pttLock: PttFloorLockState | null,
    pttQueue: PttQueueEntry[],
    fromFailover: boolean
  ): void {
    if (!this.isRunning || !this.config) return;
    this.clearDiscoveryTimers();
    const prevRole = this.autoRole;
    const prevMaster = this.activeMasterId;
    const now = Date.now();

    this.autoRole = 'CLIENT';
    this.activeMasterId = masterId;
    this.activeMasterCallsign = masterCallsign;
    this.activeMasterEpoch = masterEpoch;
    this.lastMasterHeartbeatTs = now;
    this.pttLock = pttLock;
    this.pttQueue = pttQueue;

    if (prevRole !== 'CLIENT' || prevMaster !== masterId) {
      if (fromFailover && prevMaster && prevMaster !== masterId) {
        this.failoverCount += 1;
        this.lastFailoverReason = `Re-bound to ${masterCallsign}`;
      }
      this.emitElectionStatus();
      this.config.onMasterSyncState?.({
        masterId,
        masterCallsign,
        masterEpoch,
        pttLock,
        pttQueue: [...pttQueue],
        fromFailover,
      });
    }
  }

  private buildSerializedPeerList() {
    const ch = this.config?.getChannel() || 1;
    const out: NonNullable<ElectionPacketPayload['peers']> = [];
    for (const peer of this.peersById.values()) {
      if (peer.channel === ch) {
        out.push({
          id: peer.id,
          callsign: peer.callsign,
          ip: peer.ip,
          channel: peer.channel,
          speaking: peer.speaking,
          role: peer.id === this.activeMasterId ? 'MASTER' : 'CLIENT',
          batteryLevel: peer.batteryLevel,
          joinedAt: peer.joinedAt,
        });
      }
    }
    return out;
  }

  private refreshSelfIp(): void {
    try {
      const localIp = window.AndroidUDP?.getLocalIpAddress?.();
      if (localIp && typeof localIp === 'string' && localIp.trim()) {
        this.selfIps.add(localIp.trim());
      }
    } catch {
      // Ignore native optional method error
    }
  }

  sendHeartbeat(): void {
    if (!this.isRunning || !this.config) return;
    const payloadObj = {
      id: this.config.myCallsign || this.config.myId,
      deviceId: this.config.myId,
      callsign: this.config.myCallsign,
      channel: this.config.getChannel(),
      speaking: Boolean(this.config.getSpeaking()),
      batteryLevel: this.getSelfBatteryLevel(),
      joinedAt: this.selfJoinedAt,
      role: this.autoRole === 'MASTER' ? 'MASTER' : 'CLIENT',
      timestamp: Date.now(),
    };
    const jsonBytes = textEncoder.encode(JSON.stringify(payloadObj));
    const packet = new Uint8Array(1 + jsonBytes.byteLength);
    packet[0] = UDP_HEADER_HEARTBEAT;
    packet.set(jsonBytes, 1);
    this.enqueueEncryptedBroadcast(packet);
  }

  private sendMasterHeartbeat(): void {
    if (!this.isRunning || !this.config || this.autoRole !== 'MASTER') return;
    const now = Date.now();
    if (this.pttLock && now - this.pttLock.lastActivityTs > 2600) {
      this.pttLock = null;
    }

    this.sendElectionPacket({
      kind: 'MASTER_HEARTBEAT',
      senderId: this.config.myId,
      callsign: this.config.myCallsign,
      channel: this.config.getChannel(),
      masterId: this.config.myId,
      masterCallsign: this.config.myCallsign,
      masterEpoch: this.activeMasterEpoch,
      batteryLevel: this.getSelfBatteryLevel(),
      joinedAt: this.selfJoinedAt,
      peers: this.buildSerializedPeerList(),
      pttLock: this.pttLock,
      pttQueue: this.pttQueue,
      timestamp: now,
    });
  }

  private sendElectionPacket(payload: ElectionPacketPayload): void {
    const jsonBytes = textEncoder.encode(JSON.stringify(payload));
    const packet = new Uint8Array(1 + jsonBytes.byteLength);
    packet[0] = UDP_HEADER_ELECTION;
    packet.set(jsonBytes, 1);
    this.enqueueEncryptedBroadcast(packet);
  }

  sendAudio(channelNumber: number, pcmBuffer: ArrayBuffer, externalSeq?: number): void {
    if (!this.isRunning || !this.config) return;
    if (pcmBuffer.byteLength < 2) return;
    const ch = Math.max(1, Math.min(255, channelNumber));
    const seqNum =
      externalSeq !== undefined
        ? externalSeq & 0xffff
        : this.txAudioSeq & 0xffff;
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

    const totalLen = 5 + curMulaw.length + (canPiggyback ? prev!.bytes.length : 0);
    const packet = new Uint8Array(totalLen);
    packet[0] = UDP_HEADER_AUDIO_FEC;
    packet[1] = ch;
    packet[2] = (seqNum >> 8) & 0xff;
    packet[3] = seqNum & 0xff;
    packet[4] = canPiggyback ? 1 : 0;
    packet.set(curMulaw, 5);
    if (canPiggyback && prev) {
      packet.set(prev.bytes, 5 + curMulaw.length);
    }

    this.prevMulawTx = {
      seq: seqNum,
      channel: ch,
      bytes: curMulaw,
      ts: now,
    };

    if (this.pttLock && this.pttLock.ownerId === this.config.myId) {
      this.pttLock.lastActivityTs = now;
    }

    this.enqueueEncryptedBroadcast(packet);
  }

  sendChat(channelNumber: number, text: string, msgId?: string): void {
    if (!this.isRunning || !this.config) return;
    const trimmed = text.trim();
    if (!trimmed) return;
    const chatId = msgId || `${this.config.myId}-udpchat-${Date.now()}`;
    const payloadObj = {
      id: this.config.myId,
      callsign: this.config.myCallsign,
      channel: channelNumber,
      text: trimmed,
      msgId: chatId,
      timestamp: Date.now(),
    };
    const jsonBytes = textEncoder.encode(JSON.stringify(payloadObj));
    const packet = new Uint8Array(1 + jsonBytes.byteLength);
    packet[0] = UDP_HEADER_CHAT;
    packet.set(jsonBytes, 1);
    this.enqueueEncryptedBroadcast(packet);
  }

  sendControl(
    channelNumber: number,
    action: 'PTT_START' | 'PTT_STOP',
    ctrlId?: string
  ): void {
    if (!this.isRunning || !this.config) return;
    const now = Date.now();
    this.applyControlToFloorState(
      this.config.myId,
      this.config.myCallsign,
      action,
      now
    );

    const id =
      ctrlId ||
      `${this.config.myId}-${action}-${now}-${Math.random()
        .toString(36)
        .slice(2, 6)}`;
    const payloadObj = {
      id,
      senderId: this.config.myId,
      callsign: this.config.myCallsign,
      channel: channelNumber,
      action,
      timestamp: now,
    };
    const jsonBytes = textEncoder.encode(JSON.stringify(payloadObj));
    const packet = new Uint8Array(1 + jsonBytes.byteLength);
    packet[0] = UDP_HEADER_CONTROL;
    packet.set(jsonBytes, 1);
    this.enqueueEncryptedBroadcast(packet);
  }

  private applyControlToFloorState(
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
        this.pttQueue = [
          ...this.pttQueue.slice(0, 7),
          { id: senderId, callsign, requestedAt: now },
        ];
      }
      return;
    }

    if (action === 'PTT_STOP') {
      if (this.pttLock?.ownerId === senderId) {
        this.pttLock = null;
      }
      this.pttQueue = this.pttQueue.filter((q) => q.id !== senderId);
    }
  }

  private enqueueEncryptedBroadcast(innerPacket: Uint8Array): void {
    if (!this.isRunning || !this.config) return;
    const gen = this.sessionGeneration;
    const clusterSecret = this.getCurrentClusterSecret();

    this.txEncryptChain = this.txEncryptChain
      .then(async () => {
        if (!this.isRunning || gen !== this.sessionGeneration) return;
        const encrypted = await encryptBinaryPacketAesGcm(innerPacket, clusterSecret);
        if (!encrypted || !this.isRunning || gen !== this.sessionGeneration) return;
        const envelope = new Uint8Array(1 + encrypted.byteLength);
        envelope[0] = UDP_HEADER_ENCRYPTED_ENVELOPE;
        envelope.set(encrypted, 1);
        this.dispatchBroadcast(bytesToBase64(envelope));
      })
      .catch(() => {
        // Keep queue alive on transient crypto error
      });
  }

  private dispatchBroadcast(base64Data: string): void {
    if (hasAndroidUdpBridge()) {
      try {
        window.AndroidUDP!.sendBroadcast(base64Data);
      } catch {
        // Ignore bridge send error
      }
      return;
    }
    if (this.fallbackChannel && this.config) {
      try {
        this.fallbackChannel.postMessage({
          b64: base64Data,
          ip: this.virtualFallbackIp,
          fromId: this.config.myId,
        });
      } catch {
        // Ignore fallback error
      }
    }
  }

  private enqueueIncomingPacket(base64Data: string, senderIpRaw: string): void {
    if (!this.isRunning || !this.config || !base64Data) return;
    const senderIp = senderIpRaw.trim();
    const rawBytes = base64ToBytes(base64Data);
    if (!rawBytes || rawBytes.byteLength < 33) return;

    if (rawBytes[0] !== UDP_HEADER_ENCRYPTED_ENVELOPE) {
      return;
    }

    const gen = this.sessionGeneration;
    const clusterSecret = this.getCurrentClusterSecret();
    const cipherPayload = rawBytes.subarray(1);

    this.rxDecryptChain = this.rxDecryptChain
      .then(async () => {
        if (!this.isRunning || !this.config || gen !== this.sessionGeneration) return;
        const plainBytes = await decryptBinaryPacketAesGcm(cipherPayload, clusterSecret);
        if (!plainBytes || plainBytes.byteLength < 2) return;
        if (!this.isRunning || !this.config || gen !== this.sessionGeneration) return;
        this.processDecryptedPacket(plainBytes, senderIp);
      })
      .catch(() => {
        // Reject malformed or unauthenticated packet silently
      });
  }

  private processDecryptedPacket(bytes: Uint8Array, senderIp: string): void {
    if (!this.isRunning || !this.config || bytes.byteLength < 2) return;
    const header = bytes[0];
    const now = Date.now();

    if (header === UDP_HEADER_ELECTION) {
      try {
        const data = JSON.parse(textDecoder.decode(bytes.subarray(1))) as ElectionPacketPayload;
        const senderId = String(data.senderId || '').trim();
        if (!senderId || senderId === this.config.myId) {
          if (senderIp) this.selfIps.add(senderIp);
          return;
        }
        if (senderIp && this.selfIps.has(senderIp)) {
          return;
        }

        const msgChannel = Number(data.channel) || 1;
        if (msgChannel !== this.config.getChannel()) return;

        const senderCallsign = String(data.callsign || senderId)
          .trim()
          .toUpperCase()
          .slice(0, 14);
        const senderBattery =
          typeof data.batteryLevel === 'number' ? data.batteryLevel : 100;
        const senderJoinedAt =
          typeof data.joinedAt === 'number' ? data.joinedAt : now;

        if (senderIp && senderId) {
          this.peerIdByIp.set(senderIp, senderId);
        }

        if (data.kind === 'PEER_LEAVE') {
          const wasActiveMaster = senderId === this.activeMasterId;
          const deleted = this.peersById.delete(senderId);
          this.lastRxSeqByPeer.delete(senderId);
          if (this.pttLock?.ownerId === senderId) {
            this.pttLock = null;
          }
          if (deleted) {
            this.emitPeers();
          }
          if (wasActiveMaster && this.autoRole === 'CLIENT') {
            this.resolveDeterministicElection(
              true,
              `Master ${senderCallsign} left channel`
            );
          }
          return;
        }

        this.upsertPeer({
          id: senderId,
          deviceId: senderId,
          callsign: senderCallsign || 'UNIT',
          ip: senderIp || 'LAN',
          channel: msgChannel,
          speaking: false,
          role:
            data.kind === 'MASTER_HEARTBEAT' || data.kind === 'MASTER_CLAIM'
              ? 'MASTER'
              : 'CLIENT',
          batteryLevel: senderBattery,
          joinedAt: senderJoinedAt,
          now,
        });

        if (data.kind === 'MASTER_PROBE') {
          if (this.autoRole === 'MASTER') {
            this.sendMasterHeartbeat();
          }
          return;
        }

        if (data.kind === 'MASTER_HEARTBEAT' || data.kind === 'MASTER_CLAIM') {
          const remoteEpoch = Number(data.masterEpoch) || 1;
          const remoteMasterId = String(data.masterId || senderId).trim();
          const remoteMasterCallsign = String(
            data.masterCallsign || senderCallsign || remoteMasterId
          )
            .trim()
            .toUpperCase()
            .slice(0, 14);

          if (this.autoRole === 'MASTER' && remoteMasterId !== this.config.myId) {
            let remoteWins = remoteEpoch > this.activeMasterEpoch;
            if (remoteEpoch === this.activeMasterEpoch) {
              const cmp = compareCandidates(
                {
                  id: remoteMasterId,
                  callsign: remoteMasterCallsign,
                  batteryLevel: senderBattery,
                  joinedAt: senderJoinedAt,
                },
                {
                  id: this.config.myId,
                  callsign: this.config.myCallsign,
                  batteryLevel: this.getSelfBatteryLevel(),
                  joinedAt: this.selfJoinedAt,
                }
              );
              remoteWins = cmp < 0;
            }

            if (!remoteWins) {
              this.sendMasterHeartbeat();
              return;
            }
          }

          if (Array.isArray(data.peers)) {
            let listChanged = false;
            for (const p of data.peers) {
              if (!p || !p.id || p.id === this.config.myId) continue;
              const existing = this.peersById.get(p.id);
              if (!existing && this.peersById.size < UDP_MAX_GRID_USERS) {
                this.peersById.set(p.id, {
                  id: p.id,
                  deviceId: p.id,
                  callsign: String(p.callsign || 'UNIT').toUpperCase().slice(0, 14),
                  ip: p.ip || 'LAN',
                  channel: msgChannel,
                  speaking: Boolean(p.speaking),
                  speakingUntil: p.speaking ? now + 1500 : 0,
                  lastHeartbeatTs: now,
                  role: p.id === remoteMasterId ? 'MASTER' : 'CLIENT',
                  batteryLevel: typeof p.batteryLevel === 'number' ? p.batteryLevel : 100,
                  joinedAt: typeof p.joinedAt === 'number' ? p.joinedAt : now,
                });
                listChanged = true;
              } else if (existing) {
                const desiredRole = p.id === remoteMasterId ? 'MASTER' : 'CLIENT';
                if (existing.role !== desiredRole) {
                  existing.role = desiredRole;
                  listChanged = true;
                }
              }
            }
            if (listChanged) {
              this.emitPeers();
            }
          }

          const prevLockOwner = this.pttLock?.ownerId || null;
          const incomingLock = data.pttLock || null;
          const incomingQueue = Array.isArray(data.pttQueue) ? data.pttQueue : [];
          const wasFailover =
            data.kind === 'MASTER_CLAIM' &&
            Boolean(this.activeMasterId && this.activeMasterId !== remoteMasterId);

          this.demoteSelfToClient(
            remoteMasterId,
            remoteMasterCallsign,
            remoteEpoch,
            incomingLock,
            incomingQueue,
            wasFailover
          );

          this.lastMasterHeartbeatTs = now;
          const nextLockOwner = incomingLock?.ownerId || null;
          if (prevLockOwner !== nextLockOwner || wasFailover) {
            this.config.onMasterSyncState?.({
              masterId: remoteMasterId,
              masterCallsign: remoteMasterCallsign,
              masterEpoch: remoteEpoch,
              pttLock: incomingLock,
              pttQueue: [...incomingQueue],
              fromFailover: wasFailover,
            });
          }
        }
      } catch {
        // Ignore malformed election packet
      }
      return;
    }

    if (header === UDP_HEADER_HEARTBEAT) {
      try {
        const jsonText = textDecoder.decode(bytes.subarray(1));
        const data = JSON.parse(jsonText) as {
          id?: string;
          deviceId?: string;
          callsign?: string;
          channel?: number;
          speaking?: boolean;
          batteryLevel?: number;
          joinedAt?: number;
          role?: 'MASTER' | 'CLIENT';
          timestamp?: number;
        };

        const remoteDeviceId = String(data.deviceId || data.id || senderIp || '').trim();
        const remoteCallsign = String(data.callsign || data.id || remoteDeviceId)
          .trim()
          .toUpperCase()
          .slice(0, 14);

        if (!remoteDeviceId || remoteDeviceId === this.config.myId) {
          if (senderIp) this.selfIps.add(senderIp);
          return;
        }
        if (senderIp && this.selfIps.has(senderIp)) {
          return;
        }

        const existing = this.peersById.get(remoteDeviceId);
        this.upsertPeer({
          id: remoteDeviceId,
          deviceId: remoteDeviceId,
          callsign: remoteCallsign || 'UNIT',
          ip: senderIp || existing?.ip || 'LAN',
          channel: Number(data.channel) || 1,
          speaking: Boolean(data.speaking),
          role:
            remoteDeviceId === this.activeMasterId || data.role === 'MASTER'
              ? 'MASTER'
              : 'CLIENT',
          batteryLevel:
            typeof data.batteryLevel === 'number'
              ? data.batteryLevel
              : existing?.batteryLevel ?? 100,
          joinedAt:
            typeof data.joinedAt === 'number'
              ? data.joinedAt
              : existing?.joinedAt ?? now,
          now,
        });
      } catch {
        // Ignore malformed heartbeat
      }
      return;
    }

    if (senderIp) {
      this.refreshSelfIp();
    }

    if (senderIp && this.selfIps.has(senderIp)) {
      return;
    }

    if (header === UDP_HEADER_AUDIO_FEC) {
      if (bytes.byteLength < 7) return;
      const channelNumber = bytes[1];
      const activeChannel = this.config.getChannel();
      if (channelNumber !== activeChannel) return;

      const curSeq = ((bytes[2] << 8) | bytes[3]) & 0xffff;
      const hasPrev = bytes[4] === 1;
      const payloadLen = bytes.byteLength - 5;
      if (hasPrev && (payloadLen < 2 || payloadLen % 2 !== 0)) return;
      const frameLen = hasPrev ? payloadLen >> 1 : payloadLen;
      if (frameLen <= 0) return;

      const senderInfo = this.resolveAudioSender(senderIp, channelNumber, now);
      if (!senderInfo) return;
      const { peer, resolvedSenderId } = senderInfo;
      const callsign = peer?.callsign || `UNIT-${senderIp.split('.').pop() || 'P2P'}`;

      if (this.pttLock && this.pttLock.ownerId === resolvedSenderId) {
        this.pttLock.lastActivityTs = now;
      }

      const lastSeq = this.lastRxSeqByPeer.get(resolvedSenderId);
      if (hasPrev && lastSeq !== undefined) {
        const prevSeq = (curSeq - 1 + 65536) & 0xffff;
        const deltaPrev = (prevSeq - lastSeq + 65536) & 0xffff;
        if (deltaPrev > 0 && deltaPrev < 32768) {
          const prevMulaw = bytes.subarray(5 + frameLen, 5 + frameLen * 2);
          this.config.onAudioPacket({
            channelNumber,
            seqNum: prevSeq,
            pcmBuffer: decodeMulawToPcm16Buffer(prevMulaw),
            senderIp,
            senderId: resolvedSenderId,
            senderCallsign: callsign,
          });
        }
      }

      if (lastSeq === undefined) {
        this.lastRxSeqByPeer.set(resolvedSenderId, curSeq);
      } else {
        const curDelta = (curSeq - lastSeq + 65536) & 0xffff;
        if (curDelta > 0 && curDelta < 32768) {
          this.lastRxSeqByPeer.set(resolvedSenderId, curSeq);
        }
      }

      const curMulaw = bytes.subarray(5, 5 + frameLen);
      this.config.onAudioPacket({
        channelNumber,
        seqNum: curSeq,
        pcmBuffer: decodeMulawToPcm16Buffer(curMulaw),
        senderIp,
        senderId: resolvedSenderId,
        senderCallsign: callsign,
      });
      return;
    }

    if (header === UDP_HEADER_AUDIO) {
      if (bytes.byteLength < 6) return;
      const channelNumber = bytes[1];
      const activeChannel = this.config.getChannel();
      if (channelNumber !== activeChannel) return;

      const seqNum = ((bytes[2] << 8) | bytes[3]) & 0xffff;
      const pcmLen = bytes.byteLength - 4;
      const alignedLen = pcmLen - (pcmLen % 2);
      if (alignedLen <= 0) return;
      const pcmCopy = new Uint8Array(alignedLen);
      pcmCopy.set(bytes.subarray(4, 4 + alignedLen));

      const senderInfo = this.resolveAudioSender(senderIp, channelNumber, now);
      if (!senderInfo) return;
      const { peer, resolvedSenderId } = senderInfo;

      if (this.pttLock && this.pttLock.ownerId === resolvedSenderId) {
        this.pttLock.lastActivityTs = now;
      }

      const lastSeq = this.lastRxSeqByPeer.get(resolvedSenderId);
      if (lastSeq === undefined) {
        this.lastRxSeqByPeer.set(resolvedSenderId, seqNum);
      } else {
        const curDelta = (seqNum - lastSeq + 65536) & 0xffff;
        if (curDelta > 0 && curDelta < 32768) {
          this.lastRxSeqByPeer.set(resolvedSenderId, seqNum);
        }
      }

      this.config.onAudioPacket({
        channelNumber,
        seqNum,
        pcmBuffer: pcmCopy.buffer,
        senderIp,
        senderId: resolvedSenderId,
        senderCallsign: peer?.callsign || `UNIT-${senderIp.split('.').pop() || 'P2P'}`,
      });
      return;
    }

    if (header === UDP_HEADER_CHAT) {
      try {
        const jsonOffset = bytes[1] === 0x7b ? 1 : bytes.byteLength > 2 && bytes[2] === 0x7b ? 2 : 1;
        const jsonText = textDecoder.decode(bytes.subarray(jsonOffset));
        const data = JSON.parse(jsonText) as {
          id?: string;
          callsign?: string;
          channel?: number;
          text?: string;
          msgId?: string;
          timestamp?: number;
        };
        const senderId = String(data.id || senderIp || '').trim();
        if (!senderId || senderId === this.config.myId) return;

        const msgChannel = Number(data.channel) || (jsonOffset === 2 ? bytes[1] : 1);
        if (msgChannel !== this.config.getChannel()) return;

        const chatText = String(data.text || '').trim();
        if (!chatText) return;

        const msgId = String(data.msgId || `${senderId}-${data.timestamp || now}`);
        if (this.seenChatIds.has(msgId)) return;
        this.seenChatIds.add(msgId);
        if (this.seenChatIds.size > 200) {
          const oldest = this.seenChatIds.values().next().value;
          if (oldest) this.seenChatIds.delete(oldest);
        }

        const mappedPeer = senderIp
          ? this.peersById.get(this.peerIdByIp.get(senderIp) || '')
          : undefined;
        const callsign = String(data.callsign || mappedPeer?.callsign || 'UNIT')
          .trim()
          .toUpperCase();

        this.config.onChatPacket({
          id: msgId,
          senderId,
          callsign,
          channel: msgChannel,
          text: chatText,
          timestamp: Number(data.timestamp) || now,
          senderIp,
        });
      } catch {
        // Ignore malformed chat
      }
      return;
    }

    if (header === UDP_HEADER_CONTROL) {
      try {
        const jsonText = textDecoder.decode(bytes.subarray(1));
        const data = JSON.parse(jsonText) as {
          id?: string;
          senderId?: string;
          callsign?: string;
          channel?: number;
          action?: 'PTT_START' | 'PTT_STOP';
          timestamp?: number;
        };
        const senderId = String(data.senderId || senderIp || '').trim();
        if (!senderId || senderId === this.config.myId) return;

        const msgChannel = Number(data.channel) || 1;
        if (msgChannel !== this.config.getChannel()) return;

        const action = data.action;
        if (action !== 'PTT_START' && action !== 'PTT_STOP') return;

        const ctrlId = String(
          data.id || `${senderId}-${action}-${data.timestamp || now}`
        );
        if (this.seenControlIds.has(ctrlId)) return;
        this.seenControlIds.add(ctrlId);
        if (this.seenControlIds.size > 200) {
          const oldest = this.seenControlIds.values().next().value;
          if (oldest) this.seenControlIds.delete(oldest);
        }

        const mappedPeer =
          this.peersById.get(senderId) ||
          (senderIp
            ? this.peersById.get(this.peerIdByIp.get(senderIp) || '')
            : undefined);
        const callsign = String(data.callsign || mappedPeer?.callsign || 'UNIT')
          .trim()
          .toUpperCase();

        this.applyControlToFloorState(senderId, callsign, action, now);

        if (mappedPeer) {
          const nextSpeaking = action === 'PTT_START';
          if (mappedPeer.speaking !== nextSpeaking) {
            mappedPeer.speaking = nextSpeaking;
            mappedPeer.speakingUntil = nextSpeaking ? now + 2500 : 0;
            mappedPeer.lastHeartbeatTs = now;
            this.emitPeers();
          }
        }

        this.config.onControlPacket?.({
          id: ctrlId,
          senderId,
          callsign,
          channel: msgChannel,
          action,
          timestamp: Number(data.timestamp) || now,
          senderIp,
        });
      } catch {
        // Ignore malformed control packet
      }
    }
  }

  private upsertPeer(params: {
    id: string;
    deviceId: string;
    callsign: string;
    ip: string;
    channel: number;
    speaking: boolean;
    role: 'MASTER' | 'CLIENT';
    batteryLevel: number;
    joinedAt: number;
    now: number;
  }): void {
    const existing = this.peersById.get(params.id);
    if (!existing && this.peersById.size >= UDP_MAX_GRID_USERS) {
      return;
    }

    const nextPeer: UdpMeshPeer = {
      id: params.id,
      deviceId: params.deviceId,
      callsign: params.callsign,
      ip: params.ip || existing?.ip || 'LAN',
      channel: params.channel,
      speaking: params.speaking || Boolean(existing && params.now < existing.speakingUntil),
      speakingUntil: params.speaking
        ? params.now + 1700
        : existing?.speakingUntil || 0,
      lastHeartbeatTs: params.now,
      role: params.role,
      batteryLevel: params.batteryLevel,
      joinedAt: existing ? Math.min(existing.joinedAt, params.joinedAt) : params.joinedAt,
    };

    const changed =
      !existing ||
      existing.callsign !== nextPeer.callsign ||
      existing.channel !== nextPeer.channel ||
      existing.speaking !== nextPeer.speaking ||
      existing.ip !== nextPeer.ip ||
      existing.role !== nextPeer.role ||
      existing.batteryLevel !== nextPeer.batteryLevel;

    this.peersById.set(params.id, nextPeer);
    if (params.ip && params.ip !== 'LAN') {
      this.peerIdByIp.set(params.ip, params.id);
    }
    if (changed) {
      this.emitPeers();
      if (this.autoRole !== 'PROBING') {
        this.emitElectionStatus();
      }
    }
  }

  private tickWatchdog(): void {
    if (!this.isRunning || !this.config) return;
    if (this.autoRole !== 'CLIENT') return;

    const now = Date.now();
    if (now - this.lastMasterHeartbeatTs >= UDP_MASTER_FAILOVER_TIMEOUT_MS) {
      const deadMasterId = this.activeMasterId;
      const deadCallsign = this.activeMasterCallsign || deadMasterId || 'MASTER';
      if (deadMasterId) {
        const deadPeer = this.peersById.get(deadMasterId);
        this.peersById.delete(deadMasterId);
        this.lastRxSeqByPeer.delete(deadMasterId);
        if (deadPeer?.ip && this.peerIdByIp.get(deadPeer.ip) === deadMasterId) {
          this.peerIdByIp.delete(deadPeer.ip);
        }
        if (this.pttLock?.ownerId === deadMasterId) {
          this.pttLock = null;
        }
        this.emitPeers();
      }

      this.resolveDeterministicElection(
        true,
        `Master ${deadCallsign} heartbeat timeout (>3s)`
      );
    }
  }

  private pruneStalePeers(): void {
    if (!this.isRunning) return;
    const now = Date.now();
    let changed = false;

    for (const [id, peer] of this.peersById.entries()) {
      if (now - peer.lastHeartbeatTs > UDP_PEER_TIMEOUT_MS) {
        this.peersById.delete(id);
        this.lastRxSeqByPeer.delete(id);
        if (peer.ip && this.peerIdByIp.get(peer.ip) === id) {
          this.peerIdByIp.delete(peer.ip);
        }
        if (this.pttLock?.ownerId === id) {
          this.pttLock = null;
        }
        changed = true;
      } else if (peer.speaking && now > peer.speakingUntil) {
        peer.speaking = false;
        changed = true;
      }
    }

    if (changed) {
      this.emitPeers();
      this.emitElectionStatus();
    }
  }

  private resolveAudioSender(
    senderIp: string,
    channelNumber: number,
    now: number
  ): { peer?: UdpMeshPeer; resolvedSenderId: string } | null {
    if (!this.config) return null;
    let mappedId = senderIp ? this.peerIdByIp.get(senderIp) : undefined;
    if (!mappedId && senderIp) {
      for (const p of this.peersById.values()) {
        if (p.ip === senderIp) {
          mappedId = p.id;
          break;
        }
      }
    }

    let peer = mappedId ? this.peersById.get(mappedId) : undefined;
    if (!peer && senderIp && this.peersById.size < UDP_MAX_GRID_USERS) {
      const fallbackId = `udp-${senderIp}`;
      const fallbackCallsign = `UNIT-${senderIp.split('.').pop() || 'LAN'}`;
      peer = {
        id: fallbackId,
        deviceId: fallbackId,
        callsign: fallbackCallsign,
        ip: senderIp,
        channel: channelNumber,
        speaking: true,
        speakingUntil: now + 700,
        lastHeartbeatTs: now,
        role: fallbackId === this.activeMasterId ? 'MASTER' : 'CLIENT',
        batteryLevel: 100,
        joinedAt: now,
      };
      this.peersById.set(fallbackId, peer);
      this.peerIdByIp.set(senderIp, fallbackId);
      this.emitPeers();
    } else if (peer) {
      const wasSpeaking = peer.speaking;
      peer.speaking = true;
      peer.speakingUntil = now + 700;
      peer.lastHeartbeatTs = now;
      if (!wasSpeaking) {
        this.emitPeers();
      }
    }

    const resolvedSenderId = peer?.id || `udp-${senderIp || 'peer'}`;
    if (resolvedSenderId === this.config.myId) {
      if (senderIp) this.selfIps.add(senderIp);
      return null;
    }

    return { peer, resolvedSenderId };
  }

  private emitPeers(): void {
    if (!this.config) return;
    const list = Array.from(this.peersById.values())
      .slice(0, UDP_MAX_GRID_USERS)
      .map((p) => ({ ...p }));
    this.config.onPeersChanged(list);
  }

  private emitElectionStatus(): void {
    if (!this.config?.onElectionStateChanged) return;
    this.config.onElectionStateChanged(this.getElectionStatus());
  }
}

export const udpMeshService = new UdpMeshService();
