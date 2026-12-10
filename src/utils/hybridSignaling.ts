/**
 * HYBRID WEBRTC & LOCAL HOTSPOT SIGNALING MODULE
 * ==============================================
 * Mendukung 2 mode operasi:
 *  1. OFFLINE_HOTSPOT:
 *     - Konfigurasi RTCPeerConnection wajib `iceServers: []` (0% STUN/TURN eksternal).
 *     - MASTER terhubung ke `ws://127.0.0.1:8080` (Local WebSocket Server di AndroidBridge).
 *     - CLIENT terhubung ke `ws://<IP_MASTER>:8080` (hasil `discoverMasterIp()` atau Input IP Manual).
 *     - Mendukung dual-transport: relay MeshPacket JSON langsung via WS lokal + Star-Topology WebRTC DataChannel
 *       (1 MASTER melayani maksimal 20 CLIENT).
 *  2. ONLINE_INTERNET:
 *     - Menggunakan konfigurasi WebRTC lengkap dengan STUN/TURN & cloud signaling (PeerJS + MQTT WSS).
 */

import {
  ConnectionMode,
  LOCAL_WS_SIGNALING_PORT,
  NetworkRole,
  sanitizeLanIpAddress,
} from './androidBridge';
import { optimizeWebRtcSdpForOpusLowLatency } from './mobileAudioEngine';

export const MAX_STAR_CLIENTS = 20;

export const STORAGE_CONNECTION_MODE_KEY = 'diskomlekau_connection_mode_v1';
export const STORAGE_MANUAL_MASTER_IP_KEY = 'diskomlekau_manual_master_ip_v1';

// IP-literal STUN servers first for Online mode resilience + TURN fallback
export const ONLINE_WEBRTC_ICE_SERVERS: RTCIceServer[] = [
  { urls: 'stun:74.125.250.129:19302' },
  { urls: 'stun:142.250.82.127:19302' },
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun.cloudflare.com:3478' },
  {
    urls: 'turn:openrelay.metered.ca:80',
    username: 'openrelayproject',
    credential: 'openrelayproject',
  },
  {
    urls: 'turn:openrelay.metered.ca:443?transport=tcp',
    username: 'openrelayproject',
    credential: 'openrelayproject',
  },
];

/**
 * Mengembalikan konfigurasi RTCPeerConnection sesuai mode koneksi aktif.
 * Pada mode OFFLINE_HOTSPOT, `iceServers` WAJIB kosong `[]` agar tidak mencari server luar.
 */
export function getHybridRtcConfiguration(mode: ConnectionMode): RTCConfiguration {
  if (mode === 'OFFLINE_HOTSPOT') {
    return {
      iceServers: [],
      iceTransportPolicy: 'all',
    };
  }
  return {
    iceServers: ONLINE_WEBRTC_ICE_SERVERS,
    iceTransportPolicy: 'all',
  };
}

export type OfflineSignalingState =
  | 'IDLE'
  | 'STARTING_SERVER'
  | 'DISCOVERING'
  | 'CONNECTING'
  | 'CONNECTED'
  | 'BROWSER_FALLBACK'
  | 'ERROR';

export interface OfflineRtcSignalEnvelope {
  __tacticalSignal: 'LAN_RTC_V1';
  kind: 'JOIN' | 'OFFER' | 'ANSWER' | 'ICE' | 'CAPACITY_FULL';
  fromId: string;
  targetId?: string;
  callsign: string;
  role: NetworkRole;
  sdp?: RTCSessionDescriptionInit;
  candidate?: RTCIceCandidateInit;
  maxClients?: number;
  timestamp: number;
}

export function isOfflineRtcSignalEnvelope(data: unknown): data is OfflineRtcSignalEnvelope {
  return Boolean(
    data &&
      typeof data === 'object' &&
      (data as OfflineRtcSignalEnvelope).__tacticalSignal === 'LAN_RTC_V1' &&
      typeof (data as OfflineRtcSignalEnvelope).kind === 'string' &&
      typeof (data as OfflineRtcSignalEnvelope).fromId === 'string'
  );
}

/**
 * Membangun URL WebSocket signaling lokal (`ws://127.0.0.1:8080` untuk MASTER,
 * `ws://<IP_MASTER>:8080` untuk CLIENT).
 */
export function buildLocalSignalingWsUrl(
  role: NetworkRole,
  masterIp: string,
  port: number = LOCAL_WS_SIGNALING_PORT
): string | null {
  if (role === 'MASTER') {
    return `ws://127.0.0.1:${port}`;
  }
  const cleanIp = sanitizeLanIpAddress(masterIp);
  if (!cleanIp) return null;
  return `ws://${cleanIp}:${port}`;
}

/**
 * Mengecek apakah browser memblokir koneksi `ws://` karena halaman berjalan di HTTPS publik
 * (Mixed Content SecurityError). Pada APK Capacitor (`http://localhost` / Android WebView),
 * `ws://` ke LAN diizinkan penuh.
 */
export function isMixedContentWsBlocked(wsUrl: string): boolean {
  if (typeof window === 'undefined') return false;
  if (!wsUrl.startsWith('ws://')) return false;
  const isHttps = window.location.protocol === 'https:';
  if (!isHttps) return false;
  const host = window.location.hostname;
  const isLoopback = host === 'localhost' || host === '127.0.0.1';
  const isPrivateLan =
    host.startsWith('192.168.') || host.startsWith('10.') || /^172\.(1[6-9]|2\d|3[01])\./.test(host);
  if (wsUrl.startsWith('ws://127.0.0.1') || wsUrl.startsWith('ws://localhost')) {
    return false;
  }
  return !isLoopback && !isPrivateLan && !window.AndroidBridge;
}

export interface StarWebRtcMeshCallbacks {
  myDeviceId: string;
  myCallsign: string;
  role: NetworkRole;
  getTargetOpusBitrateBps: () => number;
  sendSignal: (env: OfflineRtcSignalEnvelope) => void;
  onDataChannelOpen: (remoteId: string, dc: RTCDataChannel) => void;
  onDataChannelClose: (remoteId: string) => void;
  onAudioChannelOpen?: (remoteId: string, dc: RTCDataChannel) => void;
  onAudioChannelClose?: (remoteId: string) => void;
  onDataChannelMessage: (remoteId: string, rawData: string | ArrayBuffer) => void;
  onCapacityFull?: (maxClients: number) => void;
}

/**
 * Pengelola Star-Topology WebRTC DataChannel Offline (`iceServers: []`)
 * melalui Local WebSocket Signaling (`ws://127.0.0.1:8080` / `ws://<IP_MASTER>:8080`).
 * 1 HP MASTER melayani maksimal 20 CLIENT secara paralel.
 * Menggunakan 2 DataChannel terpisah per peer:
 * - `tactical_ptt_star_lan` (ordered: true) untuk kontrol & chat
 * - `tactical_ptt_audio_lan` (ordered: false, maxRetransmits: 0) untuk suara 20ms bebas macet/HoL blocking
 */
export class OfflineStarWebRtcManager {
  private peers = new Map<string, RTCPeerConnection>();
  private channels = new Map<string, RTCDataChannel>();
  private audioChannels = new Map<string, RTCDataChannel>();
  private callbacks: StarWebRtcMeshCallbacks;

  constructor(callbacks: StarWebRtcMeshCallbacks) {
    this.callbacks = callbacks;
  }

  public getOpenChannelCount(): number {
    let count = 0;
    this.channels.forEach((dc) => {
      if (dc.readyState === 'open') count += 1;
    });
    return count;
  }

  public getOpenAudioChannelCount(): number {
    let count = 0;
    this.audioChannels.forEach((dc) => {
      if (dc.readyState === 'open') count += 1;
    });
    return count;
  }

  public announceJoin(): void {
    if (this.callbacks.role !== 'CLIENT') return;
    this.callbacks.sendSignal({
      __tacticalSignal: 'LAN_RTC_V1',
      kind: 'JOIN',
      fromId: this.callbacks.myDeviceId,
      callsign: this.callbacks.myCallsign,
      role: 'CLIENT',
      timestamp: Date.now(),
    });
  }

  public async handleSignal(env: OfflineRtcSignalEnvelope): Promise<void> {
    if (env.fromId === this.callbacks.myDeviceId) return;
    if (env.targetId && env.targetId !== this.callbacks.myDeviceId) return;

    const { role, myDeviceId, myCallsign, sendSignal } = this.callbacks;

    if (env.kind === 'CAPACITY_FULL' && role === 'CLIENT') {
      this.callbacks.onCapacityFull?.(env.maxClients || MAX_STAR_CLIENTS);
      return;
    }

    // MASTER menerima JOIN dari CLIENT -> buat RTCPeerConnection({ iceServers: [] }) & kirim OFFER
    if (env.kind === 'JOIN' && role === 'MASTER') {
      const existingPc = this.peers.get(env.fromId);
      if (existingPc && existingPc.connectionState === 'connected') {
        return;
      }
      if (!existingPc && this.peers.size >= MAX_STAR_CLIENTS) {
        sendSignal({
          __tacticalSignal: 'LAN_RTC_V1',
          kind: 'CAPACITY_FULL',
          fromId: myDeviceId,
          targetId: env.fromId,
          callsign: myCallsign,
          role: 'MASTER',
          maxClients: MAX_STAR_CLIENTS,
          timestamp: Date.now(),
        });
        return;
      }

      this.closePeer(env.fromId);
      const pc = this.createOfflinePeerConnection(env.fromId);
      const controlDc = pc.createDataChannel('tactical_ptt_star_lan', { ordered: true });
      this.attachControlDataChannel(env.fromId, controlDc);
      const audioDc = pc.createDataChannel('tactical_ptt_audio_lan', {
        ordered: false,
        maxRetransmits: 0,
      });
      this.attachAudioDataChannel(env.fromId, audioDc);

      try {
        const offer = await pc.createOffer();
        const tunedSdp = offer.sdp
          ? optimizeWebRtcSdpForOpusLowLatency(
              offer.sdp,
              this.callbacks.getTargetOpusBitrateBps()
            )
          : offer.sdp;
        const localDesc: RTCSessionDescriptionInit = { type: offer.type, sdp: tunedSdp };
        await pc.setLocalDescription(localDesc);
        sendSignal({
          __tacticalSignal: 'LAN_RTC_V1',
          kind: 'OFFER',
          fromId: myDeviceId,
          targetId: env.fromId,
          callsign: myCallsign,
          role: 'MASTER',
          sdp: pc.localDescription?.toJSON() || localDesc,
          timestamp: Date.now(),
        });
      } catch {
        this.closePeer(env.fromId);
      }
      return;
    }

    // CLIENT menerima OFFER dari MASTER -> balas ANSWER
    if (env.kind === 'OFFER' && role === 'CLIENT' && env.sdp) {
      this.closePeer(env.fromId);
      const pc = this.createOfflinePeerConnection(env.fromId);
      pc.ondatachannel = (ev) => {
        if (ev.channel.label === 'tactical_ptt_audio_lan') {
          this.attachAudioDataChannel(env.fromId, ev.channel);
        } else {
          this.attachControlDataChannel(env.fromId, ev.channel);
        }
      };
      try {
        await pc.setRemoteDescription(new RTCSessionDescription(env.sdp));
        const answer = await pc.createAnswer();
        const tunedSdp = answer.sdp
          ? optimizeWebRtcSdpForOpusLowLatency(
              answer.sdp,
              this.callbacks.getTargetOpusBitrateBps()
            )
          : answer.sdp;
        const localDesc: RTCSessionDescriptionInit = { type: answer.type, sdp: tunedSdp };
        await pc.setLocalDescription(localDesc);
        sendSignal({
          __tacticalSignal: 'LAN_RTC_V1',
          kind: 'ANSWER',
          fromId: myDeviceId,
          targetId: env.fromId,
          callsign: myCallsign,
          role: 'CLIENT',
          sdp: pc.localDescription?.toJSON() || localDesc,
          timestamp: Date.now(),
        });
      } catch {
        this.closePeer(env.fromId);
      }
      return;
    }

    // MASTER menerima ANSWER dari CLIENT
    if (env.kind === 'ANSWER' && role === 'MASTER' && env.sdp) {
      const pc = this.peers.get(env.fromId);
      if (!pc || pc.signalingState !== 'have-local-offer') return;
      try {
        await pc.setRemoteDescription(new RTCSessionDescription(env.sdp));
      } catch {
        // Abaikan jika state SDP sudah berubah
      }
      return;
    }

    // Trickle ICE lokal (host LAN candidates saja)
    if (env.kind === 'ICE' && env.candidate) {
      const pc = this.peers.get(env.fromId);
      if (!pc) return;
      try {
        await pc.addIceCandidate(new RTCIceCandidate(env.candidate));
      } catch {
        // Abaikan candidate terlambat
      }
    }
  }

  private createOfflinePeerConnection(remoteId: string): RTCPeerConnection {
    // WAJIB iceServers: [] agar tidak pernah mencari STUN/TURN eksternal
    const pc = new RTCPeerConnection(getHybridRtcConfiguration('OFFLINE_HOTSPOT'));
    this.peers.set(remoteId, pc);

    pc.onicecandidate = (ev) => {
      if (!ev.candidate) return;
      this.callbacks.sendSignal({
        __tacticalSignal: 'LAN_RTC_V1',
        kind: 'ICE',
        fromId: this.callbacks.myDeviceId,
        targetId: remoteId,
        callsign: this.callbacks.myCallsign,
        role: this.callbacks.role,
        candidate: ev.candidate.toJSON(),
        timestamp: Date.now(),
      });
    };

    pc.onconnectionstatechange = () => {
      if (
        pc.connectionState === 'failed' ||
        pc.connectionState === 'closed' ||
        pc.connectionState === 'disconnected'
      ) {
        this.closePeer(remoteId);
      }
    };

    return pc;
  }

  private wireChannelMessageHandler(remoteId: string, dc: RTCDataChannel): void {
    dc.binaryType = 'arraybuffer';
    dc.onmessage = (ev) => {
      if (ev.data instanceof ArrayBuffer) {
        this.callbacks.onDataChannelMessage(remoteId, ev.data);
      } else if (ArrayBuffer.isView(ev.data)) {
        const view = ev.data as ArrayBufferView;
        const copy = new Uint8Array(view.byteLength);
        copy.set(new Uint8Array(view.buffer, view.byteOffset, view.byteLength));
        this.callbacks.onDataChannelMessage(remoteId, copy.buffer);
      } else if (ev.data instanceof Blob) {
        ev.data
          .arrayBuffer()
          .then((buf) => {
            this.callbacks.onDataChannelMessage(remoteId, buf);
          })
          .catch(() => {});
      } else {
        this.callbacks.onDataChannelMessage(remoteId, String(ev.data));
      }
    };
  }

  private attachControlDataChannel(remoteId: string, dc: RTCDataChannel): void {
    this.wireChannelMessageHandler(remoteId, dc);
    this.channels.set(remoteId, dc);
    dc.onopen = () => {
      this.callbacks.onDataChannelOpen(remoteId, dc);
    };
    dc.onclose = () => {
      if (this.channels.get(remoteId) === dc) {
        this.channels.delete(remoteId);
      }
      this.callbacks.onDataChannelClose(remoteId);
    };
    dc.onerror = () => {
      if (this.channels.get(remoteId) === dc) {
        this.channels.delete(remoteId);
      }
      this.callbacks.onDataChannelClose(remoteId);
    };
  }

  private attachAudioDataChannel(remoteId: string, dc: RTCDataChannel): void {
    this.wireChannelMessageHandler(remoteId, dc);
    this.audioChannels.set(remoteId, dc);
    dc.onopen = () => {
      this.callbacks.onAudioChannelOpen?.(remoteId, dc);
    };
    dc.onclose = () => {
      if (this.audioChannels.get(remoteId) === dc) {
        this.audioChannels.delete(remoteId);
      }
      this.callbacks.onAudioChannelClose?.(remoteId);
    };
    dc.onerror = () => {
      if (this.audioChannels.get(remoteId) === dc) {
        this.audioChannels.delete(remoteId);
      }
      this.callbacks.onAudioChannelClose?.(remoteId);
    };
  }

  public closePeer(remoteId: string): void {
    const audioDc = this.audioChannels.get(remoteId);
    if (audioDc) {
      try {
        audioDc.close();
      } catch {
        // Ignore
      }
      this.audioChannels.delete(remoteId);
      this.callbacks.onAudioChannelClose?.(remoteId);
    }
    const dc = this.channels.get(remoteId);
    if (dc) {
      try {
        dc.close();
      } catch {
        // Ignore
      }
      this.channels.delete(remoteId);
      this.callbacks.onDataChannelClose(remoteId);
    }
    const pc = this.peers.get(remoteId);
    if (pc) {
      try {
        pc.onconnectionstatechange = null;
        pc.onicecandidate = null;
        pc.close();
      } catch {
        // Ignore
      }
      this.peers.delete(remoteId);
    }
  }

  public destroyAll(): void {
    Array.from(this.peers.keys()).forEach((id) => this.closePeer(id));
    this.audioChannels.clear();
    this.channels.clear();
    this.peers.clear();
  }
}
