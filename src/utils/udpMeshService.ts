/**
 * ZERO-MASTER PEER-TO-PEER UDP MESH SERVICE (OFFLINE LAN AUTO P2P)
 * =================================================================
 * Menggunakan jembatan native `window.AndroidUDP.sendBroadcast(base64Data)` dan
 * listener `window.onUdpPacket = (base64Data, senderIp) => ...` untuk komunikasi
 * 100% otomatis tanpa server Master & tanpa QR wajib dalam 1 jaringan Wi-Fi yang sama.
 *
 * Format Paket Biner:
 *  - `0x01` + UTF-8 JSON `{ id, deviceId, callsign, channel, speaking, timestamp }` (Heartbeat setiap 1.500 ms)
 *  - `0x02` + `channelNumber` (1 byte) + `seqNum` (2 byte uint16) + `...audioBytes` (PCM16 40ms / 640 sampel @ 16kHz Mono)
 *  - `0x03` + UTF-8 JSON `{ id, deviceId, callsign, channel, text, msgId, timestamp }` (Pop-up Chat)
 *  - `0x04` + UTF-8 JSON `{ id, senderId, callsign, channel, action, timestamp }` (Kontrol PTT_START / PTT_STOP)
 *  - `0x05` + `channelNumber` (1B) + `seqH/L` (2B) + `hasPrev` (1B) + `curMulaw` (640B) + `[prevMulaw (640B)]` (G.711 u-law + Piggyback FEC)
 */

export const UDP_HEADER_HEARTBEAT = 0x01;
export const UDP_HEADER_AUDIO = 0x02;
export const UDP_HEADER_CHAT = 0x03;
export const UDP_HEADER_CONTROL = 0x04;
export const UDP_HEADER_AUDIO_FEC = 0x05;

export const UDP_HEARTBEAT_INTERVAL_MS = 1500;
export const UDP_PEER_TIMEOUT_MS = 4500;
export const UDP_MAX_GRID_USERS = 20;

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
  onPeersChanged: (peers: UdpMeshPeer[]) => void;
  onAudioPacket: (event: UdpMeshAudioEvent) => void;
  onChatPacket: (event: UdpMeshChatEvent) => void;
  onControlPacket?: (event: UdpMeshControlEvent) => void;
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

class UdpMeshService {
  private isRunning = false;
  private config: UdpMeshStartConfig | null = null;
  private peersById = new Map<string, UdpMeshPeer>();
  private peerIdByIp = new Map<string, string>();
  private selfIps = new Set<string>(['127.0.0.1', '0.0.0.0']);
  private heartbeatTimer: number | null = null;
  private pruneTimer: number | null = null;
  private fallbackChannel: BroadcastChannel | null = null;
  private seenChatIds = new Set<string>();
  private seenControlIds = new Set<string>();
  private txAudioSeq = 0;
  private prevMulawTx: { seq: number; channel: number; bytes: Uint8Array; ts: number } | null = null;
  private lastRxSeqByPeer = new Map<string, number>();

  start(config: UdpMeshStartConfig): void {
    this.stop();
    this.config = config;
    this.isRunning = true;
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
      // Ignore native optional method error
    }

    // Listener utama paket UDP masuk dari bridge native Android
    window.onUdpPacket = (base64Data: string, senderIp: string) => {
      this.handleIncomingBase64Packet(base64Data, senderIp || '');
    };

    // Fallback sinkronisasi antar-tab saat diuji di browser desktop (non-Android)
    if (!hasAndroidUdpBridge() && typeof BroadcastChannel !== 'undefined') {
      try {
        const bc = new BroadcastChannel('dualcomm_udp_mesh_sim_v1');
        bc.onmessage = (ev) => {
          const data = ev.data as { b64?: string; ip?: string; fromId?: string } | undefined;
          if (!data || !data.b64 || data.fromId === this.config?.myId) return;
          this.handleIncomingBase64Packet(data.b64, data.ip || '192.168.1.99');
        };
        this.fallbackChannel = bc;
      } catch {
        this.fallbackChannel = null;
      }
    }

    // Kirim heartbeat perdana segera, lalu setiap 1.500 ms
    this.sendHeartbeat();
    this.heartbeatTimer = window.setInterval(() => {
      this.sendHeartbeat();
    }, UDP_HEARTBEAT_INTERVAL_MS);

    // Hapus otomatis user dari grid jika tidak ada heartbeat > 4.500 ms
    this.pruneTimer = window.setInterval(() => {
      this.pruneStalePeers();
    }, 850);
  }

  stop(): void {
    this.isRunning = false;
    if (this.heartbeatTimer !== null) {
      window.clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.pruneTimer !== null) {
      window.clearInterval(this.pruneTimer);
      this.pruneTimer = null;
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
    this.config = null;
  }

  resetAudioTxState(): void {
    this.prevMulawTx = null;
  }

  updateIdentity(myId: string, myCallsign: string): void {
    if (!this.config) return;
    this.config.myId = myId;
    this.config.myCallsign = myCallsign;
    this.refreshSelfIp();
    this.sendHeartbeat();
  }

  registerSelfIp(ip?: string | null): void {
    const clean = (ip || '').trim();
    if (clean) {
      this.selfIps.add(clean);
    }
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
      timestamp: Date.now(),
    };
    const jsonBytes = textEncoder.encode(JSON.stringify(payloadObj));
    const packet = new Uint8Array(1 + jsonBytes.byteLength);
    packet[0] = UDP_HEADER_HEARTBEAT;
    packet.set(jsonBytes, 1);
    this.dispatchBroadcast(bytesToBase64(packet));
  }

  /**
   * Kompresi G.711 u-law + Piggyback FEC 1-frame (`0x05`) agar tahan packet loss Wi-Fi UDP tanpa fragmentasi MTU (< 1.3 KB).
   */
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

    this.dispatchBroadcast(bytesToBase64(packet));
  }

  /**
   * Kirim pesan Pop-up Chat dengan header `0x03` ke seluruh HP pada channel yang sama.
   */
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
    this.dispatchBroadcast(bytesToBase64(packet));
  }

  /**
   * Kirim sinyal kontrol PTT eksklusif (PTT_START / PTT_STOP) dengan header `0x04`.
   */
  sendControl(
    channelNumber: number,
    action: 'PTT_START' | 'PTT_STOP',
    ctrlId?: string
  ): void {
    if (!this.isRunning || !this.config) return;
    const id =
      ctrlId ||
      `${this.config.myId}-${action}-${Date.now()}-${Math.random()
        .toString(36)
        .slice(2, 6)}`;
    const payloadObj = {
      id,
      senderId: this.config.myId,
      callsign: this.config.myCallsign,
      channel: channelNumber,
      action,
      timestamp: Date.now(),
    };
    const jsonBytes = textEncoder.encode(JSON.stringify(payloadObj));
    const packet = new Uint8Array(1 + jsonBytes.byteLength);
    packet[0] = UDP_HEADER_CONTROL;
    packet.set(jsonBytes, 1);
    this.dispatchBroadcast(bytesToBase64(packet));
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
          ip: '192.168.1.50',
          fromId: this.config.myId,
        });
      } catch {
        // Ignore fallback error
      }
    }
  }

  private handleIncomingBase64Packet(base64Data: string, senderIpRaw: string): void {
    if (!this.isRunning || !this.config || !base64Data) return;
    const senderIp = senderIpRaw.trim();
    const bytes = base64ToBytes(base64Data);
    if (!bytes || bytes.byteLength < 2) return;

    const header = bytes[0];
    const now = Date.now();

    // 1. HEARTBEAT (0x01 + JSON)
    if (header === UDP_HEADER_HEARTBEAT) {
      try {
        const jsonText = textDecoder.decode(bytes.subarray(1));
        const data = JSON.parse(jsonText) as {
          id?: string;
          deviceId?: string;
          callsign?: string;
          channel?: number;
          speaking?: boolean;
          timestamp?: number;
        };

        const remoteDeviceId = String(data.deviceId || data.id || senderIp || '').trim();
        const remoteCallsign = String(data.callsign || data.id || remoteDeviceId)
          .trim()
          .toUpperCase()
          .slice(0, 14);

        // Filter ketat: abaikan paket dari ID atau IP sendiri agar tidak memantul/menggandakan diri
        if (!remoteDeviceId || remoteDeviceId === this.config.myId) {
          if (senderIp) this.selfIps.add(senderIp);
          return;
        }
        if (senderIp && this.selfIps.has(senderIp)) {
          return;
        }

        const existing = this.peersById.get(remoteDeviceId);
        const speakingFlag = Boolean(data.speaking);
        const nextPeer: UdpMeshPeer = {
          id: remoteDeviceId,
          deviceId: remoteDeviceId,
          callsign: remoteCallsign || 'UNIT',
          ip: senderIp || existing?.ip || 'LAN',
          channel: Number(data.channel) || 1,
          speaking: speakingFlag || Boolean(existing && now < existing.speakingUntil),
          speakingUntil: speakingFlag
            ? now + 1700
            : existing?.speakingUntil || 0,
          lastHeartbeatTs: now,
        };

        const changed =
          !existing ||
          existing.callsign !== nextPeer.callsign ||
          existing.channel !== nextPeer.channel ||
          existing.speaking !== nextPeer.speaking ||
          existing.ip !== nextPeer.ip;

        if (!existing && this.peersById.size >= UDP_MAX_GRID_USERS) {
          // Pertahankan batas maksimal 20 user aktif di Grid
          return;
        }

        this.peersById.set(remoteDeviceId, nextPeer);
        if (senderIp) {
          this.peerIdByIp.set(senderIp, remoteDeviceId);
        }
        if (changed) {
          this.emitPeers();
        }
      } catch {
        // Ignore malformed heartbeat
      }
      return;
    }

    // Pastikan daftar IP sendiri selalu ter-refresh sebelum menyaring paket suara/chat
    if (senderIp) {
      this.refreshSelfIp();
    }

    // Filter ketat: tolak audio / chat yang berasal dari IP perangkat sendiri
    if (senderIp && this.selfIps.has(senderIp)) {
      return;
    }

    // 2A. AUDIO G.711 U-LAW + PIGGYBACK FEC ([0x05, ch, seqH, seqL, hasPrev, ...cur, ...prev])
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

    // 2B. AUDIO BINER PCM16 ([0x02, channelNumber, seqH, seqL, ...audioBytes])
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

    // 3. POP-UP CHAT (0x03 + JSON atau [0x03, channelNumber, ...JSON])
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

    // 4. KONTROL PTT EKSKLUSIF (0x04 + JSON: PTT_START / PTT_STOP)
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
        changed = true;
      } else if (peer.speaking && now > peer.speakingUntil) {
        peer.speaking = false;
        changed = true;
      }
    }

    if (changed) {
      this.emitPeers();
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
}

export const udpMeshService = new UdpMeshService();
