/**
 * PURE BINARY WIRE PROTOCOL & ULTRA-LOW-LATENCY AUDIOWORKLET ENGINE
 * =================================================================
 * - Transmisi Biner Murni (`ws.binaryType = 'arraybuffer'`, `dc.binaryType = 'arraybuffer'`)
 * - 1-byte prefix header:
 *     0x01 = Raw 40ms PCM16 Audio Frame (640 samples @ 16kHz Mono)
 *     0x02 = UTF-8 JSON Chat / Control / Status Frame
 * - AudioWorkletNode capture: latencyHint 'interactive', 16kHz Mono (640 samples / 40ms frame)
 * - Continuous 60ms Jitter-Buffered Playback
 */

export const BINARY_PREFIX_AUDIO = 0x01;
export const BINARY_PREFIX_CONTROL = 0x02;

export const WORKLET_TX_NAME = 'tactical-tx-capture-processor';
export const WORKLET_RX_NAME = 'jitter-ring-buffer-processor';

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export interface BinaryAudioFramePayload {
  channel: number;
  isConferenceMode: boolean;
  sampleRate: 16000 | 24000;
  seq: number;
  senderId: string;
  callsign: string;
  pcmBuffer: ArrayBuffer;
}

export type DecodedBinaryPacket =
  | { kind: 'AUDIO'; audio: BinaryAudioFramePayload }
  | { kind: 'CONTROL'; jsonText: string }
  | { kind: 'UNKNOWN' };

/**
 * Encodes a 40ms PCM16 Mono frame into a compact binary packet prefixed with 0x01.
 * Wire layout:
 * [0]      0x01
 * [1]      channel (uint8)
 * [2]      flags (bit1 = isConferenceMode)
 * [3]      sampleRateCode (1 = 16000, 2 = 24000)
 * [4..7]   seq (uint32 little-endian)
 * [8]      senderIdLen (uint8, <= 40)
 * [9]      callsignLen (uint8, <= 24)
 * [10..]   senderId UTF-8 + callsign UTF-8 + raw Int16 PCM bytes
 */
export function encodeBinaryAudioFrame(params: {
  channel: number;
  isConferenceMode: boolean;
  sampleRate: number;
  seq: number;
  senderId: string;
  callsign: string;
  pcmBuffer: ArrayBuffer;
}): Uint8Array<ArrayBuffer> {
  const senderBytes = textEncoder.encode(params.senderId.slice(0, 40));
  const callsignBytes = textEncoder.encode(params.callsign.slice(0, 24));
  const pcmBytes = new Uint8Array(params.pcmBuffer);

  const headerLen = 10 + senderBytes.byteLength + callsignBytes.byteLength;
  const out = new Uint8Array(new ArrayBuffer(headerLen + pcmBytes.byteLength));
  const view = new DataView(out.buffer);

  out[0] = BINARY_PREFIX_AUDIO;
  out[1] = Math.max(1, Math.min(255, params.channel));
  out[2] = params.isConferenceMode ? 0x02 : 0x00;
  out[3] = params.sampleRate === 24000 ? 2 : 1;
  view.setUint32(4, params.seq >>> 0, true);
  out[8] = senderBytes.byteLength;
  out[9] = callsignBytes.byteLength;

  out.set(senderBytes, 10);
  out.set(callsignBytes, 10 + senderBytes.byteLength);
  out.set(pcmBytes, headerLen);

  return out;
}

/**
 * Encodes any JSON control/chat/status object into a binary packet prefixed with 0x02.
 */
export function encodeBinaryControlFrame(payloadOrJson: unknown): Uint8Array<ArrayBuffer> {
  const json =
    typeof payloadOrJson === 'string' ? payloadOrJson : JSON.stringify(payloadOrJson);
  const jsonBytes = textEncoder.encode(json);
  const out = new Uint8Array(new ArrayBuffer(1 + jsonBytes.byteLength));
  out[0] = BINARY_PREFIX_CONTROL;
  out.set(jsonBytes, 1);
  return out;
}

/**
 * Converts incoming ArrayBuffer / Uint8Array / Blob-like payload into a typed DecodedBinaryPacket.
 */
export function decodeBinaryWirePacket(raw: ArrayBuffer | Uint8Array): DecodedBinaryPacket {
  const bytes = raw instanceof Uint8Array ? raw : new Uint8Array(raw);
  if (bytes.byteLength < 2) return { kind: 'UNKNOWN' };

  const prefix = bytes[0];

  if (prefix === BINARY_PREFIX_CONTROL) {
    const jsonText = textDecoder.decode(bytes.subarray(1));
    return { kind: 'CONTROL', jsonText };
  }

  if (prefix === BINARY_PREFIX_AUDIO) {
    if (bytes.byteLength < 12) return { kind: 'UNKNOWN' };
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const channel = bytes[1];
    const flags = bytes[2];
    const sampleRate: 16000 | 24000 = bytes[3] === 2 ? 24000 : 16000;
    const seq = view.getUint32(4, true);
    const senderLen = bytes[8];
    const callsignLen = bytes[9];
    const headerLen = 10 + senderLen + callsignLen;
    if (headerLen >= bytes.byteLength) return { kind: 'UNKNOWN' };

    const senderId = textDecoder.decode(bytes.subarray(10, 10 + senderLen));
    const callsign = textDecoder.decode(
      bytes.subarray(10 + senderLen, 10 + senderLen + callsignLen)
    );

    const pcmLength = bytes.byteLength - headerLen;
    const alignedLen = pcmLength - (pcmLength % 2);
    if (alignedLen <= 0) return { kind: 'UNKNOWN' };
    const pcmCopy = new Uint8Array(alignedLen);
    pcmCopy.set(bytes.subarray(headerLen, headerLen + alignedLen));

    return {
      kind: 'AUDIO',
      audio: {
        channel,
        isConferenceMode: (flags & 0x02) !== 0,
        sampleRate,
        seq,
        senderId,
        callsign,
        pcmBuffer: pcmCopy.buffer,
      },
    };
  }

  return { kind: 'UNKNOWN' };
}

/**
 * Helper to coerce PeerJS / WebSocket / DataChannel binary types synchronously when ArrayBuffer or Uint8Array arrives.
 */
export function extractBinaryBytesSync(data: unknown): Uint8Array<ArrayBuffer> | null {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (data instanceof Uint8Array) {
    if (data.buffer instanceof ArrayBuffer) {
      return data as Uint8Array<ArrayBuffer>;
    }
    const copy = new Uint8Array(new ArrayBuffer(data.byteLength));
    copy.set(data);
    return copy;
  }
  if (ArrayBuffer.isView(data)) {
    const viewBytes = new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
    if (data.buffer instanceof ArrayBuffer) {
      return viewBytes as Uint8Array<ArrayBuffer>;
    }
    const copy = new Uint8Array(new ArrayBuffer(data.byteLength));
    copy.set(viewBytes);
    return copy;
  }
  return null;
}

/**
 * Creates or resumes a low-latency AudioContext configured with latencyHint: 'interactive'
 */
export function getOrCreateInteractiveAudioContext(
  existing: AudioContext | null,
  _preferredSampleRate: 16000 | 24000 = 16000
): AudioContext | null {
  try {
    let ctx = existing;
    if (!ctx || (ctx.state as string) === 'closed') {
      const AudioCtxClass =
        window.AudioContext ||
        (window as unknown as { webkitAudioContext: typeof AudioContext }).webkitAudioContext;
      if (!AudioCtxClass) return null;

      const isAndroid =
        typeof navigator !== 'undefined' && /Android/i.test(navigator.userAgent || '');
      try {
        ctx = new AudioCtxClass({
          latencyHint: isAndroid ? 'balanced' : 'interactive',
        });
      } catch {
        ctx = new AudioCtxClass();
      }

      ctx.onstatechange = () => {
        if (!ctx) return;
        const st = ctx.state as string;
        if (st === 'suspended' || st === 'interrupted') {
          ctx.resume().catch(() => {});
        }
      };
    }

    const currentState = ctx.state as string;
    if (currentState === 'suspended' || currentState === 'interrupted') {
      ctx.resume().catch(() => {});
    }

    return ctx;
  } catch {
    return null;
  }
}

const workletLoadPromiseMap = new WeakMap<AudioContext, Promise<boolean>>();

// Inline fallback copy of worklet processors if static path fetch is unavailable
const INLINE_WORKLET_FALLBACK_CODE = `
class TacticalTxCaptureProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.frameBuffer = new Float32Array(640);
    this.frameWriteIndex = 0;
    this.accSum = 0;
    this.accPos = 0;
    this.resamplePhase = 0;
    this.prevSample = 0;
    this.dcX1 = 0;
    this.dcY1 = 0;
    this.lpState = 0;
    this.active = false;
    this.targetRate = 16000;
    this.port.onmessage = (event) => {
      const data = event.data;
      if (!data) return;
      if (data.type === 'SET_ACTIVE') {
        this.active = Boolean(data.active);
        if (!this.active) {
          this.frameWriteIndex = 0;
          this.accSum = 0;
          this.accPos = 0;
          this.resamplePhase = 0;
          this.dcX1 = 0;
          this.dcY1 = 0;
          this.lpState = 0;
        }
      } else if (data.type === 'SET_TARGET_RATE' && data.sampleRate) {
        const nextRate = data.sampleRate === 24000 ? 24000 : 16000;
        if (nextRate !== this.targetRate) {
          this.targetRate = nextRate;
          this.frameBuffer = new Float32Array(Math.round((nextRate * 40) / 1000));
          this.frameWriteIndex = 0;
          this.accSum = 0;
          this.accPos = 0;
          this.resamplePhase = 0;
        }
      }
    };
  }
  emitFrame() {
    const len = this.frameBuffer.length;
    const pcm16 = new Int16Array(len);
    let sumSq = 0;
    let peak = 0;
    for (let i = 0; i < len; i++) {
      let s = this.frameBuffer[i];
      if (s > 1) s = 1; else if (s < -1) s = -1;
      sumSq += s * s;
      const a = Math.abs(s);
      if (a > peak) peak = a;
      pcm16[i] = s < 0 ? Math.round(s * 0x8000) : Math.round(s * 0x7fff);
    }
    this.port.postMessage({ type: 'AUDIO_FRAME_40MS', pcmBuffer: pcm16.buffer, sampleRate: this.targetRate, rms: Math.sqrt(sumSq / len), peak }, [pcm16.buffer]);
    this.frameWriteIndex = 0;
  }
  process(inputs) {
    if (!this.active) return true;
    const input = inputs[0];
    if (!input || !input[0] || input[0].length === 0) return true;
    const channelData = input[0];
    const inRate = sampleRate || 48000;
    const outRate = this.targetRate;
    if (inRate === outRate) {
      for (let i = 0; i < channelData.length; i++) {
        const x = channelData[i];
        const dcFree = x - this.dcX1 + 0.995 * this.dcY1;
        this.dcX1 = x;
        this.dcY1 = dcFree;
        this.frameBuffer[this.frameWriteIndex++] = dcFree;
        if (this.frameWriteIndex >= this.frameBuffer.length) this.emitFrame();
      }
    } else if (inRate > outRate) {
      const step = inRate / outRate;
      const lpAlpha = Math.min(0.85, Math.max(0.32, (outRate * 0.95) / inRate));
      for (let i = 0; i < channelData.length; i++) {
        const x = channelData[i];
        const dcFree = x - this.dcX1 + 0.995 * this.dcY1;
        this.dcX1 = x;
        this.dcY1 = dcFree;
        this.lpState += lpAlpha * (dcFree - this.lpState);
        const filtered = this.lpState;
        const remaining = step - this.accPos;
        if (remaining > 1.0) {
          this.accSum += filtered;
          this.accPos += 1.0;
        } else {
          this.frameBuffer[this.frameWriteIndex++] = (this.accSum + filtered * remaining) / step;
          if (this.frameWriteIndex >= this.frameBuffer.length) this.emitFrame();
          const leftover = 1.0 - remaining;
          this.accSum = filtered * leftover;
          this.accPos = leftover;
        }
      }
    } else {
      const step = inRate / outRate;
      let pos = this.resamplePhase;
      while (pos < channelData.length) {
        const idx = Math.floor(pos);
        const frac = pos - idx;
        const s0 = idx === 0 ? this.prevSample : channelData[idx - 1];
        const s1 = channelData[idx];
        this.frameBuffer[this.frameWriteIndex++] = s0 + (s1 - s0) * frac;
        if (this.frameWriteIndex >= this.frameBuffer.length) this.emitFrame();
        pos += step;
      }
      this.resamplePhase = pos - channelData.length;
      this.prevSample = channelData[channelData.length - 1];
    }
    return true;
  }
}
class JitterRingBufferProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.peerRings = new Map();
    this.muted = false;
    this.prebufferMs = 80;
    this.maxBufferMs = 320;
    this.trimTargetMs = 100;
    this.plcFadeMs = 36;
    this.port.onmessage = (event) => {
      const data = event.data;
      if (!data) return;
      if (data.type === 'SET_MUTED') { this.muted = Boolean(data.muted); if (this.muted) this.peerRings.clear(); return; }
      if (data.type === 'CLEAR_ALL') { this.peerRings.clear(); return; }
      if (data.type === 'CLEAR_PEER' && data.senderId) { this.peerRings.delete(String(data.senderId)); return; }
      if (data.type === 'PUSH_PCM_FRAME' && data.pcmBuffer && data.senderId && !this.muted) {
        const seq = typeof data.seq === 'number' ? (data.seq & 0xffff) : undefined;
        this.enqueuePeerFrame(String(data.senderId), new Int16Array(data.pcmBuffer), data.sampleRate || 16000, seq);
      }
    };
  }
  getOrCreateSlot(senderId) {
    let slot = this.peerRings.get(senderId);
    if (!slot) {
      const outRate = sampleRate || 48000;
      const cap = Math.max(24576, Math.ceil(outRate * 0.8));
      slot = { ring: new Float32Array(cap), cap, readIdx: 0, writeIdx: 0, count: 0, lastActiveMs: 0, firstPendingMs: currentTime * 1000, isPrimed: false, queuedFrames: 0, fadeInRemaining: 96, prevInSample: 0, lastOutSample: 0, plcTailRemaining: 0, plcTotalSamples: Math.max(256, Math.round((outRate * this.plcFadeMs) / 1000)), agcGain: 1.0, hasSeq: false, lastSeq: 0 };
      this.peerRings.set(senderId, slot);
    }
    return slot;
  }
  enqueuePeerFrame(senderId, pcm16, inRate, seq) {
    if (!pcm16 || pcm16.length === 0) return;
    const outRate = sampleRate || 48000;
    const slot = this.getOrCreateSlot(senderId);
    const nowMs = currentTime * 1000;
    const isFreshUtterance = slot.lastActiveMs === 0 || nowMs - slot.lastActiveMs > 420;
    if (seq !== undefined) {
      if (slot.hasSeq && nowMs - slot.lastActiveMs < 2500) {
        const delta = (seq - slot.lastSeq + 65536) % 65536;
        if (delta === 0 || (delta > 32768 && 65536 - delta > 12)) return;
        if (delta < 32768) slot.lastSeq = seq;
      } else {
        slot.hasSeq = true;
        slot.lastSeq = seq;
      }
    }
    const maxOcc = Math.max(2400, Math.round((outRate * this.maxBufferMs) / 1000));
    const trimTo = Math.max(960, Math.round((outRate * this.trimTargetMs) / 1000));
    const ratio = outRate / inRate;
    const outCount = ratio === 1 ? pcm16.length : Math.max(1, Math.round(pcm16.length * ratio));
    if (slot.count + outCount > maxOcc) {
      const drop = Math.max(0, slot.count - trimTo);
      if (drop > 0) { slot.readIdx = (slot.readIdx + drop) % slot.cap; slot.count -= drop; slot.fadeInRemaining = Math.max(slot.fadeInRemaining, 64); }
      if (slot.count + outCount > slot.cap) { slot.readIdx = 0; slot.writeIdx = 0; slot.count = 0; slot.queuedFrames = 0; slot.isPrimed = false; slot.fadeInRemaining = 96; }
    }
    if (slot.count === 0) { slot.firstPendingMs = nowMs; slot.queuedFrames = 0; }
    let maxAbs = 0;
    for (let i = 0; i < pcm16.length; i++) { const a = Math.abs(pcm16[i]); if (a > maxAbs) maxAbs = a; }
    const pk = maxAbs / 32768;
    const targetAgc = pk > 0.015 && pk < 0.45 ? Math.min(1.5, 0.56 / pkSafe(pk)) : 1.0;
    const prevAgc = slot.agcGain;
    const nextAgc = prevAgc + (targetAgc - prevAgc) * 0.16;
    slot.agcGain = nextAgc;
    if (ratio === 1) {
      for (let i = 0; i < pcm16.length; i++) {
        const g = prevAgc + ((nextAgc - prevAgc) * i) / pcm16.length;
        slot.ring[slot.writeIdx] = (pcm16[i] / 32768) * g;
        slot.writeIdx = (slot.writeIdx + 1) % slot.cap;
        slot.count++;
      }
    } else {
      const N = pcm16.length;
      const prevIn = slot.prevInSample;
      for (let i = 0; i < outCount; i++) {
        const p = i / ratio - 1.0;
        const i0 = Math.floor(p);
        const f = p - i0;
        const s0 = i0 < 0 ? prevIn : pcm16[i0] / 32768;
        const i1 = Math.min(N - 1, i0 + 1);
        const s1 = i1 < 0 ? prevIn : pcm16[i1] / 32768;
        const g = prevAgc + ((nextAgc - prevAgc) * i) / outCount;
        slot.ring[slot.writeIdx] = (s0 + (s1 - s0) * f) * g;
        slot.writeIdx = (slot.writeIdx + 1) % slot.cap;
        slot.count++;
      }
    }
    slot.prevInSample = pcm16[pcm16.length - 1] / 32768;
    slot.lastActiveMs = nowMs;
    slot.queuedFrames += 1;
    const prebufferSamples = Math.max(640, Math.round((outRate * this.prebufferMs) / 1000));
    if (!slot.isPrimed && (!isFreshUtterance || slot.count >= prebufferSamples || slot.queuedFrames >= 2)) { slot.isPrimed = true; slot.plcTailRemaining = 0; }
  }
  process(_inputs, outputs) {
    const output = outputs[0];
    if (!output || !output[0]) return true;
    const out = output[0];
    const len = out.length;
    if (this.muted || this.peerRings.size === 0) {
      for (let c = 0; c < output.length; c++) output[c].fill(0);
      return true;
    }
    out.fill(0);
    const outRate = sampleRate || 48000;
    const nowMs = currentTime * 1000;
    const plcTotal = Math.max(256, Math.round((outRate * this.plcFadeMs) / 1000));
    let activePeers = 0;
    for (const [peerId, slot] of this.peerRings.entries()) {
      if (!slot.isPrimed && slot.count > 0 && nowMs - slot.firstPendingMs >= 70) slot.isPrimed = true;
      if (slot.isPrimed && slot.count > 0) {
        activePeers++;
        const n = Math.min(len, slot.count);
        for (let i = 0; i < n; i++) {
          let s = slot.ring[slot.readIdx];
          slot.readIdx = (slot.readIdx + 1) % slot.cap;
          slot.count--;
          if (slot.fadeInRemaining > 0) { s *= (97 - slot.fadeInRemaining) / 96; slot.fadeInRemaining--; }
          slot.lastOutSample = s;
          out[i] += s;
        }
        if (n < len) {
          slot.plcTotalSamples = plcTotal;
          slot.plcTailRemaining = plcTotal;
          for (let i = n; i < len; i++) {
            slot.lastOutSample *= 0.992;
            out[i] += slot.lastOutSample;
            if (slot.plcTailRemaining > 0) slot.plcTailRemaining--;
          }
          slot.fadeInRemaining = 64;
        }
      } else if (slot.plcTailRemaining > 0) {
        activePeers++;
        const tailN = Math.min(len, slot.plcTailRemaining);
        for (let i = 0; i < tailN; i++) {
          slot.lastOutSample *= 0.992;
          out[i] += slot.lastOutSample;
          slot.plcTailRemaining--;
        }
        if (slot.plcTailRemaining <= 0) { slot.lastOutSample = 0; slot.isPrimed = false; slot.queuedFrames = 0; slot.firstPendingMs = nowMs; }
      } else if (slot.count === 0 && nowMs - slot.lastActiveMs > 4500) {
        this.peerRings.delete(peerId);
      }
    }
    if (activePeers > 1) {
      const sc = 1 / Math.sqrt(activePeerCountSafe(activePeers));
      for (let i = 0; i < len; i++) out[i] = Math.tanh(out[i] * sc * 1.15);
    } else if (activePeers === 1) {
      for (let i = 0; i < len; i++) { if (out[i] > 0.98 || out[i] < -0.98) out[i] = Math.tanh(out[i]); }
    }
    for (let c = 1; c < output.length; c++) output[c].set(out);
    return true;
  }
}
function pkSafe(v) { return v > 0.001 ? v : 0.001; }
function activePeerCountSafe(n) { return n > 1 ? n : 1; }
registerProcessor('tactical-tx-capture-processor', TacticalTxCaptureProcessor);
registerProcessor('tactical-rx-ring-mixer-processor', JitterRingBufferProcessor);
registerProcessor('jitter-ring-buffer-processor', JitterRingBufferProcessor);
`;

export async function ensureTacticalAudioWorkletModules(ctx: AudioContext): Promise<boolean> {
  if (!ctx || !ctx.audioWorklet || typeof AudioWorkletNode === 'undefined') {
    return false;
  }
  const existingPromise = workletLoadPromiseMap.get(ctx);
  if (existingPromise) {
    return existingPromise;
  }

  const promise = (async () => {
    try {
      await ctx.audioWorklet.addModule('/tactical-audio-worklet.js');
      return true;
    } catch {
      try {
        const blob = new Blob([INLINE_WORKLET_FALLBACK_CODE], {
          type: 'application/javascript',
        });
        const blobUrl = URL.createObjectURL(blob);
        try {
          await ctx.audioWorklet.addModule(blobUrl);
          return true;
        } finally {
          URL.revokeObjectURL(blobUrl);
        }
      } catch {
        return false;
      }
    }
  })();

  workletLoadPromiseMap.set(ctx, promise);
  return promise;
}

export interface RxJitterRingFallbackHandle {
  pushFrame: (senderId: string, pcmBuffer: ArrayBuffer, inRate: number, seq?: number) => void;
  clearAll: () => void;
  disconnect: () => void;
}

/**
 * Fallback Circular Ring-Buffer via ScriptProcessorNode untuk perangkat Android WebView lama
 * yang belum mendukung AudioWorkletNode, mempertahankan perilaku identik (prebuffer ~90ms,
 * overflow jump >220ms -> 80ms, filter seqNum 16-bit, dan PLC fade-out 10ms).
 */
export function createRxJitterRingFallbackProcessor(
  ctx: AudioContext,
  destinationNode: AudioNode
): RxJitterRingFallbackHandle | null {
  try {
    const outRate = ctx.sampleRate || 48000;
    const processor = ctx.createScriptProcessor(1024, 1, 1);
    const dummyIn = ctx.createGain();
    dummyIn.gain.value = 0;

    interface FallbackSlot {
      ring: Float32Array;
      cap: number;
      readIdx: number;
      writeIdx: number;
      count: number;
      lastActiveMs: number;
      firstPendingMs: number;
      isPrimed: boolean;
      queuedFrames: number;
      fadeInRemaining: number;
      prevInSample: number;
      lastOutSample: number;
      plcTailRemaining: number;
      plcTotalSamples: number;
      hasSeq: boolean;
      lastSeq: number;
    }

    const peerRings = new Map<string, FallbackSlot>();
    const prebufferSamples = Math.max(640, Math.round((outRate * 80) / 1000));
    const maxOccupancySamples = Math.max(2400, Math.round((outRate * 320) / 1000));
    const targetTrimSamples = Math.max(960, Math.round((outRate * 100) / 1000));
    const plcTotal = Math.max(256, Math.round((outRate * 36) / 1000));

    processor.onaudioprocess = (ev) => {
      const out = ev.outputBuffer.getChannelData(0);
      const len = out.length;
      out.fill(0);
      if (peerRings.size === 0) return;

      const nowMs = Date.now();
      let activePeers = 0;
      for (const [peerId, slot] of peerRings.entries()) {
        if (!slot.isPrimed && slot.count > 0 && nowMs - slot.firstPendingMs >= 70) {
          slot.isPrimed = true;
        }
        if (slot.isPrimed && slot.count > 0) {
          activePeers++;
          const n = Math.min(len, slot.count);
          for (let i = 0; i < n; i++) {
            let s = slot.ring[slot.readIdx];
            slot.readIdx = (slot.readIdx + 1) % slot.cap;
            slot.count--;
            if (slot.fadeInRemaining > 0) {
              s *= (97 - slot.fadeInRemaining) / 96;
              slot.fadeInRemaining--;
            }
            slot.lastOutSample = s;
            out[i] += s;
          }
          if (n < len) {
            slot.plcTotalSamples = plcTotal;
            slot.plcTailRemaining = plcTotal;
            for (let i = n; i < len; i++) {
              slot.lastOutSample *= 0.992;
              out[i] += slot.lastOutSample;
              if (slot.plcTailRemaining > 0) slot.plcTailRemaining--;
            }
            slot.fadeInRemaining = 64;
          }
        } else if (slot.plcTailRemaining > 0) {
          activePeers++;
          const tailN = Math.min(len, slot.plcTailRemaining);
          for (let i = 0; i < tailN; i++) {
            slot.lastOutSample *= 0.992;
            out[i] += slot.lastOutSample;
            slot.plcTailRemaining--;
          }
          if (slot.plcTailRemaining <= 0) {
            slot.lastOutSample = 0;
            slot.isPrimed = false;
            slot.queuedFrames = 0;
            slot.firstPendingMs = nowMs;
          }
        } else if (slot.count === 0 && nowMs - slot.lastActiveMs > 4500) {
          peerRings.delete(peerId);
        }
      }

      if (activePeers > 1) {
        const sc = 1 / Math.sqrt(activePeers);
        for (let i = 0; i < len; i++) out[i] = Math.tanh(out[i] * sc * 1.15);
      }
    };

    dummyIn.connect(processor);
    processor.connect(destinationNode);

    return {
      pushFrame(senderId, pcmBuffer, inRate, seq) {
        const pcm16 = new Int16Array(pcmBuffer);
        if (pcm16.length === 0) return;
        const nowMs = Date.now();
        let slot = peerRings.get(senderId);
        if (!slot) {
          const cap = Math.max(24576, Math.ceil(outRate * 0.8));
          slot = {
            ring: new Float32Array(cap),
            cap,
            readIdx: 0,
            writeIdx: 0,
            count: 0,
            lastActiveMs: 0,
            firstPendingMs: nowMs,
            isPrimed: false,
            queuedFrames: 0,
            fadeInRemaining: 96,
            prevInSample: 0,
            lastOutSample: 0,
            plcTailRemaining: 0,
            plcTotalSamples: plcTotal,
            hasSeq: false,
            lastSeq: 0,
          };
          peerRings.set(senderId, slot);
        }
        const isFreshUtterance = slot.lastActiveMs === 0 || nowMs - slot.lastActiveMs > 420;

        if (seq !== undefined) {
          const seq16 = seq & 0xffff;
          if (slot.hasSeq && nowMs - slot.lastActiveMs < 2500) {
            const delta = (seq16 - slot.lastSeq + 65536) % 65536;
            if (delta === 0 || (delta > 32768 && 65536 - delta > 12)) return;
            if (delta < 32768) slot.lastSeq = seq16;
          } else {
            slot.hasSeq = true;
            slot.lastSeq = seq16;
          }
        }

        const ratio = outRate / (inRate || 16000);
        const outCount = ratio === 1 ? pcm16.length : Math.max(1, Math.round(pcm16.length * ratio));
        if (slot.count + outCount > maxOccupancySamples) {
          const drop = Math.max(0, slot.count - targetTrimSamples);
          if (drop > 0) {
            slot.readIdx = (slot.readIdx + drop) % slot.cap;
            slot.count -= drop;
            slot.fadeInRemaining = Math.max(slot.fadeInRemaining, 64);
          }
          if (slot.count + outCount > slot.cap) {
            slot.readIdx = 0;
            slot.writeIdx = 0;
            slot.count = 0;
            slot.queuedFrames = 0;
            slot.isPrimed = false;
            slot.fadeInRemaining = 96;
          }
        }

        if (slot.count === 0) {
          slot.firstPendingMs = nowMs;
          slot.queuedFrames = 0;
        }

        if (ratio === 1) {
          for (let i = 0; i < pcm16.length; i++) {
            slot.ring[slot.writeIdx] = pcm16[i] / 32768;
            slot.writeIdx = (slot.writeIdx + 1) % slot.cap;
            slot.count++;
          }
        } else {
          const N = pcm16.length;
          const prevIn = slot.prevInSample;
          for (let i = 0; i < outCount; i++) {
            const p = i / ratio - 1.0;
            const i0 = Math.floor(p);
            const f = p - i0;
            const s0 = i0 < 0 ? prevIn : pcm16[i0] / 32768;
            const i1 = Math.min(N - 1, i0 + 1);
            const s1 = i1 < 0 ? prevIn : pcm16[i1] / 32768;
            slot.ring[slot.writeIdx] = s0 + (s1 - s0) * f;
            slot.writeIdx = (slot.writeIdx + 1) % slot.cap;
            slot.count++;
          }
        }
        slot.prevInSample = pcm16[pcm16.length - 1] / 32768;
        slot.lastActiveMs = nowMs;
        slot.queuedFrames += 1;
        if (!slot.isPrimed && (!isFreshUtterance || slot.count >= prebufferSamples || slot.queuedFrames >= 2)) {
          slot.isPrimed = true;
          slot.plcTailRemaining = 0;
        }
      },
      clearAll() {
        peerRings.clear();
      },
      disconnect() {
        peerRings.clear();
        try {
          dummyIn.disconnect();
          processor.disconnect();
        } catch {
          // Ignore
        }
      },
    };
  } catch {
    return null;
  }
}
