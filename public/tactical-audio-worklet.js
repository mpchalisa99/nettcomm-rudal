// Ultra-Low-Latency AudioWorklet Processors for DUAL-COMM DISKOMLEKAU
// 1. TacticalTxCaptureProcessor: Anti-aliased DC-blocked capture (40ms PCM16 = 640 samples @ 16kHz Mono)
// 2. JitterRingBufferProcessor: Multi-peer Adaptive Circular Jitter-Buffered Ring Mixer
//    - Pre-buffer: 90 ms (~3 frames @ 40ms / 80-100ms range) before playback start
//    - 16-bit seqNum duplicate/late packet discard (wraparound-safe)
//    - Overflow jump-ahead: if occupancy > 220 ms, advance read index to newest 80 ms
//    - Packet Loss Concealment (PLC): smooth 10 ms fade-out on underrun/gap to prevent clicks

const TX_TARGET_SAMPLE_RATE = 16000;
const TX_FRAME_SAMPLES_40MS = 640; // 40ms at 16,000 Hz Mono = 640 Int16 samples (1,280 bytes)

class TacticalTxCaptureProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.frameBuffer = new Float32Array(TX_FRAME_SAMPLES_40MS);
    this.frameWriteIndex = 0;
    this.accSum = 0;
    this.accPos = 0;
    this.resamplePhase = 0;
    this.prevSample = 0;
    this.dcX1 = 0;
    this.dcY1 = 0;
    this.lpState = 0;
    this.active = false;
    this.targetRate = TX_TARGET_SAMPLE_RATE;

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
          const frameSamples = Math.round((nextRate * 40) / 1000);
          this.frameBuffer = new Float32Array(frameSamples);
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
      if (s > 1) s = 1;
      else if (s < -1) s = -1;
      sumSq += s * s;
      const a = Math.abs(s);
      if (a > peak) peak = a;
      pcm16[i] = s < 0 ? Math.round(s * 0x8000) : Math.round(s * 0x7fff);
    }
    const rms = Math.sqrt(sumSq / len);
    this.port.postMessage(
      {
        type: 'AUDIO_FRAME_40MS',
        pcmBuffer: pcm16.buffer,
        sampleRate: this.targetRate,
        rms,
        peak,
      },
      [pcm16.buffer]
    );
    this.frameWriteIndex = 0;
  }

  process(inputs) {
    if (!this.active) {
      return true;
    }
    const input = inputs[0];
    if (!input || !input[0] || input[0].length === 0) {
      return true;
    }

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
        if (this.frameWriteIndex >= this.frameBuffer.length) {
          this.emitFrame();
        }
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
          const outSample = (this.accSum + filtered * remaining) / step;
          this.frameBuffer[this.frameWriteIndex++] = outSample;
          if (this.frameWriteIndex >= this.frameBuffer.length) {
            this.emitFrame();
          }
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
        if (this.frameWriteIndex >= this.frameBuffer.length) {
          this.emitFrame();
        }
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
    // Target pre-buffer awal ~80 ms (2 frame @ 40ms) saat mulai bicara baru (tetap realtime)
    this.prebufferMs = 80;
    // Overflow ceiling 320 ms -> trim/jump read pointer ke 100 ms terbaru agar lonjakan burst Wi-Fi terserap mulus
    this.maxBufferMs = 320;
    this.trimTargetMs = 100;
    // 36 ms smooth exponential fade-out pada packet loss / micro-underrun agar bebas bunyi putus-putus
    this.plcFadeMs = 36;

    this.port.onmessage = (event) => {
      const data = event.data;
      if (!data) return;
      if (data.type === 'SET_MUTED') {
        this.muted = Boolean(data.muted);
        if (this.muted) {
          this.peerRings.clear();
        }
        return;
      }
      if (data.type === 'CLEAR_ALL') {
        this.peerRings.clear();
        return;
      }
      if (data.type === 'CLEAR_PEER' && data.senderId) {
        this.peerRings.delete(String(data.senderId));
        return;
      }
      if (data.type === 'PUSH_PCM_FRAME' && data.pcmBuffer && data.senderId) {
        if (this.muted) return;
        const pcm16 = new Int16Array(data.pcmBuffer);
        const inRate = data.sampleRate || 16000;
        const seq = typeof data.seq === 'number' ? data.seq & 0xffff : undefined;
        this.enqueuePeerFrame(String(data.senderId), pcm16, inRate, seq);
      }
    };
  }

  getOrCreateSlot(senderId) {
    let slot = this.peerRings.get(senderId);
    if (!slot) {
      const outRate = sampleRate || 48000;
      const cap = Math.max(24576, Math.ceil(outRate * 0.8));
      slot = {
        ring: new Float32Array(cap),
        cap,
        readIdx: 0,
        writeIdx: 0,
        count: 0,
        lastActiveMs: 0,
        firstPendingMs: currentTime * 1000,
        isPrimed: false,
        queuedFrames: 0,
        fadeInRemaining: 96,
        prevInSample: 0,
        lastOutSample: 0,
        plcTailRemaining: 0,
        plcTotalSamples: Math.max(256, Math.round((outRate * this.plcFadeMs) / 1000)),
        agcGain: 1.0,
        hasSeq: false,
        lastSeq: 0,
      };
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

    // 16-bit sequence check (0..65535 wraparound safe): buang duplikat & paket sangat usang (>12 frame tertinggal)
    if (seq !== undefined) {
      if (slot.hasSeq && nowMs - slot.lastActiveMs < 2500) {
        const delta = (seq - slot.lastSeq + 65536) % 65536;
        if (delta === 0 || (delta > 32768 && 65536 - delta > 12)) {
          return;
        }
        if (delta < 32768) {
          slot.lastSeq = seq;
        }
      } else {
        slot.hasSeq = true;
        slot.lastSeq = seq;
      }
    }

    const maxOccupancySamples = Math.max(2400, Math.round((outRate * this.maxBufferMs) / 1000));
    const targetTrimSamples = Math.max(960, Math.round((outRate * this.trimTargetMs) / 1000));

    const ratio = outRate / inRate;
    const outCount = ratio === 1 ? pcm16.length : Math.max(1, Math.round(pcm16.length * ratio));

    // Overflow Catch-Up (>320 ms): lompati penunjuk baca ke 100 ms terbaru agar latensi tetap realtime
    if (slot.count + outCount > maxOccupancySamples) {
      const dropCount = Math.max(0, slot.count - targetTrimSamples);
      if (dropCount > 0) {
        slot.readIdx = (slot.readIdx + dropCount) % slot.cap;
        slot.count -= dropCount;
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

    // AGC ringan untuk menjaga kejernihan suara antar perangkat
    let maxAbs = 0;
    for (let i = 0; i < pcm16.length; i++) {
      const a = Math.abs(pcm16[i]);
      if (a > maxAbs) maxAbs = a;
    }
    const peakNorm = maxAbs / 32768;
    const targetAgc = peakNorm > 0.015 && peakNorm < 0.45 ? Math.min(1.5, 0.56 / pkSafe(peakNorm)) : 1.0;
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
        const idx0 = Math.floor(p);
        const frac = p - idx0;
        const s0 = idx0 < 0 ? prevIn : pcm16[idx0] / 32768;
        const idx1 = Math.min(N - 1, idx0 + 1);
        const s1 = idx1 < 0 ? prevIn : pcm16[idx1] / 32768;
        const g = prevAgc + ((nextAgc - prevAgc) * i) / outCount;
        slot.ring[slot.writeIdx] = (s0 + (s1 - s0) * frac) * g;
        slot.writeIdx = (slot.writeIdx + 1) % slot.cap;
        slot.count++;
      }
    }

    slot.prevInSample = pcm16[pcm16.length - 1] / 32768;
    slot.lastActiveMs = nowMs;
    slot.queuedFrames += 1;

    // Saat awal bicara baru: pre-buffer ~80 ms (2 frame).
    // Saat bicara sedang berlangsung (underrun sesaat): langsung lanjutkan pemutaran pada 1 frame berikutnya tanpa jeda 120 ms!
    const prebufferSamples = Math.max(640, Math.round((outRate * this.prebufferMs) / 1000));
    if (!slot.isPrimed) {
      if (!isFreshUtterance || slot.count >= prebufferSamples || slot.queuedFrames >= 2) {
        slot.isPrimed = true;
        slot.plcTailRemaining = 0;
      }
    }
  }

  process(_inputs, outputs) {
    const output = outputs[0];
    if (!output || !output[0]) return true;
    const outChannel = output[0];
    const len = outChannel.length;

    if (this.muted || this.peerRings.size === 0) {
      for (let ch = 0; ch < output.length; ch++) {
        output[ch].fill(0);
      }
      return true;
    }

    outChannel.fill(0);
    const outRate = sampleRate || 48000;
    const nowMs = currentTime * 1000;
    const plcTotal = Math.max(256, Math.round((outRate * this.plcFadeMs) / 1000));
    let activePeerCount = 0;

    for (const [peerId, slot] of this.peerRings.entries()) {
      // Timeout pengaman 70 ms bila pengirim berhenti bicara sebelum 2 frame terkumpul
      if (!slot.isPrimed && slot.count > 0 && nowMs - slot.firstPendingMs >= 70) {
        slot.isPrimed = true;
      }

      if (slot.isPrimed && slot.count > 0) {
        activePeerCount++;
        const toRead = Math.min(len, slot.count);
        for (let i = 0; i < toRead; i++) {
          let sample = slot.ring[slot.readIdx];
          slot.readIdx = (slot.readIdx + 1) % slot.cap;
          slot.count--;
          if (slot.fadeInRemaining > 0) {
            const ramp = (97 - slot.fadeInRemaining) / 96;
            sample *= ramp;
            slot.fadeInRemaining--;
          }
          slot.lastOutSample = sample;
          outChannel[i] += sample;
        }
        if (toRead < len) {
          // Micro-underrun / paket telat: PLC exponential decay lembut tanpa memblokir 120 ms pada frame berikutnya
          slot.plcTotalSamples = plcTotal;
          slot.plcTailRemaining = plcTotal;
          for (let i = toRead; i < len; i++) {
            slot.lastOutSample *= 0.992;
            outChannel[i] += slot.lastOutSample;
            if (slot.plcTailRemaining > 0) slot.plcTailRemaining--;
          }
          slot.fadeInRemaining = 64;
        }
      } else if (slot.plcTailRemaining > 0) {
        activePeerCount++;
        const tailN = Math.min(len, slot.plcTailRemaining);
        for (let i = 0; i < tailN; i++) {
          slot.lastOutSample *= 0.992;
          outChannel[i] += slot.lastOutSample;
          slot.plcTailRemaining--;
        }
        if (slot.plcTailRemaining <= 0) {
          slot.lastOutSample = 0;
          slot.isPrimed = false;
          slot.queuedFrames = 0;
          slot.firstPendingMs = nowMs;
        }
      } else if (slot.count === 0 && nowMs - slot.lastActiveMs > 4500) {
        this.peerRings.delete(peerId);
      }
    }

    if (activePeerCount > 1) {
      const scale = 1 / Math.sqrt(activePeerCount);
      for (let i = 0; i < len; i++) {
        outChannel[i] = Math.tanh(outChannel[i] * scale * 1.15);
      }
    } else if (activePeerCount === 1) {
      for (let i = 0; i < len; i++) {
        const s = outChannel[i];
        if (s > 0.98 || s < -0.98) outChannel[i] = Math.tanh(s);
      }
    }

    for (let ch = 1; ch < output.length; ch++) {
      output[ch].set(outChannel);
    }

    return true;
  }
}

function pkSafe(v) {
  return v > 0.001 ? v : 0.001;
}

registerProcessor('tactical-tx-capture-processor', TacticalTxCaptureProcessor);
registerProcessor('tactical-rx-ring-mixer-processor', JitterRingBufferProcessor);
registerProcessor('jitter-ring-buffer-processor', JitterRingBufferProcessor);
