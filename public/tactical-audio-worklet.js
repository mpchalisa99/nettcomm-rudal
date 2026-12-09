// Ultra-Low-Latency AudioWorklet Processors for TACTICAL NET-COMM SUBDISRUDAL
// 1. TacticalTxCaptureProcessor: Captures 20ms PCM16 frames (320 samples @ 16kHz) with real-time RMS calculation
// 2. TacticalRxRingMixerProcessor: Multi-peer Zero-Delay Playback Ring Buffer (20-40ms cap, auto-drops stale spikes)

const TX_TARGET_SAMPLE_RATE = 16000;
const TX_FRAME_SAMPLES_20MS = 320; // 20ms at 16,000 Hz = 320 Int16 samples (640 bytes)

class TacticalTxCaptureProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.frameBuffer = new Float32Array(TX_FRAME_SAMPLES_20MS);
    this.frameWriteIndex = 0;
    this.resamplePhase = 0;
    this.prevSample = 0;
    this.active = false;
    this.targetRate = TX_TARGET_SAMPLE_RATE;

    this.port.onmessage = (event) => {
      const data = event.data;
      if (!data) return;
      if (data.type === 'SET_ACTIVE') {
        this.active = Boolean(data.active);
        if (!this.active) {
          this.frameWriteIndex = 0;
          this.resamplePhase = 0;
        }
      } else if (data.type === 'SET_TARGET_RATE' && data.sampleRate) {
        const nextRate = data.sampleRate === 24000 ? 24000 : 16000;
        if (nextRate !== this.targetRate) {
          this.targetRate = nextRate;
          const frameSamples = Math.round((nextRate * 20) / 1000);
          this.frameBuffer = new Float32Array(frameSamples);
          this.frameWriteIndex = 0;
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
        type: 'AUDIO_FRAME_20MS',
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
        this.frameBuffer[this.frameWriteIndex++] = channelData[i];
        if (this.frameWriteIndex >= this.frameBuffer.length) {
          this.emitFrame();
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
        const interpolated = s0 + (s1 - s0) * frac;
        this.frameBuffer[this.frameWriteIndex++] = interpolated;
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

class TacticalRxRingMixerProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.peerRings = new Map();
    this.muted = false;
    this.maxBufferMs = 40; // Strict 20-40ms playback ring cap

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
        this.peerRings.delete(data.senderId);
        return;
      }
      if (data.type === 'PUSH_PCM_FRAME' && data.pcmBuffer && data.senderId) {
        if (this.muted) return;
        const pcm16 = new Int16Array(data.pcmBuffer);
        const inRate = data.sampleRate || 16000;
        this.enqueuePeerFrame(String(data.senderId), pcm16, inRate);
      }
    };
  }

  getOrCreateSlot(senderId) {
    let slot = this.peerRings.get(senderId);
    if (!slot) {
      const outRate = sampleRate || 16000;
      // Ring capacity enough for ~120ms so pointer math never collides, while active occupancy is strictly capped at 40ms
      const cap = Math.max(2048, Math.ceil(outRate * 0.12));
      slot = {
        ring: new Float32Array(cap),
        cap,
        readIdx: 0,
        writeIdx: 0,
        count: 0,
        lastActiveMs: currentTime * 1000,
        fadeInRemaining: 64,
      };
      this.peerRings.set(senderId, slot);
    }
    return slot;
  }

  enqueuePeerFrame(senderId, pcm16, inRate) {
    const outRate = sampleRate || 16000;
    const slot = this.getOrCreateSlot(senderId);
    const maxOccupancySamples = Math.max(320, Math.round((outRate * this.maxBufferMs) / 1000));
    const targetTrimSamples = Math.max(160, Math.round((outRate * 20) / 1000));

    // Convert Int16 PCM to Float32 resampled at ctx.sampleRate
    const ratio = outRate / inRate;
    const outCount = ratio === 1 ? pcm16.length : Math.max(1, Math.round(pcm16.length * ratio));

    // Zero-Delay Ring Buffer Overflow Protection:
    // If buffered audio + incoming exceeds 40ms cap, immediately skip/drop oldest delayed samples to keep ~20ms latency!
    if (slot.count + outCount > maxOccupancySamples) {
      const dropCount = Math.max(0, slot.count - targetTrimSamples);
      if (dropCount > 0) {
        slot.readIdx = (slot.readIdx + dropCount) % slot.cap;
        slot.count -= dropCount;
      }
      if (slot.count + outCount > slot.cap) {
        slot.readIdx = 0;
        slot.writeIdx = 0;
        slot.count = 0;
      }
    }

    // Gentle auto-makeup normalization on incoming PCM without clipping
    let maxAbs = 0;
    for (let i = 0; i < pcm16.length; i++) {
      const a = Math.abs(pcm16[i]);
      if (a > maxAbs) maxAbs = a;
    }
    const peakNorm = maxAbs / 32768;
    const makeup = peakNorm > 0.015 && peakNorm < 0.45 ? Math.min(2.0, 0.65 / peakNorm) : 1.0;

    if (ratio === 1) {
      for (let i = 0; i < pcm16.length; i++) {
        slot.ring[slot.writeIdx] = (pcm16[i] / 32768) * makeup;
        slot.writeIdx = (slot.writeIdx + 1) % slot.cap;
        slot.count++;
      }
    } else {
      for (let i = 0; i < outCount; i++) {
        const srcPos = i / ratio;
        const idx0 = Math.min(pcm16.length - 1, Math.floor(srcPos));
        const idx1 = Math.min(pcm16.length - 1, idx0 + 1);
        const frac = srcPos - idx0;
        const s0 = pcm16[idx0] / 32768;
        const s1 = pcm16[idx1] / 32768;
        slot.ring[slot.writeIdx] = (s0 + (s1 - s0) * frac) * makeup;
        slot.writeIdx = (slot.writeIdx + 1) % slot.cap;
        slot.count++;
      }
    }

    slot.lastActiveMs = currentTime * 1000;
  }

  process(_inputs, outputs) {
    const output = outputs[0];
    if (!output || !output[0]) return true;
    const outChannel = output[0];
    const len = outChannel.length;

    if (this.muted || this.peerRings.size === 0) {
      outChannel.fill(0);
      for (let ch = 1; ch < output.length; ch++) {
        output[ch].fill(0);
      }
      return true;
    }

    outChannel.fill(0);
    const nowMs = currentTime * 1000;
    let activePeerCount = 0;

    for (const [peerId, slot] of this.peerRings.entries()) {
      if (slot.count > 0) {
        activePeerCount++;
        const toRead = Math.min(len, slot.count);
        for (let i = 0; i < toRead; i++) {
          let sample = slot.ring[slot.readIdx];
          slot.readIdx = (slot.readIdx + 1) % slot.cap;
          slot.count--;
          if (slot.fadeInRemaining > 0) {
            const ramp = (65 - slot.fadeInRemaining) / 64;
            sample *= ramp;
            slot.fadeInRemaining--;
          }
          outChannel[i] += sample;
        }
      } else if (nowMs - slot.lastActiveMs > 4000) {
        this.peerRings.delete(peerId);
      }
    }

    // Soft-clipping protection when multiple peers speak simultaneously in Conference mode
    if (activePeerCount > 1) {
      const scale = 1 / Math.sqrt(activePeerCount);
      for (let i = 0; i < len; i++) {
        outChannel[i] = Math.tanh(outChannel[i] * scale * 1.25);
      }
    } else if (activePeerCount === 1) {
      for (let i = 0; i < len; i++) {
        const s = outChannel[i];
        if (s > 1) outChannel[i] = 1;
        else if (s < -1) outChannel[i] = -1;
      }
    }

    for (let ch = 1; ch < output.length; ch++) {
      output[ch].set(outChannel);
    }

    return true;
  }
}

registerProcessor('tactical-tx-capture-processor', TacticalTxCaptureProcessor);
registerProcessor('tactical-rx-ring-mixer-processor', TacticalRxRingMixerProcessor);
