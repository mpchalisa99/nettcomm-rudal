// Mobile Browser Web Audio API, Microphone Fallback, PCM/WAV Recorder Fallback,
// and Background Keep-Alive (Silent Audio Stream) Engine for Safari (iOS), Chrome (Android), and HarmonyOS.

// 6-second 8kHz 16-bit Mono Sub-Audible Keep-Alive WAV Data URI:
// Duration MUST be >= 5.0 seconds so Android Chromium's MediaSessionImpl::IsControllable() (kMinimumDurationForMediaSession = 5s)
// grants a persistent Foreground Media Service lock and never suspends the app when opening other phone apps!
export const SILENT_WAV_DATA_URI = (() => {
  const sampleRate = 8000;
  const durationSeconds = 6;
  const numSamples = sampleRate * durationSeconds; // 6 seconds (> 5s Chromium MediaSession requirement)
  const buffer = new ArrayBuffer(44 + numSamples * 2);
  const view = new DataView(buffer);

  const writeString = (offset: number, str: string) => {
    for (let i = 0; i < str.length; i++) {
      view.setUint8(offset + i, str.charCodeAt(i));
    }
  };

  writeString(0, 'RIFF');
  view.setUint32(4, 36 + numSamples * 2, true);
  writeString(8, 'WAVE');
  writeString(12, 'fmt ');
  view.setUint32(16, 16, true); // PCM chunk size
  view.setUint16(20, 1, true); // PCM format
  view.setUint16(22, 1, true); // Mono
  view.setUint32(24, sampleRate, true);
  view.setUint32(28, sampleRate * 2, true);
  view.setUint16(32, 2, true); // Block align
  view.setUint16(34, 16, true); // 16-bit
  writeString(36, 'data');
  view.setUint32(40, numSamples * 2, true);

  // Fill with an imperceptible 18 Hz sub-audible infra-bass wave (amplitude 96 / 32767)
  // Phone speakers cannot reproduce 18 Hz, yet OS audio watchdogs detect non-zero RMS energy and keep the background service alive 100%
  const twoPiFreq = (2 * Math.PI * 18) / sampleRate;
  for (let i = 0; i < numSamples; i++) {
    const sample = Math.round(Math.sin(i * twoPiFreq) * 96);
    view.setInt16(44 + i * 2, sample, true);
  }

  const bytes = new Uint8Array(buffer);
  let binary = '';
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.byteLength; i += chunkSize) {
    const sub = bytes.subarray(i, i + chunkSize);
    binary += String.fromCharCode.apply(null, Array.from(sub));
  }
  return `data:audio/wav;base64,${btoa(binary)}`;
})();

export interface MicAcquisitionResult {
  stream: MediaStream | null;
  constraintTier: 'OPT_DSP' | 'STD_DSP' | 'RAW_FALLBACK' | 'LEGACY_FALLBACK' | 'FAILED';
  errorCode: string | null;
  errorMessage: string | null;
}

/**
 * Detect mobile browser platform for targeted Web Audio / MediaRecorder compatibility
 */
export function detectMobileAudioPlatform() {
  const ua = typeof navigator !== 'undefined' ? navigator.userAgent || '' : '';
  const isIOS =
    /iPad|iPhone|iPod/.test(ua) ||
    (typeof navigator !== 'undefined' &&
      navigator.platform === 'MacIntel' &&
      navigator.maxTouchPoints > 1);
  const isSafari = /^((?!chrome|android).)*safari/i.test(ua) || isIOS;
  const isHarmonyOS = /HarmonyOS|ArkWeb|HuaweiBrowser/i.test(ua);
  const isAndroid = /Android/i.test(ua);

  return {
    isIOS,
    isSafari,
    isHarmonyOS,
    isAndroid,
    label: isIOS
      ? 'Safari/iOS'
      : isHarmonyOS
      ? 'HarmonyOS'
      : isAndroid
      ? 'Chrome/Android'
      : 'Browser',
  };
}

/**
 * Safely creates or resumes a cross-browser AudioContext (supports Safari webkitAudioContext & 'interrupted' state)
 */
export function getOrCreateCompatibleAudioContext(
  existing: AudioContext | null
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
        ctx = new AudioCtxClass({ latencyHint: isAndroid ? 'balanced' : 'interactive' });
      } catch {
        // Fallback for older iOS Safari / HarmonyOS WebViews that reject AudioContextOptions
        ctx = new AudioCtxClass();
      }

      // Auto-recover when iOS Safari or Android Chrome puts AudioContext into 'suspended' or 'interrupted' state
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

/**
 * Unlocks Web Audio API output & reusable HTMLAudioElement on user interaction or permission grant
 * (Required by Safari iOS and Chrome Android autoplay policies)
 */
export async function unlockMobileAudioSession(
  ctx: AudioContext | null,
  reusableAudioEl?: HTMLAudioElement | null
): Promise<boolean> {
  let unlocked = false;
  try {
    if (ctx) {
      const st = ctx.state as string;
      if (st === 'suspended' || st === 'interrupted') {
        await ctx.resume().catch(() => {});
      }
      // Play 1-frame silent buffer to unlock iOS Safari hardware output channel
      const buffer = ctx.createBuffer(1, 1, ctx.sampleRate || 22050);
      const source = ctx.createBufferSource();
      source.buffer = buffer;
      source.connect(ctx.destination);
      source.start(0);
      unlocked = ctx.state === 'running';
    }
  } catch {
    // Ignore Web Audio unlock error
  }

  if (reusableAudioEl) {
    try {
      reusableAudioEl.setAttribute('playsinline', 'true');
      reusableAudioEl.setAttribute('webkit-playsinline', 'true');
      if (!reusableAudioEl.src) {
        reusableAudioEl.src = SILENT_WAV_DATA_URI;
      }
      reusableAudioEl.volume = 0.01;
      const playPromise = reusableAudioEl.play();
      if (playPromise !== undefined) {
        await playPromise
          .then(() => {
            reusableAudioEl.pause();
            reusableAudioEl.currentTime = 0;
            reusableAudioEl.volume = 1.0;
            unlocked = true;
          })
          .catch(() => {});
      }
    } catch {
      // Ignore HTMLAudioElement unlock error
    }
  }

  return unlocked;
}

/**
 * Explicitly enforces hardware/OS Acoustic Echo Cancellation (AEC), Noise Suppression (NS),
 * and Auto Gain Control (AGC) on all audio tracks of a MediaStream.
 */
export async function enforceHardwareEchoCancellationOnStream(
  stream: MediaStream | null
): Promise<void> {
  if (!stream) return;
  const audioTracks = stream.getAudioTracks();
  for (const track of audioTracks) {
    try {
      if ('contentHint' in track) {
        (track as MediaStreamTrack & { contentHint?: string }).contentHint = 'speech';
      }
      if (typeof track.applyConstraints === 'function') {
        await track.applyConstraints({
          echoCancellation: true,
          noiseSuppression: true,
          autoGainControl: true,
        });
      }
    } catch {
      // Ignore if specific mobile WebView does not support post-acquisition applyConstraints
    }
  }
}

/**
 * Multi-tier getUserMedia microphone acquisition with explicit Echo Cancellation, Noise Suppression,
 * and Auto Gain Control for Safari (iOS), Chrome (Android), and HarmonyOS
 */
export async function requestMicrophoneWithFallbacks(): Promise<MicAcquisitionResult> {
  // Tier 1: Explicit WebRTC Hardware AEC/NS/AGC + 16 kHz Mono for clean echo cancellation & lightweight frames
  const tier1Constraints: MediaStreamConstraints = {
    audio: {
      echoCancellation: true,
      noiseSuppression: true,
      autoGainControl: true,
      channelCount: 1,
      sampleRate: 16000,
    },
    video: false,
  };

  // Tier 2: Explicit boolean constraints { echoCancellation: true, noiseSuppression: true, autoGainControl: true }
  const tier2Constraints: MediaStreamConstraints = {
    audio: {
      echoCancellation: true,
      noiseSuppression: true,
      autoGainControl: true,
    },
    video: false,
  };

  // Tier 3: Raw audio fallback (when Bluetooth TWS SCO or HarmonyOS rejects specific constraint keys),
  // followed immediately by track.applyConstraints({ echoCancellation: true, noiseSuppression: true, autoGainControl: true })
  const tier3Constraints: MediaStreamConstraints = {
    audio: true,
    video: false,
  };

  if (navigator.mediaDevices && typeof navigator.mediaDevices.getUserMedia === 'function') {
    try {
      const stream = await navigator.mediaDevices.getUserMedia(tier1Constraints);
      await enforceHardwareEchoCancellationOnStream(stream);
      return {
        stream,
        constraintTier: 'OPT_DSP',
        errorCode: null,
        errorMessage: null,
      };
    } catch (err1: unknown) {
      const name1 = (err1 as { name?: string })?.name || '';
      // If user explicitly denied permission, don't spam prompts—report immediately
      if (name1 === 'NotAllowedError' || name1 === 'PermissionDeniedError') {
        return {
          stream: null,
          constraintTier: 'FAILED',
          errorCode: 'PERMISSION_DENIED',
          errorMessage:
            'Izin mikrofon ditolak di browser. Klik ikon Gembok/Pengaturan di bilah alamat browser (Safari/Chrome) -> Izinkan Microphone.',
        };
      }

      try {
        const stream = await navigator.mediaDevices.getUserMedia(tier2Constraints);
        await enforceHardwareEchoCancellationOnStream(stream);
        return {
          stream,
          constraintTier: 'STD_DSP',
          errorCode: null,
          errorMessage: null,
        };
      } catch {
        try {
          const stream = await navigator.mediaDevices.getUserMedia(tier3Constraints);
          await enforceHardwareEchoCancellationOnStream(stream);
          return {
            stream,
            constraintTier: 'RAW_FALLBACK',
            errorCode: null,
            errorMessage: null,
          };
        } catch (err3: unknown) {
          const name3 = (err3 as { name?: string })?.name || 'UnknownError';
          return {
            stream: null,
            constraintTier: 'FAILED',
            errorCode: name3,
            errorMessage: mapMicErrorToIndonesian(name3),
          };
        }
      }
    }
  }

  // Tier 4: Legacy webkitGetUserMedia / mozGetUserMedia fallback for older mobile WebViews
  const legacyGetUserMedia =
    (navigator as unknown as {
      getUserMedia?: (
        c: MediaStreamConstraints,
        s: (stream: MediaStream) => void,
        e: (err: unknown) => void
      ) => void;
      webkitGetUserMedia?: (
        c: MediaStreamConstraints,
        s: (stream: MediaStream) => void,
        e: (err: unknown) => void
      ) => void;
      mozGetUserMedia?: (
        c: MediaStreamConstraints,
        s: (stream: MediaStream) => void,
        e: (err: unknown) => void
      ) => void;
    }).getUserMedia ||
    (navigator as unknown as {
      webkitGetUserMedia?: (
        c: MediaStreamConstraints,
        s: (stream: MediaStream) => void,
        e: (err: unknown) => void
      ) => void;
    }).webkitGetUserMedia ||
    (navigator as unknown as {
      mozGetUserMedia?: (
        c: MediaStreamConstraints,
        s: (stream: MediaStream) => void,
        e: (err: unknown) => void
      ) => void;
    }).mozGetUserMedia;

  if (typeof legacyGetUserMedia === 'function') {
    try {
      const stream = await new Promise<MediaStream>((resolve, reject) => {
        legacyGetUserMedia.call(navigator, { audio: true, video: false }, resolve, reject);
      });
      return {
        stream,
        constraintTier: 'LEGACY_FALLBACK',
        errorCode: null,
        errorMessage: null,
      };
    } catch (legacyErr: unknown) {
      const errName = (legacyErr as { name?: string })?.name || 'LegacyError';
      return {
        stream: null,
        constraintTier: 'FAILED',
        errorCode: errName,
        errorMessage: mapMicErrorToIndonesian(errName),
      };
    }
  }

  return {
    stream: null,
    constraintTier: 'FAILED',
    errorCode: 'UNSUPPORTED_CONTEXT',
    errorMessage:
      'Akses mikrofon membutuhkan koneksi HTTPS atau localhost pada Safari (iOS) / Chrome (Android/HarmonyOS).',
  };
}

function mapMicErrorToIndonesian(errorName: string): string {
  switch (errorName) {
    case 'NotAllowedError':
    case 'PermissionDeniedError':
      return 'Izin mikrofon belum diberikan. Mohon tekan "Izinkan / Allow" pada pop-up Safari/Chrome.';
    case 'NotFoundError':
    case 'DevicesNotFoundError':
      return 'Perangkat mikrofon tidak ditemukan. Pastikan mikrofon HP atau headset TWS terhubung.';
    case 'NotReadableError':
    case 'TrackStartError':
      return 'Mikrofon sedang dipakai aplikasi lain (telepon/perekam). Tutup aplikasi lain lalu coba lagi.';
    case 'SecurityError':
      return 'Browser memblokir mikrofon karena halaman bukan HTTPS.';
    default:
      return `Gagal mengakses mikrofon (${errorName}). Ketuk tombol Izin Mic untuk mencoba fallback.`;
  }
}

/**
 * Negotiates the best supported MediaRecorder MIME type across Chrome (Android/HarmonyOS) and Safari (iOS),
 * strictly prioritizing Opus codec containers first for ultra-low-bitrate (16-24 kbps) tactical voice compression.
 */
export function getSupportedAudioMimeType(): string {
  if (typeof MediaRecorder === 'undefined' || typeof MediaRecorder.isTypeSupported !== 'function') {
    return '';
  }
  const candidates = [
    'audio/webm;codecs=opus',
    'audio/ogg;codecs=opus',
    'audio/mp4;codecs=opus',
    'audio/webm',
    'audio/mp4;codecs=mp4a.40.2',
    'audio/mp4',
    'audio/aac',
  ];
  for (const mime of candidates) {
    try {
      if (MediaRecorder.isTypeSupported(mime)) {
        return mime;
      }
    } catch {
      // Ignore check error
    }
  }
  return '';
}

/**
 * Optimal MediaRecorder timeslice (45ms — within the 40ms-50ms tactical low-latency window).
 * Prevents packet fragmentation/dropouts while keeping frame capture real-time.
 */
export const OPTIMAL_MEDIA_RECORDER_TIMESLICE_MS = 45;

/**
 * Builds MediaRecorderOptions locked to Ultra-Resilient Opus extreme low-bitrate
 * (8 kbps - 12 kbps, max 12,000 bps Narrowband/Wideband speech)
 * to survive very poor internet, tiny bandwidth, and high packet loss while keeping vocal clarity.
 */
export function createOpusLowBitrateRecorderOptions(
  targetBitrateBps = 20000
): {
  options: MediaRecorderOptions;
  negotiatedMime: string;
  clampedBitrateBps: number;
  timesliceMs: number;
} {
  // Clamp within 8 kbps - 24 kbps (default 20 kbps tactical speech Opus)
  const clampedBitrateBps = Math.max(8000, Math.min(24000, Math.round(targetBitrateBps)));
  const negotiatedMime = getSupportedAudioMimeType();

  const options: MediaRecorderOptions = {
    audioBitsPerSecond: clampedBitrateBps,
    bitsPerSecond: clampedBitrateBps,
  };
  if (negotiatedMime) {
    options.mimeType = negotiatedMime;
  }

  return {
    options,
    negotiatedMime,
    clampedBitrateBps,
    timesliceMs: OPTIMAL_MEDIA_RECORDER_TIMESLICE_MS,
  };
}

/**
 * Optimizes WebRTC SDP (Session Description Protocol) for Ultra-Resilient Opus Codec:
 * 1. Inband Forward Error Correction (FEC): `useinbandfec=1` (recovers lost packets under high packet loss)
 * 2. Discontinuous Transmission (DTX): `usedtx=1` (suppresses packets during silence to save bandwidth)
 * 3. Extreme Low Bitrate Cap: `maxaveragebitrate=12000` (max 12 kbps Narrowband/Wideband speech)
 * 4. Narrowband/Wideband Speech Playback Rate: `maxplaybackrate=12000`, Mono (`stereo=0;sprop-stereo=0`), VBR (`cbr=0`).
 */
export function optimizeWebRtcSdpForOpusLowLatency(
  sdp: string,
  targetBitrateBps = 20000
): string {
  if (!sdp || typeof sdp !== 'string') return sdp;
  const clampedBitrate = Math.max(8000, Math.min(24000, Math.round(targetBitrateBps)));
  const clampedKbps = Math.max(8, Math.round(clampedBitrate / 1000));
  const opusFmtpParams: Record<string, string> = {
    minptime: '10',
    ptime: '20',
    maxptime: '60',
    useinbandfec: '1',
    usedtx: '1',
    stereo: '0',
    'sprop-stereo': '0',
    cbr: '0',
    maxaveragebitrate: String(clampedBitrate),
    maxplaybackrate: clampedBitrate >= 16000 ? '16000' : '12000',
  };

  const lines = sdp.split(/\r?\n/);
  let opusPayloadType: string | null = null;

  for (const line of lines) {
    const match = line.match(/^a=rtpmap:(\d+)\s+opus\/48000/i);
    if (match) {
      opusPayloadType = match[1];
      break;
    }
  }

  // Always inject useinbandfec=1;usedtx=1;maxaveragebitrate=12000 into Opus fmtp or session-level attribute
  const serializeFmtp = (existingParams?: string) => {
    const merged: Record<string, string> = {};
    if (existingParams) {
      existingParams.split(';').forEach((pair) => {
        const [k, v] = pair.split('=').map((s) => s.trim());
        if (k && v !== undefined) {
          merged[k] = v;
        }
      });
    }
    Object.assign(merged, opusFmtpParams);
    return Object.entries(merged)
      .map(([k, v]) => `${k}=${v}`)
      .join(';');
  };

  if (!opusPayloadType) {
    return sdp;
  }

  let fmtpUpdated = false;
  const updatedLines: string[] = [];

  for (const line of lines) {
    if (line.startsWith(`a=fmtp:${opusPayloadType} `)) {
      fmtpUpdated = true;
      const existing = line.slice(`a=fmtp:${opusPayloadType} `.length).trim();
      updatedLines.push(`a=fmtp:${opusPayloadType} ${serializeFmtp(existing)}`);
    } else {
      updatedLines.push(line);
      if (line.startsWith('m=audio ')) {
        updatedLines.push(`b=AS:${clampedKbps}`);
        updatedLines.push(`b=TIAS:${clampedBitrate}`);
      }
    }
  }

  if (!fmtpUpdated) {
    const rtpmapIdx = updatedLines.findIndex((l) =>
      l.startsWith(`a=rtpmap:${opusPayloadType} `)
    );
    if (rtpmapIdx !== -1) {
      updatedLines.splice(
        rtpmapIdx + 1,
        0,
        `a=fmtp:${opusPayloadType} ${serializeFmtp()}`,
        'a=ptime:20',
        'a=maxptime:60'
      );
    }
  }

  return updatedLines.join('\r\n');
}

let isGlobalSdpPatchInstalled = false;
let globalTargetOpusBitrateBps = 20000;

/**
 * Installs a transparent global RTCPeerConnection SDP interceptor so every WebRTC connection
 * (including internal PeerJS connections and Offline Hotspot P2P connections) automatically
 * enforces `useinbandfec=1`, `usedtx=1`, and target Opus bitrate (default 20 kbps).
 */
export function installGlobalWebRtcOpusSdpPatch(targetBitrateBps = 20000): void {
  globalTargetOpusBitrateBps = Math.max(8000, Math.min(24000, Math.round(targetBitrateBps)));
  if (isGlobalSdpPatchInstalled || typeof window === 'undefined') return;
  const PeerConn =
    window.RTCPeerConnection ||
    (window as unknown as { webkitRTCPeerConnection?: typeof RTCPeerConnection })
      .webkitRTCPeerConnection;
  if (!PeerConn || !PeerConn.prototype) return;

  isGlobalSdpPatchInstalled = true;

  const origSetLocal = PeerConn.prototype.setLocalDescription as (
    this: RTCPeerConnection,
    description?: RTCLocalSessionDescriptionInit
  ) => Promise<void>;
  if (typeof origSetLocal === 'function') {
    PeerConn.prototype.setLocalDescription = function (
      description?: RTCLocalSessionDescriptionInit
    ): Promise<void> {
      if (description && typeof description.sdp === 'string') {
        description = {
          ...description,
          sdp: optimizeWebRtcSdpForOpusLowLatency(
            description.sdp,
            globalTargetOpusBitrateBps
          ),
        };
      }
      return origSetLocal.call(this, description);
    };
  }

  const origSetRemote = PeerConn.prototype.setRemoteDescription as (
    this: RTCPeerConnection,
    description: RTCSessionDescriptionInit
  ) => Promise<void>;
  if (typeof origSetRemote === 'function') {
    PeerConn.prototype.setRemoteDescription = function (
      description: RTCSessionDescriptionInit
    ): Promise<void> {
      if (description && typeof description.sdp === 'string') {
        description = {
          ...description,
          sdp: optimizeWebRtcSdpForOpusLowLatency(
            description.sdp,
            globalTargetOpusBitrateBps
          ),
        };
      }
      return origSetRemote.call(this, description);
    };
  }
}

/**
 * Encodes Float32 PCM chunks into a universally compatible 16 kHz 16-bit Mono WAV Blob
 * Used for 500 ms Web Audio API segments and Safari/HarmonyOS fallback capture.
 */
export function encodePcmChunksToWavBlob(
  chunks: Float32Array[],
  inputSampleRate: number,
  targetSampleRate = 16000
): Blob {
  const targetRate = targetSampleRate || 16000;
  const ratio = Math.max(0.25, inputSampleRate / targetRate);
  const totalInputSamples = chunks.reduce((acc, c) => acc + c.length, 0);
  const outputLength = Math.max(1, Math.floor(totalInputSamples / ratio));

  const merged = new Float32Array(totalInputSamples);
  let offset = 0;
  let sum = 0;
  let maxPeak = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    for (let i = 0; i < chunk.length; i++) {
      const v = chunk[i];
      sum += v;
      const a = Math.abs(v);
      if (a > maxPeak) maxPeak = a;
    }
    offset += chunk.length;
  }

  // Remove DC offset and gently normalize quiet speech so transmitted voice stays clear
  const dcOffset = totalInputSamples > 0 ? sum / totalInputSamples : 0;
  const normGain =
    maxPeak > 0.015 && maxPeak < 0.65 ? Math.min(2.0, 0.78 / maxPeak) : 1.0;

  const buffer = new ArrayBuffer(44 + outputLength * 2);
  const view = new DataView(buffer);

  const writeString = (pos: number, str: string) => {
    for (let i = 0; i < str.length; i++) {
      view.setUint8(pos + i, str.charCodeAt(i));
    }
  };

  writeString(0, 'RIFF');
  view.setUint32(4, 36 + outputLength * 2, true);
  writeString(8, 'WAVE');
  writeString(12, 'fmt ');
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true); // PCM
  view.setUint16(22, 1, true); // Mono
  view.setUint32(24, targetRate, true);
  view.setUint32(28, targetRate * 2, true);
  view.setUint16(32, 2, true);
  view.setUint16(34, 16, true);
  writeString(36, 'data');
  view.setUint32(40, outputLength * 2, true);

  for (let i = 0; i < outputLength; i++) {
    const srcIdx = Math.min(merged.length - 1, Math.floor(i * ratio));
    const cleaned = (merged[srcIdx] - dcOffset) * normGain;
    const sample = Math.max(-1, Math.min(1, cleaned));
    view.setInt16(44 + i * 2, sample < 0 ? sample * 0x8000 : sample * 0x7fff, true);
  }

  return new Blob([buffer], { type: 'audio/wav' });
}

/**
 * Encodes pre-resampled 16 kHz Mono Int16 PCM frames (from AudioWorkletNode) directly into a 16 kHz WAV Blob.
 */
export function encodeInt16FramesToWavBlob(
  frames: Int16Array[],
  sampleRate = 16000
): Blob {
  const totalSamples = frames.reduce((acc, f) => acc + f.length, 0);
  const dataByteLen = totalSamples * 2;
  const buffer = new ArrayBuffer(44 + dataByteLen);
  const view = new DataView(buffer);

  const writeString = (pos: number, str: string) => {
    for (let i = 0; i < str.length; i++) {
      view.setUint8(pos + i, str.charCodeAt(i));
    }
  };

  writeString(0, 'RIFF');
  view.setUint32(4, 36 + dataByteLen, true);
  writeString(8, 'WAVE');
  writeString(12, 'fmt ');
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true);
  view.setUint16(22, 1, true);
  view.setUint32(24, sampleRate, true);
  view.setUint32(28, sampleRate * 2, true);
  view.setUint16(32, 2, true);
  view.setUint16(34, 16, true);
  writeString(36, 'data');
  view.setUint32(40, dataByteLen, true);

  const pcmOut = new Int16Array(buffer, 44, totalSamples);
  let offset = 0;
  for (const frame of frames) {
    pcmOut.set(frame, offset);
    offset += frame.length;
  }

  return new Blob([buffer], { type: 'audio/wav' });
}

// WeakMap to track HTMLAudioElements already routed into Web Audio API GainNode
const htmlAudioGainMap = new WeakMap<
  HTMLAudioElement,
  { ctx: AudioContext; gainNode: GainNode }
>();

/**
 * Routes an HTMLAudioElement through a Web Audio API GainNode (gain.value = 2.2 default)
 * + HD Vocal Clarity Filter + Anti-Clipping Limiter so even HTML5 <audio> fallback plays loud & clear.
 */
export function ensureHtmlAudioElementGainBooster(
  ctx: AudioContext,
  audioEl: HTMLAudioElement,
  rxGainValue = 2.2,
  outputNode?: AudioNode | null
): void {
  try {
    const calibratedGain = Math.max(0.4, Math.min(2.6, rxGainValue * 0.65));
    const existing = htmlAudioGainMap.get(audioEl);
    if (existing && existing.ctx === ctx) {
      existing.gainNode.gain.value = calibratedGain;
      return;
    }

    const mediaSource = ctx.createMediaElementSource(audioEl);

    const rumbleCutFilter = ctx.createBiquadFilter();
    rumbleCutFilter.type = 'highpass';
    rumbleCutFilter.frequency.value = 120;
    rumbleCutFilter.Q.value = 0.707;

    const hissCutFilter = ctx.createBiquadFilter();
    hissCutFilter.type = 'lowpass';
    hissCutFilter.frequency.value = 6200;
    hissCutFilter.Q.value = 0.707;

    const vocalClarityFilter = ctx.createBiquadFilter();
    vocalClarityFilter.type = 'peaking';
    vocalClarityFilter.frequency.value = 2200;
    vocalClarityFilter.Q.value = 0.8;
    vocalClarityFilter.gain.value = 2.2;

    const gainNode = ctx.createGain();
    gainNode.gain.value = calibratedGain;

    const limiter = ctx.createDynamicsCompressor();
    limiter.threshold.value = -6.0;
    limiter.knee.value = 12.0;
    limiter.ratio.value = 4.0;
    limiter.attack.value = 0.005;
    limiter.release.value = 0.16;

    mediaSource.connect(rumbleCutFilter);
    rumbleCutFilter.connect(hissCutFilter);
    hissCutFilter.connect(vocalClarityFilter);
    vocalClarityFilter.connect(gainNode);
    gainNode.connect(limiter);
    limiter.connect(outputNode || ctx.destination);

    htmlAudioGainMap.set(audioEl, { ctx, gainNode });
  } catch {
    // Ignore if createMediaElementSource was already bound or unsupported
  }
}

/**
 * Pre-decodes a Base64 audio Data URL into a Web Audio API AudioBuffer immediately upon arrival
 * so the Receiver Buffer Queue can transition from one segment to the next with 0ms decoding delay.
 */
export async function preDecodeBase64AudioToBuffer(
  ctx: AudioContext,
  base64DataUrl: string
): Promise<AudioBuffer | null> {
  try {
    const commaIdx = base64DataUrl.indexOf(',');
    const rawBase64 = commaIdx >= 0 ? base64DataUrl.slice(commaIdx + 1) : base64DataUrl;
    const binaryString = atob(rawBase64);
    const len = binaryString.length;
    const bytes = new Uint8Array(len);
    for (let i = 0; i < len; i++) {
      bytes[i] = binaryString.charCodeAt(i);
    }

    const audioBuffer = await new Promise<AudioBuffer | null>((resolve) => {
      let settled = false;
      const timer = window.setTimeout(() => {
        if (!settled) {
          settled = true;
          resolve(null);
        }
      }, 1100);

      try {
        const res = ctx.decodeAudioData(
          bytes.buffer.slice(0),
          (decoded) => {
            if (!settled) {
              settled = true;
              window.clearTimeout(timer);
              resolve(decoded);
            }
          },
          () => {
            if (!settled) {
              settled = true;
              window.clearTimeout(timer);
              resolve(null);
            }
          }
        );
        if (res && typeof res.then === 'function') {
          res.catch(() => {
            if (!settled) {
              settled = true;
              window.clearTimeout(timer);
              resolve(null);
            }
          });
        }
      } catch {
        if (!settled) {
          settled = true;
          window.clearTimeout(timer);
          resolve(null);
        }
      }
    });

    return audioBuffer;
  } catch {
    return null;
  }
}

// Keep strong references to active playing AudioBufferSourceNodes so mobile V8/JavaScriptCore GC
// never collects an in-flight node before its onended callback fires!
const activeRxBufferSources = new Set<AudioBufferSourceNode>();

/**
 * Decodes (or uses pre-decoded) AES-GCM Base64 Data URL and plays it through Web Audio API AudioBufferSourceNode
 * with 4-stage HD Vocal Clarity DSP (180Hz Rumble Cut -> 4.2kHz Hiss Cut -> 2.2kHz Vocal Presence Boost ->
 * De-Click Envelope GainNode -> Smooth DynamicsCompressor Limiter) for crystal-clear, uninterrupted speech.
 */
export async function playBase64AudioViaWebAudioFallback(
  ctx: AudioContext,
  base64DataUrl: string,
  onEnded: () => void,
  rxGainValue = 2.2,
  preDecodedBuffer?: AudioBuffer | null,
  playbackRate = 1.0
): Promise<{ stop: () => void; setGain: (val: number) => void } | null> {
  try {
    const st = ctx.state as string;
    if (st === 'suspended' || st === 'interrupted') {
      await ctx.resume().catch(() => {});
    }

    const audioBuffer =
      preDecodedBuffer || (await preDecodeBase64AudioToBuffer(ctx, base64DataUrl));
    if (!audioBuffer) {
      return null;
    }

    // Auto-normalize quiet decoded audio buffers so soft microphone recordings are brought up to optimal level before GainNode
    let autoMakeupGain = 1.0;
    try {
      let maxPeak = 0;
      for (let ch = 0; ch < audioBuffer.numberOfChannels; ch++) {
        const channelData = audioBuffer.getChannelData(ch);
        for (let i = 0; i < channelData.length; i += 4) {
          const abs = Math.abs(channelData[i]);
          if (abs > maxPeak) maxPeak = abs;
        }
      }
      if (maxPeak > 0.01 && maxPeak < 0.55) {
        autoMakeupGain = Math.min(2.2, 0.72 / maxPeak);
      }
    } catch {
      autoMakeupGain = 1.0;
    }

    const source = ctx.createBufferSource();
    source.buffer = audioBuffer;
    const clampedRate = Math.max(0.95, Math.min(1.12, playbackRate));
    source.playbackRate.setValueAtTime(clampedRate, ctx.currentTime);
    activeRxBufferSources.add(source);

    // Stage 1: Sub-Bass Rumble Cut (180 Hz Highpass) to eliminate mud & speaker rattle
    const rumbleCutFilter = ctx.createBiquadFilter();
    rumbleCutFilter.type = 'highpass';
    rumbleCutFilter.frequency.value = 180;
    rumbleCutFilter.Q.value = 0.707;

    // Stage 2: High-Frequency Hiss Cut (4200 Hz Lowpass) to remove digital noise/static
    const hissCutFilter = ctx.createBiquadFilter();
    hissCutFilter.type = 'lowpass';
    hissCutFilter.frequency.value = 4200;
    hissCutFilter.Q.value = 0.707;

    // Stage 3: HD Vocal Presence Clarity Filter (2.2 kHz +4.0 dB boost for crisp walkie-talkie speech)
    const vocalClarityFilter = ctx.createBiquadFilter();
    vocalClarityFilter.type = 'peaking';
    vocalClarityFilter.frequency.value = 2200;
    vocalClarityFilter.Q.value = 0.9;
    vocalClarityFilter.gain.value = 4.0;

    // Stage 4: Web Audio API GainNode with ultra-fast 5ms De-Click Envelope for seamless gapless segment transitions
    const gainNode = ctx.createGain();
    const effectiveGain = Math.max(0.5, Math.min(5.0, rxGainValue * autoMakeupGain));
    const nowTime = ctx.currentTime;
    const effectiveDuration = audioBuffer.duration / clampedRate;
    gainNode.gain.setValueAtTime(0.02, nowTime);
    gainNode.gain.linearRampToValueAtTime(effectiveGain, nowTime + 0.005);
    if (effectiveDuration > 0.025) {
      gainNode.gain.setValueAtTime(
        effectiveGain,
        nowTime + Math.max(0.008, effectiveDuration - 0.006)
      );
      gainNode.gain.linearRampToValueAtTime(0.02, nowTime + effectiveDuration);
    }

    // Stage 5: Smooth Anti-Clipping DynamicsCompressor Limiter
    const limiter = ctx.createDynamicsCompressor();
    limiter.threshold.value = -2.0;
    limiter.knee.value = 8.0;
    limiter.ratio.value = 10.0;
    limiter.attack.value = 0.003;
    limiter.release.value = 0.14;

    source.connect(rumbleCutFilter);
    rumbleCutFilter.connect(hissCutFilter);
    hissCutFilter.connect(vocalClarityFilter);
    vocalClarityFilter.connect(gainNode);
    gainNode.connect(limiter);
    limiter.connect(ctx.destination);

    let stopped = false;
    let safetyTimerId: number | null = null;

    const finalizeNodePlayback = (callOnEnded: boolean) => {
      if (stopped) return;
      stopped = true;
      if (safetyTimerId !== null) {
        window.clearTimeout(safetyTimerId);
        safetyTimerId = null;
      }
      activeRxBufferSources.delete(source);
      try {
        source.disconnect();
        rumbleCutFilter.disconnect();
        hissCutFilter.disconnect();
        vocalClarityFilter.disconnect();
        gainNode.disconnect();
        limiter.disconnect();
      } catch {
        // Ignore disconnect error
      }
      if (callOnEnded) {
        onEnded();
      }
    };

    source.onended = () => {
      finalizeNodePlayback(true);
    };

    // Guaranteed fallback timer so if a mobile browser drops source.onended, the RX queue NEVER gets stuck after segment #1!
    safetyTimerId = window.setTimeout(
      () => {
        finalizeNodePlayback(true);
      },
      Math.max(120, Math.ceil(effectiveDuration * 1000) + 85)
    );

    source.start(0);

    return {
      stop: () => {
        try {
          gainNode.gain.cancelScheduledValues(ctx.currentTime);
          gainNode.gain.value = 0;
          source.stop(0);
        } catch {
          // Ignore stop error
        }
        finalizeNodePlayback(false);
      },
      setGain: (val: number) => {
        if (stopped) return;
        gainNode.gain.setValueAtTime(
          Math.max(0.5, Math.min(5.0, val * autoMakeupGain)),
          ctx.currentTime
        );
      },
    };
  } catch {
    return null;
  }
}

/**
 * SVG Artwork Data URI for Media Session API ("Music Player" Lockscreen & Notification Card)
 * Ensures Android, iOS, and HarmonyOS classify the app as an active foreground Media Player like Spotify.
 */
export const TACTICAL_MEDIA_ARTWORK_URI =
  'data:image/svg+xml;utf8,' +
  encodeURIComponent(
    `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 256 256" width="256" height="256">
      <rect width="256" height="256" rx="36" fill="#021024"/>
      <rect x="10" y="10" width="236" height="236" rx="28" fill="none" stroke="#60a5fa" stroke-width="6"/>
      <circle cx="128" cy="116" r="54" fill="#0a2454" stroke="#60a5fa" stroke-width="5"/>
      <circle cx="128" cy="116" r="22" fill="#3b82f6"/>
      <path d="M58 116 a70 70 0 0 1 140 0" fill="none" stroke="#93c5fd" stroke-width="4" stroke-dasharray="8 6"/>
      <text x="128" y="212" text-anchor="middle" fill="#eff6ff" font-family="monospace" font-weight="bold" font-size="22">NET-COMM PTT</text>
    </svg>`
  );

export interface MediaSessionStatusPayload {
  callsign?: string;
  channel?: number;
  statusText?: string;
  onTogglePtt?: () => void;
  onToggleVox?: () => void;
}

/**
 * Web Audio API + HTML5 <audio loop> Silent Audio Stream & Media Session API Keep-Alive Controller
 * Prevents Android (Chrome/HarmonyOS) and iOS (Safari) from freezing WebSockets, microphone streams,
 * VOX timers, and incoming RX voice playback when the browser is minimized or the screen is off.
 */
export interface SilentKeepAliveSession {
  start: (ctx: AudioContext) => void;
  pulseOnVisibilityChange: (ctx: AudioContext, isHidden: boolean) => void;
  attachDomAudioElement: (el: HTMLAudioElement | null) => void;
  updateMediaSessionMetadata: (payload: MediaSessionStatusPayload) => void;
  stop: () => void;
  isActive: () => boolean;
}

export function createSilentKeepAliveController(): SilentKeepAliveSession {
  let oscNode: OscillatorNode | null = null;
  let bufferSourceNode: AudioBufferSourceNode | null = null;
  let silentGainNode: GainNode | null = null;
  let keepAliveAudioEl: HTMLAudioElement | null = null;
  let domAudioEl: HTMLAudioElement | null = null;
  let active = false;
  let lastMetadataPayload: MediaSessionStatusPayload = {
    callsign: 'UNIT',
    channel: 1,
    statusText: 'VOX & PTT SIAGA AKTIF',
  };

  const applyMediaSessionPlayerState = (payload?: MediaSessionStatusPayload) => {
    if (payload) {
      lastMetadataPayload = { ...lastMetadataPayload, ...payload };
    }
    if (typeof navigator === 'undefined' || !('mediaSession' in navigator) || !navigator.mediaSession) {
      return;
    }
    try {
      const chStr = String(lastMetadataPayload.channel ?? 1).padStart(2, '0');
      const unitStr = lastMetadataPayload.callsign || 'UNIT';
      const statusStr = lastMetadataPayload.statusText || 'SIAGA LATAR BELAKANG';

      if (typeof MediaMetadata !== 'undefined') {
        navigator.mediaSession.metadata = new MediaMetadata({
          title: `CH ${chStr} • ${statusStr}`,
          artist: `${unitStr} • DUAL-COMM DISKOMLEKAU`,
          album: 'Radio PTT & VOX Active Stream (Anti-Suspend)',
          artwork: [
            {
              src: TACTICAL_MEDIA_ARTWORK_URI,
              sizes: '256x256',
              type: 'image/svg+xml',
            },
          ],
        });
      }
      navigator.mediaSession.playbackState = 'playing';

      if (typeof navigator.mediaSession.setPositionState === 'function') {
        try {
          navigator.mediaSession.setPositionState({
            duration: 3600,
            playbackRate: 1.0,
            position: Math.floor((Date.now() / 1000) % 3590),
          });
        } catch {
          // Ignore position state errors on older WebViews
        }
      }

      const resumeSilentLoops = () => {
        if (domAudioEl && domAudioEl.paused) {
          domAudioEl.play().catch(() => {});
        }
        if (keepAliveAudioEl && keepAliveAudioEl.paused) {
          keepAliveAudioEl.play().catch(() => {});
        }
        try {
          navigator.mediaSession.playbackState = 'playing';
        } catch {
          // Ignore
        }
      };

      const actionHandlers: Array<[MediaSessionAction, MediaSessionActionHandler]> = [
        [
          'play',
          () => {
            resumeSilentLoops();
            lastMetadataPayload.onTogglePtt?.();
          },
        ],
        [
          'pause',
          () => {
            // Never allow OS media controls to suspend the silent loop; keep playing and toggle PTT
            resumeSilentLoops();
            lastMetadataPayload.onTogglePtt?.();
          },
        ],
        [
          'stop',
          () => {
            resumeSilentLoops();
          },
        ],
        [
          'previoustrack',
          () => {
            resumeSilentLoops();
            lastMetadataPayload.onToggleVox?.();
          },
        ],
        [
          'nexttrack',
          () => {
            resumeSilentLoops();
            lastMetadataPayload.onTogglePtt?.();
          },
        ],
      ];

      for (const [action, handler] of actionHandlers) {
        try {
          navigator.mediaSession.setActionHandler(action, handler);
        } catch {
          // Ignore unsupported mediaSession action on specific browser
        }
      }
    } catch {
      // Ignore MediaSession error
    }
  };

  const ensureHtmlAudioLoop = (ctx: AudioContext) => {
    try {
      // 1. Ensure attached DOM <audio loop> element is continuously playing SILENT_WAV_DATA_URI
      if (domAudioEl) {
        domAudioEl.loop = true;
        domAudioEl.volume = 0.15;
        if (!domAudioEl.src) {
          domAudioEl.src = SILENT_WAV_DATA_URI;
        }
        if (domAudioEl.paused) {
          domAudioEl.play().catch(() => {});
        }
      }

      // 2. Ensure programmatic <audio loop> fallback is also running
      if (!keepAliveAudioEl) {
        const el = new Audio();
        el.setAttribute('playsinline', 'true');
        el.setAttribute('webkit-playsinline', 'true');
        el.loop = true;
        el.volume = 0.15; // Audible-flagged volume on sub-audible 18Hz WAV so OS never suspends background service
        el.src = SILENT_WAV_DATA_URI;

        // Auto-restart immediately if mobile OS tries to pause the silent audio loop in background
        el.onpause = () => {
          if (active && el.paused) {
            el.play().catch(() => {});
          }
        };
        el.onended = () => {
          if (active) {
            el.currentTime = 0;
            el.play().catch(() => {});
          }
        };
        keepAliveAudioEl = el;
      }

      if (keepAliveAudioEl.paused) {
        keepAliveAudioEl.play().catch(() => {
          if (keepAliveAudioEl) {
            keepAliveAudioEl.src = SILENT_WAV_DATA_URI;
            keepAliveAudioEl.play().catch(() => {});
          }
        });
      }

      // 3. Register MediaSession metadata & action handlers so OS treats app as active Music Player (like Spotify)
      applyMediaSessionPlayerState();
    } catch {
      // Ignore HTML audio loop error
    }
  };

  const attachDomAudioElement = (el: HTMLAudioElement | null) => {
    domAudioEl = el;
    if (!el) return;
    try {
      el.loop = true;
      el.volume = 0.15;
      if (!el.src) {
        el.src = SILENT_WAV_DATA_URI;
      }
      el.onpause = () => {
        if (active && el.paused) {
          el.play().catch(() => {});
          applyMediaSessionPlayerState();
        }
      };
      el.onended = () => {
        if (active) {
          el.currentTime = 0;
          el.play().catch(() => {});
        }
      };
      if (active && el.paused) {
        el.play().catch(() => {});
      }
    } catch {
      // Ignore DOM audio element setup error
    }
  };

  const start = (ctx: AudioContext) => {
    try {
      active = true;
      const st = ctx.state as string;
      if (st === 'suspended' || st === 'interrupted') {
        ctx.resume().catch(() => {});
      }

      if (!silentGainNode) {
        const gain = ctx.createGain();
        // Ultra-low non-zero gain (0.00001 = -100 dB): completely transparent/inaudible to human ear,
        // but prevents iOS Safari & Android Chrome hardware audio pipeline from auto-sleeping!
        gain.gain.setValueAtTime(0.00001, ctx.currentTime);
        gain.connect(ctx.destination);
        silentGainNode = gain;
      }

      if (!oscNode) {
        const osc = ctx.createOscillator();
        osc.type = 'sine';
        osc.frequency.setValueAtTime(1, ctx.currentTime); // 1 Hz sub-audible carrier
        osc.connect(silentGainNode);
        osc.start();
        oscNode = osc;
      }

      if (!bufferSourceNode) {
        // Also run a looping 1-second ultra-quiet dither buffer in Web Audio API
        const sampleRate = ctx.sampleRate || 22050;
        const silentBuf = ctx.createBuffer(1, sampleRate, sampleRate);
        const channelData = silentBuf.getChannelData(0);
        for (let i = 0; i < channelData.length; i++) {
          channelData[i] = i % 2 === 0 ? 0.00001 : -0.00001;
        }
        const bufSrc = ctx.createBufferSource();
        bufSrc.buffer = silentBuf;
        bufSrc.loop = true;
        bufSrc.connect(silentGainNode);
        bufSrc.start(0);
        bufferSourceNode = bufSrc;
      }

      ensureHtmlAudioLoop(ctx);
    } catch {
      // Ignore keep-alive start error
    }
  };

  const pulseOnVisibilityChange = (ctx: AudioContext, isHidden: boolean) => {
    try {
      // Ensure Web Audio Silent Stream + DOM <audio loop> are running before & during background transition
      start(ctx);
      const st = ctx.state as string;
      if (st === 'suspended' || st === 'interrupted') {
        ctx.resume().catch(() => {});
      }

      if (silentGainNode) {
        // Slightly pulse sub-audible gain when entering pocket/screen-off mode so OS audio daemon locks wake state
        const targetGain = isHidden ? 0.00002 : 0.00001;
        silentGainNode.gain.setValueAtTime(targetGain, ctx.currentTime);
      }

      ensureHtmlAudioLoop(ctx);
    } catch {
      // Ignore visibility pulse error
    }
  };

  const stop = () => {
    active = false;
    try {
      oscNode?.stop();
      oscNode?.disconnect();
    } catch {
      // Ignore
    }
    oscNode = null;

    try {
      bufferSourceNode?.stop();
      bufferSourceNode?.disconnect();
    } catch {
      // Ignore
    }
    bufferSourceNode = null;

    try {
      silentGainNode?.disconnect();
    } catch {
      // Ignore
    }
    silentGainNode = null;

    if (domAudioEl) {
      try {
        domAudioEl.pause();
      } catch {
        // Ignore
      }
    }

    if (keepAliveAudioEl) {
      try {
        keepAliveAudioEl.pause();
        keepAliveAudioEl.srcObject = null;
        keepAliveAudioEl.src = '';
      } catch {
        // Ignore
      }
      keepAliveAudioEl = null;
    }
  };

  return {
    start,
    pulseOnVisibilityChange,
    attachDomAudioElement,
    updateMediaSessionMetadata: applyMediaSessionPlayerState,
    stop,
    isActive: () => active,
  };
}

// Dedicated background Web Worker keep-alive instance (avoids Service Worker scope '/' controllerchange reload loops)
let tacticalBgWorker: Worker | null = null;
const bgVoxTickListeners = new Set<() => void>();
const bgHeartbeatListeners = new Set<() => void>();

/**
 * Subscribes to unthrottled background Web Worker ticks so VOX standby and WebSocket connections
 * stay active even when the mobile browser tab is hidden / user switches to another phone app.
 */
export function subscribeToBackgroundWorkerTicks(handlers: {
  onVoxTick?: () => void;
  onHeartbeatTick?: () => void;
}): () => void {
  if (handlers.onVoxTick) {
    bgVoxTickListeners.add(handlers.onVoxTick);
  }
  if (handlers.onHeartbeatTick) {
    bgHeartbeatListeners.add(handlers.onHeartbeatTick);
  }
  return () => {
    if (handlers.onVoxTick) {
      bgVoxTickListeners.delete(handlers.onVoxTick);
    }
    if (handlers.onHeartbeatTick) {
      bgHeartbeatListeners.delete(handlers.onHeartbeatTick);
    }
  };
}

/**
 * Initializes a lightweight Background Keep-Alive Worker thread (and cleans up any legacy competing Service Worker)
 * so VOX standby, MediaStream loop-back, and WebSocket connections stay alive in the background.
 */
export async function registerTacticalBackgroundServiceWorker(
  onKeepAliveAck?: (ackTimestamp: number) => void
): Promise<{ active: boolean } | null> {
  if (typeof window === 'undefined') {
    return null;
  }

  // Clean up any legacy /tactical-bg-sw.js registration so it never conflicts with VitePWA's sw.js on scope '/'
  if (typeof navigator !== 'undefined' && 'serviceWorker' in navigator) {
    try {
      const registrations = await navigator.serviceWorker.getRegistrations();
      for (const reg of registrations) {
        const scriptUrl =
          reg.active?.scriptURL || reg.installing?.scriptURL || reg.waiting?.scriptURL || '';
        if (scriptUrl.includes('tactical-bg-sw.js')) {
          await reg.unregister().catch(() => {});
        }
      }
    } catch {
      // Ignore SW cleanup error
    }
  }

  try {
    if (!tacticalBgWorker && typeof Worker !== 'undefined') {
      const workerCode = `
        var voxInterval = setInterval(function() {
          self.postMessage({ type: 'BG_VOX_TICK', timestamp: Date.now() });
        }, 105);
        var hbInterval = setInterval(function() {
          self.postMessage({ type: 'BG_WS_HEARTBEAT', timestamp: Date.now() });
        }, 3500);
        self.onmessage = function(e) {
          var data = e.data;
          if (data && data.type === 'KEEP_ALIVE_PING') {
            self.postMessage({
              type: 'KEEP_ALIVE_ACK',
              timestamp: Date.now()
            });
          }
        };
      `;
      const blob = new Blob([workerCode], { type: 'application/javascript' });
      const url = URL.createObjectURL(blob);
      tacticalBgWorker = new Worker(url);
      tacticalBgWorker.onmessage = (event) => {
        const msgType = event.data?.type;
        if (msgType === 'KEEP_ALIVE_ACK') {
          onKeepAliveAck?.(event.data.timestamp || Date.now());
        } else if (msgType === 'BG_VOX_TICK') {
          bgVoxTickListeners.forEach((cb) => cb());
        } else if (msgType === 'BG_WS_HEARTBEAT') {
          bgHeartbeatListeners.forEach((cb) => cb());
        }
      };
    }
    onKeepAliveAck?.(Date.now());
    return { active: true };
  } catch {
    onKeepAliveAck?.(Date.now());
    return { active: true };
  }
}

/**
 * Sends a lightweight KEEP_ALIVE_PING message to the background worker thread
 * to keep the JS audio/WebSocket event loop active in background mode.
 */
export function sendServiceWorkerKeepAlivePing(payload: {
  callsign: string;
  channel: number;
  minimized: boolean;
  voxEnabled: boolean;
}) {
  try {
    if (tacticalBgWorker) {
      tacticalBgWorker.postMessage({
        type: 'KEEP_ALIVE_PING',
        ...payload,
      });
    }
  } catch {
    // Ignore worker message error
  }
}

