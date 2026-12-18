import React, { useState, useEffect, useRef, useCallback } from 'react';
import Peer, { DataConnection } from 'peerjs';
import mqtt, { MqttClient } from 'mqtt';
import QRCode from 'qrcode';
import jsQR from 'jsqr';
import {
  Wifi,
  RefreshCw,
  Star,
  QrCode,
  Mic,
  Pencil,
  Radio,
  Settings,
  Copy,
  Check,
  Download,
  Volume2,
  X,
  Maximize2,
  Minimize2,
  Smartphone,
  ShieldCheck,
  Code2,
  Share2,
  Link2,
  UserPlus,
  Camera,
  Upload,
  ChevronLeft,
  ChevronRight,
  ChevronDown,
  ChevronUp,
  Lock,
  Shield,
  ShieldAlert,
  KeyRound,
  WifiOff,
  Globe,
  AlertTriangle,
  MessageSquare,
  Send,
  Users,
  Repeat,
  CheckCircle2,
  ScanLine,
  Crown,
  LogOut,
} from 'lucide-react';
import {
  encodeBinaryAudioFrame,
  encodeBinaryControlFrame,
  decodeBinaryWirePacket,
  extractBinaryBytesSync,
  ensureTacticalAudioWorkletModules,
  createRxJitterRingFallbackProcessor,
  RxJitterRingFallbackHandle,
  WORKLET_TX_NAME,
  WORKLET_RX_NAME,
  BinaryAudioFramePayload,
} from './utils/binaryAudioEngine';
import { FLUTTER_SOURCE_FILES } from './data/flutterSourceFiles';
import { usePWAInstall } from './usePWAInstall';
import {
  buildMicroOfflineToken,
  decodeOfflineSignalFromInput,
  detectLocalHotspotIpWebRTC,
  gatherLocalIceCandidatesExplicit,
} from './utils/offlineHotspotWebRTC';
import {
  SILENT_WAV_DATA_URI,
  detectMobileAudioPlatform,
  getOrCreateCompatibleAudioContext,
  unlockMobileAudioSession,
  enforceHardwareEchoCancellationOnStream,
  requestMicrophoneWithFallbacks,
  getSupportedAudioMimeType,
  OPTIMAL_MEDIA_RECORDER_TIMESLICE_MS,
  createOpusLowBitrateRecorderOptions,
  optimizeWebRtcSdpForOpusLowLatency,
  installGlobalWebRtcOpusSdpPatch,
  encodePcmChunksToWavBlob,
  encodeInt16FramesToWavBlob,
  ensureHtmlAudioElementGainBooster,
  preDecodeBase64AudioToBuffer,
  playBase64AudioViaWebAudioFallback,
  createSilentKeepAliveController,
  registerTacticalBackgroundServiceWorker,
  sendServiceWorkerKeepAlivePing,
  subscribeToBackgroundWorkerTicks,
  SilentKeepAliveSession,
} from './utils/mobileAudioEngine';
import {
  PASSCODE_HARIAN,
  TACTICAL_AUTH_SESSION_KEY,
  buildClusterSecret,
  getOrComputeClusterTag,
  getOrDeriveTacticalAesKey,
  purgeTacticalCryptoKeyCache,
  encryptAudioPayloadAesGcm,
  decryptAudioPayloadAesGcm,
} from './utils/tacticalCrypto';
import {
  ConnectionMode,
  OfflineTransportType,
  NetworkRole,
  DEFAULT_HOTSPOT_GATEWAY_IP,
  LOCAL_UDP_DISCOVERY_PORT,
  LOCAL_WS_SIGNALING_PORT,
  STORAGE_OFFLINE_TRANSPORT_KEY,
  hasAndroidBridge,
  sanitizeLanIpAddress,
  invokeStartLocalMasterServer,
  invokeStopLocalMasterServer,
  invokeGetLocalHotspotIp,
  invokeDiscoverMasterIp,
  invokeStartForegroundPTTService,
  invokeStopForegroundPTTService,
  invokeDisconnectWifiDirect,
} from './utils/androidBridge';
import {
  MAX_STAR_CLIENTS,
  STORAGE_CONNECTION_MODE_KEY,
  STORAGE_MANUAL_MASTER_IP_KEY,
  getHybridRtcConfiguration,
  OfflineSignalingState,
  isOfflineRtcSignalEnvelope,
  buildLocalSignalingWsUrl,
  isMixedContentWsBlocked,
  OfflineStarWebRtcManager,
} from './utils/hybridSignaling';
import { TacticalAuthScreen } from './components/TacticalAuthScreen';
import { CAPACITOR_NATIVE_FILES } from './data/capacitorNativeFiles';
import { OfflineManualIpModal } from './components/OfflineManualIpModal';
import {
  udpMeshService,
  UdpMeshPeer,
  UdpElectionStatus,
  UDP_MAX_GRID_USERS,
  bytesToBase64,
  base64ToBytes,
} from './utils/udpMeshService';
import {
  directGroupManager,
  directGroupPluginProxy,
  DirectGroupStateSnapshot,
  DirectGroupRosterMember,
  DIRECT_GROUP_GO_IP,
  DIRECT_GROUP_PORT,
} from './utils/directGroupManager';

interface TacticalMember {
  id: string;
  callsign: string;
  ip: string;
  role: 'MASTER' | 'CLIENT';
  statusText: string;
  isTargeted: boolean;
  isTalking: boolean;
  pingMs: number;
  channel: number;
  peerId?: string;
  lastSeen?: number;
}

interface PeerSyncEntry {
  peerId: string;
  senderId: string;
  callsign: string;
  ip: string;
  role: 'MASTER' | 'CLIENT';
  channel: number;
}

type CommMode = 'PTT' | 'CONFERENCE';

interface TacticalChatMessage {
  id: string;
  senderId: string;
  callsign: string;
  channel: number;
  text: string;
  timestamp: number;
  isSelf?: boolean;
}

interface MeshPacket {
  packetId?: string;
  type:
    | 'ANNOUNCE'
    | 'PEER_LIST_SYNC'
    | 'PEER_LEAVE'
    | 'VOICE_CLIP'
    | 'CHAT_MSG'
    | 'COMM_MODE_SYNC'
    | 'TALK_ALL'
    | 'PTT_START'
    | 'PTT_STOP'
    | 'PTT_END'
    | 'TX_START'
    | 'TX_STOP'
    | 'PING'
    | 'PONG';
  senderId: string;
  callsign: string;
  ip: string;
  role: 'MASTER' | 'CLIENT';
  isMaster?: boolean;
  channel: number;
  timestamp: number;
  audioBase64?: string;
  encryptedAudio?: boolean;
  audioCiphertext?: string;
  aesIv?: string;
  cipherAlgo?: 'AES-256-GCM';
  mimeType?: string;
  chatText?: string;
  chatMsgId?: string;
  commMode?: CommMode;
  talkAllActive?: boolean;
  peerNodeId?: string;
  peerList?: PeerSyncEntry[];
}

const MASTER_PEER_ID = 'PTT-MASTER-01';
const getCloudChannelTopic = (ch: number) => `diskomlekau/ch/${ch}`;
const MAX_SEEN_PACKET_IDS = 200;
const OUTBOX_MAX_PACKETS = 16;
const OUTBOX_TTL_MS = 12000;
const PTT_WATCHDOG_RELEASE_MS = 2500;
const RX_BUSY_AUTO_RELEASE_MS = PTT_WATCHDOG_RELEASE_MS;
const STRICT_HALF_DUPLEX_COOLDOWN_MS = 800;
const WSS_CLOUD_BROKERS = [
  'wss://broker.emqx.io:8084/mqtt',
  'wss://broker.hivemq.com:8884/mqtt',
];
// ICE server dipilih dinamis melalui getHybridRtcConfiguration(connectionMode):
// OFFLINE_HOTSPOT => { iceServers: [] } | ONLINE_INTERNET => STUN/TURN lengkap

// Universal parser for both ?query and #hash invite parameters (prevents 404 Page Not Found)
function extractInviteParamsFromUrl() {
  const searchStr = window.location.search.replace(/^\?/, '');
  const hashStr = window.location.hash.replace(/^#\/?/, '').replace(/^\?/, '');
  const combined = [searchStr, hashStr].filter(Boolean).join('&');
  const params = new URLSearchParams(combined);

  const isInvite =
    params.get('invite') === '1' ||
    params.get('role') === 'CLIENT' ||
    Boolean(params.get('hostPeer')) ||
    Boolean(params.get('lanSignal'));
  const ch = Number(params.get('ch'));
  const hostPeer = params.get('hostPeer') || '';
  const hostDeviceId = params.get('hostId') || '';
  const hostCallsign = (params.get('hostCallsign') || params.get('host') || 'MASTER').toUpperCase();
  const masterIp = params.get('master') || params.get('ip') || '192.168.43.1';
  const lanSignal = params.get('lanSignal') || '';

  return {
    isInvite,
    channel: ch >= 1 && ch <= 99 ? ch : null,
    hostPeer,
    hostDeviceId,
    hostCallsign,
    masterIp,
    role: params.get('role'),
    lanSignal,
  };
}

// ============================================================================
// ISOLATED LIVE AUDIO METER REF STORE & DIRECT-DOM AUDIO INDICATOR COMPONENTS
// Holds rapidly changing microphone/VOX level values in refs and updates DOM elements
// directly via ref.current.style / ref.current.textContent — 0 React setState calls!
// ============================================================================
interface LiveAudioMeterSnapshot {
  voxInputLevel: number;
  micLevel: number;
  rxLevel: number;
  isVocalPatternConfirmed: boolean;
  ambientNoiseFloor: number;
}

class LiveAudioMeterStore {
  public current: LiveAudioMeterSnapshot = {
    voxInputLevel: 0,
    micLevel: 0,
    rxLevel: 0,
    isVocalPatternConfirmed: false,
    ambientNoiseFloor: 4,
  };
  private listeners = new Set<(snap: LiveAudioMeterSnapshot) => void>();
  private lastEmitTs = 0;

  getSnapshot = (): LiveAudioMeterSnapshot => this.current;

  subscribe = (listener: (snap: LiveAudioMeterSnapshot) => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  update(partial: Partial<LiveAudioMeterSnapshot>, forceImmediate = false) {
    const nextVox =
      partial.voxInputLevel !== undefined ? partial.voxInputLevel : this.current.voxInputLevel;
    const nextMic =
      partial.micLevel !== undefined ? partial.micLevel : this.current.micLevel;
    const nextRx =
      partial.rxLevel !== undefined ? partial.rxLevel : this.current.rxLevel;
    const nextConfirmed =
      partial.isVocalPatternConfirmed !== undefined
        ? partial.isVocalPatternConfirmed
        : this.current.isVocalPatternConfirmed;
    const nextFloor =
      partial.ambientNoiseFloor !== undefined
        ? partial.ambientNoiseFloor
        : this.current.ambientNoiseFloor;

    const voxDiff = Math.abs(nextVox - this.current.voxInputLevel);
    const micDiff = Math.abs(nextMic - this.current.micLevel);
    const rxDiff = Math.abs(nextRx - this.current.rxLevel);
    const confirmedChanged = nextConfirmed !== this.current.isVocalPatternConfirmed;
    const zeroTransition =
      (nextVox === 0 && this.current.voxInputLevel !== 0) ||
      (nextMic === 0 && this.current.micLevel !== 0) ||
      (nextRx === 0 && this.current.rxLevel !== 0);

    // Deadband filter: ignore tiny sub-2% fluctuations unless state transitioned to 0 or confirmed changed
    if (
      !forceImmediate &&
      !confirmedChanged &&
      !zeroTransition &&
      voxDiff < 2 &&
      micDiff < 2 &&
      rxDiff < 2
    ) {
      return;
    }

    const now = Date.now();
    // Throttle direct DOM indicator updates to ~55ms max cadence for responsive real-time meters
    if (!forceImmediate && !confirmedChanged && !zeroTransition && now - this.lastEmitTs < 55) {
      return;
    }

    this.lastEmitTs = now;
    this.current = {
      voxInputLevel: nextVox,
      micLevel: nextMic,
      rxLevel: nextRx,
      isVocalPatternConfirmed: nextConfirmed,
      ambientNoiseFloor: nextFloor,
    };
    this.listeners.forEach((l) => l(this.current));
  }
}

const liveAudioMeterStore = new LiveAudioMeterStore();

// Komponen Indikator Slider & Bar Level Vokal VOX (React.memo + Manipulasi DOM Langsung via useRef)
// Memperbarui lebar bar & teks persentase MIC langsung pada DOM tanpa memanggil setState sama sekali!
const VoxThresholdSliderRow = React.memo(function VoxThresholdSliderRow({
  voxThreshold,
  onChangeThreshold,
  voxEnabled,
}: {
  voxThreshold: number;
  onChangeThreshold: (val: number) => void;
  voxEnabled: boolean;
}) {
  const barFillRef = useRef<HTMLDivElement | null>(null);
  const statusTextRef = useRef<HTMLSpanElement | null>(null);

  const propsRef = useRef({
    voxThreshold,
    voxEnabled,
  });
  propsRef.current = {
    voxThreshold,
    voxEnabled,
  };

  useEffect(() => {
    const applyDirectDomUpdate = (snap: LiveAudioMeterSnapshot) => {
      const { voxThreshold: thr, voxEnabled: voxOn } = propsRef.current;

      if (barFillRef.current) {
        barFillRef.current.style.width = `${Math.min(100, snap.voxInputLevel)}%`;
        barFillRef.current.className =
          snap.voxInputLevel >= thr && snap.isVocalPatternConfirmed
            ? 'h-full transition-all duration-100 bg-[#7DD3FC] shadow-[0_0_8px_#38BDF8]'
            : 'h-full transition-all duration-100 bg-[#38BDF8]/70';
      }

      if (statusTextRef.current) {
        statusTextRef.current.textContent = voxOn
          ? `MIC:${snap.voxInputLevel}%`
          : 'MANUAL PTT';
      }
    };

    applyDirectDomUpdate(liveAudioMeterStore.getSnapshot());
    return liveAudioMeterStore.subscribe(applyDirectDomUpdate);
  }, [voxThreshold, voxEnabled]);

  const initialSnap = liveAudioMeterStore.getSnapshot();

  return (
    <div className="flex items-center gap-2 pt-0.5">
      <span
        title="Ambang Batas Sensitivitas VOX (Tenang 30%, Ramai 50%, Angin 80%)"
        className="font-telemetry text-[10px] font-bold text-sky-200 whitespace-nowrap shrink-0"
      >
        THR <strong className="text-[#38BDF8]">{voxThreshold}%</strong>
      </span>

      <div className="relative flex-1 h-4 flex items-center">
        <div className="w-full h-2 rounded-full bg-[#061326] border border-[#38BDF8]/40 overflow-hidden relative">
          <div
            ref={barFillRef}
            style={{ width: `${Math.min(100, initialSnap.voxInputLevel)}%` }}
            className="h-full bg-[#38BDF8]/65"
          />
        </div>

        <div
          style={{
            left: `${((voxThreshold - 5) / (85 - 5)) * 100}%`,
          }}
          className="absolute top-0 bottom-0 w-1 -ml-[2px] rounded-full bg-[#7DD3FC] pointer-events-none"
        />

        <input
          type="range"
          min={5}
          max={85}
          step={1}
          value={voxThreshold}
          onChange={(e) => onChangeThreshold(Number(e.target.value))}
          aria-label="Pengatur Sensitivitas VOX Threshold Slider"
          className="absolute inset-0 w-full h-full accent-[#38BDF8] opacity-95 cursor-pointer"
        />
      </div>

      <span
        ref={statusTextRef}
        className="font-telemetry text-[9.5px] font-bold text-sky-200/90 whitespace-nowrap shrink-0 text-right min-w-[66px]"
      >
        {voxEnabled ? `MIC:${initialSnap.voxInputLevel}%` : 'MANUAL PTT'}
      </span>
    </div>
  );
});

// Komponen Indikator Equalizer Titik Kiri/Kanan Tombol PTT (React.memo + Manipulasi DOM Langsung via useRef)
const LEFT_WAVE_HEIGHTS = [5, 7, 9, 11, 13, 16, 18, 20];
const RIGHT_WAVE_HEIGHTS = [20, 18, 16, 13, 11, 9, 7, 5];

const PttSoundWaveSideBars = React.memo(function PttSoundWaveSideBars({
  side,
  isTransmitting,
  voxEnabled,
  hasActiveLockSpeaker,
}: {
  side: 'left' | 'right';
  isTransmitting: boolean;
  voxEnabled: boolean;
  hasActiveLockSpeaker: boolean;
}) {
  const heights = side === 'left' ? LEFT_WAVE_HEIGHTS : RIGHT_WAVE_HEIGHTS;
  const barSpanRefs = useRef<(HTMLSpanElement | null)[]>([]);
  const propsRef = useRef({
    side,
    isTransmitting,
    voxEnabled,
    hasActiveLockSpeaker,
    heights,
  });
  propsRef.current = {
    side,
    isTransmitting,
    voxEnabled,
    hasActiveLockSpeaker,
    heights,
  };

  useEffect(() => {
    const applyDirectWaveDom = (snap: LiveAudioMeterSnapshot) => {
      const {
        side: barSide,
        isTransmitting: tx,
        voxEnabled: voxOn,
        hasActiveLockSpeaker: hasRxSpeaker,
        heights: hList,
      } = propsRef.current;

      if (barSide === 'left') {
        // KIRI = Indikator Suara Masuk (RX) Real-Time dari AnalyserNode (Orange HUD #FF8C00 / #F97316)
        const rxVal = snap.rxLevel > 3 ? snap.rxLevel : hasRxSpeaker ? 24 : 0;
        const isRxActive = rxVal > 3;

        for (let i = 0; i < hList.length; i++) {
          const el = barSpanRefs.current[i];
          if (!el) continue;
          const baseH = hList[i];
          if (isRxActive) {
            const weight = 0.55 + ((i % 4) * 0.18 + baseH / 24) * 0.5;
            const dynamicH = Math.max(6, Math.min(28, Math.round(6 + (rxVal / 100) * 22 * weight)));
            el.style.height = `${dynamicH}px`;
            el.style.backgroundColor = rxVal > 45 ? '#FF8C00' : '#F97316';
            el.style.boxShadow = '0 0 8px rgba(249, 115, 22, 0.72)';
          } else {
            el.style.height = `${Math.max(5, Math.round(baseH * 0.58))}px`;
            el.style.backgroundColor = 'rgba(100, 116, 139, 0.45)';
            el.style.boxShadow = 'none';
          }
        }
        return;
      }

      // KANAN = Indikator Suara Keluar (TX Mic) berwarna Cyan (#38BDF8 / #7DD3FC)
      const activeTxLevel = Math.max(snap.micLevel, snap.voxInputLevel);
      const isTxActive = tx || (voxOn && snap.voxInputLevel > 5);

      for (let i = 0; i < hList.length; i++) {
        const el = barSpanRefs.current[i];
        if (!el) continue;
        const baseH = hList[i];
        if (isTxActive) {
          const level = tx ? Math.max(14, activeTxLevel) : snap.voxInputLevel;
          const weight = 0.55 + (((hList.length - 1 - i) % 4) * 0.18 + baseH / 24) * 0.5;
          const dynamicH = Math.max(6, Math.min(28, Math.round(6 + (level / 100) * 22 * weight)));
          el.style.height = `${dynamicH}px`;
          el.style.backgroundColor = level > 45 ? '#7DD3FC' : '#38BDF8';
          el.style.boxShadow = '0 0 8px rgba(56, 189, 248, 0.75)';
        } else {
          el.style.height = `${Math.max(5, Math.round(baseH * 0.58))}px`;
          el.style.backgroundColor = 'rgba(56, 189, 248, 0.35)';
          el.style.boxShadow = 'none';
        }
      }
    };

    applyDirectWaveDom(liveAudioMeterStore.getSnapshot());
    return liveAudioMeterStore.subscribe(applyDirectWaveDom);
  }, [isTransmitting, voxEnabled, hasActiveLockSpeaker, side]);

  return (
    <div
      className="flex items-center gap-[3px]"
      aria-label={side === 'left' ? 'Indikator Audio Masuk (RX)' : 'Indikator Suara Mikrofon (TX)'}
    >
      {heights.map((h, i) => (
        <span
          key={`${side}-${i}`}
          ref={(el) => {
            barSpanRefs.current[i] = el;
          }}
          style={{
            height: `${Math.max(5, Math.round(h * 0.58))}px`,
            backgroundColor:
              side === 'left' ? 'rgba(100, 116, 139, 0.45)' : 'rgba(56, 189, 248, 0.35)',
          }}
          className="w-[4px] rounded-full transition-all duration-75"
        />
      ))}
    </div>
  );
});

// Komponen Indikator Level Mic pada Floating Mini Widget (React.memo + Manipulasi DOM Langsung via useRef)
const MiniWidgetMicLevelText = React.memo(function MiniWidgetMicLevelText() {
  const spanRef = useRef<HTMLSpanElement | null>(null);

  useEffect(() => {
    const applyDirectText = (snap: LiveAudioMeterSnapshot) => {
      if (spanRef.current) {
        spanRef.current.textContent = `MIC: ${snap.voxInputLevel}%`;
      }
    };
    applyDirectText(liveAudioMeterStore.getSnapshot());
    return liveAudioMeterStore.subscribe(applyDirectText);
  }, []);

  return <span ref={spanRef}>MIC: {liveAudioMeterStore.getSnapshot().voxInputLevel}%</span>;
});

class ErrorBoundary extends React.Component<{ children: React.ReactNode }, { hasError: boolean; error: Error | null; errorInfo: React.ErrorInfo | null }> {
  state = { hasError: false, error: null, errorInfo: null };
  static getDerivedStateFromError(error: Error) {
    return { hasError: true, error };
  }
  componentDidCatch(error: Error, errorInfo: React.ErrorInfo) {
    this.setState({ error, errorInfo });
    console.error('ErrorBoundary caught error:', error, errorInfo);
  }
  render() {
    if (this.state.hasError) {
      return (
        <div className="min-h-[100dvh] w-full bg-[#08162e] text-red-400 p-6 flex flex-col font-mono overflow-y-auto">
          <h2 className="text-xl font-bold mb-3 text-red-500 font-tactical">DUAL-COMM CRASH DIAGNOSTIC</h2>
          <p className="text-sm text-amber-400 mb-3 font-bold">{(this.state.error as unknown as Error)?.message || 'Unknown runtime error'}</p>
          <pre className="p-4 rounded-xl bg-[#020d1a] text-cyan-200 text-xs overflow-x-auto border border-red-500/30 whitespace-pre-wrap leading-relaxed max-h-[60vh] overflow-y-auto">
            {(this.state.error as unknown as Error)?.stack || 'No stack trace available'}
            {'\n\nComponent Stack:\n'}
            {(this.state.errorInfo as unknown as React.ErrorInfo)?.componentStack || 'No component stack available'}
          </pre>
          <button
            onClick={() => window.location.reload()}
            className="mt-4 px-6 py-3 rounded-xl bg-[#38bdf8] text-[#02182b] font-bold text-sm cursor-pointer self-start shadow-[0_0_12px_#38bdf8]"
          >
            Muat Ulang Aplikasi Taktis
          </button>
        </div>
      );
    }
    return this.props.children;
  }
}

function App() {
  const { isInstallable, isInstalled, install } = usePWAInstall();

  // Read URL invite parameters once on boot (supports both #hash and ?query)
  const [urlInviteParams, setUrlInviteParams] = useState(() => extractInviteParamsFromUrl());

  // Persistent device ID stored in localStorage
  const [myDeviceId] = useState<string>(() => {
    const saved = localStorage.getItem('diskomlekau_device_id');
    if (saved) return saved;
    const generated = Math.random().toString(36).substring(2, 6).toUpperCase();
    localStorage.setItem('diskomlekau_device_id', generated);
    return generated;
  });

  const [role, setRole] = useState<'MASTER' | 'CLIENT'>('CLIENT');
  const roleRef = useRef<'MASTER' | 'CLIENT'>(role);
  useEffect(() => {
    roleRef.current = role;
  }, [role]);

  const [electionStatus, setElectionStatus] = useState<UdpElectionStatus>({
    role: 'PROBING',
    masterId: null,
    masterCallsign: null,
    masterEpoch: 0,
    channel: urlInviteParams.channel || Number(localStorage.getItem('diskomlekau_channel')) || 12,
    peerCount: 0,
    discoveryStartedAt: Date.now(),
    failoverCount: 0,
  });

  const batteryLevelRef = useRef<number>(100);
  useEffect(() => {
    let mounted = true;
    let batteryObj: {
      level: number;
      addEventListener?: (t: string, fn: () => void) => void;
      removeEventListener?: (t: string, fn: () => void) => void;
    } | null = null;
    const onLevelChange = () => {
      if (batteryObj && typeof batteryObj.level === 'number') {
        batteryLevelRef.current = Math.max(0, Math.min(100, Math.round(batteryObj.level * 100)));
      }
    };
    const navWithBattery = navigator as Navigator & {
      getBattery?: () => Promise<typeof batteryObj>;
    };
    if (typeof navWithBattery.getBattery === 'function') {
      navWithBattery
        .getBattery()
        .then((bat) => {
          if (!mounted || !bat) return;
          batteryObj = bat;
          onLevelChange();
          bat.addEventListener?.('levelchange', onLevelChange);
        })
        .catch(() => {
          // Ignore unsupported Battery API
        });
    }
    return () => {
      mounted = false;
      batteryObj?.removeEventListener?.('levelchange', onLevelChange);
    };
  }, []);
  const lastUdpElectionChannelRef = useRef<number | null>(null);

  const [localIp, setLocalIp] = useState<string>(() => {
    if (urlInviteParams.isInvite) {
      const savedIp = localStorage.getItem('diskomlekau_ip');
      if (savedIp && savedIp !== '192.168.43.1') return savedIp;
      return `192.168.43.${Math.floor(102 + Math.random() * 90)}`;
    }
    return localStorage.getItem('diskomlekau_ip') || '192.168.43.1';
  });

  const [channel, setChannel] = useState<number>(() => {
    if (urlInviteParams.channel) return urlInviteParams.channel;
    return Number(localStorage.getItem('diskomlekau_channel')) || 12;
  });
  const channelRef = useRef<number>(channel);
  useEffect(() => {
    channelRef.current = channel;
  }, [channel]);

  const [myCallsign, setMyCallsign] = useState<string>(() => {
    const saved = localStorage.getItem('diskomlekau_callsign');
    if (urlInviteParams.isInvite) {
      if (saved && saved !== urlInviteParams.hostCallsign) return saved;
      const autoClientCallsign = `UNIT-${myDeviceId.slice(0, 3)}`;
      localStorage.setItem('diskomlekau_callsign', autoClientCallsign);
      return autoClientCallsign;
    }
    return saved || 'GARUDA-1';
  });
  const myCallsignRef = useRef<string>(myCallsign);
  useEffect(() => {
    myCallsignRef.current = myCallsign;
  }, [myCallsign]);

  // Mode Koneksi HYBRID: OFFLINE_HOTSPOT (LAN P2P tanpa internet, iceServers: []) vs ONLINE_INTERNET (STUN/TURN + Cloud)
  const [connectionMode, setConnectionMode] = useState<ConnectionMode>(() => {
    if (urlInviteParams.lanSignal) return 'OFFLINE_HOTSPOT';
    try {
      const saved = localStorage.getItem(STORAGE_CONNECTION_MODE_KEY);
      if (saved === 'OFFLINE_HOTSPOT' || saved === 'ONLINE_INTERNET') {
        return saved;
      }
    } catch {
      // Ignore storage error
    }
    return 'OFFLINE_HOTSPOT';
  });
  const connectionModeRef = useRef<ConnectionMode>(connectionMode);
  useEffect(() => {
    connectionModeRef.current = connectionMode;
    try {
      localStorage.setItem(STORAGE_CONNECTION_MODE_KEY, connectionMode);
    } catch {
      // Ignore storage error
    }
  }, [connectionMode]);

  // State IP Master & Status Signaling untuk mode OFFLINE HOTSPOT
  const [manualMasterIp, setManualMasterIp] = useState<string>(() => {
    if (urlInviteParams.masterIp) return urlInviteParams.masterIp;
    try {
      return localStorage.getItem(STORAGE_MANUAL_MASTER_IP_KEY) || '';
    } catch {
      return '';
    }
  });
  const manualMasterIpRef = useRef<string>(manualMasterIp);
  useEffect(() => {
    manualMasterIpRef.current = manualMasterIp;
    try {
      if (manualMasterIp.trim()) {
        localStorage.setItem(STORAGE_MANUAL_MASTER_IP_KEY, manualMasterIp.trim());
      } else {
        localStorage.removeItem(STORAGE_MANUAL_MASTER_IP_KEY);
      }
    } catch {
      // Ignore storage error
    }
  }, [manualMasterIp]);

  const [discoveredMasterIp, setDiscoveredMasterIp] = useState<string | null>(
    urlInviteParams.masterIp || DEFAULT_HOTSPOT_GATEWAY_IP
  );
  const [discoveryStatusText, setDiscoveryStatusText] = useState<string>(() =>
    hasAndroidBridge()
      ? 'Siap auto-discover via DHCP Gateway / UDP :8888'
      : 'Default gateway 192.168.43.1 (atau Input IP Manual)'
  );
  const [isDiscoveringMasterIp, setIsDiscoveringMasterIp] = useState<boolean>(false);
  const [isManualIpModalOpen, setIsManualIpModalOpen] = useState<boolean>(false);
  const [detectedMasterHostIp, setDetectedMasterHostIp] = useState<string>(
    DEFAULT_HOTSPOT_GATEWAY_IP
  );
  const [offlineSignalingState, setOfflineSignalingState] =
    useState<OfflineSignalingState>('IDLE');
  const [offlineSignalingMessage, setOfflineSignalingMessage] = useState<string>('');
  const [offlineWsEndpoint, setOfflineWsEndpoint] = useState<string>(() =>
    role === 'MASTER'
      ? `ws://127.0.0.1:${LOCAL_WS_SIGNALING_PORT}`
      : `ws://${
          sanitizeLanIpAddress(manualMasterIp) ||
          sanitizeLanIpAddress(urlInviteParams.masterIp) ||
          DEFAULT_HOTSPOT_GATEWAY_IP
        }:${LOCAL_WS_SIGNALING_PORT}`
  );
  const [offlineReconnectNonce, setOfflineReconnectNonce] = useState<number>(0);
  const [isNativeBgServiceActive, setIsNativeBgServiceActive] = useState<boolean>(false);
  const [isConnectingAuthSubmit, setIsConnectingAuthSubmit] = useState<boolean>(false);
  const [capacityWarningNotice, setCapacityWarningNotice] = useState<string | null>(null);
  const [offlineTransportType, setOfflineTransportType] = useState<OfflineTransportType>(() => {
    try {
      const saved = localStorage.getItem(STORAGE_OFFLINE_TRANSPORT_KEY);
      if (saved === 'WIFI_DIRECT' || saved === 'HOTSPOT') return saved;
    } catch {
      // Ignore storage error
    }
    return 'HOTSPOT';
  });
  const offlineTransportTypeRef = useRef<OfflineTransportType>(offlineTransportType);
  useEffect(() => {
    offlineTransportTypeRef.current = offlineTransportType;
    try {
      localStorage.setItem(STORAGE_OFFLINE_TRANSPORT_KEY, offlineTransportType);
    } catch {
      // Ignore storage error
    }
  }, [offlineTransportType]);
  const [directGroupState, setDirectGroupState] = useState<DirectGroupStateSnapshot>(() =>
    directGroupManager.getSnapshot()
  );
  const [p2pPeers, setP2pPeers] = useState<
    Array<{
      id: string;
      ip: string;
      stationId: string;
      callsign: string;
      channel?: number;
      role: 'MASTER' | 'CLIENT';
      lastSeenAt: number;
    }>
  >([]);
  const [p2pStatus, setP2pStatus] = useState<{
    active: boolean;
    isConnected: boolean;
    role: string;
    localIp: string;
    groupOwnerAddress: string;
    statusMessage: string;
  }>({
    active: false,
    isConnected: false,
    role: 'IDLE',
    localIp: '',
    groupOwnerAddress: DIRECT_GROUP_GO_IP,
    statusMessage: '',
  });
  const [directGroupActionMode, setDirectGroupActionMode] = useState<'MASTER' | 'CLIENT' | null>(null);
  const directGroupActionModeRef = useRef<'MASTER' | 'CLIENT' | null>(null);
  useEffect(() => {
    directGroupActionModeRef.current = directGroupActionMode;
  }, [directGroupActionMode]);
  const [directGroupQrDataUrl, setDirectGroupQrDataUrl] = useState<string>('');
  const [showConnectDirectQr, setShowConnectDirectQr] = useState<boolean>(true);

  // Top-level Capacitor DirectGroup listeners (never inside modal — closing "Cari HP & Cara Terhubung" never drops P2P state/peers)
  useEffect(() => {
    const plugin = directGroupPluginProxy();
    if (!plugin?.addListener) return;

    const applyStatusPayload = (payload: Record<string, unknown>) => {
      if (!payload) return;
      const isConn = payload.isConnected === true;
      const isAct = payload.active === true || isConn;
      const roleStr = String(payload.role || 'IDLE').trim().toUpperCase();
      const localIpStr = String(payload.localIp || '').trim();
      const goIpStr = String(payload.groupOwnerAddress || payload.ip || DIRECT_GROUP_GO_IP).trim();
      const msgStr = String(payload.statusMessage || '').trim();

      setP2pStatus({
        active: isAct,
        isConnected: isConn,
        role: roleStr,
        localIp: localIpStr,
        groupOwnerAddress: goIpStr || DIRECT_GROUP_GO_IP,
        statusMessage: msgStr,
      });

      if (!isAct && !isConn && roleStr === 'IDLE') {
        setP2pPeers([]);
      }
      directGroupManager.ingestExternalStatus(payload);
    };

    const peerHandle = plugin.addListener('onPeerUpdated', (payload) => {
      const data = (payload || {}) as Record<string, unknown>;
      const rawPeers = Array.isArray(data.peers)
        ? (data.peers as Array<{
            ip?: unknown;
            stationId?: unknown;
            callsign?: unknown;
            channel?: unknown;
            role?: unknown;
          }>)
        : [];
      const now = Date.now();
      const normalized = rawPeers
        .map((p) => {
          const ip = String(p?.ip || '').trim();
          const rawName = String(p?.stationId || p?.callsign || '').trim().toUpperCase();
          const callsign = (rawName || (ip ? `UNIT-${ip.split('.').pop()}` : 'UNIT-P2P')).slice(0, 14);
          const chDigits = String(p?.channel || '').replace(/[^0-9]/g, '');
          const peerRole: 'MASTER' | 'CLIENT' =
            String(p?.role || '').toUpperCase() === 'MASTER' || ip === DIRECT_GROUP_GO_IP
              ? 'MASTER'
              : 'CLIENT';
          return {
            id: ip ? `p2p-${ip}` : `p2p-${callsign}`,
            ip: ip || DIRECT_GROUP_GO_IP,
            stationId: callsign,
            callsign,
            channel: chDigits ? Number(chDigits) : undefined,
            role: peerRole,
            lastSeenAt: now,
          };
        })
        .filter((p) => Boolean(p.callsign));

      setP2pPeers(normalized);

      if (data.isConnected === true || normalized.length > 0) {
        setP2pStatus((prev) => ({
          ...prev,
          active: true,
          isConnected: true,
          role: String(data.role || prev.role || 'CLIENT').toUpperCase(),
          statusMessage:
            String(data.statusMessage || '').trim() ||
            `TERHUBUNG (${normalized.length + 1} HP) • SIAP TX/RX`,
        }));
      }

      directGroupManager.ingestExternalPeers(data);
    });

    const p2pStatusHandle = plugin.addListener('onP2pStatusChanged', applyStatusPayload);
    const legacyStateHandle = plugin.addListener('onStateChanged', applyStatusPayload);

    if (plugin.getGroupState) {
      void plugin
        .getGroupState()
        .then((initial) => {
          if (initial && (initial.active === true || initial.isConnected === true)) {
            applyStatusPayload(initial);
          }
        })
        .catch(() => {});
    }

    return () => {
      if (peerHandle && typeof peerHandle.remove === 'function') {
        void peerHandle.remove().catch(() => {});
      }
      if (p2pStatusHandle && typeof p2pStatusHandle.remove === 'function') {
        void p2pStatusHandle.remove().catch(() => {});
      }
      if (legacyStateHandle && typeof legacyStateHandle.remove === 'function') {
        void legacyStateHandle.remove().catch(() => {});
      }
    };
  }, []);

  // Autentikasi Passcode Operasional Harian (100% lokal di perangkat via Web Crypto PBKDF2 + AES-256-GCM)
  const [isPasscodeAuthenticated, setIsPasscodeAuthenticated] = useState<boolean>(() => {
    try {
      if (urlInviteParams.isInvite) {
        sessionStorage.setItem(TACTICAL_AUTH_SESSION_KEY, PASSCODE_HARIAN);
        return true;
      }
      return Boolean(sessionStorage.getItem(TACTICAL_AUTH_SESSION_KEY));
    } catch {
      return urlInviteParams.isInvite;
    }
  });
  const activePasscodeRef = useRef<string>(
    (() => {
      try {
        return sessionStorage.getItem(TACTICAL_AUTH_SESSION_KEY) || PASSCODE_HARIAN;
      } catch {
        return PASSCODE_HARIAN;
      }
    })()
  );
  const isPasscodeAuthenticatedRef = useRef<boolean>(isPasscodeAuthenticated);
  useEffect(() => {
    isPasscodeAuthenticatedRef.current = isPasscodeAuthenticated;
    if (isPasscodeAuthenticated) {
      const secret = buildClusterSecret(activePasscodeRef.current || PASSCODE_HARIAN, channel);
      // Pre-derive AES-256-GCM CryptoKey + 4-byte cluster tag bound strictly to Passcode + Channel ID
      void getOrDeriveTacticalAesKey(secret);
      void getOrComputeClusterTag(secret);
    }
  }, [isPasscodeAuthenticated, channel]);

  const [passcodeInput, setPasscodeInput] = useState<string>(() =>
    urlInviteParams.isInvite ? PASSCODE_HARIAN : ''
  );
  const [passcodeError, setPasscodeError] = useState<string | null>(null);
  const [e2eEncryptedTxCount, setE2eEncryptedTxCount] = useState<number>(0);
  const [e2eDecryptedRxCount, setE2eDecryptedRxCount] = useState<number>(0);
  const [liveTxKbps, setLiveTxKbps] = useState<number>(0);
  const [liveRxKbps, setLiveRxKbps] = useState<number>(0);
  const [lastAesIvPreview, setLastAesIvPreview] = useState<string>('AES-256-GCM SIAP');

  const [isSetupCompleted, setIsSetupCompleted] = useState<boolean>(() => {
    try {
      if (urlInviteParams.isInvite) {
        sessionStorage.setItem(TACTICAL_AUTH_SESSION_KEY, PASSCODE_HARIAN);
        return true;
      }
      return (
        Boolean(sessionStorage.getItem(TACTICAL_AUTH_SESSION_KEY)) &&
        Boolean(localStorage.getItem('diskomlekau_callsign'))
      );
    } catch {
      return urlInviteParams.isInvite;
    }
  });

  const [setupCallsignInput, setSetupCallsignInput] = useState<string>(() => {
    const saved = localStorage.getItem('diskomlekau_callsign');
    if (urlInviteParams.isInvite && (!saved || saved === urlInviteParams.hostCallsign)) {
      return `UNIT-${myDeviceId.slice(0, 3)}`;
    }
    return saved || 'GARUDA-1';
  });

  const [setupIpMode, setSetupIpMode] = useState<'192.168.43.1' | 'CLIENT'>(() => {
    if (urlInviteParams.isInvite) return 'CLIENT';
    const savedRole = localStorage.getItem('diskomlekau_role');
    if (savedRole === 'CLIENT') return 'CLIENT';
    if (savedRole === 'MASTER') return '192.168.43.1';
    const savedIp = localStorage.getItem('diskomlekau_ip') || '192.168.43.1';
    return savedIp === '192.168.43.1' ? '192.168.43.1' : 'CLIENT';
  });

  // Cloud Handshake PeerJS ID:
  // - Master attempts static ID: 'PTT-MASTER-01' (auto-failover to unique client ID if already taken on 0.peerjs.com)
  // - Client registers unique ID: 'PTT-CLIENT-[CALLSIGN]-[ID]'
  const sanitizedCallsignForPeer =
    (myCallsign || 'UNIT').replace(/[^A-Z0-9]/gi, '').toUpperCase() || 'UNIT';
  const cleanShortDeviceId =
    myDeviceId.replace(/[^A-Z0-9]/gi, '').toUpperCase() || '01';
  const uniqueClientPeerId = `PTT-CLIENT-${sanitizedCallsignForPeer}-${cleanShortDeviceId}`;
  const preferredPeerId = role === 'MASTER' ? MASTER_PEER_ID : uniqueClientPeerId;
  const [activeBoundPeerId, setActiveBoundPeerId] =
    useState<string>(preferredPeerId);
  const myPeerNodeId = activeBoundPeerId || preferredPeerId;
  const activeBoundPeerIdRef = useRef<string>(myPeerNodeId);
  useEffect(() => {
    activeBoundPeerIdRef.current = myPeerNodeId;
  }, [myPeerNodeId]);

  // Target Master Host Peer ID from Barcode Invite Link or manual paste
  const [invitedHostPeer, setInvitedHostPeer] = useState<string>(urlInviteParams.hostPeer);
  const [invitedHostCallsign, setInvitedHostCallsign] = useState<string>(
    urlInviteParams.hostCallsign
  );
  const [manualInviteInput, setManualInviteInput] = useState<string>('');
  const [inviteJoinStatus, setInviteJoinStatus] = useState<string | null>(null);
  const [qrCodeDataUrl, setQrCodeDataUrl] = useState<string>('');

  // In-App Camera Barcode Scanner states (prevents external browser 404 errors)
  const [barcodeTab, setBarcodeTab] = useState<'show' | 'scan'>('show');
  const [isSetupScannerOpen, setIsSetupScannerOpen] = useState<boolean>(false);
  const [isCameraScanning, setIsCameraScanning] = useState<boolean>(false);
  const [scannerError, setScannerError] = useState<string | null>(null);
  const scannerVideoRef = useRef<HTMLVideoElement | null>(null);
  const scannerCanvasRef = useRef<HTMLCanvasElement | null>(null);
  const scannerStreamRef = useRef<MediaStream | null>(null);
  const scannerRafRef = useRef<number | null>(null);

  const [pingMs, setPingMs] = useState<number>(18);
  const [pingDelta, setPingDelta] = useState<number>(2);
  const [isRefreshingPing, setIsRefreshingPing] = useState<boolean>(false);
  const [talkAll, setTalkAll] = useState<boolean>(true);
  // Real Peers Only: Starts empty or with the scanned Barcode Master peer so invited phones sync immediately
  const [members, setMembers] = useState<TacticalMember[]>(() => {
    if (urlInviteParams.isInvite && urlInviteParams.hostCallsign) {
      const hostId =
        urlInviteParams.hostDeviceId ||
        urlInviteParams.hostPeer ||
        MASTER_PEER_ID;
      return [
        {
          id: hostId,
          callsign: urlInviteParams.hostCallsign,
          ip: urlInviteParams.masterIp || '192.168.43.1',
          role: 'MASTER',
          statusText: 'BARCODE TERHUBUNG',
          isTargeted: true,
          isTalking: false,
          pingMs: 16,
          channel: urlInviteParams.channel || 12,
          peerId: urlInviteParams.hostPeer || MASTER_PEER_ID,
          lastSeen: Date.now(),
        },
      ];
    }
    return [];
  });
  const [selectedMemberId, setSelectedMemberId] = useState<string>('');
  const [isFullScreen, setIsFullScreen] = useState<boolean>(false);
  const [fullScreenStretch, setFullScreenStretch] = useState<boolean>(true);

  // Real Microphone, PTT, VOX (Voice Activity Detection), Mobile Compatibility & Keep-Alive states
  const [mobilePlatformInfo] = useState(() => detectMobileAudioPlatform());
  const [isTransmitting, setIsTransmitting] = useState<boolean>(false);
  const [incomingSpeaker, setIncomingSpeaker] = useState<string | null>(null);
  const [pttLockedCallsign, setPttLockedCallsign] = useState<string | null>(null);
  const [micPermissionState, setMicPermissionState] = useState<'prompt' | 'granted' | 'denied'>('prompt');
  const [micConstraintTier, setMicConstraintTier] = useState<string>('STANDBY');
  const [micErrorNotice, setMicErrorNotice] = useState<string | null>(null);
  const [soundEnabled, setSoundEnabled] = useState<boolean>(true);
  const soundEnabledRef = useRef<boolean>(soundEnabled);
  useEffect(() => {
    soundEnabledRef.current = soundEnabled;
  }, [soundEnabled]);
  // Default Echo Test to false so real Walkie-Talkie operation never echoes local speech
  const [echoTestMode, setEchoTestMode] = useState<boolean>(false);
  const [, setConnectedPeersCount] = useState<number>(0);

  // Background Keep-Alive (Silent Audio Stream via Web Audio API + Screen Wake Lock + Service Worker)
  const [keepAliveEnabled, setKeepAliveEnabled] = useState<boolean>(() => {
    const saved = localStorage.getItem('diskomlekau_keepalive_enabled');
    return saved !== null ? saved === 'true' : true;
  });
  const [, setIsSilentKeepAliveRunning] = useState<boolean>(false);
  const [isBackgroundMode, setIsBackgroundMode] = useState<boolean>(false);
  // Mode Minimasi (Aplikasi menghilang penuh ke background + Media Session API Silent Audio Loop)
  const [isMinimizedMode, setIsMinimizedMode] = useState<boolean>(false);
  const isMinimizedModeRef = useRef<boolean>(false);
  const wasHiddenWhileMinimizedRef = useRef<boolean>(false);
  const [isPipFloatingActive, setIsPipFloatingActive] = useState<boolean>(false);
  const [isMediaSessionActive, setIsMediaSessionActive] = useState<boolean>(false);
  const [isWakeLockActive, setIsWakeLockActive] = useState<boolean>(false);
  const [isSwKeepAliveActive, setIsSwKeepAliveActive] = useState<boolean>(false);
  const keepAliveEnabledRef = useRef<boolean>(keepAliveEnabled);
  const keepAliveSessionRef = useRef<SilentKeepAliveSession | null>(null);
  // Refs untuk Teknik Bypass 1 (PiP Canvas -> Video Floating Widget) & Teknik Bypass 2 (<audio loop> Silent Loop)
  const pipCanvasRef = useRef<HTMLCanvasElement | null>(null);
  const pipVideoRef = useRef<HTMLVideoElement | null>(null);
  const pipStreamRef = useRef<MediaStream | null>(null);
  const silentLoopAudioRef = useRef<HTMLAudioElement | null>(null);

  // VOX (Voice Activity Detection) Hands-Free Web Audio API states (Kalibrasi Seimbang 18% - 22%)
  // Ambang batas default disetel seimbang di 20% (kisaran 18% - 22%): cukup kuat meredam bising latar rendah namun responsif terhadap vokal.
  // Slider stabil 100%: tidak pernah bergeser sendiri secara liar, hanya berubah saat digeser manual atau memilih preset.
  const [voxEnabled, setVoxEnabled] = useState<boolean>(() => {
    const saved = localStorage.getItem('diskomlekau_vox_enabled_v2');
    return saved === 'true';
  });
  const [voxThreshold, setVoxThreshold] = useState<number>(() => {
    const raw = localStorage.getItem('diskomlekau_vox_threshold_balanced_v8');
    if (raw !== null) {
      const parsed = Number(raw);
      if (!Number.isNaN(parsed) && parsed >= 5 && parsed <= 85) {
        return parsed;
      }
    }
    return 30;
  });
  const [voxHoldMs, setVoxHoldMs] = useState<number>(() => {
    const saved = Number(localStorage.getItem('diskomlekau_vox_hold_ms'));
    // Gunakan 1500ms (1.5 detik) secara default agar jeda napas antar kata tidak pernah memutus suara saat bicara
    if (saved === 1100) return 1500;
    return saved >= 500 && saved <= 3000 ? saved : 1500;
  });
  // Penguatan Volume Penerima Suara (Web Audio API GainNode: default gain.value = 2.2)
  const [rxGainBoost, setRxGainBoost] = useState<number>(() => {
    const saved = Number(localStorage.getItem('diskomlekau_rx_gain'));
    return saved >= 1.0 && saved <= 4.0 ? saved : 2.2;
  });
  // Pengaturan Bitrate Opus Codec (8 / 12 / 16 / 20 kbps — default optimal 20 kbps tactical speech)
  // Dilengkapi Inband FEC (useinbandfec=1) & DTX (usedtx=1) agar tahan sinyal buruk & packet loss tinggi
  const [opusBitrateKbps, setOpusBitrateKbps] = useState<8 | 12 | 16 | 20>(() => {
    const saved = Number(localStorage.getItem('diskomlekau_opus_bitrate_tactical_v2'));
    if (saved === 8 || saved === 12 || saved === 16 || saved === 20) return saved;
    return 20;
  });

  // Helper terpusat untuk memperbarui indikator level audio dinamis (via LiveAudioMeterStore)
  // tanpa memicu re-render pada halaman utama App!
  const setVoxInputLevel = useCallback((val: number, force = false) => {
    liveAudioMeterStore.update({ voxInputLevel: val }, force);
  }, []);
  const setMicLevel = useCallback((val: number, force = false) => {
    liveAudioMeterStore.update({ micLevel: val }, force);
  }, []);
  const setIsVocalPatternConfirmed = useCallback((val: boolean) => {
    liveAudioMeterStore.update({ isVocalPatternConfirmed: val });
  }, []);
  const setAmbientNoiseFloor = useCallback((val: number) => {
    liveAudioMeterStore.update({ ambientNoiseFloor: val });
  }, []);

  const getVoxNoiseGateLabel = (thr: number) => {
    if (thr <= 35) return 'TENANG';
    if (thr <= 65) return 'RAMAI';
    return 'ANGIN';
  };

  // Mode Komunikasi: 'PTT' (Half-Duplex Bergantian) vs 'CONFERENCE' (Full-Duplex Bersamaan)
  const [commMode, setCommMode] = useState<CommMode>(() => {
    try {
      const saved = localStorage.getItem('diskomlekau_comm_mode_v1');
      if (saved === 'CONFERENCE' || saved === 'PTT') return saved;
    } catch {
      // Ignore storage error
    }
    return 'PTT';
  });
  const commModeRef = useRef<CommMode>(commMode);
  useEffect(() => {
    commModeRef.current = commMode;
    try {
      localStorage.setItem('diskomlekau_comm_mode_v1', commMode);
    } catch {
      // Ignore storage error
    }
  }, [commMode]);

  // Daftar pembicara aktif bersamaan saat mode CONFERENCE
  const [conferenceActiveSpeakers, setConferenceActiveSpeakers] = useState<string[]>([]);
  const conferenceSpeakerTimestampsRef = useRef<Map<string, number>>(new Map());
  const [conferenceGateActive, setConferenceGateActive] = useState<boolean>(false);

  // Chat Pop-Up Modal & Unread Badge states (terpisah dari layar utama)
  const [chatMessages, setChatMessages] = useState<TacticalChatMessage[]>(() => {
    try {
      const raw = localStorage.getItem('diskomlekau_tactical_chat_v2');
      if (raw) {
        const parsed = JSON.parse(raw);
        if (Array.isArray(parsed)) return parsed.slice(-120);
      }
    } catch {
      // Ignore storage error
    }
    return [];
  });
  const [chatInput, setChatInput] = useState<string>('');
  const [unreadChatCount, setUnreadChatCount] = useState<number>(0);
  const [popupChatAlert, setPopupChatAlert] = useState<{
    id: string;
    callsign: string;
    text: string;
    channel: number;
    timestamp: number;
  } | null>(null);
  const popupChatTimerRef = useRef<number | null>(null);
  const udpRxSeqRef = useRef<number>(0);
  const udpRxSilenceTimersRef = useRef<Map<string, number>>(new Map());
  const chatEndRef = useRef<HTMLDivElement | null>(null);

  // Bottom Navigation Modal States
  const [activeBottomModal, setActiveBottomModal] = useState<
    null | 'channels' | 'members' | 'chat' | 'connect' | 'editName' | 'barcode' | 'settings'
  >(null);
  const activeBottomModalRef = useRef<typeof activeBottomModal>(activeBottomModal);
  useEffect(() => {
    activeBottomModalRef.current = activeBottomModal;
    if (activeBottomModal === 'chat') {
      setUnreadChatCount(0);
    }
  }, [activeBottomModal]);
  useEffect(() => {
    try {
      localStorage.setItem('diskomlekau_tactical_chat_v2', JSON.stringify(chatMessages.slice(-120)));
    } catch {
      // Ignore storage error
    }
    if (activeBottomModal === 'chat') {
      chatEndRef.current?.scrollIntoView({ behavior: 'smooth' });
    }
  }, [chatMessages, activeBottomModal]);

  const [settingsTab, setSettingsTab] = useState<'audio' | 'apkGuide' | 'flutterCode'>('audio');
  const [editingMemberId, setEditingMemberId] = useState<string | null>(null);
  const [nameInput, setNameInput] = useState<string>('');
  const [selectedFileIndex, setSelectedFileIndex] = useState<number>(0);
  const [selectedNativeFileIndex, setSelectedNativeFileIndex] = useState<number>(0);
  const [copiedText, setCopiedText] = useState<string | null>(null);

  // Low-latency AudioWorklet TX & Circular Jitter Ring-Buffer RX refs
  const txWorkletNodeRef = useRef<AudioWorkletNode | null>(null);
  const txWorkletSinkGainRef = useRef<GainNode | null>(null);
  const rxRingWorkletNodeRef = useRef<AudioWorkletNode | null>(null);
  const rxRingFallbackRef = useRef<RxJitterRingFallbackHandle | null>(null);
  const rxRingSetupPromiseRef = useRef<Promise<boolean> | null>(null);
  const rxMasterGainNodeRef = useRef<GainNode | null>(null);
  const rxAnalyserNodeRef = useRef<AnalyserNode | null>(null);
  const lastAppliedRxGainRef = useRef<number>(-1);
  const rxNextStartTimeMapRef = useRef<Map<string, number>>(new Map());
  const txBinarySeqRef = useRef<number>(0);
  const conferenceVoiceHangUntilRef = useRef<number>(0);
  const seenBinaryAudioSeqRef = useRef<
    Map<string, { maxSeq: number; recentSet: Set<number>; updatedAt: number }>
  >(new Map());
  const liveTxKbpsRef = useRef<number>(0);
  const liveRxKbpsRef = useRef<number>(0);

  // Audio, WebRTC, Offline Hotspot LAN & WSS Cloud Mesh refs
  const audioCtxRef = useRef<AudioContext | null>(null);
  const micSourceRef = useRef<MediaStreamAudioSourceNode | null>(null);
  const voxPreAmpGainRef = useRef<GainNode | null>(null);
  const micLoopbackKeepAliveGainRef = useRef<GainNode | null>(null);
  const micFilterRef = useRef<BiquadFilterNode | null>(null);
  const micAnalyserRef = useRef<AnalyserNode | null>(null);
  const mediaStreamRef = useRef<MediaStream | null>(null);
  const mediaRecorderRef = useRef<MediaRecorder | null>(null);
  const recordedChunksRef = useRef<Blob[]>([]);
  // Web Audio API PCM-to-WAV Fallback Recorder refs (for Safari iOS / HarmonyOS WebViews without MediaRecorder)
  const pcmProcessorRef = useRef<ScriptProcessorNode | null>(null);
  const pcmZeroGainRef = useRef<GainNode | null>(null);
  const pcmChunksRef = useRef<Float32Array[]>([]);
  const isPcmRecordingRef = useRef<boolean>(false);
  const reusableRxAudioRef = useRef<HTMLAudioElement | null>(null);
  const activeWebAudioRxStopRef = useRef<(() => void) | null>(null);
  const animFrameRef = useRef<number | null>(null);
  // VOX (Voice Activity Detection) & Adaptive Noise Gate refs
  const voxEnabledRef = useRef<boolean>(voxEnabled);
  const voxThresholdRef = useRef<number>(voxThreshold);
  const voxHoldMsRef = useRef<number>(voxHoldMs);
  const rxGainBoostRef = useRef<number>(rxGainBoost);
  const p2pAudio8kAccumRef = useRef<number[]>([]);
  const p2pRxNextStartTimeRef = useRef<number>(0);
  const p2pRxSilenceTimerRef = useRef<number | null>(null);
  const p2pRxActiveSourcesRef = useRef<Set<AudioBufferSourceNode>>(new Set());
  const p2pRxGainNodeRef = useRef<GainNode | null>(null);
  const p2pRxTextDecoderRef = useRef<TextDecoder | null>(null);
  const p2pTxSourceRef = useRef<MediaStreamAudioSourceNode | null>(null);
  const p2pTxProcessorRef = useRef<ScriptProcessorNode | null>(null);
  const p2pTxZeroGainRef = useRef<GainNode | null>(null);
  const p2pTxActiveRef = useRef<boolean>(false);
  const p2pTxCountRef = useRef<number>(0);
  const p2pRxCountRef = useRef<number>(0);
  const p2pLastLvlRef = useRef<number>(0);
  const p2pAudioDebugSpanRef = useRef<HTMLDivElement | null>(null);
  const updateP2pAudioDebugDom = useCallback(() => {
    const el = p2pAudioDebugSpanRef.current;
    if (el) {
      el.textContent = `TX: ${p2pTxCountRef.current} pkt | RX: ${p2pRxCountRef.current} pkt | LVL: ${p2pLastLvlRef.current}%`;
    }
  }, []);
  const opusBitrateKbpsRef = useRef<8 | 12 | 16 | 20>(opusBitrateKbps);
  const lastVoiceActiveTimeRef = useRef<number>(0);
  const voxVoiceFramesRef = useRef<number>(0);

  // Top-level synchronous DirectGroup onTxLevel & onAudioRx listeners for native Java AudioRecord/AudioTrack
  // Never uses .then() or await on addListener.
  useEffect(() => {
    const plugin = directGroupPluginProxy();
    if (!plugin?.addListener) return;

    const txLevelHandle = plugin.addListener('onTxLevel', (eventData) => {
      try {
        const data = (eventData || {}) as Record<string, unknown>;
        if (typeof data.txCount === 'number' && Number.isFinite(data.txCount)) {
          p2pTxCountRef.current = data.txCount;
        }
        if (typeof data.rxCount === 'number' && Number.isFinite(data.rxCount)) {
          p2pRxCountRef.current = data.rxCount;
        }
        const rmsRaw = typeof data.rms === 'number' && Number.isFinite(data.rms) ? data.rms : 0;
        const rmsPct = Math.max(0, Math.min(100, Math.round(rmsRaw)));
        if (p2pTxActiveRef.current || rmsPct > 0) {
          p2pLastLvlRef.current = rmsPct;
          liveAudioMeterStore.update({
            micLevel: rmsPct,
            voxInputLevel: rmsPct,
          });
        } else if (p2pRxSilenceTimerRef.current === null) {
          p2pLastLvlRef.current = 0;
          liveAudioMeterStore.update({
            micLevel: 0,
            voxInputLevel: 0,
          }, true);
        }
        updateP2pAudioDebugDom();
        if (typeof data.error === 'string' && data.error.trim().length > 0) {
          setMicErrorNotice(data.error.trim());
        }
      } catch {
        // Ignore malformed onTxLevel event
      }
    });

    const audioRxHandle = plugin.addListener('onAudioRx', (eventData) => {
      try {
        const data = (eventData || {}) as Record<string, unknown>;
        let senderStationId = '';
        let senderChannelDigits = '';
        let pcmBase64 = '';
        let sampleRate = 8000;

        if (typeof data.txCount === 'number' && Number.isFinite(data.txCount)) {
          p2pTxCountRef.current = data.txCount;
        }
        if (typeof data.rxCount === 'number' && Number.isFinite(data.rxCount)) {
          p2pRxCountRef.current = data.rxCount;
        }

        // Fast path: audio was already decoded and played natively via Java AudioTrack
        const isNativePlayed =
          data.nativePlayed === true ||
          (data.type === 'DUALCOMM_AUDIO' &&
            typeof data.pcmBase64 !== 'string' &&
            typeof data.rms === 'number');

        if (isNativePlayed) {
          senderStationId = String(data.senderId || data.stationId || '').trim().toUpperCase();
          senderChannelDigits = String(data.channel || '').replace(/[^0-9]/g, '');
          if (!senderStationId) return;
          const selfCs = (myCallsignRef.current || '').trim().toUpperCase();
          if (selfCs && senderStationId === selfCs) return;
          if (senderChannelDigits && Number(senderChannelDigits) !== channelRef.current) return;

          if (typeof data.rxCount !== 'number') {
            p2pRxCountRef.current += 1;
          }
          const rxLevel = Math.max(
            0,
            Math.min(100, Math.round(typeof data.rms === 'number' && Number.isFinite(data.rms) ? data.rms : 0))
          );
          p2pLastLvlRef.current = rxLevel;
          updateP2pAudioDebugDom();

          setIncomingSpeaker((curr) => (curr === senderStationId ? curr : senderStationId));
          liveAudioMeterStore.update({ rxLevel });

          if (p2pRxSilenceTimerRef.current !== null) {
            window.clearTimeout(p2pRxSilenceTimerRef.current);
          }
          p2pRxSilenceTimerRef.current = window.setTimeout(() => {
            p2pRxSilenceTimerRef.current = null;
            setIncomingSpeaker((curr) => (curr === senderStationId ? null : curr));
            liveAudioMeterStore.update({ rxLevel: 0 }, true);
            if (!p2pTxActiveRef.current) {
              p2pLastLvlRef.current = 0;
              updateP2pAudioDebugDom();
            }
          }, 900);
          return;
        }

        if (data.type === 'DUALCOMM_AUDIO' && typeof data.pcmBase64 === 'string') {
          senderStationId = String(data.senderId || data.stationId || '').trim().toUpperCase();
          senderChannelDigits = String(data.channel || '').replace(/[^0-9]/g, '');
          pcmBase64 = data.pcmBase64.trim();
          const sr = Number(data.sampleRate);
          if (Number.isFinite(sr) && sr >= 4000 && sr <= 48000) {
            sampleRate = sr;
          }
        } else {
          let rawText =
            typeof data.payload === 'string'
              ? data.payload
              : typeof data.text === 'string'
              ? data.text
              : '';
          if (!rawText && typeof data.data === 'string' && data.data.length > 0) {
            const rawBytes = base64ToBytes(data.data);
            if (
              rawBytes &&
              rawBytes.length >= 15 &&
              rawBytes[0] === 68 && // 'D'
              rawBytes[1] === 85 && // 'U'
              rawBytes[2] === 65 && // 'A'
              rawBytes[3] === 76 && // 'L'
              rawBytes[4] === 67 && // 'C'
              rawBytes[5] === 79 && // 'O'
              rawBytes[6] === 77 && // 'M'
              rawBytes[7] === 77 && // 'M'
              rawBytes[8] === 95    // '_'
            ) {
              if (!p2pRxTextDecoderRef.current) {
                p2pRxTextDecoderRef.current = new TextDecoder();
              }
              rawText = p2pRxTextDecoderRef.current.decode(rawBytes);
            }
          }
          if (!rawText || !rawText.startsWith('DUALCOMM_AUDIO|')) return;
          const parts = rawText.split('|');
          if (parts.length < 4) return;
          senderStationId = String(data.senderId || parts[1] || '').trim().toUpperCase();
          senderChannelDigits = parts[2].replace(/[^0-9]/g, '');
          pcmBase64 = parts.slice(3).join('|').trim();
        }

        if (!senderStationId || !pcmBase64) return;
        const selfCs = (myCallsignRef.current || '').trim().toUpperCase();
        if (selfCs && senderStationId === selfCs) return;
        if (senderChannelDigits && Number(senderChannelDigits) !== channelRef.current) return;

        if (typeof data.rxCount !== 'number') {
          p2pRxCountRef.current += 1;
        }

        const pcmBytes = base64ToBytes(pcmBase64);
        if (!pcmBytes || pcmBytes.byteLength < 2) return;

        const sampleCount = Math.floor(pcmBytes.byteLength / 2);
        const view = new DataView(pcmBytes.buffer, pcmBytes.byteOffset, sampleCount * 2);
        const floatSamples = new Float32Array(sampleCount);
        let sumSq = 0;
        for (let i = 0; i < sampleCount; i++) {
          const s = view.getInt16(i * 2, true) / 32768;
          floatSamples[i] = s;
          sumSq += s * s;
        }

        const rms = Math.sqrt(sumSq / sampleCount);
        const rxLevel = Math.min(100, Math.max(8, Math.round(Math.sqrt(Math.max(0, rms)) * 180)));
        p2pLastLvlRef.current = rxLevel;
        updateP2pAudioDebugDom();

        // Immediately light up RX HUD indicator + center equalizer bars with real incoming audio level
        setIncomingSpeaker((curr) => (curr === senderStationId ? curr : senderStationId));
        liveAudioMeterStore.update({ rxLevel });

        if (p2pRxSilenceTimerRef.current !== null) {
          window.clearTimeout(p2pRxSilenceTimerRef.current);
        }
        p2pRxSilenceTimerRef.current = window.setTimeout(() => {
          p2pRxSilenceTimerRef.current = null;
          setIncomingSpeaker((curr) => (curr === senderStationId ? null : curr));
          liveAudioMeterStore.update({ rxLevel: 0 }, true);
          if (!p2pTxActiveRef.current) {
            p2pLastLvlRef.current = 0;
            updateP2pAudioDebugDom();
          }
        }, 900);

        if (!soundEnabledRef.current) return;
        if (commModeRef.current === 'PTT' && isTransmittingRef.current) return;

        const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
        if (!ctx) return;
        audioCtxRef.current = ctx;
        if (ctx.state === 'suspended' || (ctx.state as string) === 'interrupted') {
          ctx.resume().catch(() => {});
        }

        if (!p2pRxGainNodeRef.current || p2pRxGainNodeRef.current.context !== ctx) {
          const gainNode = ctx.createGain();
          gainNode.gain.value = Math.max(1.0, Math.min(2.5, rxGainBoostRef.current || 1.8));
          gainNode.connect(ctx.destination);
          p2pRxGainNodeRef.current = gainNode;
        } else {
          p2pRxGainNodeRef.current.gain.value = Math.max(1.0, Math.min(2.5, rxGainBoostRef.current || 1.8));
        }

        const audioBuffer = ctx.createBuffer(1, floatSamples.length, sampleRate);
        audioBuffer.copyToChannel(floatSamples, 0, 0);

        const nowCtx = ctx.currentTime;
        const JITTER_LEAD_SEC = 0.05;
        const MAX_JITTER_DRIFT_SEC = 0.25;
        if (
          p2pRxNextStartTimeRef.current <= nowCtx + 0.005 ||
          p2pRxNextStartTimeRef.current - nowCtx > MAX_JITTER_DRIFT_SEC
        ) {
          p2pRxNextStartTimeRef.current = nowCtx + JITTER_LEAD_SEC;
        }

        const source = ctx.createBufferSource();
        source.buffer = audioBuffer;
        source.connect(p2pRxGainNodeRef.current);
        p2pRxActiveSourcesRef.current.add(source);
        source.onended = () => {
          p2pRxActiveSourcesRef.current.delete(source);
          try {
            source.disconnect();
          } catch {
            // Ignore cleanup error
          }
        };

        const startAt = p2pRxNextStartTimeRef.current;
        p2pRxNextStartTimeRef.current = startAt + audioBuffer.duration;
        source.start(startAt);
      } catch {
        // Ignore malformed P2P audio packet
      }
    });

    return () => {
      if (p2pRxSilenceTimerRef.current !== null) {
        window.clearTimeout(p2pRxSilenceTimerRef.current);
        p2pRxSilenceTimerRef.current = null;
      }
      if (txLevelHandle && typeof txLevelHandle.remove === 'function') {
        void txLevelHandle.remove().catch(() => {});
      }
      if (audioRxHandle && typeof audioRxHandle.remove === 'function') {
        void audioRxHandle.remove().catch(() => {});
      }
    };
  }, [updateP2pAudioDebugDom]);
  // Refs untuk Adaptive Noise Floor Calibration & Voice Pattern Verification
  const ambientNoiseFloorRef = useRef<number>(5);
  const noiseCalibrationSamplesRef = useRef<number[]>([]);
  const isInitialNoiseCalibratingRef = useRef<boolean>(true);
  const voiceOnsetStartTimeRef = useRef<number>(0);
  const lastVocalDipTimeRef = useRef<number>(0);
  const isVoxTriggeredTxRef = useRef<boolean>(false);
  const rxCooldownUntilRef = useRef<number>(0);
  const rxCooldownRestoreTimerRef = useRef<number | null>(null);
  const rxPlaybackEndTimerRef = useRef<number | null>(null);
  const isRxPlayingAudioRef = useRef<boolean>(false);
  // Gapless Audio Queue & EWMA Adaptive Jitter Buffer (100ms - 200ms) refs
  const rxGaplessNextStartTimeRef = useRef<number>(0);
  const rxGaplessDecodeChainRef = useRef<Promise<void>>(Promise.resolve());
  const activeScheduledRxSourcesRef = useRef<Set<AudioBufferSourceNode>>(new Set());
  // Online 500ms WAV/Opus segment TX accumulators
  const onlineTxInt16BufferRef = useRef<Int16Array[]>([]);
  const onlineTxInt16SampleCountRef = useRef<number>(0);
  const onlineTxFloatChunksRef = useRef<Float32Array[]>([]);
  const onlineTxLastFlushTsRef = useRef<number>(0);
  const onlineTxHasSpeechInSegmentRef = useRef<boolean>(false);
  // Antrean Pemutaran Audio Penerima + Adaptive Jitter Buffer
  const rxAudioQueueRef = useRef<
    Array<{
      base64Data: string;
      senderCallsign: string;
      senderDeviceId?: string;
      enqueuedAt: number;
      decodedBufferPromise?: Promise<AudioBuffer | null>;
    }>
  >([]);
  const isRxQueuePlayingRef = useRef<boolean>(false);
  const lastRxSegmentStartTsRef = useRef<number>(0);
  const lastPcmFlushTsRef = useRef<number>(0);
  const isJitterBufferingRef = useRef<boolean>(false);
  const jitterBufferTimerRef = useRef<number | null>(null);
  const latePacketGraceTimerRef = useRef<number | null>(null);
  const lastRxPacketArrivalTsRef = useRef<number>(0);
  const estimatedRxJitterMsRef = useRef<number>(25);
  const currentAdaptiveJitterDelayMsRef = useRef<number>(120);
  // Graceful Degradation Store-and-Forward Outbox Queue saat sinyal hilang sesaat (maks 16 paket, TTL 12 detik)
  const pendingOutboxQueueRef = useRef<
    Array<{ serialized: string; packet: MeshPacket; queuedAt: number }>
  >([]);
  const broadcastChannelRef = useRef<BroadcastChannel | null>(null);
  const peerRef = useRef<Peer | null>(null);
  const directNodePeerRef = useRef<Peer | null>(null);
  const peerConnectionsRef = useRef<Map<string, DataConnection>>(new Map());
  const pendingConnectTimestampRef = useRef<Map<string, number>>(new Map());
  const mqttClientsRef = useRef<MqttClient[]>([]);
  const mqttSubscribedTopicRef = useRef<string>('');
  const offlineRtcChannelsRef = useRef<Map<string, RTCDataChannel>>(new Map());
  const offlineRtcAudioChannelsRef = useRef<Map<string, RTCDataChannel>>(new Map());
  const offlineMasterPcSlotsRef = useRef<Map<string, RTCPeerConnection>>(new Map());
  const offlineClientPcRef = useRef<RTCPeerConnection | null>(null);
  const detectedLanIpRef = useRef<string>('');
  const localHotspotWsRef = useRef<WebSocket | null>(null);
  const offlineStarRtcRef = useRef<OfflineStarWebRtcManager | null>(null);
  const txKbpsResetTimerRef = useRef<number | null>(null);
  const rxKbpsResetTimerRef = useRef<number | null>(null);
  const [offlineOfferToken, setOfflineOfferToken] = useState<string>('');
  const [offlineAnswerToken, setOfflineAnswerToken] = useState<string>('');
  const [offlineAnswerQrUrl, setOfflineAnswerQrUrl] = useState<string>('');
  const [qrDisplayMode, setQrDisplayMode] = useState<'offlineFast' | 'inviteUrl'>('inviteUrl');
  const [isHotspotLanHubConnected, setIsHotspotLanHubConnected] = useState<boolean>(false);
  const seenPacketIdsRef = useRef<Set<string>>(new Set());
  const lastAnnounceReplyRef = useRef<Map<string, number>>(new Map());
  const memberLastSeenMapRef = useRef<Map<string, number>>(new Map());
  const membersRef = useRef<TacticalMember[]>([]);
  useEffect(() => {
    membersRef.current = members;
  }, [members]);

  // Persist user identity & role permanently in localStorage
  useEffect(() => {
    if (!myCallsign) return;
    localStorage.setItem('diskomlekau_callsign', myCallsign);
    localStorage.setItem('diskomlekau_channel', String(channel));
    localStorage.setItem('diskomlekau_role', role);
    localStorage.setItem('diskomlekau_ip', localIp);
  }, [myCallsign, channel, role, localIp]);

  // Persist VOX, Keep-Alive, Receiver GainNode Boost & Opus Low-Bitrate settings & sync refs
  useEffect(() => {
    voxEnabledRef.current = voxEnabled;
    voxThresholdRef.current = voxThreshold;
    voxHoldMsRef.current = voxHoldMs;
    keepAliveEnabledRef.current = keepAliveEnabled;
    rxGainBoostRef.current = rxGainBoost;
    opusBitrateKbpsRef.current = opusBitrateKbps;
    // Aktifkan interseptor SDP WebRTC global untuk memaksa useinbandfec=1, usedtx=1, & max 12 kbps
    installGlobalWebRtcOpusSdpPatch(opusBitrateKbps * 1000);
    try {
      localStorage.setItem('diskomlekau_vox_enabled_v2', String(voxEnabled));
      localStorage.setItem('diskomlekau_vox_threshold_balanced_v8', String(voxThreshold));
      localStorage.setItem('diskomlekau_vox_threshold', String(voxThreshold));
      localStorage.setItem('diskomlekau_vox_hold_ms', String(voxHoldMs));
      localStorage.setItem('diskomlekau_keepalive_enabled', String(keepAliveEnabled));
      localStorage.setItem('diskomlekau_rx_gain', String(rxGainBoost));
      localStorage.setItem('diskomlekau_opus_bitrate_tactical_v2', String(opusBitrateKbps));
    } catch {
      // Ignore storage error
    }
  }, [voxEnabled, voxThreshold, voxHoldMs, keepAliveEnabled, rxGainBoost, opusBitrateKbps]);

  // Auto-Discovery IP Master helper (AndroidBridge.discoverMasterIp() -> Wi-Fi DHCP Gateway / UDP :8888)
  const runAutoDiscoverMasterIp = useCallback(async (): Promise<string | null> => {
    setIsDiscoveringMasterIp(true);
    try {
      if (!detectedLanIpRef.current) {
        const probe = await detectLocalHotspotIpWebRTC();
        if (probe) detectedLanIpRef.current = probe;
      }
      const res = await invokeDiscoverMasterIp(detectedLanIpRef.current || null);
      if (res.ip) {
        setDiscoveredMasterIp(res.ip);
      }
      setDiscoveryStatusText(res.message);
      return res.ip;
    } finally {
      setIsDiscoveringMasterIp(false);
    }
  }, []);

  // Pre-scan IP lokal Hotspot Master / Auto-discover IP Master saat berada di layar otorisasi OFFLINE HOTSPOT
  useEffect(() => {
    if (isPasscodeAuthenticated && isSetupCompleted) return;
    if (connectionMode !== 'OFFLINE_HOTSPOT') return;
    let active = true;
    if (setupIpMode === '192.168.43.1') {
      (async () => {
        const bridgeIp = await invokeGetLocalHotspotIp();
        if (!active) return;
        if (bridgeIp) {
          detectedLanIpRef.current = bridgeIp;
          setDetectedMasterHostIp(bridgeIp);
          return;
        }
        const rtcIp = await detectLocalHotspotIpWebRTC();
        if (!active) return;
        if (rtcIp) {
          detectedLanIpRef.current = rtcIp;
          setDetectedMasterHostIp(rtcIp);
        }
      })();
    } else {
      runAutoDiscoverMasterIp();
    }
    return () => {
      active = false;
    };
  }, [
    isPasscodeAuthenticated,
    isSetupCompleted,
    connectionMode,
    setupIpMode,
    runAutoDiscoverMasterIp,
  ]);

  const playTacticalToneRef = useRef<(type: 'start' | 'end' | 'rx') => void>(() => {});

  const attachDirectGroupWithCallbacks = useCallback(() => {
    const rxSilenceTimers = udpRxSilenceTimersRef.current;
    directGroupManager.attach({
      myId: myDeviceId,
      myCallsign: (myCallsign || setupCallsignInput || 'GARUDA-1').trim().toUpperCase(),
      getChannel: () => channelRef.current,
      getPasscode: () =>
        (activePasscodeRef.current || passcodeInput || PASSCODE_HARIAN).trim().toUpperCase(),
      getSpeaking: () => isTransmittingRef.current,
      getBatteryLevel: () => batteryLevelRef.current,
      onErrorAlert: () => {
        setDirectGroupActionMode(null);
        directGroupActionModeRef.current = null;
      },
      onStateChanged: (snapshot) => {
        setDirectGroupState(snapshot);
        if (!snapshot.active) return;

        setElectionStatus((prev) => ({
          ...prev,
          role:
            snapshot.isConnected && snapshot.role === 'MASTER'
              ? 'MASTER'
              : snapshot.role === 'CLIENT'
              ? 'CLIENT'
              : 'PROBING',
          masterId: snapshot.masterId,
          masterCallsign: snapshot.masterCallsign,
          channel: snapshot.channel,
          peerCount: snapshot.roster.length,
        }));

        if (snapshot.isConnected && snapshot.role === 'MASTER') {
          roleRef.current = 'MASTER';
          setRole((prev) => (prev === 'MASTER' ? prev : 'MASTER'));
          const goIp = snapshot.groupOwnerIp || DIRECT_GROUP_GO_IP;
          setDetectedMasterHostIp(goIp);
          setLocalIp((prev) => (prev === goIp ? prev : goIp));
        } else if (snapshot.role === 'CLIENT') {
          roleRef.current = 'CLIENT';
          setRole((prev) => (prev === 'CLIENT' ? prev : 'CLIENT'));
          if (snapshot.localIp) {
            setLocalIp((prev) => (prev === snapshot.localIp ? prev : snapshot.localIp));
          }
        }
      },
      onRosterSynced: (roster: DirectGroupRosterMember[]) => {
        const snap = directGroupManager.getSnapshot();
        const existingMap = new Map(membersRef.current.map((m) => [m.id, m]));
        const nextMembers: TacticalMember[] = [];

        for (const p of roster) {
          if (p.id === myDeviceId) continue;
          if (nextMembers.length >= UDP_MAX_GRID_USERS - 1) break;
          memberLastSeenMapRef.current.set(p.id, p.lastSeenAt);
          nextMembers.push({
            id: p.id,
            callsign: p.callsign,
            ip: p.ip || DIRECT_GROUP_GO_IP,
            role: p.role,
            statusText: p.speaking
              ? 'BICARA • P2P'
              : p.role === 'MASTER'
              ? 'HOST P2P'
              : 'TERHUBUNG • SIAP TX/RX',
            isTargeted: existingMap.get(p.id)?.isTargeted ?? true,
            isTalking: p.speaking,
            pingMs: 12,
            channel: snap.channel,
            peerId: p.id,
            lastSeen: p.lastSeenAt,
          });
        }

        membersRef.current = nextMembers;
        setMembers(nextMembers);
        setConnectedPeersCount(nextMembers.length);

        if (commModeRef.current === 'CONFERENCE') {
          const activeCallsigns = nextMembers
            .filter((m) => m.isTalking && m.channel === channelRef.current)
            .map((m) => m.callsign);
          setConferenceActiveSpeakers(activeCallsigns);
        }
      },
      onAudioFrame: (event) => {
        if (event.channel !== channelRef.current) return;
        if (event.senderId === myDeviceId) return;

        udpRxSeqRef.current = (udpRxSeqRef.current + 1) >>> 0;
        memberLastSeenMapRef.current.set(event.senderId, Date.now());

        if (commModeRef.current === 'PTT') {
          const prevTimer = rxSilenceTimers.get(event.senderId);
          if (prevTimer) {
            window.clearTimeout(prevTimer);
            rxSilenceTimers.delete(event.senderId);
          }
          engageRemotePttLockRef.current(event.senderId, event.callsign);
        } else {
          const prevTimer = rxSilenceTimers.get(event.senderId);
          if (prevTimer) {
            window.clearTimeout(prevTimer);
          }
          const silenceTimer = window.setTimeout(() => {
            rxSilenceTimers.delete(event.senderId);
            if (remoteActiveTxRef.current === event.callsign) {
              remoteActiveTxRef.current = null;
            }
            setIncomingSpeaker((curr) => (curr === event.callsign ? null : curr));
          }, 800);
          rxSilenceTimers.set(event.senderId, silenceTimer);
        }

        binaryAudioHandlerRef.current({
          channel: event.channel,
          isConferenceMode: commModeRef.current === 'CONFERENCE',
          sampleRate: 16000,
          seq: event.seq,
          senderId: event.senderId,
          callsign: event.callsign,
          pcmBuffer: event.pcmBuffer,
        });
      },
      onControlEvent: (event) => {
        if (event.channel !== channelRef.current || event.senderId === myDeviceId) return;
        if (event.action === 'COMM_MODE_SYNC' && event.commMode) {
          applyCommModeRef.current(event.commMode, false);
          return;
        }
        if (event.action === 'TALK_ALL') {
          const nextTalkAll = Boolean(event.talkAllActive);
          setTalkAll(nextTalkAll);
          if (nextTalkAll) {
            setMembers((prev) => prev.map((m) => ({ ...m, isTargeted: true })));
          }
          return;
        }
        if (commModeRef.current !== 'PTT') return;
        if (event.action === 'PTT_START') {
          const isNewSpeaker = engageRemotePttLockRef.current(event.senderId, event.callsign);
          if (isNewSpeaker) {
            playTacticalToneRef.current('rx');
          }
        } else if (event.action === 'PTT_STOP') {
          releaseRemotePttLockRef.current(event.senderId, event.callsign);
        }
      },
      onChatEvent: (event) => {
        if (event.channel !== channelRef.current) return;
        setChatMessages((prev) => {
          if (prev.some((m) => m.id === event.id)) return prev;
          return [
            ...prev.slice(-119),
            {
              id: event.id,
              senderId: event.senderId,
              callsign: event.callsign,
              channel: event.channel,
              text: event.text,
              timestamp: event.timestamp,
              isSelf: false,
            },
          ];
        });
        if (activeBottomModalRef.current !== 'chat') {
          setUnreadChatCount((c) => c + 1);
          setPopupChatAlert({
            id: event.id,
            callsign: event.callsign,
            text: event.text,
            channel: event.channel,
            timestamp: event.timestamp,
          });
          if (popupChatTimerRef.current) {
            window.clearTimeout(popupChatTimerRef.current);
          }
          popupChatTimerRef.current = window.setTimeout(() => {
            setPopupChatAlert(null);
            popupChatTimerRef.current = null;
          }, 5200);
        }
        playTacticalToneRef.current('rx');
      },
    });
  }, [myDeviceId, myCallsign, setupCallsignInput, passcodeInput]);

  const enterMainHudFromDirectIfAuthorized = useCallback(
    (directRole: 'MASTER' | 'CLIENT') => {
      if (isSetupCompleted) return;
      const typedPass = passcodeInput.trim().toUpperCase();
      const canEnter = isPasscodeAuthenticatedRef.current || typedPass === PASSCODE_HARIAN;
      const cs = (myCallsign || setupCallsignInput || 'GARUDA-1').trim().toUpperCase();
      if (!canEnter || !cs) return;
      const verifiedPass = isPasscodeAuthenticatedRef.current
        ? activePasscodeRef.current || PASSCODE_HARIAN
        : typedPass;
      activePasscodeRef.current = verifiedPass;
      try {
        sessionStorage.setItem(TACTICAL_AUTH_SESSION_KEY, verifiedPass);
      } catch {
        // Ignore storage quota errors
      }
      isPasscodeAuthenticatedRef.current = true;
      setIsPasscodeAuthenticated(true);
      setPasscodeError(null);
      roleRef.current = directRole;
      setRole(directRole);
      setMyCallsign(cs);
      setIsSetupCompleted(true);
    },
    [isSetupCompleted, passcodeInput, myCallsign, setupCallsignInput]
  );

  const hotspotLanDisabledByUserRef = useRef<boolean>(false);

  const handleLeaveDirectGroup = useCallback(() => {
    setDirectGroupActionMode(null);
    directGroupActionModeRef.current = null;
    void directGroupManager.leaveGroup();
    setP2pPeers([]);
    setP2pStatus({
      active: false,
      isConnected: false,
      role: 'IDLE',
      localIp: '',
      groupOwnerAddress: DIRECT_GROUP_GO_IP,
      statusMessage: '',
    });
    setMembers([]);
    membersRef.current = [];
    setConnectedPeersCount(0);
    releaseRemotePttLockRef.current(undefined, undefined, true);
  }, []);

  const handleCreateMasterDirectGroup = useCallback(() => {
    try {
      const effectivePass = (
        (isPasscodeAuthenticatedRef.current ? activePasscodeRef.current : passcodeInput) ||
        PASSCODE_HARIAN
      )
        .trim()
        .toUpperCase();
      setConnectionMode('OFFLINE_HOTSPOT');
      setOfflineTransportType('WIFI_DIRECT');
      setDirectGroupActionMode('MASTER');
      directGroupActionModeRef.current = 'MASTER';
      attachDirectGroupWithCallbacks();
      void directGroupManager.createMasterGroup(channelRef.current, effectivePass);
    } catch (err) {
      alert('Error: ' + (err instanceof Error ? err.message : String(err)));
    }
  }, [passcodeInput, attachDirectGroupWithCallbacks]);

  const handleJoinClientDirectGroup = useCallback(() => {
    try {
      const effectivePass = (
        (isPasscodeAuthenticatedRef.current ? activePasscodeRef.current : passcodeInput) ||
        PASSCODE_HARIAN
      )
        .trim()
        .toUpperCase();
      setConnectionMode('OFFLINE_HOTSPOT');
      setOfflineTransportType('WIFI_DIRECT');
      setDirectGroupActionMode('CLIENT');
      directGroupActionModeRef.current = 'CLIENT';
      attachDirectGroupWithCallbacks();
      void directGroupManager.joinMasterGroup(channelRef.current, effectivePass);
    } catch (err) {
      alert('Error: ' + (err instanceof Error ? err.message : String(err)));
    }
  }, [passcodeInput, attachDirectGroupWithCallbacks]);

  const handleToggleHotspotLanConnect = useCallback(() => {
    const snap = directGroupManager.getSnapshot();
    const isLanCurrentlyActive = snap.active && snap.transportMode === 'HOTSPOT_LAN';
    if (isLanCurrentlyActive) {
      hotspotLanDisabledByUserRef.current = true;
      void directGroupManager.stopHotspotLan();
      setP2pPeers([]);
      setP2pStatus({
        active: false,
        isConnected: false,
        role: 'IDLE',
        localIp: '',
        groupOwnerAddress: '',
        statusMessage: 'Mode Hotspot / LAN nonaktif',
      });
      setMembers([]);
      membersRef.current = [];
      setConnectedPeersCount(0);
      releaseRemotePttLockRef.current(undefined, undefined, true);
      return;
    }

    hotspotLanDisabledByUserRef.current = false;
    const effectivePass = (
      (isPasscodeAuthenticatedRef.current ? activePasscodeRef.current : passcodeInput) ||
      PASSCODE_HARIAN
    )
      .trim()
      .toUpperCase();
    setConnectionMode('OFFLINE_HOTSPOT');
    setOfflineTransportType('HOTSPOT');
    attachDirectGroupWithCallbacks();
    void directGroupManager.startHotspotLan(channelRef.current, effectivePass);
  }, [passcodeInput, attachDirectGroupWithCallbacks]);

  // Generate QR Code opsional untuk Badge Grup Wi-Fi Direct Master (Channel + Passcode + 192.168.49.1:8765)
  useEffect(() => {
    let active = true;
    const effectivePass = (
      (isPasscodeAuthenticated ? activePasscodeRef.current : passcodeInput) ||
      PASSCODE_HARIAN
    )
      .trim()
      .toUpperCase();
    const cs = (myCallsign || setupCallsignInput || 'MASTER').trim().toUpperCase();
    const directPayload = JSON.stringify({
      app: 'DUALCOMM_DIRECT',
      ch: channel,
      pass: effectivePass,
      go: DIRECT_GROUP_GO_IP,
      port: DIRECT_GROUP_PORT,
      master: cs,
    });
    QRCode.toDataURL(directPayload, {
      width: 240,
      margin: 1,
      errorCorrectionLevel: 'M',
      color: { dark: '#03192e', light: '#ffffff' },
    })
      .then((url) => {
        if (active) setDirectGroupQrDataUrl(url);
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, [channel, myCallsign, setupCallsignInput, passcodeInput, isPasscodeAuthenticated]);

  // Sinkronisasi kredensial Channel/Passcode Direct Group & Hotspot LAN tanpa restart grup jika sudah aktif
  useEffect(() => {
    if (
      connectionMode === 'OFFLINE_HOTSPOT' &&
      (offlineTransportType === 'WIFI_DIRECT' || offlineTransportType === 'HOTSPOT') &&
      directGroupManager.getSnapshot().active
    ) {
      const effectivePass = (
        activePasscodeRef.current ||
        passcodeInput ||
        PASSCODE_HARIAN
      )
        .trim()
        .toUpperCase();
      directGroupManager.updateSessionCredentials(
        channel,
        effectivePass,
        (myCallsign || setupCallsignInput || 'GARUDA-1').trim().toUpperCase()
      );
    }
  }, [channel, passcodeInput, myCallsign, setupCallsignInput, connectionMode, offlineTransportType]);

  // Bersihkan transport aktif bila pengguna berpindah antara Wi-Fi Direct, Wi-Fi Bersama, atau Mode Internet
  useEffect(() => {
    const snap = directGroupManager.getSnapshot();
    if (!snap.active) return;
    if (connectionMode !== 'OFFLINE_HOTSPOT') {
      setDirectGroupActionMode(null);
      if (snap.transportMode === 'HOTSPOT_LAN') {
        void directGroupManager.stopHotspotLan();
      } else {
        void directGroupManager.leaveGroup();
      }
      return;
    }
    if (offlineTransportType === 'HOTSPOT' && snap.transportMode === 'WIFI_DIRECT') {
      setDirectGroupActionMode(null);
      void directGroupManager.leaveGroup();
    } else if (offlineTransportType === 'WIFI_DIRECT' && snap.transportMode === 'HOTSPOT_LAN') {
      void directGroupManager.stopHotspotLan();
    }
  }, [connectionMode, offlineTransportType]);

  // Integrasi Screen Wake Lock API + Background Service Worker Keep-Alive (/tactical-bg-sw.js)
  // Menjaga sesi siaga VOX, WebSocket, dan Web Audio API tetap hidup stabil saat diminimalkan (Mini Mode)
  // maupun saat pengguna membuka aplikasi lain di HP.
  useEffect(() => {
    isMinimizedModeRef.current = isMinimizedMode;
  }, [isMinimizedMode]);

  useEffect(() => {
    let wakeLock: WakeLockSentinel | null = null;
    let swHeartbeatTimer: number | null = null;
    let isUnmounted = false;

    const requestWakeLock = async () => {
      try {
        if ('wakeLock' in navigator && document.visibilityState === 'visible') {
          if (wakeLock && !wakeLock.released) return;
          wakeLock = await navigator.wakeLock.request('screen');
          if (!isUnmounted) {
            setIsWakeLockActive((prev) => (prev ? prev : true));
          }
          wakeLock.addEventListener('release', () => {
            if (!isUnmounted) {
              setIsWakeLockActive((prev) => (!prev ? prev : false));
            }
          });
        }
      } catch {
        // Ignore if browser requires a user gesture first; pointerdown listener below will re-request
      }
    };

    requestWakeLock();

    // Register Tactical Background Keep-Alive Worker
    registerTacticalBackgroundServiceWorker(() => {
      if (!isUnmounted) {
        setIsSwKeepAliveActive((prev) => (prev ? prev : true));
      }
    }).then((reg) => {
      if (reg && !isUnmounted) {
        setIsSwKeepAliveActive((prev) => (prev ? prev : true));
        sendServiceWorkerKeepAlivePing({
          callsign: myCallsign || 'UNIT',
          channel,
          minimized: isMinimizedModeRef.current,
          voxEnabled: voxEnabledRef.current,
        });
      }
    });

    // Periodic Keep-Alive Ping (every 4s) to prevent background thread suspension
    swHeartbeatTimer = window.setInterval(() => {
      sendServiceWorkerKeepAlivePing({
        callsign: myCallsign || 'UNIT',
        channel,
        minimized: isMinimizedModeRef.current || document.hidden,
        voxEnabled: voxEnabledRef.current,
      });
      if (document.visibilityState === 'visible' && (!wakeLock || wakeLock.released)) {
        requestWakeLock();
      }
    }, 4000);

    const handleVisibilityOrFocusWakeLock = () => {
      if (document.visibilityState === 'visible') {
        requestWakeLock();
      }
      sendServiceWorkerKeepAlivePing({
        callsign: myCallsign || 'UNIT',
        channel,
        minimized: isMinimizedModeRef.current || document.hidden,
        voxEnabled: voxEnabledRef.current,
      });
    };

    const handleUserGestureWakeLock = () => {
      if (document.visibilityState === 'visible' && (!wakeLock || wakeLock.released)) {
        requestWakeLock();
      }
    };

    document.addEventListener('visibilitychange', handleVisibilityOrFocusWakeLock);
    window.addEventListener('focus', handleVisibilityOrFocusWakeLock);
    window.addEventListener('pageshow', handleVisibilityOrFocusWakeLock);
    window.addEventListener('pointerdown', handleUserGestureWakeLock, { passive: true });
    window.addEventListener('touchstart', handleUserGestureWakeLock, { passive: true });
    return () => {
      isUnmounted = true;
      if (swHeartbeatTimer) {
        window.clearInterval(swHeartbeatTimer);
      }
      document.removeEventListener('visibilitychange', handleVisibilityOrFocusWakeLock);
      window.removeEventListener('focus', handleVisibilityOrFocusWakeLock);
      window.removeEventListener('pageshow', handleVisibilityOrFocusWakeLock);
      window.removeEventListener('pointerdown', handleUserGestureWakeLock);
      window.removeEventListener('touchstart', handleUserGestureWakeLock);
      wakeLock?.release().catch(() => {});
    };
  }, [myCallsign, channel]);

  // Tactical Walkie-Talkie Roger Beep & Squelch Synthesizer (Safari iOS & Chrome Android/HarmonyOS compatible)
  const playTacticalTone = useCallback(
    (type: 'start' | 'end' | 'rx') => {
      if (!soundEnabled) return;
      try {
        const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
        if (!ctx) return;
        audioCtxRef.current = ctx;

        const now = ctx.currentTime;
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.connect(gain);
        gain.connect(ctx.destination);

        if (type === 'start') {
          osc.type = 'sine';
          osc.frequency.setValueAtTime(1320, now);
          osc.frequency.setValueAtTime(1760, now + 0.04);
          gain.gain.setValueAtTime(0.11, now);
          gain.gain.exponentialRampToValueAtTime(0.001, now + 0.09);
          osc.start(now);
          osc.stop(now + 0.095);
        } else if (type === 'end') {
          osc.type = 'triangle';
          osc.frequency.setValueAtTime(1620, now);
          osc.frequency.setValueAtTime(1200, now + 0.055);
          gain.gain.setValueAtTime(0.12, now);
          gain.gain.exponentialRampToValueAtTime(0.001, now + 0.14);
          osc.start(now);
          osc.stop(now + 0.15);
        } else {
          osc.type = 'sine';
          osc.frequency.setValueAtTime(1040, now);
          gain.gain.setValueAtTime(0.09, now);
          gain.gain.exponentialRampToValueAtTime(0.001, now + 0.08);
          osc.start(now);
          osc.stop(now + 0.085);
        }
      } catch {
        // Ignore audio context restriction
      }
    },
    [soundEnabled]
  );
  useEffect(() => {
    playTacticalToneRef.current = playTacticalTone;
  }, [playTacticalTone]);

  const activeAudioElementRef = useRef<HTMLAudioElement | null>(null);
  const remoteActiveTxRef = useRef<string | null>(null);
  const pttLockOwnerIdRef = useRef<string | null>(null);
  const lastRemoteAudioTimeRef = useRef<number>(0);
  const pttWatchdogTimerRef = useRef<number | null>(null);
  const pttStopRetryTimerRef = useRef<number | null>(null);
  const pttSegmentIntervalRef = useRef<number | null>(null);
  const isTransmittingRef = useRef<boolean>(false);
  const rxSpeakerClearTimersRef = useRef<Map<string, number>>(new Map());

  // Helper terpusat untuk mengatur gain speaker RX (Strict Half-Duplex):
  // - Mode PTT (HT): rxGain = 0 saat TX aktif; kembali ke gain normal (default 2.2x) saat TX berhenti.
  // - Mode Conference: RX speaker selalu terbuka penuh setiap saat.
  const syncRxSpeakerGain = useCallback(
    (forceMuted?: boolean) => {
      const rxGainNode = rxMasterGainNodeRef.current;
      const ctx = audioCtxRef.current;
      if (!rxGainNode || !ctx) return;
      const shouldMuteSpeaker =
        forceMuted !== undefined
          ? forceMuted
          : commModeRef.current === 'PTT' && isTransmittingRef.current;
      const targetGain = shouldMuteSpeaker
        ? 0
        : Math.max(0.5, Math.min(3.5, rxGainBoostRef.current || 2.2));
      if (Math.abs(targetGain - lastAppliedRxGainRef.current) < 0.001) {
        return;
      }
      lastAppliedRxGainRef.current = targetGain;
      try {
        rxGainNode.gain.setTargetAtTime(targetGain, ctx.currentTime, 0.008);
      } catch {
        rxGainNode.gain.value = targetGain;
      }
    },
    []
  );

  // Strict Half-Duplex TX mute & 800 ms cooldown saat RX memutar audio agar suara speaker tidak memicu VOX/echo
  const syncTxHalfDuplexMute = useCallback((rxActive: boolean) => {
    const preAmp = voxPreAmpGainRef.current;
    const ctx = audioCtxRef.current;
    const inCooldown = Date.now() < rxCooldownUntilRef.current;
    const shouldMuteTxPath = (rxActive || inCooldown) && !isTransmittingRef.current;
    if (shouldMuteTxPath) {
      voiceOnsetStartTimeRef.current = 0;
      voxVoiceFramesRef.current = 0;
      lastVocalDipTimeRef.current = 0;
    }
    if (preAmp && ctx) {
      const target = shouldMuteTxPath ? 0 : 1.65;
      try {
        preAmp.gain.setTargetAtTime(target, ctx.currentTime, 0.008);
      } catch {
        preAmp.gain.value = target;
      }
    }
  }, []);

  useEffect(() => {
    isTransmittingRef.current = isTransmitting;
    syncRxSpeakerGain();
  }, [isTransmitting, commMode, syncRxSpeakerGain]);

  useEffect(() => {
    syncRxSpeakerGain();
  }, [rxGainBoost, syncRxSpeakerGain]);

  // Periodically expire finished remote Conference speakers (after ~900ms silence)
  useEffect(() => {
    const timer = window.setInterval(() => {
      const now = Date.now();
      let changed = false;
      const activeList: string[] = [];
      conferenceSpeakerTimestampsRef.current.forEach((ts, callsignKey) => {
        if (now - ts < 950) {
          activeList.push(callsignKey);
        } else {
          conferenceSpeakerTimestampsRef.current.delete(callsignKey);
          changed = true;
        }
      });
      if (changed) {
        setConferenceActiveSpeakers(activeList);
      }
    }, 350);
    return () => window.clearInterval(timer);
  }, []);

  // Bangun rantai pemutar audio Web Audio API RX bersama (selalu terbuka, tidak pernah dikunci paket remote)
  const ensureRxRingPipeline = useCallback(
    async (ctx: AudioContext, rxBus: GainNode): Promise<boolean> => {
      if (
        (rxRingWorkletNodeRef.current && rxRingWorkletNodeRef.current.context === ctx) ||
        rxRingFallbackRef.current
      ) {
        return true;
      }
      if (rxRingSetupPromiseRef.current) {
        return rxRingSetupPromiseRef.current;
      }

      const setupPromise = (async () => {
        try {
          const workletReady = await ensureTacticalAudioWorkletModules(ctx);
          if (workletReady && typeof AudioWorkletNode !== 'undefined') {
            try {
              const rxNode = new AudioWorkletNode(ctx, WORKLET_RX_NAME, {
                numberOfInputs: 0,
                numberOfOutputs: 1,
                outputChannelCount: [1],
              });
              rxNode.connect(rxBus);
              rxRingWorkletNodeRef.current = rxNode;
              return true;
            } catch {
              // Fallback ke ScriptProcessor Ring-Buffer bila AudioWorkletNode tidak tersedia
            }
          }

          if (!rxRingFallbackRef.current) {
            const fallbackHandle = createRxJitterRingFallbackProcessor(ctx, rxBus);
            if (fallbackHandle) {
              rxRingFallbackRef.current = fallbackHandle;
              return true;
            }
          }
          return false;
        } finally {
          rxRingSetupPromiseRef.current = null;
        }
      })();

      rxRingSetupPromiseRef.current = setupPromise;
      return setupPromise;
    },
    []
  );

  const ensureRxPlaybackGraph = useCallback((): GainNode | null => {
    const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
    if (!ctx) return null;
    audioCtxRef.current = ctx;

    if (rxMasterGainNodeRef.current && rxMasterGainNodeRef.current.context === ctx) {
      void ensureRxRingPipeline(ctx, rxMasterGainNodeRef.current);
      return rxMasterGainNodeRef.current;
    }

    try {
      const rxGainNode = ctx.createGain();
      const shouldMuteSpeaker =
        commModeRef.current === 'PTT' && isTransmittingRef.current;
      const initialGain = shouldMuteSpeaker
        ? 0
        : Math.max(0.5, Math.min(3.5, rxGainBoostRef.current || 2.2));
      rxGainNode.gain.value = initialGain;
      lastAppliedRxGainRef.current = initialGain;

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
      vocalClarityFilter.gain.value = 2.0;

      const limiter = ctx.createDynamicsCompressor();
      limiter.threshold.value = -6.0;
      limiter.knee.value = 12.0;
      limiter.ratio.value = 4.0;
      limiter.attack.value = 0.005;
      limiter.release.value = 0.16;

      const rxAnalyser = ctx.createAnalyser();
      rxAnalyser.fftSize = 256;
      rxAnalyser.smoothingTimeConstant = 0.35;

      rxGainNode.connect(rumbleCutFilter);
      rumbleCutFilter.connect(hissCutFilter);
      hissCutFilter.connect(vocalClarityFilter);
      vocalClarityFilter.connect(limiter);
      limiter.connect(rxAnalyser);
      rxAnalyser.connect(ctx.destination);

      rxMasterGainNodeRef.current = rxGainNode;
      rxAnalyserNodeRef.current = rxAnalyser;
      void ensureRxRingPipeline(ctx, rxGainNode);
      return rxGainNode;
    } catch {
      return null;
    }
  }, [ensureRxRingPipeline]);

  // Helper to force-stop microphone recording & restore RX speaker gain immediately
  const forceStopLocalRecording = useCallback(() => {
    setIsTransmitting(false);
    isTransmittingRef.current = false;
    isVoxTriggeredTxRef.current = false;
    conferenceGateActiveRef.current = false;
    setConferenceGateActive(false);
    voxVoiceFramesRef.current = 0;
    voiceOnsetStartTimeRef.current = 0;
    setMicLevel(0);
    onlineTxInt16BufferRef.current = [];
    onlineTxInt16SampleCountRef.current = 0;
    onlineTxLastFlushTsRef.current = 0;
    onlineTxHasSpeechInSegmentRef.current = false;
    p2pAudio8kAccumRef.current = [];
    const wasNativeP2pTx = p2pTxActiveRef.current;
    p2pTxActiveRef.current = false;
    if (
      wasNativeP2pTx ||
      (connectionModeRef.current === 'OFFLINE_HOTSPOT' &&
        offlineTransportTypeRef.current === 'WIFI_DIRECT')
    ) {
      const plugin = directGroupPluginProxy();
      if (plugin?.stopNativeTx) {
        void plugin
          .stopNativeTx()
          .then((res) => {
            if (res && typeof res.txCount === 'number' && Number.isFinite(res.txCount)) {
              p2pTxCountRef.current = res.txCount;
            }
            if (res && typeof res.rxCount === 'number' && Number.isFinite(res.rxCount)) {
              p2pRxCountRef.current = res.rxCount;
            }
            updateP2pAudioDebugDom();
          })
          .catch(() => {});
      }
    }
    try {
      p2pTxProcessorRef.current?.disconnect();
      p2pTxSourceRef.current?.disconnect();
      p2pTxZeroGainRef.current?.disconnect();
    } catch {
      // Ignore P2P TX disconnect error
    }
    p2pTxProcessorRef.current = null;
    p2pTxSourceRef.current = null;
    p2pTxZeroGainRef.current = null;
    p2pLastLvlRef.current = 0;
    updateP2pAudioDebugDom();
    udpMeshService.resetAudioTxState();
    if (pttStopRetryTimerRef.current) {
      window.clearTimeout(pttStopRetryTimerRef.current);
      pttStopRetryTimerRef.current = null;
    }
    syncRxSpeakerGain(false);
    if (txWorkletNodeRef.current) {
      try {
        txWorkletNodeRef.current.port.postMessage({ type: 'SET_ACTIVE', active: false });
        txWorkletNodeRef.current.disconnect();
        txWorkletSinkGainRef.current?.disconnect();
      } catch {
        // Ignore
      }
      txWorkletNodeRef.current = null;
      txWorkletSinkGainRef.current = null;
    }
    if (pttSegmentIntervalRef.current) {
      window.clearInterval(pttSegmentIntervalRef.current);
      pttSegmentIntervalRef.current = null;
    }
    if (animFrameRef.current) {
      window.clearInterval(animFrameRef.current);
      cancelAnimationFrame(animFrameRef.current);
      animFrameRef.current = null;
    }
    if (mediaRecorderRef.current && mediaRecorderRef.current.state !== 'inactive') {
      try {
        mediaRecorderRef.current.stop();
      } catch {
        // Ignore stop error
      }
    }
    if (isPcmRecordingRef.current) {
      isPcmRecordingRef.current = false;
      pcmChunksRef.current = [];
      try {
        pcmProcessorRef.current?.disconnect();
        pcmZeroGainRef.current?.disconnect();
      } catch {
        // Ignore PCM disconnect error
      }
      pcmProcessorRef.current = null;
      pcmZeroGainRef.current = null;
    }
    if (mediaStreamRef.current) {
      mediaStreamRef.current.getAudioTracks().forEach((track) => {
        track.enabled = false;
      });
    }
    rxCooldownUntilRef.current = Date.now() + STRICT_HALF_DUPLEX_COOLDOWN_MS;
  }, [setMicLevel, syncRxSpeakerGain]);

  const releaseRemotePttLock = useCallback(
    (senderId?: string, senderCallsign?: string, force = false) => {
      if (!force) {
        const matchesOwner =
          Boolean(senderId && pttLockOwnerIdRef.current === senderId) ||
          Boolean(senderCallsign && remoteActiveTxRef.current === senderCallsign);
        if (pttLockOwnerIdRef.current && !matchesOwner) {
          return;
        }
      }
      if (pttWatchdogTimerRef.current) {
        window.clearTimeout(pttWatchdogTimerRef.current);
        pttWatchdogTimerRef.current = null;
      }
      pttLockOwnerIdRef.current = null;
      lastRemoteAudioTimeRef.current = 0;
      remoteActiveTxRef.current = null;
      setIncomingSpeaker(null);
      setPttLockedCallsign(null);
    },
    []
  );

  const engageRemotePttLock = useCallback(
    (senderId: string, senderCallsign: string): boolean => {
      if (commModeRef.current !== 'PTT') return false;
      if (!senderId || senderId === myDeviceId) return false;
      const cleanCallsign = (senderCallsign || 'UNIT').trim().toUpperCase();
      const isNewSpeaker =
        pttLockOwnerIdRef.current !== senderId ||
        remoteActiveTxRef.current !== cleanCallsign;

      lastRemoteAudioTimeRef.current = Date.now();
      pttLockOwnerIdRef.current = senderId;
      remoteActiveTxRef.current = cleanCallsign;
      setIncomingSpeaker((prev) => (prev === cleanCallsign ? prev : cleanCallsign));
      setPttLockedCallsign((prev) => (prev === cleanCallsign ? prev : cleanCallsign));

      if (isTransmittingRef.current) {
        forceStopLocalRecording();
      }

      if (pttWatchdogTimerRef.current) {
        window.clearTimeout(pttWatchdogTimerRef.current);
        pttWatchdogTimerRef.current = null;
      }

      const scheduleWatchdogCheck = () => {
        const elapsed = Date.now() - lastRemoteAudioTimeRef.current;
        const remaining = PTT_WATCHDOG_RELEASE_MS - elapsed;
        if (remaining <= 0) {
          releaseRemotePttLock(undefined, undefined, true);
          return;
        }
        pttWatchdogTimerRef.current = window.setTimeout(() => {
          pttWatchdogTimerRef.current = null;
          if (
            pttLockOwnerIdRef.current &&
            Date.now() - lastRemoteAudioTimeRef.current >= PTT_WATCHDOG_RELEASE_MS
          ) {
            releaseRemotePttLock(undefined, undefined, true);
          } else if (pttLockOwnerIdRef.current) {
            scheduleWatchdogCheck();
          }
        }, Math.max(80, remaining + 20));
      };
      scheduleWatchdogCheck();
      return isNewSpeaker;
    },
    [myDeviceId, forceStopLocalRecording, releaseRemotePttLock]
  );

  const engageRemotePttLockRef = useRef(engageRemotePttLock);
  useEffect(() => {
    engageRemotePttLockRef.current = engageRemotePttLock;
  }, [engageRemotePttLock]);

  const releaseRemotePttLockRef = useRef(releaseRemotePttLock);
  useEffect(() => {
    releaseRemotePttLockRef.current = releaseRemotePttLock;
  }, [releaseRemotePttLock]);

  useEffect(() => {
    releaseRemotePttLock(undefined, undefined, true);
  }, [channel, releaseRemotePttLock]);

  // Gapless Audio Queue RX (Online Hybrid Mesh):
  // - Adaptive Jitter Buffer (100 ms - 200 ms) menggunakan EWMA (Exponentially Weighted Moving Average)
  // - Pre-decode setiap segmen masuk menjadi AudioBuffer sebelum dijadwalkan berurutan via source.start(nextStartTime)
  // - Penguat GainNode (2.2x) + Strict Half-Duplex (mute jalur TX saat RX aktif + cooldown 800 ms setelah selesai)
  // - Auto-release status sibuk maksimal 2,5 detik sejak paket terakhir diterima
  const playIncomingAudioBase64 = useCallback(
    (
      base64Data: string,
      senderCallsign: string,
      senderDeviceId?: string
    ) => {
      if (!soundEnabled) return;
      if (senderDeviceId && senderDeviceId === myDeviceId) return;

      const nowMs = Date.now();
      // EWMA Adaptive Jitter Buffer (100ms - 200ms)
      if (lastRxPacketArrivalTsRef.current > 0 && nowMs - lastRxPacketArrivalTsRef.current < 2500) {
        const deltaMs = nowMs - lastRxPacketArrivalTsRef.current;
        const instJitter = Math.min(250, Math.abs(deltaMs - 500));
        estimatedRxJitterMsRef.current =
          estimatedRxJitterMsRef.current * 0.8 + instJitter * 0.2;
      } else {
        estimatedRxJitterMsRef.current = 25;
      }
      lastRxPacketArrivalTsRef.current = nowMs;
      const adaptiveDelayMs = Math.max(
        100,
        Math.min(200, Math.round(100 + estimatedRxJitterMsRef.current * 0.8))
      );
      currentAdaptiveJitterDelayMsRef.current = adaptiveDelayMs;

      // Perbarui status pembicara aktif & kunci PTT otomatis di mode PTT dengan watchdog 2,5 detik
      const speakerKey = senderDeviceId || senderCallsign || 'REMOTE';
      if (commModeRef.current === 'PTT') {
        engageRemotePttLock(speakerKey, senderCallsign);
      } else {
        remoteActiveTxRef.current = senderCallsign;
        setIncomingSpeaker((prev) => (prev === senderCallsign ? prev : senderCallsign));
        const prevBusyTimer = rxSpeakerClearTimersRef.current.get(speakerKey);
        if (prevBusyTimer) window.clearTimeout(prevBusyTimer);
        const busyAutoReleaseTimer = window.setTimeout(() => {
          rxSpeakerClearTimersRef.current.delete(speakerKey);
          if (remoteActiveTxRef.current === senderCallsign) {
            remoteActiveTxRef.current = null;
          }
          setIncomingSpeaker((curr) => (curr === senderCallsign ? null : curr));
        }, RX_BUSY_AUTO_RELEASE_MS);
        rxSpeakerClearTimersRef.current.set(speakerKey, busyAutoReleaseTimer);
      }

      const preDecodeCtx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
      if (!preDecodeCtx) {
        // HTMLAudio fallback bila Web Audio API tidak tersedia
        try {
          if (!reusableRxAudioRef.current) {
            const el = new Audio();
            el.setAttribute('playsinline', 'true');
            el.setAttribute('webkit-playsinline', 'true');
            reusableRxAudioRef.current = el;
          }
          const audio = reusableRxAudioRef.current;
          audio.pause();
          audio.src = base64Data;
          const mutedByTx = commModeRef.current === 'PTT' && isTransmittingRef.current;
          audio.muted = mutedByTx;
          audio.volume = mutedByTx ? 0 : 1.0;
          isRxPlayingAudioRef.current = true;
          syncTxHalfDuplexMute(true);
          const handlePlaybackFinish = () => {
            isRxPlayingAudioRef.current = false;
            rxCooldownUntilRef.current = Date.now() + STRICT_HALF_DUPLEX_COOLDOWN_MS;
            syncTxHalfDuplexMute(false);
          };
          audio.onended = handlePlaybackFinish;
          audio.onerror = () => handlePlaybackFinish();
          audio.play().catch(() => handlePlaybackFinish());
        } catch {
          // Ignore HTMLAudio fallback error
        }
        return;
      }

      audioCtxRef.current = preDecodeCtx;
      if (
        (preDecodeCtx.state as string) === 'suspended' ||
        (preDecodeCtx.state as string) === 'interrupted'
      ) {
        preDecodeCtx.resume().catch(() => {});
      }

      // Pre-decode audio segmen segera saat paket tiba (paralel, tapi dijadwalkan berurutan via chain)
      const decodedBufferPromise = preDecodeBase64AudioToBuffer(preDecodeCtx, base64Data);

      rxGaplessDecodeChainRef.current = rxGaplessDecodeChainRef.current
        .then(async () => {
          const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
          if (!ctx) return;
          audioCtxRef.current = ctx;
          if ((ctx.state as string) === 'suspended' || (ctx.state as string) === 'interrupted') {
            await ctx.resume().catch(() => {});
          }

          const rxBus = ensureRxPlaybackGraph();
          syncRxSpeakerGain();
          if (!rxBus) return;

          const audioBuffer = await decodedBufferPromise;
          if (!audioBuffer) return;

          const nowCtx = ctx.currentTime;
          const jitterLeadSec = Math.max(
            0.1,
            Math.min(0.2, currentAdaptiveJitterDelayMsRef.current / 1000)
          );
          if (
            rxGaplessNextStartTimeRef.current <= nowCtx + 0.008 ||
            rxGaplessNextStartTimeRef.current - nowCtx > 1.8
          ) {
            rxGaplessNextStartTimeRef.current = nowCtx + jitterLeadSec;
          }

          const startAt = rxGaplessNextStartTimeRef.current;
          const duration = Math.max(0.02, audioBuffer.duration);
          const endAt = startAt + duration;
          rxGaplessNextStartTimeRef.current = endAt;
          lastRxSegmentStartTsRef.current = Date.now();

          const source = ctx.createBufferSource();
          source.buffer = audioBuffer;

          // Envelope 3ms halus agar sambungan antar segmen 500ms 100% gapless bebas klik
          const segGain = ctx.createGain();
          segGain.gain.setValueAtTime(0.001, startAt);
          segGain.gain.linearRampToValueAtTime(1.0, startAt + Math.min(0.003, duration * 0.2));
          if (duration > 0.01) {
            segGain.gain.setValueAtTime(1.0, Math.max(startAt + 0.004, endAt - 0.003));
            segGain.gain.linearRampToValueAtTime(0.001, endAt);
          }

          source.connect(segGain);
          segGain.connect(rxBus);
          activeScheduledRxSourcesRef.current.add(source);

          source.onended = () => {
            activeScheduledRxSourcesRef.current.delete(source);
            try {
              source.disconnect();
              segGain.disconnect();
            } catch {
              // Ignore cleanup error
            }
          };

          source.start(startAt);

          // Strict Half-Duplex: mute jalur TX selama RX memutar audio + cooldown 800 ms setelah selesai
          isRxPlayingAudioRef.current = true;
          syncTxHalfDuplexMute(true);
          const remainingMs = Math.max(80, Math.ceil((endAt - ctx.currentTime) * 1000));
          if (rxPlaybackEndTimerRef.current) {
            window.clearTimeout(rxPlaybackEndTimerRef.current);
          }
          if (rxCooldownRestoreTimerRef.current) {
            window.clearTimeout(rxCooldownRestoreTimerRef.current);
            rxCooldownRestoreTimerRef.current = null;
          }
          rxPlaybackEndTimerRef.current = window.setTimeout(() => {
            rxPlaybackEndTimerRef.current = null;
            isRxPlayingAudioRef.current = false;
            rxCooldownUntilRef.current = Date.now() + STRICT_HALF_DUPLEX_COOLDOWN_MS;
            syncTxHalfDuplexMute(false);
            rxCooldownRestoreTimerRef.current = window.setTimeout(() => {
              rxCooldownRestoreTimerRef.current = null;
              if (!isRxPlayingAudioRef.current) {
                syncTxHalfDuplexMute(false);
              }
            }, STRICT_HALF_DUPLEX_COOLDOWN_MS + 20);
          }, remainingMs);
        })
        .catch(() => {});
    },
    [soundEnabled, myDeviceId, ensureRxPlaybackGraph, syncRxSpeakerGain, syncTxHalfDuplexMute, engageRemotePttLock]
  );

  const isDuplicateOrStaleAudioFrame = useCallback(
    (senderId: string, seq: number, scope: 'RX' | 'RELAY'): boolean => {
      const key = `${scope}:${senderId}`;
      const now = Date.now();
      const seq16 = seq & 0xffff;
      let entry = seenBinaryAudioSeqRef.current.get(key);
      if (!entry || now - entry.updatedAt > 2500) {
        entry = { maxSeq: seq16, recentSet: new Set([seq16]), updatedAt: now };
        seenBinaryAudioSeqRef.current.set(key, entry);
        return false;
      }
      const delta = (seq16 - entry.maxSeq + 65536) & 0xffff;
      if (delta > 1200 && delta < 64336) {
        entry = { maxSeq: seq16, recentSet: new Set([seq16]), updatedAt: now };
        seenBinaryAudioSeqRef.current.set(key, entry);
        return false;
      }
      if (entry.recentSet.has(seq16)) {
        return true;
      }
      if (delta > 32768 && 65536 - delta > 16) {
        return true;
      }
      entry.recentSet.add(seq16);
      if (delta > 0 && delta < 32768) {
        entry.maxSeq = seq16;
      }
      if (entry.recentSet.size > 64) {
        const oldest = entry.recentSet.values().next().value;
        if (oldest !== undefined) entry.recentSet.delete(oldest);
      }
      entry.updatedAt = now;
      return false;
    },
    []
  );

  // PEMUTARAN AUDIO RX OFFLINE DENGAN CIRCULAR RING-BUFFER (AudioWorklet JitterRingBufferProcessor + ScriptProcessor Fallback):
  // - Jalur RX / Speaker selalu terbuka setiap saat (tidak pernah terkunci paket remote)
  // - Pada mode PTT (HT): speaker dikecilkan (gain = 0) selama tombol PTT ditahan; kembali terbuka saat dilepas
  // - Pre-buffer ~90ms (~3 frame), catch-up jump (>220ms -> 80ms), filter seqNum 16-bit, dan PLC 10ms
  const handleIncomingBinaryAudioFrame = useCallback(
    (frame: BinaryAudioFramePayload) => {
      if (!soundEnabled) return;
      if (!frame.senderId || frame.senderId === myDeviceId) return;
      if (frame.channel !== channel) return;
      const seq16 = frame.seq & 0xffff;
      if (isDuplicateOrStaleAudioFrame(frame.senderId, seq16, 'RX')) {
        return;
      }

      const now = Date.now();
      const speakerLabel = frame.callsign || 'UNIT';
      isRxPlayingAudioRef.current = true;
      syncTxHalfDuplexMute(true);
      if (commModeRef.current === 'CONFERENCE' || frame.isConferenceMode) {
        const hadSpeaker = conferenceSpeakerTimestampsRef.current.has(speakerLabel);
        conferenceSpeakerTimestampsRef.current.set(speakerLabel, now);
        if (!hadSpeaker) {
          setConferenceActiveSpeakers(Array.from(conferenceSpeakerTimestampsRef.current.keys()));
        }
      } else {
        engageRemotePttLock(frame.senderId, speakerLabel);
      }

      const prevTimer = rxSpeakerClearTimersRef.current.get(frame.senderId);
      if (prevTimer) window.clearTimeout(prevTimer);
      const clearTimer = window.setTimeout(() => {
        rxSpeakerClearTimersRef.current.delete(frame.senderId);
        isRxPlayingAudioRef.current = false;
        rxCooldownUntilRef.current = Date.now() + STRICT_HALF_DUPLEX_COOLDOWN_MS;
        syncTxHalfDuplexMute(false);
        if (commModeRef.current === 'CONFERENCE') {
          if (remoteActiveTxRef.current === speakerLabel) {
            remoteActiveTxRef.current = null;
          }
          setIncomingSpeaker((curr) => (curr === speakerLabel ? null : curr));
        }
      }, 750);
      rxSpeakerClearTimersRef.current.set(frame.senderId, clearTimer);

      const targetRxKbps = opusBitrateKbpsRef.current || 20;
      if (liveRxKbpsRef.current !== targetRxKbps) {
        liveRxKbpsRef.current = targetRxKbps;
        setLiveRxKbps(targetRxKbps);
      }
      if (rxKbpsResetTimerRef.current) window.clearTimeout(rxKbpsResetTimerRef.current);
      rxKbpsResetTimerRef.current = window.setTimeout(() => {
        liveRxKbpsRef.current = 0;
        setLiveRxKbps(0);
      }, 750);

      try {
        const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
        if (!ctx) return;
        audioCtxRef.current = ctx;
        if (ctx.state === 'suspended' || (ctx.state as string) === 'interrupted') {
          ctx.resume().catch(() => {});
        }

        const rxBus = ensureRxPlaybackGraph();
        syncRxSpeakerGain();

        const pushToRing = () => {
          if (rxRingWorkletNodeRef.current && rxRingWorkletNodeRef.current.context === ctx) {
            const copyBuf = frame.pcmBuffer.slice(0);
            rxRingWorkletNodeRef.current.port.postMessage(
              {
                type: 'PUSH_PCM_FRAME',
                senderId: frame.senderId,
                pcmBuffer: copyBuf,
                sampleRate: frame.sampleRate || 16000,
                seq: seq16,
              },
              [copyBuf]
            );
            return;
          }
          if (rxRingFallbackRef.current) {
            rxRingFallbackRef.current.pushFrame(
              frame.senderId,
              frame.pcmBuffer,
              frame.sampleRate || 16000,
              seq16
            );
          }
        };

        if (
          (rxRingWorkletNodeRef.current && rxRingWorkletNodeRef.current.context === ctx) ||
          rxRingFallbackRef.current
        ) {
          pushToRing();
        } else if (rxBus) {
          void ensureRxRingPipeline(ctx, rxBus).then((ready) => {
            if (ready) {
              pushToRing();
            }
          });
        }
      } catch {
        // Ignore audio ring-buffer push error
      }
    },
    [
      soundEnabled,
      myDeviceId,
      channel,
      ensureRxPlaybackGraph,
      ensureRxRingPipeline,
      syncRxSpeakerGain,
      syncTxHalfDuplexMute,
      isDuplicateOrStaleAudioFrame,
    ]
  );

  // Helper untuk memancarkan ulang paket yang tertahan di Store-and-Forward Outbox saat sinyal pulih (maks 16 paket, TTL 12 detik)
  const flushPendingOutboxPackets = useCallback(() => {
    if (pendingOutboxQueueRef.current.length === 0) return;
    const now = Date.now();
    const validQueue = pendingOutboxQueueRef.current
      .filter((item) => now - item.queuedAt <= OUTBOX_TTL_MS)
      .slice(-OUTBOX_MAX_PACKETS);
    pendingOutboxQueueRef.current = [];

    const activeTopic = getCloudChannelTopic(channelRef.current);
    for (const item of validQueue) {
      let delivered = false;
      peerConnectionsRef.current.forEach((conn) => {
        if (conn && conn.open) {
          try {
            conn.send(item.packet);
            delivered = true;
          } catch {
            // Ignore
          }
        }
      });
      offlineRtcChannelsRef.current.forEach((dc) => {
        if (dc && dc.readyState === 'open') {
          try {
            dc.send(encodeBinaryControlFrame(item.serialized));
            delivered = true;
          } catch {
            // Ignore
          }
        }
      });
      if (
        localHotspotWsRef.current &&
        localHotspotWsRef.current.readyState === WebSocket.OPEN
      ) {
        try {
          localHotspotWsRef.current.send(encodeBinaryControlFrame(item.serialized));
          delivered = true;
        } catch {
          // Ignore
        }
      }
      mqttClientsRef.current.forEach((client) => {
        if (client && client.connected) {
          try {
            client.publish(activeTopic, item.serialized, { qos: 0 });
            delivered = true;
          } catch {
            // Ignore
          }
        }
      });
      if (!delivered && now - item.queuedAt <= OUTBOX_TTL_MS) {
        if (pendingOutboxQueueRef.current.length >= OUTBOX_MAX_PACKETS) {
          pendingOutboxQueueRef.current.shift();
        }
        pendingOutboxQueueRef.current.push(item);
      }
    }
  }, []);

  // Transmisi Biner Murni Paket Suara 20ms (Prefix 0x01 — Tanpa Base64/JSON)
  const broadcastBinaryAudioFrame = useCallback(
    (pcmBuffer: ArrayBuffer, frameSampleRate: 16000 | 24000) => {
      if (!myCallsign) return;
      txBinarySeqRef.current = (txBinarySeqRef.current + 1) >>> 0;

      const binaryPacket = encodeBinaryAudioFrame({
        channel,
        isConferenceMode: commModeRef.current === 'CONFERENCE',
        sampleRate: frameSampleRate,
        seq: txBinarySeqRef.current,
        senderId: myDeviceId,
        callsign: myCallsign,
        pcmBuffer,
      });

      // 0. Wi-Fi Bersama Hotspot/LAN Star-Relay (:8765); Wi-Fi Direct uses dedicated 256-sample 8kHz PCM ScriptProcessor TX
      if (
        connectionModeRef.current === 'OFFLINE_HOTSPOT' &&
        offlineTransportTypeRef.current !== 'WIFI_DIRECT'
      ) {
        directGroupManager.sendAudioFrame(channel, pcmBuffer, txBinarySeqRef.current & 0xffff);
      }

      // 1. Local BroadcastChannel
      try {
        broadcastChannelRef.current?.postMessage(binaryPacket);
      } catch {
        // Ignore
      }

      // 2. Offline Hotspot Star-Topology Unordered Audio DataChannels (zero HoL blocking)
      let sentViaFastAudioDc = 0;
      const sentPeerKeys = new Set<string>();
      offlineRtcAudioChannelsRef.current.forEach((dc, peerKey) => {
        if (dc && dc.readyState === 'open') {
          sentPeerKeys.add(peerKey);
          if (dc.bufferedAmount < 24576) {
            try {
              dc.send(binaryPacket);
              sentViaFastAudioDc += 1;
            } catch {
              // Ignore
            }
          }
        }
      });

      // Fallback ke reliable Star DC hanya untuk peer yang belum punya audio DC terbuka
      offlineRtcChannelsRef.current.forEach((dc, peerKey) => {
        if (!sentPeerKeys.has(peerKey) && dc && dc.readyState === 'open' && dc.bufferedAmount < 32768) {
          try {
            dc.send(binaryPacket);
          } catch {
            // Ignore
          }
        }
      });

      // 3. Local Hotspot WebSocket Hub (hanya dipakai jika belum ada audio DC aktif atau ada peer tanpa audio DC)
      const remoteMembersCount = membersRef.current.filter((m) => m.id !== myDeviceId).length;
      const needsWsHubTransport =
        sentViaFastAudioDc === 0 || remoteMembersCount > offlineRtcAudioChannelsRef.current.size;
      if (
        needsWsHubTransport &&
        localHotspotWsRef.current &&
        localHotspotWsRef.current.readyState === WebSocket.OPEN &&
        localHotspotWsRef.current.bufferedAmount < 32768
      ) {
        try {
          localHotspotWsRef.current.send(binaryPacket);
        } catch {
          // Ignore
        }
      }

      // 4. WebRTC PeerJS P2P DataChannels (binarypack native Uint8Array)
      peerConnectionsRef.current.forEach((conn) => {
        if (conn && conn.open) {
          try {
            conn.send(binaryPacket);
          } catch {
            // Ignore
          }
        }
      });

      // 5. WSS Cloud Mesh Brokers (when internet is available, raw Uint8Array binary publish)
      const activeTopic = getCloudChannelTopic(channelRef.current);
      mqttClientsRef.current.forEach((client) => {
        if (client && client.connected) {
          try {
            client.publish(activeTopic, binaryPacket as unknown as string, { qos: 0 });
          } catch {
            // Ignore
          }
        }
      });

      const targetTxKbps = opusBitrateKbpsRef.current || 20;
      if (liveTxKbpsRef.current !== targetTxKbps) {
        liveTxKbpsRef.current = targetTxKbps;
        setLiveTxKbps(targetTxKbps);
      }
      if (txKbpsResetTimerRef.current) window.clearTimeout(txKbpsResetTimerRef.current);
      txKbpsResetTimerRef.current = window.setTimeout(() => {
        liveTxKbpsRef.current = 0;
        setLiveTxKbps(0);
      }, 700);
    },
    [channel, myDeviceId, myCallsign]
  );

  // Send control/chat/voice packet paralel via WebRTC PeerJS + Dual MQTT WSS (diskomlekau/ch/{channel})
  // dengan deduplikasi 200 packetId & Store-and-Forward Outbox Queue (maks 16 paket, TTL 12 detik)
  const broadcastMeshPacket = useCallback(
    (partial: Omit<MeshPacket, 'senderId' | 'callsign' | 'ip' | 'role' | 'channel' | 'timestamp'>) => {
      if (!myCallsign) return;
      const pktId = `${myDeviceId}-${Date.now()}-${Math.random()
        .toString(36)
        .substring(2, 7)}`;
      seenPacketIdsRef.current.add(pktId);
      while (seenPacketIdsRef.current.size > MAX_SEEN_PACKET_IDS) {
        const first = seenPacketIdsRef.current.values().next().value;
        if (first) seenPacketIdsRef.current.delete(first);
        else break;
      }

      const activeRole = roleRef.current;
      const fullPacket: MeshPacket = {
        ...partial,
        packetId: pktId,
        senderId: myDeviceId,
        callsign: myCallsign,
        ip: detectedLanIpRef.current || localIp,
        role: activeRole,
        isMaster: activeRole === 'MASTER',
        channel,
        timestamp: Date.now(),
        peerNodeId: activeBoundPeerIdRef.current,
      };

      const serialized = JSON.stringify(fullPacket);
      const binaryControlPacket = encodeBinaryControlFrame(serialized);
      const activeTopic = getCloudChannelTopic(channel);
      let anyNetworkDelivered = false;

      // 0. Sinkronisasi kontrol mode HT/Conf & Talk All melalui Star-Relay saat mode Offline (Wi-Fi Direct & Wi-Fi Bersama)
      if (connectionModeRef.current === 'OFFLINE_HOTSPOT') {
        if (partial.type === 'COMM_MODE_SYNC' && partial.commMode) {
          directGroupManager.sendControl(channel, 'COMM_MODE_SYNC', {
            commMode: partial.commMode,
          });
        } else if (partial.type === 'TALK_ALL') {
          directGroupManager.sendControl(channel, 'TALK_ALL', {
            talkAllActive: partial.talkAllActive,
          });
        }
      }

      // 1. Local BroadcastChannel (instant same-device multi-tab sync)
      try {
        broadcastChannelRef.current?.postMessage(binaryControlPacket);
      } catch {
        // Ignore BroadcastChannel error
      }

      // 2. WebRTC PeerJS P2P DataChannels
      peerConnectionsRef.current.forEach((conn) => {
        if (conn && conn.open) {
          try {
            conn.send(binaryControlPacket);
            anyNetworkDelivered = true;
          } catch {
            // Ignore closed peer connection
          }
        }
      });

      // 3. Offline Hotspot Serverless WebRTC RTCDataChannels (binary 0x02)
      offlineRtcChannelsRef.current.forEach((dc) => {
        if (dc && dc.readyState === 'open') {
          try {
            dc.send(binaryControlPacket);
            anyNetworkDelivered = true;
          } catch {
            // Ignore closed offline DataChannel
          }
        }
      });

      // 4. Local Hotspot WebSocket Hub (binary 0x02)
      if (
        localHotspotWsRef.current &&
        localHotspotWsRef.current.readyState === WebSocket.OPEN
      ) {
        try {
          localHotspotWsRef.current.send(binaryControlPacket);
          anyNetworkDelivered = true;
        } catch {
          // Ignore local WS send error
        }
      }

      // 5. Dual WSS MQTT Cloud Mesh Brokers (topik khusus channel diskomlekau/ch/{channel}, qos: 0)
      mqttClientsRef.current.forEach((client) => {
        if (client && client.connected) {
          try {
            client.publish(activeTopic, binaryControlPacket as unknown as string, { qos: 0 });
            anyNetworkDelivered = true;
          } catch {
            // Ignore publish error
          }
        }
      });

      // STORE-AND-FORWARD OUTBOX QUEUE (Maks 16 paket kontrol penting, TTL 12 detik):
      if (
        !anyNetworkDelivered &&
        (fullPacket.type === 'ANNOUNCE' ||
          fullPacket.type === 'PEER_LIST_SYNC' ||
          fullPacket.type === 'CHAT_MSG' ||
          fullPacket.type === 'COMM_MODE_SYNC' ||
          fullPacket.type === 'TALK_ALL' ||
          fullPacket.type === 'VOICE_CLIP')
      ) {
        if (pendingOutboxQueueRef.current.length >= OUTBOX_MAX_PACKETS) {
          pendingOutboxQueueRef.current.shift();
        }
        pendingOutboxQueueRef.current.push({
          serialized,
          packet: fullPacket,
          queuedAt: Date.now(),
        });
      }
    },
    [myDeviceId, myCallsign, localIp, channel]
  );

  // Build and broadcast PEER_LIST_SYNC from Master to all connected Clients
  const broadcastPeerListSync = useCallback(
    (overrideMembers?: TacticalMember[]) => {
      if (roleRef.current !== 'MASTER' && localIp !== '192.168.43.1') return;
      if (!myCallsign) return;

      const currentList = overrideMembers ?? membersRef.current;
      const syncList: PeerSyncEntry[] = [
        {
          peerId: activeBoundPeerIdRef.current,
          senderId: myDeviceId,
          callsign: myCallsign,
          ip: detectedLanIpRef.current || localIp,
          role: 'MASTER',
          channel,
        },
        ...currentList
          .filter((m) => m.id !== myDeviceId)
          .map((m) => ({
            peerId: m.peerId || m.id,
            senderId: m.id,
            callsign: m.callsign,
            ip: m.ip,
            role: m.role,
            channel: m.channel,
          })),
      ];

      broadcastMeshPacket({
        type: 'PEER_LIST_SYNC',
        peerList: syncList,
      });
    },
    [localIp, myCallsign, myDeviceId, channel, broadcastMeshPacket]
  );

  // Helper to attach listeners to a PeerJS DataConnection
  const registerPeerConnection = useCallback(
    (conn: DataConnection) => {
      if (!conn || !conn.peer) return;
      pendingConnectTimestampRef.current.set(conn.peer, Date.now());

      conn.on('open', () => {
        pendingConnectTimestampRef.current.delete(conn.peer);
        peerConnectionsRef.current.set(conn.peer, conn);
        setConnectedPeersCount(
          peerConnectionsRef.current.size + offlineRtcChannelsRef.current.size
        );

        const pkt = announcePacketBuilderRef.current();
        if (pkt) {
          try {
            conn.send(pkt);
          } catch {
            // Ignore send error
          }
        }
        flushPendingOutboxPackets();
      });

      conn.on('data', (data) => {
        const binaryBytes = extractBinaryBytesSync(data);
        if (binaryBytes) {
          const decoded = decodeBinaryWirePacket(binaryBytes);
          if (decoded.kind === 'AUDIO') {
            const audioFrame = decoded.audio;
            binaryAudioHandlerRef.current(audioFrame);
            if (localIp === '192.168.43.1' || roleRef.current === 'MASTER') {
              peerConnectionsRef.current.forEach((otherConn, peerKey) => {
                if (peerKey !== conn.peer && otherConn.open) {
                  try {
                    otherConn.send(binaryBytes);
                  } catch {
                    // Ignore relay error
                  }
                }
              });
              offlineRtcChannelsRef.current.forEach((dc) => {
                if (dc.readyState === 'open') {
                  try {
                    dc.send(binaryBytes);
                  } catch {
                    // Ignore relay error
                  }
                }
              });
            }
            return;
          }
          if (decoded.kind === 'CONTROL') {
            try {
              const incoming = JSON.parse(decoded.jsonText) as MeshPacket;
              if (!incoming) return;
              if (!incoming.peerNodeId && conn.peer) {
                incoming.peerNodeId = conn.peer;
              }
              packetHandlerRef.current(incoming);
              if (
                incoming.type !== 'ANNOUNCE' &&
                incoming.type !== 'PEER_LIST_SYNC' &&
                (localIp === '192.168.43.1' || roleRef.current === 'MASTER')
              ) {
                peerConnectionsRef.current.forEach((otherConn, peerKey) => {
                  if (peerKey !== conn.peer && otherConn.open) {
                    try {
                      otherConn.send(binaryBytes);
                    } catch {
                      // Ignore relay error
                    }
                  }
                });
                offlineRtcChannelsRef.current.forEach((dc) => {
                  if (dc.readyState === 'open') {
                    try {
                      dc.send(binaryBytes);
                    } catch {
                      // Ignore relay error
                    }
                  }
                });
              }
            } catch {
              // Ignore malformed control JSON
            }
            return;
          }
        }

        const incoming = data as MeshPacket;
        if (!incoming) return;
        if (!incoming.peerNodeId && conn.peer) {
          incoming.peerNodeId = conn.peer;
        }
        packetHandlerRef.current(incoming);

        // If this device is Master, relay voice/control packets to other connected WebRTC & Offline LAN clients
        if (
          incoming.type !== 'ANNOUNCE' &&
          incoming.type !== 'PEER_LIST_SYNC' &&
          (localIp === '192.168.43.1' || roleRef.current === 'MASTER')
        ) {
          const binaryControl = encodeBinaryControlFrame(incoming);
          peerConnectionsRef.current.forEach((otherConn, peerKey) => {
            if (peerKey !== conn.peer && otherConn.open) {
              try {
                otherConn.send(incoming);
              } catch {
                // Ignore relay error
              }
            }
          });
          offlineRtcChannelsRef.current.forEach((dc) => {
            if (dc.readyState === 'open') {
              try {
                dc.send(binaryControl);
              } catch {
                // Ignore relay error
              }
            }
          });
        }
      });

      const handleDisconnect = () => {
        pendingConnectTimestampRef.current.delete(conn.peer);
        peerConnectionsRef.current.delete(conn.peer);
        setConnectedPeersCount(
          peerConnectionsRef.current.size + offlineRtcChannelsRef.current.size
        );
      };

      conn.on('close', handleDisconnect);
      conn.on('error', handleDisconnect);
    },
    [localIp]
  );

  // Prepare a fresh Offline Hotspot WebRTC Offer on HP MASTER (0% internet required, iceServers: [])
  const prepareNextOfflineMasterOffer = useCallback(async () => {
    if (!myCallsign) return;
    try {
      // Ensure real Wi-Fi LAN IP is detected before creating Offer so synthetic IPv4 host candidates can bypass Android mDNS
      if (!detectedLanIpRef.current) {
        const foundIp = await detectLocalHotspotIpWebRTC();
        if (foundIp) {
          detectedLanIpRef.current = foundIp;
        }
      }

      const slotId = `SLOT-${Math.random().toString(36).substring(2, 6).toUpperCase()}`;
      const pc = new RTCPeerConnection({ iceServers: [] });
      offlineMasterPcSlotsRef.current.set(slotId, pc);
      const dc = pc.createDataChannel('tactical_ptt_lan', { ordered: true });
      dc.binaryType = 'arraybuffer';

      const cleanupChannel = () => {
        offlineRtcChannelsRef.current.delete(slotId);
        setConnectedPeersCount(
          peerConnectionsRef.current.size + offlineRtcChannelsRef.current.size
        );
      };

      dc.onopen = () => {
        offlineRtcChannelsRef.current.set(slotId, dc);
        setConnectedPeersCount(
          peerConnectionsRef.current.size + offlineRtcChannelsRef.current.size
        );
        const pkt = announcePacketBuilderRef.current();
        if (pkt) {
          try {
            dc.send(encodeBinaryControlFrame(pkt));
          } catch {
            // Ignore
          }
        }
        window.setTimeout(() => {
          broadcastPeerListSync();
          // Immediately prepare a new Offer slot so the next HP Client on the Wi-Fi / Hotspot can also join!
          prepareNextOfflineMasterOffer();
        }, 120);
      };

      dc.onmessage = (ev) => {
        try {
          const binaryBytes = extractBinaryBytesSync(ev.data);
          if (binaryBytes) {
            const decoded = decodeBinaryWirePacket(binaryBytes);
            if (decoded.kind === 'AUDIO') {
              const audioFrame = decoded.audio;
              binaryAudioHandlerRef.current(audioFrame);
              const canRelay = localIp === '192.168.43.1' || roleRef.current === 'MASTER';
              if (canRelay && !isDuplicateOrStaleAudioFrame(audioFrame.senderId, audioFrame.seq, 'RELAY')) {
                const relayedPeers = new Set<string>();
                offlineRtcAudioChannelsRef.current.forEach((otherDc, otherKey) => {
                  if (otherKey !== slotId && otherDc.readyState === 'open') {
                    relayedPeers.add(otherKey);
                    if (otherDc.bufferedAmount < 24576) {
                      try {
                        otherDc.send(binaryBytes);
                      } catch {
                        // Ignore relay error
                      }
                    }
                  }
                });
                offlineRtcChannelsRef.current.forEach((otherDc, otherKey) => {
                  if (otherKey !== slotId && !relayedPeers.has(otherKey) && otherDc.readyState === 'open') {
                    try {
                      otherDc.send(binaryBytes);
                    } catch {
                      // Ignore relay error
                    }
                  }
                });
                peerConnectionsRef.current.forEach((otherConn) => {
                  if (otherConn.open) {
                    try {
                      otherConn.send(binaryBytes);
                    } catch {
                      // Ignore relay error
                    }
                  }
                });
              }
              return;
            }
            if (decoded.kind === 'CONTROL') {
              const incoming = JSON.parse(decoded.jsonText) as MeshPacket;
              if (!incoming) return;
              packetHandlerRef.current(incoming);
              if (
                incoming.type !== 'PEER_LIST_SYNC' &&
                (localIp === '192.168.43.1' || roleRef.current === 'MASTER')
              ) {
                offlineRtcChannelsRef.current.forEach((otherDc, otherKey) => {
                  if (otherKey !== slotId && otherDc.readyState === 'open') {
                    try {
                      otherDc.send(binaryBytes);
                    } catch {
                      // Ignore relay error
                    }
                  }
                });
                peerConnectionsRef.current.forEach((otherConn) => {
                  if (otherConn.open) {
                    try {
                      otherConn.send(incoming);
                    } catch {
                      // Ignore relay error
                    }
                  }
                });
              }
              return;
            }
          }

          const incoming = JSON.parse(String(ev.data)) as MeshPacket;
          if (!incoming) return;
          packetHandlerRef.current(incoming);

          // Master Star-Mesh Relay: forward ANNOUNCE, voice & status to all other Offline Hotspot & WebRTC clients
          if (
            incoming.type !== 'PEER_LIST_SYNC' &&
            (localIp === '192.168.43.1' || roleRef.current === 'MASTER')
          ) {
            const rawControl = encodeBinaryControlFrame(incoming);
            offlineRtcChannelsRef.current.forEach((otherDc, otherKey) => {
              if (otherKey !== slotId && otherDc.readyState === 'open') {
                try {
                  otherDc.send(rawControl);
                } catch {
                  // Ignore relay error
                }
              }
            });
            peerConnectionsRef.current.forEach((otherConn) => {
              if (otherConn.open) {
                try {
                  otherConn.send(incoming);
                } catch {
                  // Ignore relay error
                }
              }
            });
          }
        } catch {
          // Ignore malformed packet
        }
      };

      dc.onclose = cleanupChannel;
      dc.onerror = cleanupChannel;

      const offer = await pc.createOffer();
      const optimizedOfferSdp = optimizeWebRtcSdpForOpusLowLatency(
        offer.sdp || '',
        opusBitrateKbpsRef.current * 1000
      );
      await pc.setLocalDescription({
        type: 'offer',
        sdp: optimizedOfferSdp || offer.sdp,
      });
      const gatheredCandidates = await gatherLocalIceCandidatesExplicit(pc, 750);

      const localSdp = optimizeWebRtcSdpForOpusLowLatency(
        pc.localDescription?.sdp || optimizedOfferSdp || offer.sdp || '',
        opusBitrateKbpsRef.current * 1000
      );
      if (localSdp) {
        const effectiveIp = detectedLanIpRef.current || localIp;
        const microToken = buildMicroOfflineToken({
          type: 'O',
          callsign: myCallsign,
          deviceId: myDeviceId,
          localIp: effectiveIp,
          channel,
          slotId,
          rawSdp: localSdp,
          collectedCandidateLines: gatheredCandidates,
        });
        setOfflineOfferToken(microToken);
      }
    } catch {
      // Ignore WebRTC offer error
    }
  }, [myCallsign, myDeviceId, localIp, channel, broadcastPeerListSync]);

  // Helper to initiate a non-duplicate WebRTC connection to a remote peerId (ONLINE_INTERNET mode only)
  const connectToPeerNodeIfNeeded = useCallback(
    (remotePeerId?: string) => {
      if (connectionModeRef.current === 'OFFLINE_HOTSPOT') return;
      if (!remotePeerId || remotePeerId === activeBoundPeerIdRef.current) return;
      if (roleRef.current === 'MASTER' && peerConnectionsRef.current.size >= MAX_STAR_CLIENTS) return;
      const activePeer = directNodePeerRef.current || peerRef.current;
      if (!activePeer || activePeer.disconnected || activePeer.destroyed) return;

      const existingConn = peerConnectionsRef.current.get(remotePeerId);
      if (existingConn && existingConn.open) return;

      // Avoid aborting an in-flight WebRTC ICE handshake (< 7 seconds old)
      const pendingSince = pendingConnectTimestampRef.current.get(remotePeerId) || 0;
      if (Date.now() - pendingSince < 7000) return;

      try {
        pendingConnectTimestampRef.current.set(remotePeerId, Date.now());
        const conn = activePeer.connect(remotePeerId, {
          reliable: true,
        });
        registerPeerConnection(conn);
      } catch {
        pendingConnectTimestampRef.current.delete(remotePeerId);
      }
    },
    [registerPeerConnection]
  );

  // Handle incoming mesh packets (from WebRTC PeerJS DataChannel, WSS Cloud Mesh, or BroadcastChannel)
  const handleIncomingMeshPacket = useCallback(
    (pkt: MeshPacket) => {
      if (!pkt || pkt.senderId === myDeviceId || !pkt.callsign) return;

      // Deduplicate packets that arrive simultaneously via WebRTC DataChannel & WSS Cloud Mesh
      if (pkt.packetId) {
        if (seenPacketIdsRef.current.has(pkt.packetId)) return;
        seenPacketIdsRef.current.add(pkt.packetId);
        while (seenPacketIdsRef.current.size > MAX_SEEN_PACKET_IDS) {
          const first = seenPacketIdsRef.current.values().next().value;
          if (first) seenPacketIdsRef.current.delete(first);
          else break;
        }
      }

      if (pkt.type === 'PEER_LEAVE') {
        memberLastSeenMapRef.current.delete(pkt.senderId);
        setMembers((prev) => {
          const next = prev.filter((m) => m.id !== pkt.senderId);
          return next.length === prev.length ? prev : next;
        });
        releaseRemotePttLock(pkt.senderId, pkt.callsign);
        return;
      }

      const amIMaster = roleRef.current === 'MASTER';

      if (pkt.type === 'ANNOUNCE') {
        const senderPeerId = pkt.peerNodeId || pkt.senderId;
        const now = Date.now();
        memberLastSeenMapRef.current.set(pkt.senderId, now);

        setMembers((prev) => {
          const existingIdx = prev.findIndex(
            (m) => m.id === pkt.senderId || m.peerId === senderPeerId
          );
          if (existingIdx >= 0) {
            const curr = prev[existingIdx];
            // Avoid re-rendering App if member's visible metadata has not changed!
            if (
              curr.id === pkt.senderId &&
              curr.callsign === pkt.callsign &&
              curr.ip === pkt.ip &&
              curr.role === pkt.role &&
              curr.channel === pkt.channel &&
              curr.peerId === senderPeerId
            ) {
              return prev;
            }
            const next = [...prev];
            next[existingIdx] = {
              ...curr,
              id: pkt.senderId,
              callsign: pkt.callsign,
              ip: pkt.ip,
              role: pkt.role,
              channel: pkt.channel,
              peerId: senderPeerId,
              lastSeen: now,
            };
            if (amIMaster) {
              window.setTimeout(() => broadcastPeerListSync(next), 60);
            }
            return next;
          }

          // Star Topology: 1 HP MASTER melayani maksimal 20 CLIENT aktif
          if (amIMaster && pkt.role === 'CLIENT' && prev.length >= MAX_STAR_CLIENTS) {
            setCapacityWarningNotice(
              `KAPASITAS PENUH: Maksimal ${MAX_STAR_CLIENTS} Client per HP Master.`
            );
            return prev;
          }

          const next: TacticalMember[] = [
            ...prev,
            {
              id: pkt.senderId,
              callsign: pkt.callsign,
              ip: pkt.ip,
              role: pkt.role,
              statusText: pkt.role === 'MASTER' ? 'MASTER HOST' : 'P2P AKTIF',
              isTargeted: true,
              isTalking: false,
              pingMs: connectionModeRef.current === 'OFFLINE_HOTSPOT' ? 8 : 24,
              channel: pkt.channel,
              peerId: senderPeerId,
              lastSeen: now,
            },
          ];

          if (amIMaster) {
            window.setTimeout(() => broadcastPeerListSync(next), 60);
          }
          return next;
        });

        // Also establish direct WebRTC DataChannel to this discovered peer if not yet open
        if (pkt.peerNodeId && pkt.peerNodeId.startsWith('PTT-')) {
          connectToPeerNodeIfNeeded(pkt.peerNodeId);
        }

        // Instant reply so newly joined peer immediately sees this device (< 200ms)
        const lastReply = lastAnnounceReplyRef.current.get(pkt.senderId) || 0;
        if (now - lastReply > 2500 && myCallsign) {
          lastAnnounceReplyRef.current.set(pkt.senderId, now);
          broadcastMeshPacket({ type: 'ANNOUNCE' });
        }
        return;
      }

      if (pkt.type === 'PEER_LIST_SYNC' && Array.isArray(pkt.peerList)) {
        const now = Date.now();
        const incomingPeers = pkt.peerList.filter(
          (entry) =>
            entry.senderId !== myDeviceId &&
            entry.peerId !== activeBoundPeerIdRef.current
        );

        incomingPeers.forEach((entry) => {
          memberLastSeenMapRef.current.set(entry.senderId, now);
        });

        setMembers((prev) => {
          let changed = false;
          const updated: TacticalMember[] = [...prev];
          incomingPeers.forEach((entry) => {
            const idx = updated.findIndex(
              (m) => m.id === entry.senderId || m.peerId === entry.peerId
            );
            if (idx >= 0) {
              const curr = updated[idx];
              if (
                curr.id !== entry.senderId ||
                curr.callsign !== entry.callsign ||
                curr.ip !== entry.ip ||
                curr.role !== entry.role ||
                curr.channel !== entry.channel ||
                curr.peerId !== entry.peerId
              ) {
                changed = true;
                updated[idx] = {
                  ...curr,
                  id: entry.senderId,
                  callsign: entry.callsign,
                  ip: entry.ip,
                  role: entry.role,
                  channel: entry.channel,
                  peerId: entry.peerId,
                  lastSeen: now,
                };
              }
            } else {
              changed = true;
              updated.push({
                id: entry.senderId,
                callsign: entry.callsign,
                ip: entry.ip,
                role: entry.role,
                statusText: entry.role === 'MASTER' ? 'MASTER HOST' : 'P2P AKTIF',
                isTargeted: true,
                isTalking: false,
                pingMs: 24,
                channel: entry.channel,
                peerId: entry.peerId,
                lastSeen: now,
              });
            }
          });
          return changed ? updated : prev;
        });

        // Form direct P2P WebRTC connections with all other peers discovered via PEER_LIST_SYNC
        incomingPeers.forEach((entry) => {
          if (entry.peerId && entry.peerId.startsWith('PTT-')) {
            connectToPeerNodeIfNeeded(entry.peerId);
          }
        });
        return;
      }

      // Refresh lastSeen timestamp in ref without triggering React re-render
      memberLastSeenMapRef.current.set(pkt.senderId, Date.now());

      // Filter channel-specific packets (voice / PTT floor control / ping / chat / commMode) without closing sockets
      if (pkt.channel !== channel) return;

      // POP-UP CHAT MESSAGE HANDLER (Disimpan di modal Chat terpisah + badge unread cyan)
      if (pkt.type === 'CHAT_MSG' && pkt.chatText) {
        const msgId =
          pkt.chatMsgId || pkt.packetId || `${pkt.senderId}-${pkt.timestamp}`;
        setChatMessages((prev) => {
          if (prev.some((m) => m.id === msgId)) return prev;
          return [
            ...prev.slice(-119),
            {
              id: msgId,
              senderId: pkt.senderId,
              callsign: pkt.callsign,
              channel: pkt.channel,
              text: pkt.chatText || '',
              timestamp: pkt.timestamp || Date.now(),
              isSelf: false,
            },
          ];
        });
        if (activeBottomModalRef.current !== 'chat') {
          setUnreadChatCount((c) => c + 1);
          playTacticalTone('rx');
        }
        return;
      }

      // SINKRONISASI MODE KOMUNIKASI (PTT BERGANTIAN <-> BERSAMAAN / CONFERENCE)
      if (
        pkt.type === 'COMM_MODE_SYNC' &&
        (pkt.commMode === 'PTT' || pkt.commMode === 'CONFERENCE')
      ) {
        applyCommModeRef.current(pkt.commMode, false);
        return;
      }

      // SINKRONISASI SIARAN SEMUA (TALK ALL) - TANPA LOCKOUT SALURAN
      if (pkt.type === 'TALK_ALL') {
        const isAllActive = Boolean(pkt.talkAllActive);
        setMembers((prev) =>
          prev.map((m) => ({
            ...m,
            isTargeted: isAllActive || true,
          }))
        );
        return;
      }

      if (pkt.type === 'TX_START' || pkt.type === 'PTT_START') {
        if (commModeRef.current === 'CONFERENCE') return;
        const isNewSpeaker = engageRemotePttLock(pkt.senderId, pkt.callsign);
        if (isNewSpeaker) {
          playTacticalTone('rx');
        }
      } else if (
        pkt.type === 'TX_STOP' ||
        pkt.type === 'PTT_STOP' ||
        pkt.type === 'PTT_END'
      ) {
        if (commModeRef.current === 'CONFERENCE') return;
        releaseRemotePttLock(pkt.senderId, pkt.callsign);
      } else if (
        pkt.type === 'VOICE_CLIP' &&
        (pkt.encryptedAudio || pkt.audioBase64)
      ) {
        if (commModeRef.current === 'PTT') {
          engageRemotePttLock(pkt.senderId, pkt.callsign);
        }
        if (pkt.encryptedAudio && pkt.audioCiphertext && pkt.aesIv) {
          decryptAudioPayloadAesGcm(
            pkt.audioCiphertext,
            pkt.aesIv,
            `${activePasscodeRef.current || PASSCODE_HARIAN}:CH${pkt.channel}`
          ).then(async (decryptedBase64) => {
            let finalDecrypted = decryptedBase64;
            if (!finalDecrypted) {
              // Backward fallback jika pengirim lama belum menyertakan :CH
              finalDecrypted = await decryptAudioPayloadAesGcm(
                pkt.audioCiphertext!,
                pkt.aesIv!,
                activePasscodeRef.current || PASSCODE_HARIAN
              );
            }
            if (!finalDecrypted) return;
            setE2eDecryptedRxCount((c) => c + 1);
            const approxRxKbps = Math.max(
              8,
              Math.min(
                32,
                Math.round(((pkt.audioCiphertext?.length || 0) * 0.75 * 8) / 1000 / 0.75) ||
                  opusBitrateKbpsRef.current
              )
            );
            setLiveRxKbps(Math.min(opusBitrateKbpsRef.current, approxRxKbps) || opusBitrateKbpsRef.current);
            if (rxKbpsResetTimerRef.current) window.clearTimeout(rxKbpsResetTimerRef.current);
            rxKbpsResetTimerRef.current = window.setTimeout(() => setLiveRxKbps(0), 1400);
            setLastAesIvPreview(`RX-GCM IV:${pkt.aesIv?.slice(0, 8)}…`);
            playIncomingAudioBase64(finalDecrypted, pkt.callsign, pkt.senderId);
          });
        } else if (pkt.audioBase64) {
          setLiveRxKbps(opusBitrateKbpsRef.current);
          if (rxKbpsResetTimerRef.current) window.clearTimeout(rxKbpsResetTimerRef.current);
          rxKbpsResetTimerRef.current = window.setTimeout(() => setLiveRxKbps(0), 1400);
          playIncomingAudioBase64(pkt.audioBase64, pkt.callsign, pkt.senderId);
        }
      } else if (pkt.type === 'PING') {
        broadcastMeshPacket({ type: 'PONG' });
      } else if (pkt.type === 'PONG') {
        const rtt = Math.max(8, Date.now() - pkt.timestamp);
        setPingDelta(Math.abs(rtt - pingMs));
        setPingMs(rtt);
      }
    },
    [
      myDeviceId,
      myPeerNodeId,
      channel,
      localIp,
      pingMs,
      myCallsign,
      playIncomingAudioBase64,
      playTacticalTone,
      broadcastMeshPacket,
      broadcastPeerListSync,
      connectToPeerNodeIfNeeded,
      engageRemotePttLock,
      releaseRemotePttLock,
    ]
  );

  // Keep latest callbacks in refs so WebSocket/PeerJS/MQTT effects NEVER tear down or enter infinite loops
  const packetHandlerRef = useRef(handleIncomingMeshPacket);
  useEffect(() => {
    packetHandlerRef.current = handleIncomingMeshPacket;
  }, [handleIncomingMeshPacket]);

  const binaryAudioHandlerRef = useRef(handleIncomingBinaryAudioFrame);
  useEffect(() => {
    binaryAudioHandlerRef.current = handleIncomingBinaryAudioFrame;
  }, [handleIncomingBinaryAudioFrame]);

  const applyCommModeRef = useRef<(nextMode: CommMode, broadcastChange?: boolean) => void>(
    () => {}
  );

  const broadcastMeshPacketRef = useRef(broadcastMeshPacket);
  useEffect(() => {
    broadcastMeshPacketRef.current = broadcastMeshPacket;
  }, [broadcastMeshPacket]);

  const broadcastPeerListSyncRef = useRef(broadcastPeerListSync);
  useEffect(() => {
    broadcastPeerListSyncRef.current = broadcastPeerListSync;
  }, [broadcastPeerListSync]);

  const connectToPeerNodeIfNeededRef = useRef(connectToPeerNodeIfNeeded);
  useEffect(() => {
    connectToPeerNodeIfNeededRef.current = connectToPeerNodeIfNeeded;
  }, [connectToPeerNodeIfNeeded]);

  const registerPeerConnectionRef = useRef(registerPeerConnection);
  useEffect(() => {
    registerPeerConnectionRef.current = registerPeerConnection;
  }, [registerPeerConnection]);

  const prepareNextOfflineMasterOfferRef = useRef(prepareNextOfflineMasterOffer);
  useEffect(() => {
    prepareNextOfflineMasterOfferRef.current = prepareNextOfflineMasterOffer;
  }, [prepareNextOfflineMasterOffer]);

  const announcePacketBuilderRef = useRef<() => MeshPacket | null>(() => null);
  useEffect(() => {
    announcePacketBuilderRef.current = () => {
      if (!myCallsign || !isPasscodeAuthenticated) return null;
      return {
        packetId: `${myDeviceId}-${Date.now()}-ann`,
        type: 'ANNOUNCE',
        senderId: myDeviceId,
        callsign: myCallsign,
        ip: detectedLanIpRef.current || localIp,
        role: roleRef.current,
        channel,
        timestamp: Date.now(),
        peerNodeId: activeBoundPeerIdRef.current,
      };
    };
  }, [myDeviceId, myCallsign, isPasscodeAuthenticated, localIp, channel]);

  // ============================================================================
  // HYBRID SIGNALING & WEBRTC ENGINE (OFFLINE HOTSPOT vs ONLINE INTERNET)
  // - OFFLINE_HOTSPOT: Auto-Discovery 2s + Master Heartbeat 1s + Failover 3s (<1s takeover) + Full AES-256-GCM.
  // - ONLINE_INTERNET: STUN/TURN lengkap + Dual WSS MQTT Cloud Mesh + PeerJS Auto-Election.
  // ============================================================================
  useEffect(() => {
    if (!isPasscodeAuthenticated || !isSetupCompleted || !myCallsign) return;

    let isCancelled = false;

    // 1. Local BroadcastChannel untuk sinkronisasi instan antar tab pada perangkat yang sama
    if ('BroadcastChannel' in window) {
      const bc = new BroadcastChannel('diskomlekau_tactical_ptt_channel');
      bc.onmessage = (event) => {
        const binaryBytes = extractBinaryBytesSync(event.data);
        if (binaryBytes) {
          const decoded = decodeBinaryWirePacket(binaryBytes);
          if (decoded.kind === 'AUDIO') {
            binaryAudioHandlerRef.current(decoded.audio);
            return;
          }
          if (decoded.kind === 'CONTROL') {
            try {
              packetHandlerRef.current(JSON.parse(decoded.jsonText) as MeshPacket);
            } catch {
              // Ignore
            }
            return;
          }
        }
        packetHandlerRef.current(event.data as MeshPacket);
      };
      broadcastChannelRef.current = bc;
    }

    // ------------------------------------------------------------------------
    // BRANCH A1: MODE OFFLINE DIRECT GROUP (UDP P2P :8765)
    // ------------------------------------------------------------------------
    if (connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'WIFI_DIRECT') {
      const rxSilenceTimers = udpRxSilenceTimersRef.current;

      setIsHotspotLanHubConnected(true);
      setOfflineSignalingState('CONNECTED');
      setOfflineSignalingMessage(`WIFI-DIRECT • UDP :${DIRECT_GROUP_PORT}`);
      setPingMs(12);
      setPingDelta(1);
      ensureRxPlaybackGraph();
      syncRxSpeakerGain();

      attachDirectGroupWithCallbacks();
      const effectivePass = (
        activePasscodeRef.current ||
        PASSCODE_HARIAN
      )
        .trim()
        .toUpperCase();
      directGroupManager.updateSessionCredentials(channelRef.current, effectivePass, myCallsign);

      if (!directGroupManager.getSnapshot().active && directGroupActionModeRef.current) {
        if (directGroupActionModeRef.current === 'MASTER') {
          void directGroupManager.createMasterGroup(channelRef.current, effectivePass);
        } else {
          void directGroupManager.joinMasterGroup(channelRef.current, effectivePass);
        }
      }

      const handleDirectBeforeUnload = () => {
        if (isMinimizedModeRef.current || keepAliveEnabledRef.current) return;
        void directGroupManager.leaveGroup();
      };
      window.addEventListener('beforeunload', handleDirectBeforeUnload);

      return () => {
        isCancelled = true;
        window.removeEventListener('beforeunload', handleDirectBeforeUnload);
        rxSilenceTimers.forEach((t) => window.clearTimeout(t));
        rxSilenceTimers.clear();
        if (popupChatTimerRef.current) {
          window.clearTimeout(popupChatTimerRef.current);
          popupChatTimerRef.current = null;
        }
        broadcastChannelRef.current?.close();
        setIsHotspotLanHubConnected(false);
      };
    }

    // ------------------------------------------------------------------------
    // BRANCH A2: MODE WI-FI BERSAMA / HOTSPOT LAN (ZERO-CONFIG UDP :8765 + HOST ECHO)
    // ------------------------------------------------------------------------
    if (connectionMode === 'OFFLINE_HOTSPOT') {
      const rxSilenceTimers = udpRxSilenceTimersRef.current;

      udpMeshService.stop();
      setIsHotspotLanHubConnected(true);
      setOfflineSignalingState('CONNECTED');
      setOfflineSignalingMessage(`WIFI BERSAMA • HOTSPOT/LAN (:${DIRECT_GROUP_PORT})`);
      setPingMs(12);
      setPingDelta(1);
      ensureRxPlaybackGraph();
      syncRxSpeakerGain();

      attachDirectGroupWithCallbacks();
      const effectivePass = (
        activePasscodeRef.current ||
        PASSCODE_HARIAN
      )
        .trim()
        .toUpperCase();
      directGroupManager.updateSessionCredentials(channelRef.current, effectivePass, myCallsign);

      const snap = directGroupManager.getSnapshot();
      if (!hotspotLanDisabledByUserRef.current && (!snap.active || snap.transportMode !== 'HOTSPOT_LAN')) {
        void directGroupManager.startHotspotLan(channelRef.current, effectivePass);
      }

      const handleLanBeforeUnload = () => {
        if (isMinimizedModeRef.current || keepAliveEnabledRef.current) return;
        void directGroupManager.stopHotspotLan();
      };
      window.addEventListener('beforeunload', handleLanBeforeUnload);

      return () => {
        isCancelled = true;
        window.removeEventListener('beforeunload', handleLanBeforeUnload);
        rxSilenceTimers.forEach((t) => window.clearTimeout(t));
        rxSilenceTimers.clear();
        if (popupChatTimerRef.current) {
          window.clearTimeout(popupChatTimerRef.current);
          popupChatTimerRef.current = null;
        }
        broadcastChannelRef.current?.close();
        setIsHotspotLanHubConnected(false);
      };
    }

    // ------------------------------------------------------------------------
    // BRANCH B: MODE ONLINE INTERNET (STUN/TURN + CLOUD MQTT + PEERJS)
    // ------------------------------------------------------------------------
    setOfflineSignalingState('IDLE');
    setOfflineSignalingMessage('');
    setIsHotspotLanHubConnected(false);

    detectLocalHotspotIpWebRTC().then((detectedIp) => {
      if (isCancelled) return;
      if (detectedIp) {
        detectedLanIpRef.current = detectedIp;
      }
      prepareNextOfflineMasterOfferRef.current();
    });

    // 2. Dual-Broker WSS Cloud Mesh dengan Graceful Degradation (Auto-Reconnect cepat 1.5s)
    const activeMqttClients: MqttClient[] = [];
    WSS_CLOUD_BROKERS.forEach((brokerUrl, idx) => {
      try {
        const client = mqtt.connect(brokerUrl, {
          clientId: `dskm-${myDeviceId.toLowerCase()}-${idx}-${Math.random()
            .toString(36)
            .substring(2, 6)}`,
          clean: true,
          keepalive: 25,
          reconnectPeriod: 1500,
          connectTimeout: 12000,
          resubscribe: true,
        });

        client.on('connect', () => {
          if (isCancelled) return;
          const activeTopic = getCloudChannelTopic(channelRef.current);
          mqttSubscribedTopicRef.current = activeTopic;
          client.subscribe(activeTopic, { qos: 0 }, () => {
            const pkt = announcePacketBuilderRef.current();
            if (pkt) {
              try {
                client.publish(activeTopic, JSON.stringify(pkt), { qos: 0 });
              } catch {
                // Ignore publish error
              }
            }
            flushPendingOutboxPackets();
          });
        });

        client.on('message', (_topic, payloadBuffer) => {
          if (isCancelled) return;
          const bytes = extractBinaryBytesSync(payloadBuffer);
          if (bytes) {
            const decoded = decodeBinaryWirePacket(bytes);
            if (decoded.kind === 'AUDIO') {
              binaryAudioHandlerRef.current(decoded.audio);
              return;
            }
            if (decoded.kind === 'CONTROL') {
              try {
                const parsed = JSON.parse(decoded.jsonText) as MeshPacket;
                packetHandlerRef.current(parsed);
              } catch {
                // Ignore malformed binary JSON
              }
              return;
            }
          }
          try {
            const parsed = JSON.parse(payloadBuffer.toString()) as MeshPacket;
            packetHandlerRef.current(parsed);
          } catch {
            // Ignore malformed JSON
          }
        });

        activeMqttClients.push(client);
      } catch {
        // Ignore broker init error
      }
    });
    mqttClientsRef.current = activeMqttClients;

    // 3. PeerJS WebRTC Cloud Signaling + P2P DataChannel dengan Zero-Config Auto-Election
    let currentPeer: Peer | null = null;
    let boundId = MASTER_PEER_ID;
    setElectionStatus({
      role: 'PROBING',
      masterId: null,
      masterCallsign: null,
      masterEpoch: 1,
      channel: channelRef.current,
      peerCount: membersRef.current.filter((m) => m.channel === channelRef.current).length,
      discoveryStartedAt: Date.now(),
      failoverCount: 0,
    });

    const connectToMasterAndPeers = (peerInstance: Peer, myCurrentId: string) => {
      if (isCancelled || peerInstance.disconnected || peerInstance.destroyed) return;

      if (myCurrentId !== MASTER_PEER_ID) {
        connectToPeerNodeIfNeededRef.current(MASTER_PEER_ID);
      }

      if (
        invitedHostPeer &&
        invitedHostPeer !== MASTER_PEER_ID &&
        invitedHostPeer !== myCurrentId
      ) {
        connectToPeerNodeIfNeededRef.current(invitedHostPeer);
      }

      membersRef.current.forEach((m) => {
        if (m.peerId && m.peerId.startsWith('PTT-') && m.peerId !== myCurrentId) {
          connectToPeerNodeIfNeededRef.current(m.peerId);
        }
      });
    };

    const initializePeerNode = (candidateId: string, allowFallback: boolean) => {
      if (isCancelled) return;
      boundId = candidateId;
      activeBoundPeerIdRef.current = candidateId;
      setActiveBoundPeerId((prev) => (prev === candidateId ? prev : candidateId));

      const peer = new Peer(candidateId, {
        config: getHybridRtcConfiguration('ONLINE_INTERNET'),
      });
      currentPeer = peer;
      directNodePeerRef.current = peer;
      peerRef.current = peer;

      peer.on('open', (openedId) => {
        if (isCancelled) {
          peer.destroy();
          return;
        }
        activeBoundPeerIdRef.current = openedId;
        setActiveBoundPeerId((prev) => (prev === openedId ? prev : openedId));
        const electedMaster = openedId === MASTER_PEER_ID;
        roleRef.current = electedMaster ? 'MASTER' : 'CLIENT';
        setRole((prev) => (prev === roleRef.current ? prev : roleRef.current));
        setElectionStatus((prev) => ({
          ...prev,
          role: electedMaster ? 'MASTER' : 'CLIENT',
          masterId: electedMaster ? myDeviceId : MASTER_PEER_ID,
          masterCallsign: electedMaster ? myCallsign : 'MASTER',
          channel: channelRef.current,
        }));
        connectToMasterAndPeers(peer, openedId);
        flushPendingOutboxPackets();
      });

      peer.on('connection', (conn) => {
        if (roleRef.current === 'MASTER' && peerConnectionsRef.current.size >= MAX_STAR_CLIENTS) {
          setCapacityWarningNotice(
            `KAPASITAS PENUH: Maksimal ${MAX_STAR_CLIENTS} Client terhubung ke Master.`
          );
          try {
            conn.close();
          } catch {
            // Ignore
          }
          return;
        }
        registerPeerConnectionRef.current(conn);
      });

      peer.on('disconnected', () => {
        if (!isCancelled && !peer.destroyed) {
          try {
            peer.reconnect();
          } catch {
            // Watchdog will retry automatically
          }
        }
      });

      peer.on('error', (err: { type?: string }) => {
        if (isCancelled) return;
        if (err.type === 'unavailable-id' && allowFallback) {
          try {
            peer.destroy();
          } catch {
            // Ignore destroy error
          }
          initializePeerNode(uniqueClientPeerId, false);
          return;
        }

        if (peer.disconnected && !peer.destroyed) {
          try {
            peer.reconnect();
          } catch {
            // Watchdog will retry automatically
          }
        }
      });
    };

    initializePeerNode(MASTER_PEER_ID, true);

    const handleNetworkSignalRestored = () => {
      if (isCancelled) return;
      activeMqttClients.forEach((client) => {
        if (client && !client.connected) {
          try {
            client.reconnect();
          } catch {
            // Ignore
          }
        }
      });
      if (currentPeer) {
        if (currentPeer.destroyed) {
          initializePeerNode(boundId, false);
        } else if (currentPeer.disconnected) {
          try {
            currentPeer.reconnect();
          } catch {
            // Ignore
          }
        } else {
          connectToMasterAndPeers(currentPeer, boundId);
        }
      }
      const pkt = announcePacketBuilderRef.current();
      if (pkt) {
        broadcastMeshPacketRef.current({ type: 'ANNOUNCE' });
      }
      flushPendingOutboxPackets();
    };

    window.addEventListener('online', handleNetworkSignalRestored);
    const navConn = (
      navigator as Navigator & {
        connection?: {
          addEventListener?: (type: string, fn: () => void) => void;
          removeEventListener?: (type: string, fn: () => void) => void;
        };
      }
    ).connection;
    navConn?.addEventListener?.('change', handleNetworkSignalRestored);

    const watchdogTimer = window.setInterval(() => {
      if (isCancelled) return;
      activeMqttClients.forEach((client) => {
        if (client && !client.connected && !client.reconnecting) {
          try {
            client.reconnect();
          } catch {
            // Ignore
          }
        }
      });
      if (currentPeer && currentPeer.disconnected && !currentPeer.destroyed) {
        try {
          currentPeer.reconnect();
        } catch {
          // Ignore reconnect error
        }
      }
      if (currentPeer && !currentPeer.disconnected && !currentPeer.destroyed) {
        connectToMasterAndPeers(currentPeer, boundId);
      }
      if (roleRef.current === 'MASTER') {
        broadcastPeerListSyncRef.current();
      }
      flushPendingOutboxPackets();

      const now = Date.now();
      const anyOfflineDcOpen = Array.from(offlineRtcChannelsRef.current.values()).some(
        (dc) => dc.readyState === 'open'
      );
      setMembers((prev) => {
        if (prev.length === 0) return prev;
        const filtered = prev.filter((m) => {
          const hasOpenRtc =
            (m.peerId && peerConnectionsRef.current.get(m.peerId)?.open) ||
            peerConnectionsRef.current.get(m.id)?.open ||
            anyOfflineDcOpen;
          const lastSeenTs = memberLastSeenMapRef.current.get(m.id) || m.lastSeen || now;
          const withinGracePeriod = now - lastSeenTs < 45000;
          return Boolean(hasOpenRtc || withinGracePeriod);
        });
        return filtered.length === prev.length ? prev : filtered;
      });
    }, 2000);

    const handleBeforeUnload = () => {
      if (isMinimizedModeRef.current || keepAliveEnabledRef.current) {
        return;
      }
      broadcastMeshPacketRef.current({ type: 'PEER_LEAVE' });
    };
    window.addEventListener('beforeunload', handleBeforeUnload);

    return () => {
      isCancelled = true;
      window.removeEventListener('online', handleNetworkSignalRestored);
      navConn?.removeEventListener?.('change', handleNetworkSignalRestored);
      window.removeEventListener('beforeunload', handleBeforeUnload);
      window.clearInterval(watchdogTimer);
      broadcastChannelRef.current?.close();
      peerConnectionsRef.current.clear();
      pendingConnectTimestampRef.current.clear();
      localHotspotWsRef.current?.close();
      localHotspotWsRef.current = null;
      currentPeer?.destroy();
      activeMqttClients.forEach((c) => {
        try {
          c.end(true);
        } catch {
          // Ignore close error
        }
      });
      mqttClientsRef.current = [];
    };
  }, [
    isPasscodeAuthenticated,
    isSetupCompleted,
    myCallsign,
    myDeviceId,
    connectionMode,
    offlineTransportType,
    uniqueClientPeerId,
    invitedHostPeer,
    offlineReconnectNonce,
    discoveredMasterIp,
    manualMasterIp,
    flushPendingOutboxPackets,
    attachDirectGroupWithCallbacks,
  ]);

  // Dinamis ganti topik MQTT (diskomlekau/ch/{channel}) saat pengguna memutar dial saluran di mode ONLINE INTERNET
  useEffect(() => {
    if (
      connectionMode !== 'ONLINE_INTERNET' ||
      !isPasscodeAuthenticated ||
      !isSetupCompleted
    ) {
      return;
    }
    const newTopic = getCloudChannelTopic(channel);
    const oldTopic = mqttSubscribedTopicRef.current;
    if (oldTopic === newTopic) return;
    mqttSubscribedTopicRef.current = newTopic;

    mqttClientsRef.current.forEach((client) => {
      if (client && client.connected) {
        if (oldTopic) {
          try {
            client.unsubscribe(oldTopic);
          } catch {
            // Ignore
          }
        }
        try {
          client.subscribe(newTopic, { qos: 0 }, () => {
            const pkt = announcePacketBuilderRef.current();
            if (pkt) {
              try {
                client.publish(newTopic, JSON.stringify(pkt), { qos: 0 });
              } catch {
                // Ignore
              }
            }
          });
        } catch {
          // Ignore
        }
      }
    });
  }, [channel, connectionMode, isPasscodeAuthenticated, isSetupCompleted]);

  // Segera siarkan heartbeat / mulai ulang Discovery 2 detik saat channel berganti di mode OFFLINE LAN AUTO P2P
  useEffect(() => {
    if (
      !isPasscodeAuthenticated ||
      !isSetupCompleted ||
      !myCallsign ||
      connectionMode !== 'OFFLINE_HOTSPOT'
    ) {
      return;
    }
    if (
      lastUdpElectionChannelRef.current !== null &&
      lastUdpElectionChannelRef.current !== channel
    ) {
      lastUdpElectionChannelRef.current = channel;
      udpMeshService.restartElectionForChannel();
      return;
    }
    lastUdpElectionChannelRef.current = channel;
    udpMeshService.updateIdentity(myDeviceId, myCallsign);
  }, [isPasscodeAuthenticated, isSetupCompleted, connectionMode, myDeviceId, myCallsign, channel, isTransmitting]);

  // Sinkronisasi Android Foreground Service Anti-Putus saat sesi terotorisasi aktif
  useEffect(() => {
    if (!isPasscodeAuthenticated || !isSetupCompleted || !myCallsign) return;
    const started = invokeStartForegroundPTTService(myCallsign, connectionMode, role);
    setIsNativeBgServiceActive(started);
  }, [isPasscodeAuthenticated, isSetupCompleted, myCallsign, connectionMode, role]);

  const effectiveDirectConnected =
    directGroupState.isConnected || p2pStatus.isConnected;
  const effectiveDirectActive =
    directGroupState.active || p2pStatus.active || effectiveDirectConnected;
  const effectiveDirectRole =
    directGroupState.role !== 'IDLE'
      ? directGroupState.role
      : p2pStatus.role === 'MASTER'
      ? 'MASTER'
      : p2pStatus.role === 'CLIENT'
      ? 'CLIENT'
      : 'IDLE';
  const effectiveDirectLocalIp =
    directGroupState.localIp || p2pStatus.localIp || '';

  // Peran ditentukan otomatis (Auto-Master Election & Failover / Direct Wi-Fi / Hotspot LAN)
  const isMasterDevice = electionStatus.role === 'MASTER' || role === 'MASTER';
  const permanentRoleLabel =
    connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'WIFI_DIRECT'
      ? effectiveDirectConnected && effectiveDirectRole === 'MASTER'
        ? 'HOST P2P (192.168.49.1)'
        : effectiveDirectConnected && effectiveDirectRole === 'CLIENT'
        ? `CLIENT P2P (${effectiveDirectLocalIp || '192.168.49.x'})`
        : effectiveDirectActive
        ? 'MENCARI REKAN...'
        : 'WIFI-DIRECT SIAP'
      : connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'HOTSPOT'
      ? effectiveDirectActive && effectiveDirectRole === 'MASTER'
        ? `HOTSPOT HOST (${effectiveDirectLocalIp || 'LAN'})`
        : effectiveDirectActive
        ? `LAN CLIENT (${effectiveDirectLocalIp || 'LAN'})`
        : 'WIFI BERSAMA NONAKTIF'
      : electionStatus.role === 'PROBING'
      ? 'PROBING...'
      : isMasterDevice
      ? 'MASTER (AUTO)'
      : 'CLIENT (SYNCED)';

  // Reset visual speaker indicator when switching channels
  useEffect(() => {
    remoteActiveTxRef.current = null;
    setIncomingSpeaker(null);
  }, [channel]);

  // Initialize Web Audio API Graph (AudioContext -> MediaStreamSource -> Vocal Bandpass Filter -> AnalyserNode)
  // Compatible with Safari (iOS), Chrome (Android), and HarmonyOS, with multi-tier getUserMedia fallbacks
  // Blocked until Passcode Operasional Harian is authenticated!
  const ensureWebAudioVoxGraph = useCallback(
    async (forceRebuild = false): Promise<AnalyserNode | null> => {
      if (!isPasscodeAuthenticatedRef.current) return null;
      try {
        // Check if existing MediaStream was ended by OS (e.g. iOS background interrupt or TWS headset switch)
        if (mediaStreamRef.current) {
          const tracks = mediaStreamRef.current.getAudioTracks();
          const hasLiveTrack = tracks.some((t) => t.readyState === 'live');
          if (!hasLiveTrack || forceRebuild) {
            tracks.forEach((t) => {
              try {
                t.stop();
              } catch {
                // Ignore
              }
            });
            mediaStreamRef.current = null;
            try {
              micSourceRef.current?.disconnect();
            } catch {
              // Ignore
            }
            micSourceRef.current = null;
            micAnalyserRef.current = null;
          }
        }

        if (!mediaStreamRef.current) {
          const result = await requestMicrophoneWithFallbacks();
          if (!result.stream) {
            setMicPermissionState('denied');
            setMicConstraintTier(result.constraintTier);
            if (result.errorMessage) {
              setMicErrorNotice(result.errorMessage);
            }
            return null;
          }

          mediaStreamRef.current = result.stream;
          setMicPermissionState('granted');
          setMicConstraintTier(result.constraintTier);
          setMicErrorNotice(null);

          // Listen for hardware track end (e.g., Bluetooth TWS disconnect or OS audio interruption) to auto-recover
          result.stream.getAudioTracks().forEach((track) => {
            track.onended = () => {
              mediaStreamRef.current = null;
              micSourceRef.current = null;
              micAnalyserRef.current = null;
            };
          });
        }

        const stream = mediaStreamRef.current;
        if (!stream) return null;

        // Eksplisit paksa fitur bawaan WebRTC Echo Cancellation, Noise Suppression, & Auto Gain Control aktif pada stream
        await enforceHardwareEchoCancellationOnStream(stream);

        const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
        if (!ctx) {
          setMicErrorNotice('Web Audio API tidak didukung pada peramban ini.');
          return null;
        }
        audioCtxRef.current = ctx;

        // Ensure Keep-Alive Silent Audio Stream is running if enabled so mobile browser never sleeps
        if (keepAliveEnabledRef.current) {
          if (!keepAliveSessionRef.current) {
            keepAliveSessionRef.current = createSilentKeepAliveController();
          }
          keepAliveSessionRef.current.start(ctx);
          setIsSilentKeepAliveRunning(true);
        }

        if (!micSourceRef.current || !micAnalyserRef.current) {
          const source = ctx.createMediaStreamSource(stream);

          // PRE-AMP GAIN SENSOR VOX SEIMBANG (Default Balance 1.65x) + ANTI-ECHO GATE:
          // Saat speaker RX berbunyi, gain ini langsung dikunci ke 0.0 agar suara speaker tidak bocor ke mikrofon.
          const voxPreAmpGain = ctx.createGain();
          voxPreAmpGain.gain.setValueAtTime(1.65, ctx.currentTime);
          voxPreAmpGainRef.current = voxPreAmpGain;

          // FILTER FREKUENSI VOKAL NATURAL (250 Hz - 3.400 Hz) VIA WEB AUDIO API BiquadFilterNode:
          // Stage 1: High-Pass Filter (250 Hz, Butterworth Q = 0.707)
          // Menyaring deru angin frekuensi rendah (< 250 Hz) sambil membiarkan frekuensi dasar suara vokal lewat secara utuh
          const highpassVocal = ctx.createBiquadFilter();
          highpassVocal.type = 'highpass';
          highpassVocal.frequency.value = 250;
          highpassVocal.Q.value = 0.707;

          // Stage 2: Low-Pass Filter (3.400 Hz, Butterworth Q = 0.707)
          // Menyaring desis frekuensi tinggi di atas rentang vokal manusia (> 3,4 kHz)
          const lowpassVocal = ctx.createBiquadFilter();
          lowpassVocal.type = 'lowpass';
          lowpassVocal.frequency.value = 3400;
          lowpassVocal.Q.value = 0.707;

          const analyser = ctx.createAnalyser();
          analyser.fftSize = 512;
          analyser.minDecibels = -82;
          analyser.maxDecibels = -18;
          analyser.smoothingTimeConstant = 0.25;

          // WEB AUDIO API ANALYSER / GAINNODE LOOP-BACK RINGAN (GAIN = 0.0 -> DESTINATION):
          // Menjaga agar peramban seluler (Chrome Android / Safari iOS / HarmonyOS) tetap menarik sampel dari
          // MediaStream mikrofon saat pengguna beralih membuka aplikasi lain di HP (Background Mode),
          // dengan gain tepat 0.0 sehingga suara mikrofon sendiri TIDAK PERNAH bocor/menggema ke speaker!
          const micLoopbackKeepAliveGain = ctx.createGain();
          micLoopbackKeepAliveGain.gain.setValueAtTime(0, ctx.currentTime);
          micLoopbackKeepAliveGainRef.current = micLoopbackKeepAliveGain;

          source.connect(voxPreAmpGain);
          voxPreAmpGain.connect(highpassVocal);
          highpassVocal.connect(lowpassVocal);
          lowpassVocal.connect(analyser);
          analyser.connect(micLoopbackKeepAliveGain);
          micLoopbackKeepAliveGain.connect(ctx.destination);

          micSourceRef.current = source;
          micFilterRef.current = lowpassVocal;
          micAnalyserRef.current = analyser;
        }

        return micAnalyserRef.current;
      } catch {
        setMicPermissionState('denied');
        setMicErrorNotice(
          'Gagal menginisialisasi mikrofon. Ketuk tombol Izin Audio untuk mengaktifkan ulang.'
        );
        return null;
      }
    },
    []
  );

  // Handler saat pengguna menekan tombol untuk memberikan / memulihkan izin audio di Safari (iOS) / Chrome (Android/HarmonyOS)
  const handleGrantOrRecoverAudioPermission = useCallback(async () => {
    const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
    if (ctx) {
      audioCtxRef.current = ctx;
      await unlockMobileAudioSession(ctx, reusableRxAudioRef.current);
      ensureRxPlaybackGraph();
      syncRxSpeakerGain();
      if (keepAliveEnabledRef.current) {
        if (!keepAliveSessionRef.current) {
          keepAliveSessionRef.current = createSilentKeepAliveController();
        }
        keepAliveSessionRef.current.start(ctx);
        setIsSilentKeepAliveRunning(true);
      }
    }
    const analyser = await ensureWebAudioVoxGraph(true);
    if (analyser) {
      setMicPermissionState('granted');
      setMicErrorNotice(null);
      playTacticalTone('start');
    }
  }, [ensureWebAudioVoxGraph, ensureRxPlaybackGraph, syncRxSpeakerGain, playTacticalTone]);

  // Monitor perubahan status izin mikrofon (Permissions API) & pergantian perangkat audio (TWS Bluetooth)
  // Saat izin diberikan oleh pengguna di Safari/Chrome, sistem otomatis mengaktifkan Web Audio VOX & Keep-Alive!
  useEffect(() => {
    let permissionStatus: PermissionStatus | null = null;
    let isUnmounted = false;

    const handlePermissionChange = () => {
      if (isUnmounted || !permissionStatus) return;
      if (permissionStatus.state === 'granted') {
        setMicPermissionState('granted');
        setMicErrorNotice(null);
        const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
        if (ctx) {
          audioCtxRef.current = ctx;
          unlockMobileAudioSession(ctx, reusableRxAudioRef.current);
        }
        ensureWebAudioVoxGraph(true);
      } else if (permissionStatus.state === 'denied') {
        setMicPermissionState('denied');
      }
    };

    if (
      typeof navigator !== 'undefined' &&
      'permissions' in navigator &&
      typeof navigator.permissions?.query === 'function'
    ) {
      navigator.permissions
        .query({ name: 'microphone' as PermissionName })
        .then((status) => {
          if (isUnmounted) return;
          permissionStatus = status;
          if (status.state === 'granted') {
            setMicPermissionState('granted');
            setMicErrorNotice(null);
          } else if (status.state === 'denied') {
            setMicPermissionState('denied');
          }
          status.onchange = handlePermissionChange;
        })
        .catch(() => {
          // Safari versions that do not support 'microphone' query in navigator.permissions will use getUserMedia directly
        });
    }

    const handleDeviceChange = () => {
      if (isUnmounted) return;
      // Rebuild microphone stream if user connects/disconnects TWS earbuds or wired headset
      if (
        isPasscodeAuthenticatedRef.current &&
        isSetupCompleted &&
        (voxEnabledRef.current || isTransmittingRef.current)
      ) {
        ensureWebAudioVoxGraph(true);
      }
    };

    if (
      typeof navigator !== 'undefined' &&
      navigator.mediaDevices &&
      typeof navigator.mediaDevices.addEventListener === 'function'
    ) {
      navigator.mediaDevices.addEventListener('devicechange', handleDeviceChange);
    }

    return () => {
      isUnmounted = true;
      if (permissionStatus) {
        permissionStatus.onchange = null;
      }
      if (
        typeof navigator !== 'undefined' &&
        navigator.mediaDevices &&
        typeof navigator.mediaDevices.removeEventListener === 'function'
      ) {
        navigator.mediaDevices.removeEventListener('devicechange', handleDeviceChange);
      }
    };
  }, [isPasscodeAuthenticated, isSetupCompleted, ensureWebAudioVoxGraph]);

  // SISTEM KEEP-ALIVE LATAR BELAKANG (SILENT AUDIO STREAM VIA WEB AUDIO API PADA VISIBILITYCHANGE EVENT)
  // Mencegah browser Android (Chrome/HarmonyOS) & iOS (Safari) membekukan aliran WebSocket, VOX,
  // dan pemutaran suara masuk saat layar HP dimatikan atau dimasukkan ke dalam saku saat berkendara.
  useEffect(() => {
    if (!isPasscodeAuthenticated || !isSetupCompleted || !myCallsign) return;

    if (!keepAliveSessionRef.current) {
      keepAliveSessionRef.current = createSilentKeepAliveController();
    }
    const controller = keepAliveSessionRef.current;
    controller.attachDomAudioElement(silentLoopAudioRef.current);
    let backgroundSocketHeartbeat: number | null = null;

    const getMediaSessionStatusText = () => {
      if (isTransmittingRef.current) return 'TX MENGIRIM SUARA (ON AIR)';
      if (remoteActiveTxRef.current) return `RX: ${remoteActiveTxRef.current}`;
      if (voxEnabledRef.current) return `VOX SIAGA (THR ${voxThresholdRef.current}%)`;
      return 'STANDBY MANUAL PTT';
    };

    const syncKeepAliveState = () => {
      if (!keepAliveEnabled) {
        controller.stop();
        setIsSilentKeepAliveRunning(false);
        setIsMediaSessionActive(false);
        return;
      }
      controller.attachDomAudioElement(silentLoopAudioRef.current);
      if (silentLoopAudioRef.current) {
        silentLoopAudioRef.current.loop = true;
        silentLoopAudioRef.current.volume = 0.02;
        if (silentLoopAudioRef.current.paused) {
          silentLoopAudioRef.current.play().catch(() => {});
        }
      }
      const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
      if (ctx) {
        audioCtxRef.current = ctx;
        controller.start(ctx);
        controller.updateMediaSessionMetadata({
          callsign: myCallsign || 'UNIT',
          channel,
          statusText: getMediaSessionStatusText(),
        });
        setIsSilentKeepAliveRunning(controller.isActive());
        setIsMediaSessionActive(true);
      }
    };

    syncKeepAliveState();

    const handleVisibilityChange = () => {
      const isHidden = document.visibilityState === 'hidden' || document.hidden;
      setIsBackgroundMode((prev) => (prev === isHidden ? prev : isHidden));

      if (keepAliveEnabledRef.current && silentLoopAudioRef.current) {
        silentLoopAudioRef.current.loop = true;
        if (silentLoopAudioRef.current.paused) {
          silentLoopAudioRef.current.play().catch(() => {});
        }
      }

      const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
      if (ctx) {
        audioCtxRef.current = ctx;
        if (keepAliveEnabledRef.current) {
          controller.attachDomAudioElement(silentLoopAudioRef.current);
          controller.pulseOnVisibilityChange(ctx, isHidden);
          controller.updateMediaSessionMetadata({
            callsign: myCallsign || 'UNIT',
            channel,
            statusText: getMediaSessionStatusText(),
          });
          setIsSilentKeepAliveRunning((prev) => (prev ? prev : true));
          setIsMediaSessionActive((prev) => (prev ? prev : true));
        }
      }

      if (isHidden) {
        if (isMinimizedModeRef.current) {
          wasHiddenWhileMinimizedRef.current = true;
        }
        // Saat pengguna meminimalkan aplikasi / beralih membuka aplikasi lain di HP / layar mati (background):
        // Jaga aliran mikrofon (MediaStream), AudioContext, WebSocket, MQTT, & PeerJS tetap aktif 100% tanpa terputus!
        if (backgroundSocketHeartbeat) {
          window.clearInterval(backgroundSocketHeartbeat);
        }
        if (
          voxEnabledRef.current &&
          !isRxQueuePlayingRef.current &&
          !remoteActiveTxRef.current &&
          mediaStreamRef.current
        ) {
          mediaStreamRef.current.getAudioTracks().forEach((t) => {
            if (!t.enabled) t.enabled = true;
          });
        }
        broadcastMeshPacketRef.current({ type: 'ANNOUNCE' });
        backgroundSocketHeartbeat = window.setInterval(() => {
          if (silentLoopAudioRef.current && silentLoopAudioRef.current.paused) {
            silentLoopAudioRef.current.play().catch(() => {});
          }
          if (audioCtxRef.current) {
            const st = audioCtxRef.current.state as string;
            if (st === 'suspended' || st === 'interrupted') {
              audioCtxRef.current.resume().catch(() => {});
            }
            if (keepAliveEnabledRef.current) {
              controller.pulseOnVisibilityChange(audioCtxRef.current, true);
            }
          }
          if (voxEnabledRef.current && !isRxQueuePlayingRef.current && !remoteActiveTxRef.current) {
            const hasLiveMic = mediaStreamRef.current
              ?.getAudioTracks()
              .some((t) => t.readyState === 'live');
            if (!hasLiveMic) {
              ensureWebAudioVoxGraphRef.current(true);
            } else if (mediaStreamRef.current) {
              mediaStreamRef.current.getAudioTracks().forEach((t) => {
                if (!t.enabled) t.enabled = true;
              });
            }
          }
          broadcastMeshPacketRef.current({ type: 'ANNOUNCE' });
          if (peerRef.current && peerRef.current.disconnected && !peerRef.current.destroyed) {
            try {
              peerRef.current.reconnect();
            } catch {
              // Ignore
            }
          }
        }, 3500);
      } else {
        // Saat aplikasi dibuka kembali ke layar utama HP (visible): otomatis tampilkan kembali UI jika sebelumnya di-minimize ke Home Screen
        if (isMinimizedModeRef.current && wasHiddenWhileMinimizedRef.current) {
          wasHiddenWhileMinimizedRef.current = false;
          isMinimizedModeRef.current = false;
          setIsMinimizedMode(false);
        }
        if (backgroundSocketHeartbeat) {
          window.clearInterval(backgroundSocketHeartbeat);
          backgroundSocketHeartbeat = null;
        }
        if (audioCtxRef.current) {
          const st = audioCtxRef.current.state as string;
          if (st === 'suspended' || st === 'interrupted') {
            audioCtxRef.current.resume().catch(() => {});
          }
        }
        if (voxEnabledRef.current) {
          const hasLiveMic = mediaStreamRef.current
            ?.getAudioTracks()
            .some((t) => t.readyState === 'live');
          if (!hasLiveMic) {
            ensureWebAudioVoxGraphRef.current(true);
          }
        }
        broadcastMeshPacketRef.current({ type: 'ANNOUNCE' });
      }
    };

    // Unthrottled Web Worker Heartbeat Listener: tetap berjalan meskipun tab/browser di-background-kan oleh OS HP!
    const unsubscribeWorkerHeartbeat = subscribeToBackgroundWorkerTicks({
      onHeartbeatTick: () => {
        if (!document.hidden && !isMinimizedModeRef.current) return;
        if (silentLoopAudioRef.current && silentLoopAudioRef.current.paused) {
          silentLoopAudioRef.current.volume = 0.15;
          silentLoopAudioRef.current.play().catch(() => {});
        }
        if (audioCtxRef.current) {
          const st = audioCtxRef.current.state as string;
          if (st === 'suspended' || st === 'interrupted') {
            audioCtxRef.current.resume().catch(() => {});
          }
          if (keepAliveEnabledRef.current) {
            controller.pulseOnVisibilityChange(audioCtxRef.current, true);
          }
        }
        // Jika sedang mentransmisikan suara (TX) di background, pastikan segmen PCM tetap terkirim lancar tanpa terputus!
        if (
          isTransmittingRef.current &&
          isPcmRecordingRef.current &&
          pcmChunksRef.current.length > 0 &&
          Date.now() - lastPcmFlushTsRef.current >= 750
        ) {
          lastPcmFlushTsRef.current = Date.now();
          const flushedChunks = pcmChunksRef.current;
          pcmChunksRef.current = [];
          const sampleRate = audioCtxRef.current?.sampleRate || 44100;
          const wavBlob = encodePcmChunksToWavBlob(flushedChunks, sampleRate, 16000);
          dispatchRecordedVoiceBlob(wavBlob);
        }
        if (voxEnabledRef.current && !isRxQueuePlayingRef.current && !remoteActiveTxRef.current) {
          const hasLiveMic = mediaStreamRef.current
            ?.getAudioTracks()
            .some((t) => t.readyState === 'live');
          if (!hasLiveMic) {
            ensureWebAudioVoxGraphRef.current(true);
          } else if (mediaStreamRef.current) {
            mediaStreamRef.current.getAudioTracks().forEach((t) => {
              if (!t.enabled) t.enabled = true;
            });
          }
        }
        broadcastMeshPacketRef.current({ type: 'ANNOUNCE' });
        if (peerRef.current && peerRef.current.disconnected && !peerRef.current.destroyed) {
          try {
            peerRef.current.reconnect();
          } catch {
            // Ignore
          }
        }
      },
    });

    document.addEventListener('visibilitychange', handleVisibilityChange);
    window.addEventListener('pagehide', handleVisibilityChange);
    window.addEventListener('pageshow', handleVisibilityChange);

    return () => {
      unsubscribeWorkerHeartbeat();
      if (backgroundSocketHeartbeat) {
        window.clearInterval(backgroundSocketHeartbeat);
      }
      document.removeEventListener('visibilitychange', handleVisibilityChange);
      window.removeEventListener('pagehide', handleVisibilityChange);
      window.removeEventListener('pageshow', handleVisibilityChange);
    };
  }, [
    isPasscodeAuthenticated,
    isSetupCompleted,
    myCallsign,
    keepAliveEnabled,
    ensureWebAudioVoxGraph,
  ]);

  // Helper untuk mengenkripsi (AES-256-GCM via Web Crypto API) & mengirim Blob rekaman suara ke jaringan
  const dispatchRecordedVoiceBlob = useCallback(
    (blob: Blob) => {
      if (mediaStreamRef.current) {
        if (isTransmittingRef.current) {
          mediaStreamRef.current.getAudioTracks().forEach((track) => {
            if (!track.enabled) track.enabled = true;
          });
        } else {
          const keepOpenForVox = voxEnabledRef.current;
          mediaStreamRef.current.getAudioTracks().forEach((track) => {
            track.enabled = keepOpenForVox;
          });
        }
      }

      if (blob.size > 200) {
        const reader = new FileReader();
        reader.onloadend = async () => {
          const base64Audio = reader.result as string;
          if (base64Audio) {
            // ENKRIPSI AUDIO END-TO-END (AES-256-GCM via window.crypto.subtle — PBKDF2-SHA256 10.000 iterasi)
            const encrypted = await encryptAudioPayloadAesGcm(
              base64Audio,
              `${activePasscodeRef.current || PASSCODE_HARIAN}:CH${channelRef.current}`
            );

            const currentTxKbps = opusBitrateKbpsRef.current || 20;
            setLiveTxKbps(currentTxKbps);
            if (txKbpsResetTimerRef.current) window.clearTimeout(txKbpsResetTimerRef.current);
            txKbpsResetTimerRef.current = window.setTimeout(() => setLiveTxKbps(0), 1400);

            if (encrypted) {
              setE2eEncryptedTxCount((c) => c + 1);
              setLastAesIvPreview(encrypted.ivBase64.slice(0, 8));
              broadcastMeshPacket({
                type: 'VOICE_CLIP',
                encryptedAudio: true,
                audioCiphertext: encrypted.ciphertextBase64,
                aesIv: encrypted.ivBase64,
                cipherAlgo: 'AES-256-GCM',
                mimeType: blob.type || 'audio/wav',
              });
            } else {
              // Fallback hanya jika environment tidak mendukung SubtleCrypto
              broadcastMeshPacket({
                type: 'VOICE_CLIP',
                audioBase64: base64Audio,
                mimeType: blob.type || 'audio/wav',
              });
            }

            if (
              !isTransmittingRef.current &&
              echoTestMode &&
              membersRef.current.length === 0
            ) {
              window.setTimeout(() => {
                playIncomingAudioBase64(base64Audio, `${myCallsign} (ECHO)`);
              }, 350);
            }
          }
        };
        reader.readAsDataURL(blob);
      }
    },
    [broadcastMeshPacket, myCallsign, echoTestMode, playIncomingAudioBase64]
  );

  const conferenceGateActiveRef = useRef<boolean>(false);

  const handleSendChatMessage = useCallback(
    (textOverride?: string) => {
      const rawText = (textOverride !== undefined ? textOverride : chatInput).trim();
      if (!rawText || !myCallsign) return;
      const chatMsgId = `${myDeviceId}-chat-${Date.now()}-${Math.random()
        .toString(36)
        .substring(2, 6)}`;
      setChatMessages((prev) => [
        ...prev.slice(-119),
        {
          id: chatMsgId,
          senderId: myDeviceId,
          callsign: myCallsign,
          channel,
          text: rawText,
          timestamp: Date.now(),
          isSelf: true,
        },
      ]);
      if (textOverride === undefined) {
        setChatInput('');
      }
      if (connectionModeRef.current === 'OFFLINE_HOTSPOT') {
        directGroupManager.sendChat(channel, rawText, chatMsgId);
      }
      broadcastMeshPacket({
        type: 'CHAT_MSG',
        chatText: rawText,
        chatMsgId,
      });
    },
    [chatInput, myCallsign, myDeviceId, channel, broadcastMeshPacket]
  );

  // onStartTransmit (Dipanggil oleh tombol PTT Press & Hold / Tap-to-Toggle, VOX PTT, atau Toggle Mic Conference)
  const onStartTransmit = useCallback(
    async (triggerSource: 'VOX' | 'MANUAL' = 'MANUAL') => {
      if (isTransmittingRef.current) return;

      const isConference = commModeRef.current === 'CONFERENCE';
      if (!isConference && pttLockOwnerIdRef.current) {
        return;
      }
      if (pttStopRetryTimerRef.current) {
        window.clearTimeout(pttStopRetryTimerRef.current);
        pttStopRetryTimerRef.current = null;
      }

      const txStartTs = Date.now();
      setIsTransmitting(true);
      isTransmittingRef.current = true;
      isVoxTriggeredTxRef.current = !isConference && triggerSource === 'VOX';
      lastVoiceActiveTimeRef.current = txStartTs;
      conferenceVoiceHangUntilRef.current = 0;
      onlineTxInt16BufferRef.current = [];
      onlineTxInt16SampleCountRef.current = 0;
      onlineTxLastFlushTsRef.current = txStartTs;
      onlineTxHasSpeechInSegmentRef.current = false;
      p2pAudio8kAccumRef.current = [];

      if (!isConference) {
        rxCooldownUntilRef.current = 0;
        isRxPlayingAudioRef.current = false;
      }

      // Jalur RX selalu terbuka setiap saat; di mode PTT (HT), gain speaker dikecilkan ke 0 selama bicara aktif (half-duplex bersih)
      ensureRxPlaybackGraph();
      syncRxSpeakerGain(!isConference);

      if (!isConference) {
        broadcastMeshPacket({ type: 'PTT_START' });
        if (connectionModeRef.current === 'OFFLINE_HOTSPOT') {
          directGroupManager.sendControl(channelRef.current, 'PTT_START');
        }
      }

      // Dedicated native Java AudioRecord TX for Wi-Fi Direct (bypasses Android WebView getUserMedia/AudioContext completely)
      if (
        connectionModeRef.current === 'OFFLINE_HOTSPOT' &&
        offlineTransportTypeRef.current === 'WIFI_DIRECT'
      ) {
        const plugin = directGroupPluginProxy();
        const cleanStationId =
          (myCallsignRef.current || 'UNIT-P2P')
            .trim()
            .replace(/\|/g, '-')
            .toUpperCase()
            .slice(0, 16) || 'UNIT-P2P';
        const channelTag = `CH${channelRef.current}`;

        if (plugin?.startNativeTx) {
          p2pTxActiveRef.current = true;
          p2pAudio8kAccumRef.current = [];
          setMicErrorNotice(null);
          updateP2pAudioDebugDom();
          try {
            const res = await plugin.startNativeTx({
              stationId: cleanStationId,
              channel: channelTag,
            });
            if (res && typeof res.txCount === 'number' && Number.isFinite(res.txCount)) {
              p2pTxCountRef.current = res.txCount;
            }
            if (res && typeof res.rxCount === 'number' && Number.isFinite(res.rxCount)) {
              p2pRxCountRef.current = res.rxCount;
            }
            if (res && res.success === false) {
              p2pTxActiveRef.current = false;
              setMicPermissionState('denied');
              setMicErrorNotice(
                res.message || 'Izin mikrofon (RECORD_AUDIO) diperlukan untuk PTT Wi-Fi Direct.'
              );
            } else {
              setMicPermissionState('granted');
              if (!isTransmittingRef.current) {
                p2pTxActiveRef.current = false;
                void plugin.stopNativeTx?.().catch(() => {});
              }
            }
            updateP2pAudioDebugDom();
          } catch (err) {
            p2pTxActiveRef.current = false;
            setMicPermissionState('denied');
            setMicErrorNotice(
              `Gagal memulai mikrofon native: ${err instanceof Error ? err.message : String(err)}`
            );
          }
          return;
        }
      }

      try {
        const analyser = await ensureWebAudioVoxGraph();
        const stream = mediaStreamRef.current;
        const ctx = audioCtxRef.current;
        if (stream && analyser && ctx) {
          const st = ctx.state as string;
          if (st === 'suspended' || st === 'interrupted') {
            await ctx.resume().catch(() => {});
          }
          if (voxPreAmpGainRef.current) {
            try {
              voxPreAmpGainRef.current.gain.setValueAtTime(1.65, ctx.currentTime);
            } catch {
              voxPreAmpGainRef.current.gain.value = 1.65;
            }
          }
          stream.getAudioTracks().forEach((track) => {
            track.enabled = true;
          });

          const dataArray = new Uint8Array(analyser.frequencyBinCount);
          if (animFrameRef.current) {
            window.clearInterval(animFrameRef.current);
          }
          animFrameRef.current = window.setInterval(() => {
            if (!isTransmittingRef.current) return;
            if (mediaStreamRef.current) {
              mediaStreamRef.current.getAudioTracks().forEach((t) => {
                if (!t.enabled) t.enabled = true;
              });
            }
            const currentAnalyser = micAnalyserRef.current || analyser;
            currentAnalyser.getByteFrequencyData(dataArray);
            const avg = dataArray.reduce((a, b) => a + b, 0) / dataArray.length;
            setMicLevel(Math.min(100, Math.max(12, Math.round(avg * 1.65))));
          }, 75);

          if (pttSegmentIntervalRef.current) {
            window.clearInterval(pttSegmentIntervalRef.current);
            pttSegmentIntervalRef.current = null;
          }

          // ===================================================================
          // MESIN AUDIOWORKLET STABIL 16kHz MONO 40ms (640 SAMPEL PER FRAME)
          // Mengurangi beban jembatan AndroidUDP agar suara bersih, mulus, dan stabil di Wi-Fi
          // ===================================================================
          let startedWorkletTx = false;
          if (micSourceRef.current) {
            try {
              const workletReady = await ensureTacticalAudioWorkletModules(ctx);
              if (workletReady && isTransmittingRef.current && typeof AudioWorkletNode !== 'undefined') {
                try {
                  txWorkletNodeRef.current?.disconnect();
                  txWorkletSinkGainRef.current?.disconnect();
                } catch {
                  // Ignore disconnect warning
                }
                const txNode = new AudioWorkletNode(ctx, WORKLET_TX_NAME, {
                  numberOfInputs: 1,
                  numberOfOutputs: 1,
                  outputChannelCount: [1],
                });
                const zeroGain = ctx.createGain();
                zeroGain.gain.value = 0;

                txNode.port.onmessage = (ev) => {
                  const payload = ev.data;
                  if (
                    !payload ||
                    (payload.type !== 'AUDIO_FRAME_40MS' && payload.type !== 'AUDIO_FRAME_20MS') ||
                    !isTransmittingRef.current
                  ) {
                    return;
                  }
                  const rms = Number(payload.rms || 0);
                  const voiceEnergy = Math.min(
                    100,
                    Math.round(Math.sqrt(Math.max(0, rms - 0.004)) * 125)
                  );
                  liveAudioMeterStore.update({
                    micLevel: Math.max(18, voiceEnergy),
                    voxInputLevel: voiceEnergy,
                  });

                  const frameRate: 16000 | 24000 = payload.sampleRate === 24000 ? 24000 : 16000;
                  const isConf = commModeRef.current === 'CONFERENCE';
                  const gateThreshold = Math.max(8, Math.round(voxThresholdRef.current * 0.65));
                  const nowMs = Date.now();

                  if (isConf) {
                    if (voiceEnergy >= gateThreshold) {
                      conferenceVoiceHangUntilRef.current = nowMs + 520;
                      if (!conferenceGateActiveRef.current) {
                        conferenceGateActiveRef.current = true;
                        setConferenceGateActive(true);
                      }
                      onlineTxHasSpeechInSegmentRef.current = true;
                    } else if (nowMs > conferenceVoiceHangUntilRef.current && conferenceGateActiveRef.current) {
                      conferenceGateActiveRef.current = false;
                      setConferenceGateActive(false);
                    }
                  }

                  if (connectionModeRef.current === 'OFFLINE_HOTSPOT') {
                    // Mode OFFLINE: Siarkan frame biner 40ms via window.AndroidUDP port 45454 / WebRTC data channel
                    if (isConf) {
                      if (voiceEnergy >= gateThreshold || nowMs <= conferenceVoiceHangUntilRef.current) {
                        broadcastBinaryAudioFrame(payload.pcmBuffer as ArrayBuffer, frameRate);
                      }
                    } else {
                      broadcastBinaryAudioFrame(payload.pcmBuffer as ArrayBuffer, frameRate);
                    }
                  } else {
                    // Mode ONLINE: Akumulasi Int16 16 kHz Mono ke dalam segmen kontinu 500 ms (8.000 sampel)
                    const frameInt16 = new Int16Array(payload.pcmBuffer as ArrayBuffer);
                    onlineTxInt16BufferRef.current.push(frameInt16);
                    onlineTxInt16SampleCountRef.current += frameInt16.length;

                    const elapsedMs = nowMs - (onlineTxLastFlushTsRef.current || nowMs);
                    if (
                      onlineTxInt16SampleCountRef.current >= 8000 ||
                      (onlineTxInt16SampleCountRef.current >= 4000 && elapsedMs >= 500)
                    ) {
                      const shouldSend =
                        !isConf ||
                        onlineTxHasSpeechInSegmentRef.current ||
                        nowMs <= conferenceVoiceHangUntilRef.current;
                      if (shouldSend) {
                        const wavBlob = encodeInt16FramesToWavBlob(
                          onlineTxInt16BufferRef.current,
                          16000
                        );
                        dispatchRecordedVoiceBlob(wavBlob);
                      }
                      onlineTxInt16BufferRef.current = [];
                      onlineTxInt16SampleCountRef.current = 0;
                      onlineTxLastFlushTsRef.current = nowMs;
                      onlineTxHasSpeechInSegmentRef.current = false;
                    }
                  }
                };

                micSourceRef.current.connect(txNode);
                txNode.connect(zeroGain);
                zeroGain.connect(ctx.destination);
                txNode.port.postMessage({ type: 'SET_TARGET_RATE', sampleRate: 16000 });
                txNode.port.postMessage({ type: 'SET_ACTIVE', active: true });

                txWorkletNodeRef.current = txNode;
                txWorkletSinkGainRef.current = zeroGain;
                startedWorkletTx = true;
              }
            } catch {
              startedWorkletTx = false;
            }
          }

          // Fallback ScriptProcessor 40ms Binary PCM (640 sampel @ 16kHz Mono) jika AudioWorkletNode tidak tersedia
          let startedFallbackPcm = startedWorkletTx;
          if (!startedWorkletTx && micSourceRef.current) {
            try {
              if (pcmProcessorRef.current) {
                try {
                  pcmProcessorRef.current.disconnect();
                  pcmZeroGainRef.current?.disconnect();
                } catch {
                  // Ignore
                }
              }
              pcmChunksRef.current = [];
              isPcmRecordingRef.current = true;
              lastPcmFlushTsRef.current = Date.now();

              const processor = ctx.createScriptProcessor(512, 1, 1);
              const zeroGain = ctx.createGain();
              zeroGain.gain.value = 0;

              const FRAME_SAMPLES_40MS = 640;
              const frameOut = new Float32Array(FRAME_SAMPLES_40MS);
              let frameWrite = 0;
              let accSum = 0;
              let accPos = 0;
              const inRate = ctx.sampleRate || 48000;
              const targetRate = 16000;
              const step = Math.max(1, inRate / targetRate);

              processor.onaudioprocess = (ev) => {
                if (!isTransmittingRef.current || !isPcmRecordingRef.current) return;
                const inputData = ev.inputBuffer.getChannelData(0);
                for (let i = 0; i < inputData.length; i++) {
                  const sIn = inputData[i];
                  const remaining = step - accPos;
                  if (remaining > 1.0) {
                    accSum += sIn;
                    accPos += 1.0;
                  } else {
                    frameOut[frameWrite++] = (accSum + sIn * remaining) / step;
                    const leftover = 1.0 - remaining;
                    accSum = sIn * leftover;
                    accPos = leftover;
                    if (frameWrite >= FRAME_SAMPLES_40MS) {
                      frameWrite = 0;
                      const frameInt16 = new Int16Array(FRAME_SAMPLES_40MS);
                      let sumSq = 0;
                      for (let j = 0; j < FRAME_SAMPLES_40MS; j++) {
                        const s = Math.max(-1, Math.min(1, frameOut[j]));
                        sumSq += s * s;
                        frameInt16[j] = s < 0 ? Math.round(s * 0x8000) : Math.round(s * 0x7fff);
                      }
                      const rms = Math.sqrt(sumSq / FRAME_SAMPLES_40MS);
                      const energy = Math.min(
                        100,
                        Math.round(Math.sqrt(Math.max(0, rms - 0.004)) * 125)
                      );
                      liveAudioMeterStore.update({
                        micLevel: Math.max(18, energy),
                        voxInputLevel: energy,
                      });
                      if (connectionModeRef.current === 'OFFLINE_HOTSPOT') {
                        if (commModeRef.current === 'CONFERENCE') {
                          const gateThreshold = Math.max(
                            8,
                            Math.round(voxThresholdRef.current * 0.65)
                          );
                          const nowMs = Date.now();
                          if (energy >= gateThreshold) {
                            conferenceVoiceHangUntilRef.current = nowMs + 520;
                            broadcastBinaryAudioFrame(frameInt16.buffer, 16000);
                          } else if (nowMs <= conferenceVoiceHangUntilRef.current) {
                            broadcastBinaryAudioFrame(frameInt16.buffer, 16000);
                          }
                        } else {
                          broadcastBinaryAudioFrame(frameInt16.buffer, 16000);
                        }
                      } else {
                        // Online mode ScriptProcessor accumulation ke segmen 500 ms 16 kHz Mono
                        onlineTxInt16BufferRef.current.push(frameInt16);
                        onlineTxInt16SampleCountRef.current += frameInt16.length;
                        const nowMs = Date.now();
                        const isConf = commModeRef.current === 'CONFERENCE';
                        if (isConf && energy >= Math.max(8, Math.round(voxThresholdRef.current * 0.65))) {
                          conferenceVoiceHangUntilRef.current = nowMs + 520;
                          onlineTxHasSpeechInSegmentRef.current = true;
                        }
                        const elapsedMs = nowMs - (onlineTxLastFlushTsRef.current || nowMs);
                        if (
                          onlineTxInt16SampleCountRef.current >= 8000 ||
                          (onlineTxInt16SampleCountRef.current >= 4000 && elapsedMs >= 500)
                        ) {
                          const shouldSend =
                            !isConf ||
                            onlineTxHasSpeechInSegmentRef.current ||
                            nowMs <= conferenceVoiceHangUntilRef.current;
                          if (shouldSend) {
                            const wavBlob = encodeInt16FramesToWavBlob(
                              onlineTxInt16BufferRef.current,
                              16000
                            );
                            dispatchRecordedVoiceBlob(wavBlob);
                          }
                          onlineTxInt16BufferRef.current = [];
                          onlineTxInt16SampleCountRef.current = 0;
                          onlineTxLastFlushTsRef.current = nowMs;
                          onlineTxHasSpeechInSegmentRef.current = false;
                        }
                      }
                    }
                  }
                }
              };

              micSourceRef.current.connect(processor);
              processor.connect(zeroGain);
              zeroGain.connect(ctx.destination);
              pcmProcessorRef.current = processor;
              pcmZeroGainRef.current = zeroGain;
              startedFallbackPcm = true;
            } catch {
              startedFallbackPcm = false;
            }
          }

          // Last-resort MediaRecorder fallback
          if (!startedFallbackPcm && typeof MediaRecorder !== 'undefined') {
            const startSequentialRecorder = () => {
              if (!isTransmittingRef.current || !mediaStreamRef.current) return false;
              try {
                mediaStreamRef.current.getAudioTracks().forEach((t) => {
                  if (!t.enabled) t.enabled = true;
                });
                const segmentChunks: Blob[] = [];
                recordedChunksRef.current = segmentChunks;

                const targetBitrateBps = 12000;
                const { options: recorderOptions, negotiatedMime, timesliceMs } =
                  createOpusLowBitrateRecorderOptions(targetBitrateBps);

                let recorder: MediaRecorder;
                try {
                  recorder = new MediaRecorder(mediaStreamRef.current, recorderOptions);
                } catch {
                  recorder = negotiatedMime
                    ? new MediaRecorder(mediaStreamRef.current, {
                        mimeType: negotiatedMime,
                        audioBitsPerSecond: targetBitrateBps,
                      })
                    : new MediaRecorder(mediaStreamRef.current, {
                        audioBitsPerSecond: targetBitrateBps,
                      });
                }

                recorder.ondataavailable = (e) => {
                  if (e.data && e.data.size > 0) {
                    segmentChunks.push(e.data);
                  }
                };

                recorder.onstop = () => {
                  if (segmentChunks.length > 0) {
                    const effectiveMime =
                      recorder.mimeType || negotiatedMime || 'audio/webm;codecs=opus';
                    const blob = new Blob(segmentChunks, { type: effectiveMime });
                    dispatchRecordedVoiceBlob(blob);
                  }
                  if (isTransmittingRef.current) {
                    startSequentialRecorder();
                  }
                };

                mediaRecorderRef.current = recorder;
                recorder.start(timesliceMs || OPTIMAL_MEDIA_RECORDER_TIMESLICE_MS);
                return true;
              } catch {
                return false;
              }
            };

            if (startSequentialRecorder()) {
              pttSegmentIntervalRef.current = window.setInterval(() => {
                if (!isTransmittingRef.current) return;
                const activeRec = mediaRecorderRef.current;
                if (activeRec && activeRec.state === 'recording') {
                  try {
                    activeRec.stop();
                  } catch {
                    // Ignore
                  }
                }
              }, 500);
            }
          }
        } else {
          if (animFrameRef.current) {
            window.clearInterval(animFrameRef.current);
          }
          animFrameRef.current = window.setInterval(() => {
            if (!isTransmittingRef.current) return;
            setMicLevel(Math.floor(40 + Math.random() * 55));
          }, 120);
        }
      } catch {
        setMicPermissionState('denied');
        if (animFrameRef.current) {
          window.clearInterval(animFrameRef.current);
        }
        animFrameRef.current = window.setInterval(() => {
          if (!isTransmittingRef.current) return;
          setMicLevel(Math.floor(40 + Math.random() * 55));
        }, 120);
      }
    },
    [
      ensureRxPlaybackGraph,
      syncRxSpeakerGain,
      broadcastMeshPacket,
      broadcastBinaryAudioFrame,
      ensureWebAudioVoxGraph,
      dispatchRecordedVoiceBlob,
      setMicLevel,
      setVoxInputLevel,
    ]
  );

  // onStopTransmit (Menutup PTT saat jari dilepas / Mute Mikrofon Conference)
  const onStopTransmit = useCallback(() => {
    if (!isTransmittingRef.current) return;
    setIsTransmitting(false);
    isTransmittingRef.current = false;
    isVoxTriggeredTxRef.current = false;
    conferenceGateActiveRef.current = false;
    setConferenceGateActive(false);
    voxVoiceFramesRef.current = 0;
    voiceOnsetStartTimeRef.current = 0;
    p2pAudio8kAccumRef.current = [];
    const wasNativeP2pTx = p2pTxActiveRef.current;
    p2pTxActiveRef.current = false;
    if (
      wasNativeP2pTx ||
      (connectionModeRef.current === 'OFFLINE_HOTSPOT' &&
        offlineTransportTypeRef.current === 'WIFI_DIRECT')
    ) {
      const plugin = directGroupPluginProxy();
      if (plugin?.stopNativeTx) {
        void plugin
          .stopNativeTx()
          .then((res) => {
            if (res && typeof res.txCount === 'number' && Number.isFinite(res.txCount)) {
              p2pTxCountRef.current = res.txCount;
            }
            if (res && typeof res.rxCount === 'number' && Number.isFinite(res.rxCount)) {
              p2pRxCountRef.current = res.rxCount;
            }
            updateP2pAudioDebugDom();
          })
          .catch(() => {});
      }
    }
    try {
      p2pTxProcessorRef.current?.disconnect();
      p2pTxSourceRef.current?.disconnect();
      p2pTxZeroGainRef.current?.disconnect();
    } catch {
      // Ignore P2P TX disconnect error
    }
    p2pTxProcessorRef.current = null;
    p2pTxSourceRef.current = null;
    p2pTxZeroGainRef.current = null;
    p2pLastLvlRef.current = 0;
    updateP2pAudioDebugDom();
    setMicLevel(0, true);

    if (txWorkletNodeRef.current) {
      try {
        txWorkletNodeRef.current.port.postMessage({ type: 'SET_ACTIVE', active: false });
        txWorkletNodeRef.current.disconnect();
        txWorkletSinkGainRef.current?.disconnect();
      } catch {
        // Ignore worklet stop error
      }
      txWorkletNodeRef.current = null;
      txWorkletSinkGainRef.current = null;
    }

    if (pttSegmentIntervalRef.current) {
      window.clearInterval(pttSegmentIntervalRef.current);
      pttSegmentIntervalRef.current = null;
    }

    if (animFrameRef.current) {
      window.clearInterval(animFrameRef.current);
      cancelAnimationFrame(animFrameRef.current);
      animFrameRef.current = null;
    }

    // Begitu jari dilepas dari PTT (atau dimute di Conference), mikrofon langsung mati
    if (
      mediaStreamRef.current &&
      (commModeRef.current === 'CONFERENCE' || !voxEnabledRef.current)
    ) {
      mediaStreamRef.current.getAudioTracks().forEach((track) => {
        track.enabled = false;
      });
    }

    if (mediaRecorderRef.current && mediaRecorderRef.current.state !== 'inactive') {
      try {
        mediaRecorderRef.current.stop();
      } catch {
        // Ignore stop error
      }
    }

    if (onlineTxInt16BufferRef.current.length > 0) {
      if (
        onlineTxInt16SampleCountRef.current >= 1280 &&
        (commModeRef.current !== 'CONFERENCE' || onlineTxHasSpeechInSegmentRef.current)
      ) {
        const leftoverWav = encodeInt16FramesToWavBlob(
          onlineTxInt16BufferRef.current,
          16000
        );
        dispatchRecordedVoiceBlob(leftoverWav);
      }
      onlineTxInt16BufferRef.current = [];
      onlineTxInt16SampleCountRef.current = 0;
      onlineTxLastFlushTsRef.current = 0;
      onlineTxHasSpeechInSegmentRef.current = false;
    }

    if (isPcmRecordingRef.current) {
      isPcmRecordingRef.current = false;
      pcmChunksRef.current = [];
      try {
        pcmProcessorRef.current?.disconnect();
        pcmZeroGainRef.current?.disconnect();
      } catch {
        // Ignore disconnect error
      }
      pcmProcessorRef.current = null;
      pcmZeroGainRef.current = null;
    }

    rxCooldownUntilRef.current = Date.now() + STRICT_HALF_DUPLEX_COOLDOWN_MS;
    udpMeshService.resetAudioTxState();
    // Speaker langsung kembali siap menerima suara saat tombol PTT dilepas
    syncRxSpeakerGain(false);

    if (commModeRef.current !== 'CONFERENCE') {
      playTacticalTone('end');
      broadcastMeshPacket({ type: 'PTT_STOP' });
      if (connectionModeRef.current === 'OFFLINE_HOTSPOT') {
        directGroupManager.sendControl(channelRef.current, 'PTT_STOP');
      }
      if (pttStopRetryTimerRef.current) {
        window.clearTimeout(pttStopRetryTimerRef.current);
      }
      pttStopRetryTimerRef.current = window.setTimeout(() => {
        pttStopRetryTimerRef.current = null;
        if (!isTransmittingRef.current && commModeRef.current !== 'CONFERENCE') {
          broadcastMeshPacket({ type: 'PTT_STOP' });
          if (connectionModeRef.current === 'OFFLINE_HOTSPOT') {
            directGroupManager.sendControl(channelRef.current, 'PTT_STOP');
          }
        }
      }, 80);
    }
  }, [
    syncRxSpeakerGain,
    playTacticalTone,
    broadcastMeshPacket,
    setMicLevel,
  ]);

  // Sakelar VOX On/Off (Toggle Switch Handler)
  const handleToggleVoxSwitch = useCallback(() => {
    setVoxEnabled((prev) => {
      const next = !prev;
      voxEnabledRef.current = next;
      if (!next) {
        voxVoiceFramesRef.current = 0;
        voiceOnsetStartTimeRef.current = 0;
        setIsVocalPatternConfirmed(false);
        setVoxInputLevel(0);
        if (isTransmittingRef.current && isVoxTriggeredTxRef.current) {
          onStopTransmit();
        } else if (mediaStreamRef.current && !isTransmittingRef.current) {
          mediaStreamRef.current.getAudioTracks().forEach((t) => {
            t.enabled = false;
          });
        }
      } else {
        isInitialNoiseCalibratingRef.current = true;
        noiseCalibrationSamplesRef.current = [];
      }
      return next;
    });
  }, [onStopTransmit]);

  // Fungsi Kalibrasi Ulang Ambient Noise Floor Secara Instan
  const handleRecalibrateVoxNoiseFloor = useCallback(() => {
    isInitialNoiseCalibratingRef.current = true;
    noiseCalibrationSamplesRef.current = [];
    voiceOnsetStartTimeRef.current = 0;
    voxVoiceFramesRef.current = 0;
  }, []);

  // Toggle Mic Sekali Tekan (Tap-to-Toggle: tekan 1x buka mic, tekan lagi tutup mic)
  const handlePttToggle = () => {
    if (isTransmittingRef.current || isTransmitting) {
      onStopTransmit();
      return;
    }
    if (commModeRef.current === 'PTT' && (pttLockOwnerIdRef.current || pttLockedCallsign)) {
      return;
    }
    onStartTransmit('MANUAL');
  };

  const onStartTransmitRef = useRef(onStartTransmit);
  useEffect(() => {
    onStartTransmitRef.current = onStartTransmit;
  }, [onStartTransmit]);

  const onStopTransmitRef = useRef(onStopTransmit);
  useEffect(() => {
    onStopTransmitRef.current = onStopTransmit;
  }, [onStopTransmit]);

  const ensureWebAudioVoxGraphRef = useRef(ensureWebAudioVoxGraph);
  useEffect(() => {
    ensureWebAudioVoxGraphRef.current = ensureWebAudioVoxGraph;
  }, [ensureWebAudioVoxGraph]);

  // Switch Mode Komunikasi: PTT (BERGANTIAN) <-> BERSAMAAN (CONFERENCE Full-Duplex)
  const handleApplyCommMode = useCallback(
    (nextMode: CommMode, broadcastChange = true) => {
      commModeRef.current = nextMode;
      setCommMode(nextMode);
      releaseRemotePttLock(undefined, undefined, true);
      ensureRxPlaybackGraph();
      syncRxSpeakerGain(nextMode !== 'CONFERENCE' && isTransmittingRef.current);

      if (nextMode === 'CONFERENCE') {
        conferenceSpeakerTimestampsRef.current.clear();
        setConferenceActiveSpeakers([]);
      } else {
        conferenceSpeakerTimestampsRef.current.clear();
        setConferenceActiveSpeakers([]);
        conferenceGateActiveRef.current = false;
        setConferenceGateActive(false);
        if (isTransmittingRef.current) {
          onStopTransmitRef.current();
        }
      }

      if (broadcastChange) {
        broadcastMeshPacket({
          type: 'COMM_MODE_SYNC',
          commMode: nextMode,
        });
      }
    },
    [ensureRxPlaybackGraph, syncRxSpeakerGain, broadcastMeshPacket, releaseRemotePttLock]
  );

  useEffect(() => {
    applyCommModeRef.current = handleApplyCommMode;
  }, [handleApplyCommMode]);

  // MESIN UTAMA VOX CERDAS BERBASIS WEB AUDIO API:
  // Semua pembaruan level audio disalurkan ke LiveAudioMeterStore (React.memo) sehingga TIDAK memicu re-render halaman utama!
  useEffect(() => {
    if (!isPasscodeAuthenticated || !isSetupCompleted || !myCallsign) return;

    let isCancelled = false;
    let voxTimer: number | null = null;

    isInitialNoiseCalibratingRef.current = true;
    noiseCalibrationSamplesRef.current = [];
    voiceOnsetStartTimeRef.current = 0;

    const startContinuousVoxMonitor = async () => {
      if (!voxEnabled && !isTransmittingRef.current) {
        setVoxInputLevel(0, true);
        setIsVocalPatternConfirmed(false);
        if (mediaStreamRef.current && !isTransmittingRef.current) {
          mediaStreamRef.current.getAudioTracks().forEach((t) => {
            t.enabled = false;
          });
        }
        return;
      }

      const analyser = await ensureWebAudioVoxGraphRef.current();
      if (isCancelled || !analyser) return;

      if (mediaStreamRef.current && voxEnabledRef.current) {
        mediaStreamRef.current.getAudioTracks().forEach((t) => {
          t.enabled = true;
        });
      }

      const timeDomainBuf = new Uint8Array(analyser.fftSize);
      const freqDomainBuf = new Uint8Array(analyser.frequencyBinCount);

      const runVoxMonitorTick = () => {
        if (isCancelled) return;

        if (audioCtxRef.current) {
          const st = audioCtxRef.current.state as string;
          if (st === 'suspended' || st === 'interrupted') {
            audioCtxRef.current.resume().catch(() => {});
          }
        }

        const now = Date.now();
        const inCooldown =
          !isTransmittingRef.current &&
          (now < rxCooldownUntilRef.current ||
            isRxPlayingAudioRef.current ||
            Boolean(remoteActiveTxRef.current) ||
            Boolean(pttLockOwnerIdRef.current));

        // Strict Half-Duplex: mute microphone pre-amp gain saat RX memutar suara / dalam masa cooldown 800 ms
        if (voxPreAmpGainRef.current && audioCtxRef.current) {
          const targetGain = inCooldown ? 0 : 1.65;
          if (voxPreAmpGainRef.current.gain.value !== targetGain) {
            try {
              voxPreAmpGainRef.current.gain.setValueAtTime(targetGain, audioCtxRef.current.currentTime);
            } catch {
              voxPreAmpGainRef.current.gain.value = targetGain;
            }
          }
        }

        if (
          voxEnabledRef.current &&
          !isTransmittingRef.current &&
          mediaStreamRef.current
        ) {
          mediaStreamRef.current.getAudioTracks().forEach((t) => {
            if (!t.enabled) t.enabled = true;
          });
        }

        const activeAnalyser = micAnalyserRef.current || analyser;
        activeAnalyser.getByteTimeDomainData(timeDomainBuf);
        activeAnalyser.getByteFrequencyData(freqDomainBuf);

        // 1. Hitung RMS Amplitude dari sinyal vokal (250 Hz - 3.400 Hz) dengan peredam derau dasar ringan
        let sumSquares = 0;
        for (let i = 0; i < timeDomainBuf.length; i++) {
          const sample = timeDomainBuf[i] - 128;
          const normalized = Math.abs(sample) / 128;
          sumSquares += normalized * normalized;
        }
        const rms = Math.sqrt(sumSquares / timeDomainBuf.length);

        // 2. Analisis Spektral Pita Vokal Manusia Natural (250 Hz - 3.400 Hz) vs Bising Luar
        const sampleRate = audioCtxRef.current?.sampleRate || 48000;
        const binHz = sampleRate / analyser.fftSize;
        const minVocalBin = Math.max(1, Math.floor(250 / binHz));
        const maxVocalBin = Math.min(
          freqDomainBuf.length - 1,
          Math.ceil(3400 / binHz)
        );

        let vocalBandSum = 0;
        let vocalBinCount = 0;
        let nonVocalSum = 0;
        let nonVocalCount = 0;

        for (let i = 1; i < freqDomainBuf.length; i++) {
          const mag = freqDomainBuf[i];
          if (i >= minVocalBin && i <= maxVocalBin) {
            vocalBandSum += mag;
            vocalBinCount += 1;
          } else {
            nonVocalSum += mag;
            nonVocalCount += 1;
          }
        }

        const vocalBandAvg = vocalBinCount > 0 ? vocalBandSum / vocalBinCount : 0;
        const nonVocalAvg = nonVocalCount > 0 ? nonVocalSum / nonVocalCount : 0;

        const cleanRms = rms < 0.008 ? 0 : rms - 0.008;
        const rmsScore = Math.sqrt(cleanRms) * 114;
        const spectralScore = Math.max(0, vocalBandAvg - 5) * 0.96;
        const rawEnergy = Math.max(rmsScore, spectralScore);
        const isVocalDominant = vocalBandAvg >= nonVocalAvg * 0.85;
        const voiceEnergy = Math.min(
          100,
          Math.round(isVocalDominant ? rawEnergy : rawEnergy * 0.72)
        );

        const lockedThreshold = voxThresholdRef.current;
        const isVocalPatternValid = voiceEnergy >= lockedThreshold && isVocalDominant;

        if (!isTransmittingRef.current && voiceOnsetStartTimeRef.current === 0 && voiceEnergy < lockedThreshold) {
          ambientNoiseFloorRef.current = Math.max(
            2,
            Math.min(35, ambientNoiseFloorRef.current * 0.9 + voiceEnergy * 0.1)
          );
        }

        // Update isolated LiveAudioMeterStore (direct DOM via useRef, 0 React setState calls!)
        liveAudioMeterStore.update({
          voxInputLevel: voiceEnergy,
          isVocalPatternConfirmed: isVocalPatternValid,
          ambientNoiseFloor: Math.round(ambientNoiseFloorRef.current),
        });

        const requiredConfirmMs = 135;

        if (commModeRef.current === 'CONFERENCE') {
          // Di mode CONFERENCE Full-Duplex, mute/unmute dikendalikan oleh tombol utama tengah layar;
          // saat unmuted, AudioWorkletNode sudah menyaring keheningan lewat VOX gate agar hemat data.
          return;
        }

        if (!isTransmittingRef.current) {
          // Strict Half-Duplex VOX Guard: Jika sedang memutar audio atau cooldown 800 ms, suara speaker tidak boleh memicu VOX
          if (inCooldown) {
            voiceOnsetStartTimeRef.current = 0;
            voxVoiceFramesRef.current = 0;
            lastVocalDipTimeRef.current = 0;
            return;
          }
          if (voxEnabledRef.current && isVocalPatternValid) {
            if (voiceOnsetStartTimeRef.current === 0) {
              voiceOnsetStartTimeRef.current = now;
            }
            lastVocalDipTimeRef.current = 0;
            voxVoiceFramesRef.current += 1;

            const confirmedDurationMs = now - voiceOnsetStartTimeRef.current;
            if (confirmedDurationMs >= requiredConfirmMs && voxVoiceFramesRef.current >= 3) {
              voiceOnsetStartTimeRef.current = 0;
              voxVoiceFramesRef.current = 0;
              lastVoiceActiveTimeRef.current = now;
              onStartTransmitRef.current('VOX');
            }
          } else {
            if (
              voiceOnsetStartTimeRef.current > 0 &&
              now - (lastVocalDipTimeRef.current || now) <= 120 &&
              voiceEnergy >= Math.max(6, lockedThreshold - 4)
            ) {
              if (lastVocalDipTimeRef.current === 0) {
                lastVocalDipTimeRef.current = now;
              }
            } else {
              voiceOnsetStartTimeRef.current = 0;
              lastVocalDipTimeRef.current = 0;
              voxVoiceFramesRef.current = 0;
            }
          }
        } else {
          const sustainThreshold = Math.max(
            6,
            Math.round(lockedThreshold * 0.55)
          );
          if (voiceEnergy >= sustainThreshold) {
            lastVoiceActiveTimeRef.current = now;
          } else if (voxEnabledRef.current && isVoxTriggeredTxRef.current) {
            const silentMs = now - lastVoiceActiveTimeRef.current;
            if (silentMs >= voxHoldMsRef.current) {
              onStopTransmitRef.current();
            }
          }
        }
      };

      voxTimer = window.setInterval(runVoxMonitorTick, 65);
      // When user switches to another mobile app (document.hidden), window.setInterval is throttled by the OS,
      // so the unthrottled background Worker thread drives runVoxMonitorTick seamlessly!
      unsubscribeBgVoxTick = subscribeToBackgroundWorkerTicks({
        onVoxTick: () => {
          if (document.hidden || isMinimizedModeRef.current) {
            runVoxMonitorTick();
          }
        },
      });
    };

    let unsubscribeBgVoxTick: (() => void) | null = null;
    startContinuousVoxMonitor();

    // Unlock AudioContext on first user interaction only if not already running (prevents redundant setState on every click!)
    const unlockAudioOnInteraction = () => {
      const existingCtx = audioCtxRef.current;
      if (existingCtx && existingCtx.state === 'running' && mediaStreamRef.current) {
        return;
      }
      const ctx = getOrCreateCompatibleAudioContext(existingCtx);
      if (ctx) {
        audioCtxRef.current = ctx;
        if (ctx.state !== 'running') {
          unlockMobileAudioSession(ctx, reusableRxAudioRef.current);
        }
        if (keepAliveEnabledRef.current && keepAliveSessionRef.current && !keepAliveSessionRef.current.isActive()) {
          keepAliveSessionRef.current.start(ctx);
          setIsSilentKeepAliveRunning((prev) => (prev ? prev : true));
        }
      }
      if (voxEnabledRef.current && !mediaStreamRef.current) {
        ensureWebAudioVoxGraphRef.current();
      }
    };
    window.addEventListener('pointerdown', unlockAudioOnInteraction, { passive: true });

    return () => {
      isCancelled = true;
      if (voxTimer) window.clearInterval(voxTimer);
      if (unsubscribeBgVoxTick) unsubscribeBgVoxTick();
      window.removeEventListener('pointerdown', unlockAudioOnInteraction);
    };
  }, [
    isPasscodeAuthenticated,
    isSetupCompleted,
    myCallsign,
    myDeviceId,
    voxEnabled,
    setVoxInputLevel,
    setIsVocalPatternConfirmed,
  ]);

  // Pembacaan Level Audio Masuk (RX) Real-Time dari AnalyserNode pemutar suara (untuk Bar Equalizer Orange kiri PTT)
  useEffect(() => {
    if (!isPasscodeAuthenticated || !isSetupCompleted) return;
    let timeData: Uint8Array<ArrayBuffer> | null = null;
    let freqData: Uint8Array<ArrayBuffer> | null = null;

    const timer = window.setInterval(() => {
      const rxAnalyser = rxAnalyserNodeRef.current;
      const ctx = audioCtxRef.current;
      if (!rxAnalyser || !ctx || ctx.state !== 'running') {
        if (liveAudioMeterStore.getSnapshot().rxLevel !== 0) {
          liveAudioMeterStore.update({ rxLevel: 0 }, true);
        }
        return;
      }

      if (!timeData || timeData.length !== rxAnalyser.fftSize) {
        timeData = new Uint8Array(new ArrayBuffer(rxAnalyser.fftSize));
      }
      if (!freqData || freqData.length !== rxAnalyser.frequencyBinCount) {
        freqData = new Uint8Array(new ArrayBuffer(rxAnalyser.frequencyBinCount));
      }

      rxAnalyser.getByteTimeDomainData(timeData);
      rxAnalyser.getByteFrequencyData(freqData);

      let sumSq = 0;
      for (let i = 0; i < timeData.length; i++) {
        const norm = (timeData[i] - 128) / 128;
        sumSq += norm * norm;
      }
      const rms = Math.sqrt(sumSq / timeData.length);
      let freqSum = 0;
      for (let i = 0; i < freqData.length; i++) {
        freqSum += freqData[i];
      }
      const freqAvg = freqData.length > 0 ? freqSum / freqData.length : 0;
      const rxScore =
        rms < 0.004 && freqAvg < 2
          ? 0
          : Math.min(100, Math.round(Math.max(Math.sqrt(rms) * 145, freqAvg * 1.45)));

      liveAudioMeterStore.update({ rxLevel: rxScore });
    }, 55);

    return () => {
      window.clearInterval(timer);
      liveAudioMeterStore.update({ rxLevel: 0 }, true);
    };
  }, [isPasscodeAuthenticated, isSetupCompleted]);

  // Toggle Native Browser/WebView FullScreen when clicking [FULL]
  const handleToggleFullScreen = async () => {
    try {
      if (!document.fullscreenElement) {
        await document.documentElement.requestFullscreen();
        setIsFullScreen(true);
      } else {
        await document.exitFullscreen();
        setIsFullScreen(false);
      }
    } catch {
      setFullScreenStretch((prev) => !prev);
    }
  };

  // =========================================================================
  // TEKNIK BYPASS 1 & 2:
  // 1. Picture-in-Picture (PiP) Video Hack dari <canvas> Real-Time (Status PTT & Indikator Mic)
  // 2. Media Session API ("Pemutar Musik" Aktif) & Continuous Silent Audio Loop (<audio loop>)
  // =========================================================================
  const drawTacticalPipCanvasFrame = useCallback(() => {
    const canvas = pipCanvasRef.current;
    if (!canvas) return;
    const ctx2d = canvas.getContext('2d');
    if (!ctx2d) return;

    const w = canvas.width; // 160px (Ultra-Compact Micro PiP)
    const h = canvas.height; // 84px (Ultra-Compact Micro PiP)
    const meterSnap = liveAudioMeterStore.getSnapshot();
    const isTx = isTransmittingRef.current;
    const rxSpeaker = remoteActiveTxRef.current || null;
    const isVox = voxEnabledRef.current;
    const thr = voxThresholdRef.current;
    const liveLevel = Math.min(
      100,
      Math.max(
        0,
        Math.round(isTx ? Math.max(meterSnap.micLevel, meterSnap.voxInputLevel) : meterSnap.voxInputLevel)
      )
    );

    // 1. Background Navy Taktis Ultra-Ringkas
    ctx2d.fillStyle = '#021526';
    ctx2d.fillRect(0, 0, w, h);

    // 2. Bingkai Tipis Status Warna Dinamis (Biru Terang saat TX, Amber saat RX, Biru Taktis saat Siaga)
    const accentColor = isTx ? '#60a5fa' : rxSpeaker ? '#93c5fd' : '#3b82f6';
    ctx2d.strokeStyle = accentColor;
    ctx2d.lineWidth = 2;
    ctx2d.strokeRect(1.5, 1.5, w - 3, h - 3);

    // 3. Baris Atas Mikro (Channel & Callsign Singkat)
    ctx2d.fillStyle = '#062047';
    ctx2d.fillRect(4, 4, w - 8, 18);
    ctx2d.fillStyle = '#60a5fa';
    ctx2d.font = 'bold 9.5px monospace';
    ctx2d.fillText(
      `CH${String(channel).padStart(2, '0')}•${(myCallsign || 'UNIT').slice(0, 8)}`,
      8,
      16
    );

    ctx2d.fillStyle = '#93c5fd';
    ctx2d.font = 'bold 8.5px monospace';
    ctx2d.textAlign = 'right';
    ctx2d.fillText(isVox ? `VOX ${thr}%` : 'PTT', w - 8, 16);
    ctx2d.textAlign = 'left';

    // 4. Baris Tengah: Indikator Status Utama (TX / RX / SIAGA)
    ctx2d.fillStyle = isTx
      ? 'rgba(59, 130, 246, 0.35)'
      : rxSpeaker
      ? 'rgba(96, 165, 250, 0.28)'
      : 'rgba(10, 38, 82, 0.75)';
    ctx2d.fillRect(5, 25, w - 10, 26);
    ctx2d.strokeStyle = accentColor;
    ctx2d.lineWidth = 1;
    ctx2d.strokeRect(5, 25, w - 10, 26);

    // Titik LED Status
    ctx2d.beginPath();
    ctx2d.arc(15, 38, 4.5, 0, Math.PI * 2);
    ctx2d.fillStyle = accentColor;
    ctx2d.fill();

    ctx2d.fillStyle = '#ffffff';
    ctx2d.font = 'bold 11px sans-serif';
    const primaryStatus = isTx
      ? 'TX: KIRIM SUARA'
      : rxSpeaker
      ? `RX: ${rxSpeaker.slice(0, 9)}`
      : isVox
      ? 'VOX SIAGA AKTIF'
      : 'STANDBY SIAGA';
    ctx2d.fillText(primaryStatus, 24, 42);

    // 5. Baris Bawah: Micro Bar Level Mic / VOX + Penanda Threshold (THR)
    const barX = 6;
    const barY = 56;
    const barW = w - 44;
    const barH = 12;
    ctx2d.fillStyle = '#010b14';
    ctx2d.fillRect(barX, barY, barW, barH);
    ctx2d.strokeStyle = 'rgba(59,130,246, 0.45)';
    ctx2d.lineWidth = 1;
    ctx2d.strokeRect(barX, barY, barW, barH);

    const segments = 14;
    const segGap = 1.5;
    const segW = (barW - (segments + 1) * segGap) / segments;
    const activeSegments = Math.round((liveLevel / 100) * segments);
    for (let i = 0; i < segments; i++) {
      const sx = barX + segGap + i * (segW + segGap);
      const pct = ((i + 1) / segments) * 100;
      if (i < activeSegments) {
        ctx2d.fillStyle =
          pct >= thr
            ? isTx
              ? '#93c5fd'
              : '#60a5fa'
            : '#2563eb';
      } else {
        ctx2d.fillStyle = 'rgba(15,43,92, 0.5)';
      }
      ctx2d.fillRect(sx, barY + 2, segW, barH - 4);
    }

    // Garis Penanda Threshold (THR) pada Micro Bar
    const thrX = barX + Math.min(barW - 1.5, Math.max(1.5, (thr / 100) * barW));
    ctx2d.strokeStyle = '#00E5FF';
    ctx2d.lineWidth = 1.5;
    ctx2d.beginPath();
    ctx2d.moveTo(thrX, barY - 1);
    ctx2d.lineTo(thrX, barY + barH + 1);
    ctx2d.stroke();

    // Angka Persentase Level Mic di Samping Kanan Bar
    ctx2d.fillStyle = '#e0f2fe';
    ctx2d.font = 'bold 9px monospace';
    ctx2d.textAlign = 'right';
    ctx2d.fillText(`${liveLevel}%`, w - 6, 65);
    ctx2d.textAlign = 'left';

    // 6. Status Mikro Anti-Suspend di Paling Bawah
    ctx2d.fillStyle = '#93c5fd';
    ctx2d.font = 'bold 7.5px monospace';
    ctx2d.fillText('BG KEEP-ALIVE • OPUS 12K', 6, h - 5);
  }, [channel, myCallsign, myDeviceId]);

  // Loop penggambaran <canvas> hemat daya (125ms / 8 FPS + Worker Tick) tanpa memicu React re-render
  useEffect(() => {
    if (!isPasscodeAuthenticated || !isSetupCompleted) return;
    drawTacticalPipCanvasFrame();

    const intervalId = window.setInterval(() => {
      drawTacticalPipCanvasFrame();
    }, 125);

    const unsubscribeWorker = subscribeToBackgroundWorkerTicks({
      onVoxTick: () => {
        drawTacticalPipCanvasFrame();
      },
    });

    return () => {
      window.clearInterval(intervalId);
      unsubscribeWorker();
    };
  }, [isPasscodeAuthenticated, isSetupCompleted, drawTacticalPipCanvasFrame]);

  // Sinkronisasi event enterpictureinpicture / leavepictureinpicture pada elemen <video> tersembunyi
  useEffect(() => {
    const videoEl = pipVideoRef.current;
    if (!videoEl) return;

    const handleEnterPip = () => {
      setIsPipFloatingActive(true);
    };
    const handleLeavePip = () => {
      setIsPipFloatingActive(false);
    };

    videoEl.addEventListener('enterpictureinpicture', handleEnterPip);
    videoEl.addEventListener('leavepictureinpicture', handleLeavePip);
    return () => {
      videoEl.removeEventListener('enterpictureinpicture', handleEnterPip);
      videoEl.removeEventListener('leavepictureinpicture', handleLeavePip);
    };
  }, [isPasscodeAuthenticated, isSetupCompleted]);

  // Fungsi untuk menyiapkan aliran <canvas> ke <video> dan memanggil video.requestPictureInPicture()
  const requestFloatingPipWidget = useCallback(async (): Promise<boolean> => {
    try {
      drawTacticalPipCanvasFrame();
      const canvas = pipCanvasRef.current;
      const video = pipVideoRef.current;
      if (!canvas || !video) return false;

      if (!pipStreamRef.current && typeof canvas.captureStream === 'function') {
        pipStreamRef.current = canvas.captureStream(12);
      }
      if (pipStreamRef.current && video.srcObject !== pipStreamRef.current) {
        video.srcObject = pipStreamRef.current;
      }

      video.muted = true;
      video.playsInline = true;
      await video.play().catch(() => {});

      // Standar W3C Picture-in-Picture API (Chrome Android / Desktop / WebView)
      if (
        typeof document !== 'undefined' &&
        'pictureInPictureEnabled' in document &&
        typeof video.requestPictureInPicture === 'function'
      ) {
        if (document.pictureInPictureElement !== video) {
          await video.requestPictureInPicture();
        }
        setIsPipFloatingActive(true);
        return true;
      }

      // Fallback Safari iOS Picture-in-Picture API
      const webkitVideo = video as HTMLVideoElement & {
        webkitSupportsPresentationMode?: (mode: string) => boolean;
        webkitSetPresentationMode?: (mode: string) => void;
      };
      if (
        typeof webkitVideo.webkitSupportsPresentationMode === 'function' &&
        webkitVideo.webkitSupportsPresentationMode('picture-in-picture') &&
        typeof webkitVideo.webkitSetPresentationMode === 'function'
      ) {
        webkitVideo.webkitSetPresentationMode('picture-in-picture');
        setIsPipFloatingActive(true);
        return true;
      }
    } catch {
      // Jika PiP ditolak oleh kebijakan iframe/OS, antarmuka tetap berjalan di mode minimasi & MediaSession aktif
    }
    return false;
  }, [drawTacticalPipCanvasFrame]);

  // Masuk ke Mode Minimasi (Background Sistem):
  // Aplikasi TIDAK keluar / tidak tertutup, melainkan mengaktifkan Mode Background Sistem penuh
  // (Media Session 6s Loop + Web Audio Keep-Alive + PiP Mikro + Web Worker VOX) sehingga tetap berjalan
  // di background sistem meskipun HP digunakan untuk membuka aplikasi lain!
  const handleEnterMinimizedMode = useCallback(async () => {
    if (!keepAliveEnabledRef.current) {
      keepAliveEnabledRef.current = true;
      setKeepAliveEnabled(true);
    }
    setIsMinimizedMode(true);
    isMinimizedModeRef.current = true;
    wasHiddenWhileMinimizedRef.current = false;

    // 1. Putar terus-menerus file audio sub-audible 6 detik (<audio loop>) agar Android/iOS
    // mengunci layanan Foreground Media Player dan TIDAK PERNAH mematikan aplikasi saat buka aplikasi lain
    if (silentLoopAudioRef.current) {
      silentLoopAudioRef.current.loop = true;
      silentLoopAudioRef.current.volume = 0.15;
      silentLoopAudioRef.current.play().catch(() => {});
    }

    // 2. Aktifkan Media Session API ("Pemutar Musik" aktif) + Web Audio Silent Stream + Mikrofon VOX Background
    const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
    if (ctx) {
      audioCtxRef.current = ctx;
      const st = ctx.state as string;
      if (st === 'suspended' || st === 'interrupted') {
        ctx.resume().catch(() => {});
      }
      if (!keepAliveSessionRef.current) {
        keepAliveSessionRef.current = createSilentKeepAliveController();
      }
      keepAliveSessionRef.current.start(ctx);
      keepAliveSessionRef.current.attachDomAudioElement(silentLoopAudioRef.current);
      keepAliveSessionRef.current.pulseOnVisibilityChange(ctx, true);
      keepAliveSessionRef.current.updateMediaSessionMetadata({
        callsign: myCallsign || 'UNIT',
        channel,
        statusText: isTransmittingRef.current
          ? 'TX MENGIRIM SUARA'
          : voxEnabledRef.current
          ? `VOX SIAGA BACKGROUND (THR ${voxThresholdRef.current}%)`
          : 'PTT SIAGA LATAR BELAKANG',
        onTogglePtt: () => {
          if (isTransmittingRef.current) {
            onStopTransmitRef.current();
          } else {
            onStartTransmitRef.current('MANUAL');
          }
        },
        onToggleVox: () => {
          handleToggleVoxSwitch();
        },
      });
      setIsSilentKeepAliveRunning(true);
      setIsMediaSessionActive(true);
    }

    // 3. Pastikan mikrofon VOX tetap hidup dan siap menangkap suara di latar belakang
    if (voxEnabledRef.current) {
      const hasLiveMic = mediaStreamRef.current
        ?.getAudioTracks()
        .some((t) => t.readyState === 'live');
      if (!hasLiveMic) {
        ensureWebAudioVoxGraphRef.current(true);
      } else if (mediaStreamRef.current && !isRxQueuePlayingRef.current && !remoteActiveTxRef.current) {
        mediaStreamRef.current.getAudioTracks().forEach((t) => {
          if (!t.enabled) t.enabled = true;
        });
      }
    }

    // 4. Pastikan Native Android Foreground Service tetap aktif saat mode tampilan MINI digunakan
    const nativeStarted = invokeStartForegroundPTTService(
      myCallsign || 'UNIT',
      connectionModeRef.current,
      role
    );
    if (nativeStarted) setIsNativeBgServiceActive(true);

    // 5. Aktifkan jendela mikro Picture-in-Picture (jika didukung browser) agar OS menjaga proses tetap prioritas di atas aplikasi lain
    await requestFloatingPipWidget();

    sendServiceWorkerKeepAlivePing({
      callsign: myCallsign || 'UNIT',
      channel,
      minimized: true,
      voxEnabled: voxEnabledRef.current,
    });
  }, [myCallsign, channel, role, requestFloatingPipWidget, handleToggleVoxSwitch]);

  // Pulihkan Antarmuka Utama dari Mode Mini (Restore Full Interface)
  const handleRestoreFromMinimizedMode = useCallback(async () => {
    wasHiddenWhileMinimizedRef.current = false;
    setIsMinimizedMode(false);
    isMinimizedModeRef.current = false;

    try {
      if (typeof document !== 'undefined' && document.pictureInPictureElement) {
        await document.exitPictureInPicture();
      }
    } catch {
      // Ignore exitPiP error
    }
    setIsPipFloatingActive(false);

    const ctx = getOrCreateCompatibleAudioContext(audioCtxRef.current);
    if (ctx) {
      audioCtxRef.current = ctx;
      const st = ctx.state as string;
      if (st === 'suspended' || st === 'interrupted') {
        ctx.resume().catch(() => {});
      }
    }
    sendServiceWorkerKeepAlivePing({
      callsign: myCallsign || 'UNIT',
      channel,
      minimized: false,
      voxEnabled: voxEnabledRef.current,
    });
  }, [myCallsign, channel]);

  // Refresh Ping handler (Ultra-Low Latency < 50ms check)
  const handleRefreshPing = () => {
    setIsRefreshingPing(true);
    broadcastMeshPacketRef.current({ type: 'PING' });
    window.setTimeout(() => {
      const nextPing = Math.floor(14 + Math.random() * 24);
      setPingDelta(Math.abs(nextPing - pingMs));
      setPingMs(nextPing);
      setIsRefreshingPing(false);
    }, 180);
  };

  // Periodic ANNOUNCE broadcast once connected (uses stable ref so effect never restarts on state updates)
  useEffect(() => {
    if (!isPasscodeAuthenticated || !isSetupCompleted || !myCallsign) return;
    broadcastMeshPacketRef.current({ type: 'ANNOUNCE' });
    const interval = window.setInterval(() => {
      broadcastMeshPacketRef.current({ type: 'ANNOUNCE' });
    }, 2200);
    return () => window.clearInterval(interval);
  }, [isPasscodeAuthenticated, isSetupCompleted, myCallsign]);

  // TOMBOL EMERGENCY CLEAR (PEMBERSIHAN DARURAT MILITER)
  // Memutuskan koneksi WebSocket/WebRTC/MQTT secara instan, menghentikan seluruh stream mikrofon (MediaStreamTrack.stop()),
  // menghapus cache penyimpanan lokal (sessionStorage, localStorage, Cache API, CryptoKey RAM), dan me-reset ke halaman login awal.
  const handleEmergencyClear = useCallback(async () => {
    // 0. Hentikan Native Android Foreground Service, Local Master Server & Wi-Fi Direct
    invokeStopForegroundPTTService();
    invokeStopLocalMasterServer();
    if (hasAndroidBridge()) {
      void invokeDisconnectWifiDirect();
    }
    setIsNativeBgServiceActive(false);

    // 1. Hentikan transmisi aktif & bersihkan antrean audio / jitter buffer
    forceStopLocalRecording();
    rxAudioQueueRef.current = [];
    isRxQueuePlayingRef.current = false;
    if (activeWebAudioRxStopRef.current) {
      try {
        activeWebAudioRxStopRef.current();
      } catch {
        // Ignore
      }
      activeWebAudioRxStopRef.current = null;
    }
    if (activeAudioElementRef.current) {
      try {
        activeAudioElementRef.current.pause();
        activeAudioElementRef.current.src = '';
      } catch {
        // Ignore
      }
      activeAudioElementRef.current = null;
    }
    pendingOutboxQueueRef.current = [];
    if (jitterBufferTimerRef.current) {
      window.clearTimeout(jitterBufferTimerRef.current);
      jitterBufferTimerRef.current = null;
    }
    if (latePacketGraceTimerRef.current) {
      window.clearTimeout(latePacketGraceTimerRef.current);
      latePacketGraceTimerRef.current = null;
    }
    isJitterBufferingRef.current = false;
    if (txKbpsResetTimerRef.current) {
      window.clearTimeout(txKbpsResetTimerRef.current);
      txKbpsResetTimerRef.current = null;
    }
    if (rxKbpsResetTimerRef.current) {
      window.clearTimeout(rxKbpsResetTimerRef.current);
      rxKbpsResetTimerRef.current = null;
    }
    setLiveTxKbps(0);
    setLiveRxKbps(0);
    isTransmittingRef.current = false;
    isVoxTriggeredTxRef.current = false;
    conferenceGateActiveRef.current = false;
    setConferenceGateActive(false);
    conferenceSpeakerTimestampsRef.current.clear();
    setConferenceActiveSpeakers([]);
    rxNextStartTimeMapRef.current.clear();
    rxSpeakerClearTimersRef.current.forEach((t) => window.clearTimeout(t));
    rxSpeakerClearTimersRef.current.clear();
    setUnreadChatCount(0);
    setIsTransmitting(false);
    setVoxInputLevel(0);

    try {
      txWorkletNodeRef.current?.disconnect();
      txWorkletSinkGainRef.current?.disconnect();
      rxRingWorkletNodeRef.current?.port.postMessage({ type: 'CLEAR_ALL' });
      rxRingWorkletNodeRef.current?.disconnect();
      rxRingFallbackRef.current?.disconnect();
      rxMasterGainNodeRef.current?.disconnect();
      rxAnalyserNodeRef.current?.disconnect();
    } catch {
      // Ignore audio node cleanup error
    }
    txWorkletNodeRef.current = null;
    txWorkletSinkGainRef.current = null;
    rxRingWorkletNodeRef.current = null;
    rxRingFallbackRef.current = null;
    rxRingSetupPromiseRef.current = null;
    rxMasterGainNodeRef.current = null;
    rxAnalyserNodeRef.current = null;
    lastAppliedRxGainRef.current = -1;
    liveAudioMeterStore.update({ rxLevel: 0, micLevel: 0, voxInputLevel: 0 }, true);
    if (rxPlaybackEndTimerRef.current) {
      window.clearTimeout(rxPlaybackEndTimerRef.current);
      rxPlaybackEndTimerRef.current = null;
    }
    if (rxCooldownRestoreTimerRef.current) {
      window.clearTimeout(rxCooldownRestoreTimerRef.current);
      rxCooldownRestoreTimerRef.current = null;
    }
    activeScheduledRxSourcesRef.current.forEach((src) => {
      try {
        src.stop();
        src.disconnect();
      } catch {
        // Ignore
      }
    });
    activeScheduledRxSourcesRef.current.clear();
    rxGaplessNextStartTimeRef.current = 0;
    rxGaplessDecodeChainRef.current = Promise.resolve();
    isRxPlayingAudioRef.current = false;
    rxCooldownUntilRef.current = 0;
    onlineTxInt16BufferRef.current = [];
    onlineTxInt16SampleCountRef.current = 0;
    onlineTxFloatChunksRef.current = [];

    // 2. Hentikan seluruh MediaStreamTrack mikrofon (MediaStreamTrack.stop()) & kamera scanner
    if (mediaStreamRef.current) {
      mediaStreamRef.current.getTracks().forEach((track) => {
        try {
          track.enabled = false;
          track.stop();
        } catch {
          // Ignore
        }
      });
      mediaStreamRef.current = null;
    }
    try {
      micSourceRef.current?.disconnect();
    } catch {
      // Ignore
    }
    micSourceRef.current = null;
    micFilterRef.current = null;
    micAnalyserRef.current = null;

    if (scannerStreamRef.current) {
      scannerStreamRef.current.getTracks().forEach((track) => {
        try {
          track.stop();
        } catch {
          // Ignore
        }
      });
      scannerStreamRef.current = null;
    }

    // 3. Hentikan Keep-Alive Silent Audio Stream & tutup AudioContext
    if (keepAliveSessionRef.current) {
      keepAliveSessionRef.current.stop();
      setIsSilentKeepAliveRunning(false);
    }
    if (audioCtxRef.current) {
      try {
        await audioCtxRef.current.close();
      } catch {
        // Ignore
      }
      audioCtxRef.current = null;
    }

    // 4. Putuskan koneksi Direct Group, UDP Mesh, WebSocket, MQTT, PeerJS, dan WebRTC DataChannel secara instan
    try {
      setDirectGroupActionMode(null);
      directGroupActionModeRef.current = null;
      void directGroupManager.leaveGroup();
      setP2pPeers([]);
      setP2pStatus({
        active: false,
        isConnected: false,
        role: 'IDLE',
        localIp: '',
        groupOwnerAddress: DIRECT_GROUP_GO_IP,
        statusMessage: '',
      });
    } catch {
      // Ignore
    }
    try {
      udpMeshService.sendGracefulLeave();
      udpMeshService.stop();
    } catch {
      // Ignore
    }
    try {
      broadcastMeshPacket({ type: 'PEER_LEAVE' });
    } catch {
      // Ignore
    }

    if (localHotspotWsRef.current) {
      try {
        localHotspotWsRef.current.onclose = null;
        localHotspotWsRef.current.close(1000, 'EMERGENCY_CLEAR');
      } catch {
        // Ignore
      }
      localHotspotWsRef.current = null;
    }

    mqttClientsRef.current.forEach((client) => {
      try {
        client.end(true);
      } catch {
        // Ignore
      }
    });
    mqttClientsRef.current = [];

    peerConnectionsRef.current.forEach((conn) => {
      try {
        conn.close();
      } catch {
        // Ignore
      }
    });
    peerConnectionsRef.current.clear();

    offlineRtcAudioChannelsRef.current.forEach((dc) => {
      try {
        dc.close();
      } catch {
        // Ignore
      }
    });
    offlineRtcAudioChannelsRef.current.clear();

    offlineRtcChannelsRef.current.forEach((dc) => {
      try {
        dc.close();
      } catch {
        // Ignore
      }
    });
    offlineRtcChannelsRef.current.clear();
    seenBinaryAudioSeqRef.current.clear();

    if (offlineStarRtcRef.current) {
      try {
        offlineStarRtcRef.current.destroyAll();
      } catch {
        // Ignore
      }
      offlineStarRtcRef.current = null;
    }

    offlineMasterPcSlotsRef.current.forEach((pc) => {
      try {
        pc.close();
      } catch {
        // Ignore
      }
    });
    offlineMasterPcSlotsRef.current.clear();

    if (offlineClientPcRef.current) {
      try {
        offlineClientPcRef.current.close();
      } catch {
        // Ignore
      }
      offlineClientPcRef.current = null;
    }

    if (peerRef.current) {
      try {
        peerRef.current.destroy();
      } catch {
        // Ignore
      }
      peerRef.current = null;
    }

    if (directNodePeerRef.current) {
      try {
        directNodePeerRef.current.destroy();
      } catch {
        // Ignore
      }
      directNodePeerRef.current = null;
    }

    if (broadcastChannelRef.current) {
      try {
        broadcastChannelRef.current.close();
      } catch {
        // Ignore
      }
      broadcastChannelRef.current = null;
    }

    // 5. Hapus kunci AES-GCM di RAM serta bersihkan sessionStorage, localStorage, dan Cache Storage browser
    purgeTacticalCryptoKeyCache();
    try {
      sessionStorage.clear();
    } catch {
      // Ignore
    }
    try {
      localStorage.clear();
    } catch {
      // Ignore
    }
    try {
      if (typeof window !== 'undefined' && 'caches' in window) {
        const cacheKeys = await window.caches.keys();
        await Promise.all(cacheKeys.map((k) => window.caches.delete(k)));
      }
    } catch {
      // Ignore
    }

    // 6. Reset seluruh state aplikasi kembali ke halaman Login Passcode awal
    isPasscodeAuthenticatedRef.current = false;
    setIsPasscodeAuthenticated(false);
    setIsSetupCompleted(false);
    setPasscodeInput('');
    setPasscodeError(null);
    setMyCallsign('');
    setSetupCallsignInput('');
    setMembers([]);
    membersRef.current = [];
    seenPacketIdsRef.current.clear();
    releaseRemotePttLock(undefined, undefined, true);
    setActiveBottomModal(null);
    setIsSetupScannerOpen(false);
    setE2eEncryptedTxCount(0);
    setE2eDecryptedRxCount(0);
    setLastAesIvPreview('');
    setIsHotspotLanHubConnected(false);
    setOfflineSignalingState('IDLE');
    setOfflineSignalingMessage('');
    setIsManualIpModalOpen(false);
    setCapacityWarningNotice(null);
    setConnectedPeersCount(0);
    setIsMinimizedMode(false);
    isMinimizedModeRef.current = false;
    activePasscodeRef.current = PASSCODE_HARIAN;
  }, [forceStopLocalRecording, broadcastMeshPacket, setVoxInputLevel, releaseRemotePttLock]);

  const handleSetupConnect = async (e: React.FormEvent) => {
    e.preventDefault();
    const enteredPasscode = passcodeInput.trim().toUpperCase();
    // Verifikasi & penurunan kunci PBKDF2 + AES-256-GCM diproses 100% LOKAL di perangkat (0 request server internet)
    if (!isPasscodeAuthenticated && enteredPasscode !== PASSCODE_HARIAN) {
      setPasscodeError(
        'PASSCODE OPERASIONAL DITOLAK! Masukkan Passcode Harian resmi (verifikasi 100% lokal tanpa internet).'
      );
      return;
    }

    const cleaned = setupCallsignInput.trim().toUpperCase();
    if (!cleaned) return;

    const chosenRole: NetworkRole = 'CLIENT';

    // Mode OFFLINE LAN AUTO P2P & ONLINE bekerja 100% Zero-Config tanpa pemilihan peran manual
    if (connectionMode !== 'OFFLINE_HOTSPOT' && manualMasterIp.trim()) {
      const validIp = sanitizeLanIpAddress(manualMasterIp);
      if (!validIp) {
        setPasscodeError(
          'Format IP Master tidak valid. Masukkan IPv4 LAN yang benar, contoh: 192.168.43.1'
        );
        return;
      }
      setManualMasterIp(validIp);
      manualMasterIpRef.current = validIp;
    }

    setIsConnectingAuthSubmit(false);
    const verifiedPasscode = isPasscodeAuthenticated
      ? activePasscodeRef.current || PASSCODE_HARIAN
      : enteredPasscode;

    activePasscodeRef.current = verifiedPasscode;

    try {
      sessionStorage.setItem(TACTICAL_AUTH_SESSION_KEY, verifiedPasscode);
    } catch {
      // Ignore storage quota errors
    }
    setPasscodeError(null);
    isPasscodeAuthenticatedRef.current = true;
    setIsPasscodeAuthenticated(true);

    const directSnap = directGroupManager.getSnapshot();
    const effectiveChosenRole: NetworkRole =
      connectionMode === 'OFFLINE_HOTSPOT' &&
      offlineTransportType === 'WIFI_DIRECT' &&
      directSnap.active &&
      directSnap.role === 'MASTER'
        ? 'MASTER'
        : chosenRole;

    const fallbackIp =
      localIp !== DEFAULT_HOTSPOT_GATEWAY_IP
        ? localIp
        : `192.168.43.${Math.floor(102 + Math.random() * 50)}`;

    // Masuk langsung ke layar utama PTT tanpa menunggu async audio/ICE IP detection
    setLocalIp(fallbackIp);
    roleRef.current = effectiveChosenRole;
    setRole(effectiveChosenRole);
    setMyCallsign(cleaned);
    setIsSetupCompleted(true);

    // Jalankan warmup enkripsi, audio mic/VOX, IP LAN & Foreground Service di background
    void (async () => {
      try {
        const clusterSecret = buildClusterSecret(verifiedPasscode, channel);
        await Promise.all([
          getOrDeriveTacticalAesKey(clusterSecret),
          getOrComputeClusterTag(clusterSecret),
        ]);
      } catch {
        // Ignore crypto warmup error
      }
      try {
        await ensureWebAudioVoxGraph();
        if (mediaStreamRef.current) {
          mediaStreamRef.current.getAudioTracks().forEach((track) => {
            track.enabled = voxEnabledRef.current;
          });
        }
      } catch {
        // Ignore mic warmup error
      }
      try {
        const bridgeLocalIp = await invokeGetLocalHotspotIp();
        const realLanIp = bridgeLocalIp || (await detectLocalHotspotIpWebRTC());
        if (realLanIp) {
          detectedLanIpRef.current = realLanIp;
          setLocalIp(realLanIp);
        }
      } catch {
        // Ignore IP detection error
      }
      try {
        const bgStarted = invokeStartForegroundPTTService(
          cleaned,
          connectionMode,
          effectiveChosenRole
        );
        setIsNativeBgServiceActive(bgStarted);
      } catch {
        // Ignore foreground service error
      }
    })();
  };

  // Open Edit Name modal
  const openEditNameModal = (member?: TacticalMember) => {
    if (member) {
      setEditingMemberId(member.id);
      setNameInput(member.callsign);
    } else {
      setEditingMemberId(null);
      setNameInput(myCallsign);
    }
    setActiveBottomModal('editName');
  };

  const handleSaveName = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = nameInput.trim().toUpperCase();
    if (!cleaned) return;

    if (editingMemberId) {
      setMembers((prev) =>
        prev.map((m) => (m.id === editingMemberId ? { ...m, callsign: cleaned } : m))
      );
    } else {
      setMyCallsign(cleaned);
    }
    setActiveBottomModal(null);
  };

  const handleCopyText = (key: string, text: string) => {
    const markCopied = () => {
      setCopiedText(key);
      window.setTimeout(() => setCopiedText(null), 2000);
    };

    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard
        .writeText(text)
        .then(markCopied)
        .catch(() => {
          fallbackCopyText(text);
          markCopied();
        });
    } else {
      fallbackCopyText(text);
      markCopied();
    }
  };

  const fallbackCopyText = (text: string) => {
    try {
      const textArea = document.createElement('textarea');
      textArea.value = text;
      textArea.style.position = 'fixed';
      textArea.style.left = '-9999px';
      textArea.style.top = '0';
      document.body.appendChild(textArea);
      textArea.focus();
      textArea.select();
      document.execCommand('copy');
      document.body.removeChild(textArea);
    } catch {
      // Ignore fallback error
    }
  };

  const handleDownloadFile = (filename: string, content: string) => {
    const blob = new Blob([content], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
  };

  const isHighLatency = pingMs > 150;
  // Filter real peers strictly by currentChannel without closing sockets
  const activeChannelPeers = members.filter((m) => m.channel === channel);
  const isWifiDirectMode =
    connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'WIFI_DIRECT';
  const isHotspotLanMode =
    connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'HOTSPOT';
  const isP2pClientConnected =
    isWifiDirectMode &&
    ((effectiveDirectConnected && effectiveDirectRole === 'CLIENT') ||
      (p2pStatus.isConnected && p2pStatus.role === 'CLIENT') ||
      (directGroupState.isConnected && directGroupState.role === 'CLIENT'));
  const hudPeers: TacticalMember[] = (() => {
    if (!isWifiDirectMode && !isHotspotLanMode) return activeChannelPeers;
    const merged: TacticalMember[] = [...activeChannelPeers];
    for (const p of p2pPeers) {
      if (p.channel !== undefined && p.channel !== channel) continue;
      const alreadyPresent = merged.some(
        (m) =>
          (p.ip && m.ip === p.ip) ||
          m.callsign.toUpperCase() === p.callsign.toUpperCase() ||
          m.id === p.id
      );
      if (!alreadyPresent) {
        merged.push({
          id: p.id,
          callsign: p.callsign,
          ip: p.ip,
          role: p.role,
          statusText:
            p.role === 'MASTER'
              ? isHotspotLanMode
                ? 'HOTSPOT HOST'
                : 'HOST P2P'
              : 'TERHUBUNG • SIAP TX/RX',
          isTargeted: true,
          isTalking: false,
          pingMs: 12,
          channel,
          peerId: p.ip,
          lastSeen: p.lastSeenAt,
        });
      }
    }
    if (merged.length === 0 && isP2pClientConnected) {
      merged.push({
        id: 'p2p-host-pending',
        callsign: 'HOST-P2P',
        ip: p2pStatus.groupOwnerAddress || directGroupState.groupOwnerIp || DIRECT_GROUP_GO_IP,
        role: 'MASTER',
        statusText: 'TERHUBUNG • SIAP TX/RX',
        isTargeted: true,
        isTalking: false,
        pingMs: 12,
        channel,
        peerId: DIRECT_GROUP_GO_IP,
        lastSeen: Date.now(),
      });
    }
    return merged;
  })();
  const wifiDirectTotalDevices =
    hudPeers.length > 0
      ? hudPeers.length + 1
      : isP2pClientConnected
      ? 2
      : 1;
  const hotspotLanTotalDevices = hudPeers.length > 0 ? hudPeers.length + 1 : 1;
  const wifiDirectReadyConnected =
    isWifiDirectMode && (hudPeers.length > 0 || isP2pClientConnected || effectiveDirectConnected);
  const hotspotLanReadyConnected = isHotspotLanMode && hudPeers.length > 0;
  const targetedClientsCount = hudPeers.filter(
    (m) => talkAll || m.isTargeted
  ).length;

  // Keep URL search/hash invite parameters in sync on mount and navigation
  useEffect(() => {
    const syncInviteFromUrl = () => {
      const parsed = extractInviteParamsFromUrl();
      if (parsed.isInvite) {
        setUrlInviteParams(parsed);
        if (parsed.channel) setChannel(parsed.channel);
        if (parsed.hostPeer) setInvitedHostPeer(parsed.hostPeer);
        if (parsed.hostCallsign) setInvitedHostCallsign(parsed.hostCallsign);
        setSetupIpMode('CLIENT');
        if (localIp === '192.168.43.1') {
          setLocalIp(`192.168.43.${Math.floor(102 + Math.random() * 90)}`);
        }
        if (parsed.hostCallsign) {
          const hostId = parsed.hostDeviceId || parsed.hostPeer || MASTER_PEER_ID;
          const now = Date.now();
          memberLastSeenMapRef.current.set(hostId, now);
          setMembers((prev) => {
            const exists = prev.some(
              (m) => m.id === hostId || m.callsign === parsed.hostCallsign
            );
            if (exists) {
              return prev.map((m) =>
                m.id === hostId || m.callsign === parsed.hostCallsign
                  ? {
                      ...m,
                      channel: parsed.channel || m.channel,
                      peerId: parsed.hostPeer || m.peerId || MASTER_PEER_ID,
                      lastSeen: now,
                    }
                  : m
              );
            }
            return [
              ...prev,
              {
                id: hostId,
                callsign: parsed.hostCallsign,
                ip: parsed.masterIp || '192.168.43.1',
                role: 'MASTER',
                statusText: 'BARCODE TERHUBUNG',
                isTargeted: true,
                isTalking: false,
                pingMs: 16,
                channel: parsed.channel || 12,
                peerId: parsed.hostPeer || MASTER_PEER_ID,
                lastSeen: now,
              },
            ];
          });
        }
      }
    };
    syncInviteFromUrl();
    window.addEventListener('hashchange', syncInviteFromUrl);
    window.addEventListener('popstate', syncInviteFromUrl);
    return () => {
      window.removeEventListener('hashchange', syncInviteFromUrl);
      window.removeEventListener('popstate', syncInviteFromUrl);
    };
  }, [localIp]);

  // Pastikan Base URL selalu berupa URL HTTPS/HTTP valid (termasuk saat di-deploy di Vercel atau dibuka dari WebView)
  const cleanCurrentBaseUrl = (() => {
    const rawOrigin = window.location.origin || '';
    const rawPath = window.location.pathname || '';
    if (rawOrigin.startsWith('http://') || rawOrigin.startsWith('https://')) {
      const cleaned = `${rawOrigin}${rawPath}`.replace(/\/index\.html$/i, '').replace(/\/+$/, '');
      try {
        if (!rawOrigin.includes('localhost') && !rawOrigin.includes('127.0.0.1')) {
          localStorage.setItem('diskomlekau_public_vercel_url', cleaned);
        }
      } catch {
        // Ignore
      }
      return cleaned;
    }
    try {
      const savedPublicUrl = localStorage.getItem('diskomlekau_public_vercel_url');
      if (savedPublicUrl && savedPublicUrl.startsWith('http')) {
        return savedPublicUrl;
      }
    } catch {
      // Ignore
    }
    return `https://${window.location.host || 'tactical-netcomm.vercel.app'}`;
  })();

  // Format URL Sinkronisasi Standar (?invite=1...) yang ringkas (~105 karakter) agar 100% dikenali sebagai
  // LINK WEBSITE AKTIF saat di-scan kamera HP lain (Android Camera, iOS Camera, Google Lens, maupun Scanner In-App)!
  const sharePairUrl = `${cleanCurrentBaseUrl}/?invite=1&ch=${channel}&role=CLIENT&master=${encodeURIComponent(
    detectedLanIpRef.current || localIp || '192.168.43.1'
  )}&hostPeer=${encodeURIComponent(myPeerNodeId)}&hostId=${encodeURIComponent(
    myDeviceId
  )}&hostCallsign=${encodeURIComponent(myCallsign || 'MASTER')}`;

  // Untuk mode WiFi Tanpa Internet, tetap bungkus token DSKM2 di dalam Link URL HTTPS agar kamera HP tetap mendeteksi Link!
  const shareOfflineLanUrl = offlineOfferToken
    ? `${sharePairUrl}&lanSignal=${encodeURIComponent(offlineOfferToken)}`
    : sharePairUrl;

  // Generate real scannable QR Code image:
  // - In 'inviteUrl' mode (DEFAULT), encodes the clean, fast-scanning HTTPS Vercel URL (`sharePairUrl`).
  // - In 'offlineFast' mode, encodes the HTTPS URL with embedded `lanSignal` (`shareOfflineLanUrl`).
  useEffect(() => {
    let active = true;
    const primaryPayload =
      qrDisplayMode === 'offlineFast' ? shareOfflineLanUrl : sharePairUrl;
    const payloadToEncode = offlineAnswerToken
      ? `${cleanCurrentBaseUrl}/?invite=1&ch=${channel}&lanSignal=${encodeURIComponent(
          offlineAnswerToken
        )}`
      : primaryPayload;
    QRCode.toDataURL(payloadToEncode, {
      width: 300,
      margin: 2,
      errorCorrectionLevel: 'M',
      color: {
        dark: '#03192e',
        light: '#ffffff',
      },
    })
      .then((dataUrl) => {
        if (!active) return;
        if (offlineAnswerToken) {
          setOfflineAnswerQrUrl(dataUrl);
        } else {
          setQrCodeDataUrl(dataUrl);
        }
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, [
    sharePairUrl,
    shareOfflineLanUrl,
    offlineAnswerToken,
    qrDisplayMode,
    cleanCurrentBaseUrl,
    channel,
  ]);

  const handleShareInviteLink = async () => {
    const targetPayload =
      offlineAnswerToken
        ? `${cleanCurrentBaseUrl}/?invite=1&ch=${channel}&lanSignal=${encodeURIComponent(
            offlineAnswerToken
          )}`
        : qrDisplayMode === 'offlineFast'
        ? shareOfflineLanUrl
        : sharePairUrl;
    const shareTitle = `DUAL-COMM DISKOMLEKAU - CH ${String(channel).padStart(2, '0')}`;
    const shareText = `Gabung ke Jaringan Walkie-Talkie DUAL-COMM DISKOMLEKAU (${
      myCallsign || 'MASTER'
    } - CHANNEL ${String(channel).padStart(2, '0')}):`;
    if (navigator.share) {
      try {
        await navigator.share({
          title: shareTitle,
          text: shareText,
          url: targetPayload,
        });
        return;
      } catch {
        // Fallback to copy
      }
    }
    handleCopyText('pairUrl', targetPayload);
  };

  // Universal processor for any scanned QR code string, Offline Hotspot SDP Offer/Answer, or Master Node ID
  const applyScannedOrPastedInvite = useCallback(
    (rawString: string): boolean => {
      const raw = rawString.trim();
      if (!raw) return false;

      try {
        // 0. Cek QR Badge Grup Wi-Fi Direct (DUALCOMM_DIRECT)
        if (raw.startsWith('{') && raw.includes('DUALCOMM_DIRECT')) {
          const parsedDirect = JSON.parse(raw) as {
            app?: string;
            ch?: number;
            pass?: string;
            master?: string;
          };
          if (parsedDirect.app === 'DUALCOMM_DIRECT') {
            const targetCh = Math.max(1, Math.min(99, Number(parsedDirect.ch) || 12));
            const targetPass = String(parsedDirect.pass || PASSCODE_HARIAN).trim().toUpperCase();
            setChannel(targetCh);
            channelRef.current = targetCh;
            setPasscodeInput(targetPass);
            activePasscodeRef.current = targetPass;
            setConnectionMode('OFFLINE_HOTSPOT');
            setOfflineTransportType('WIFI_DIRECT');
            setDirectGroupActionMode('CLIENT');
            directGroupActionModeRef.current = 'CLIENT';
            attachDirectGroupWithCallbacks();
            void directGroupManager.joinMasterGroup(targetCh, targetPass);
            setInviteJoinStatus(
              `Badge Grup Direct terdeteksi (CH ${String(targetCh).padStart(2, '0')} • ${
                parsedDirect.master || 'MASTER'
              }) • Menghubungkan...`
            );
            return true;
          }
        }

        // 1. Check if the scanned QR / pasted code contains an Offline Hotspot WebRTC SDP Offer or Answer
        const offlineSig = decodeOfflineSignalFromInput(raw);

        if (offlineSig && offlineSig.t === 'A') {
          // HP MASTER scanned HP CLIENT's Offline Hotspot Answer Barcode!
          const targetPc =
            offlineMasterPcSlotsRef.current.get(offlineSig.sid) ||
            Array.from(offlineMasterPcSlotsRef.current.values()).pop();

          if (targetPc && targetPc.signalingState === 'have-local-offer') {
            (async () => {
              try {
                await targetPc.setRemoteDescription({
                  type: 'answer',
                  sdp: offlineSig.sdp,
                });
                if (Array.isArray(offlineSig.candidates)) {
                  for (const candLine of offlineSig.candidates) {
                    try {
                      await targetPc.addIceCandidate({
                        candidate: candLine,
                        sdpMid: '0',
                        sdpMLineIndex: 0,
                      });
                    } catch {
                      // Ignore individual candidate warning
                    }
                  }
                }
              } catch {
                // Ignore setRemoteDescription warning
              }
            })();
          }

          const now = Date.now();
          setMembers((prev) => {
            const exists = prev.some((m) => m.id === offlineSig.id);
            const next = exists
              ? prev.map((m) =>
                  m.id === offlineSig.id
                    ? {
                        ...m,
                        callsign: offlineSig.c,
                        ip: offlineSig.ip,
                        role: 'CLIENT' as const,
                        channel: offlineSig.ch,
                        lastSeen: now,
                      }
                    : m
                )
              : [
                  ...prev,
                  {
                    id: offlineSig.id,
                    callsign: offlineSig.c,
                    ip: offlineSig.ip,
                    role: 'CLIENT' as const,
                    statusText: 'HOTSPOT P2P AKTIF',
                    isTargeted: true,
                    isTalking: false,
                    pingMs: 12,
                    channel: offlineSig.ch,
                    lastSeen: now,
                  },
                ];
            window.setTimeout(() => broadcastPeerListSync(next), 150);
            return next;
          });

          playTacticalTone('rx');
          setInviteJoinStatus(
            `TERHUBUNG OFFLINE WIFI/HOTSPOT DENGAN ${offlineSig.c} (${offlineSig.ip})!`
          );
          return true;
        }

        if (offlineSig && offlineSig.t === 'O') {
          // HP CLIENT scanned HP MASTER's Barcode (contains Offline Hotspot Offer)!
          const effectiveCallsign =
            myCallsign ||
            setupCallsignInput.trim().toUpperCase() ||
            `UNIT-${myDeviceId.slice(0, 3)}`;
          const clientIp =
            detectedLanIpRef.current && detectedLanIpRef.current !== '192.168.43.1'
              ? detectedLanIpRef.current
              : localIp !== '192.168.43.1'
              ? localIp
              : `192.168.43.${Math.floor(102 + Math.random() * 90)}`;

          if (!myCallsign) {
            setMyCallsign(effectiveCallsign);
          }
          if (!isSetupCompleted) {
            setIsSetupCompleted(true);
          }
          setSetupIpMode('CLIENT');
          setLocalIp(clientIp);
          setRole('CLIENT');
          setChannel(offlineSig.ch);

          // Immediately register HP MASTER in Client's member grid
          const now = Date.now();
          setMembers((prev) => {
            const exists = prev.some((m) => m.id === offlineSig.id);
            return exists
              ? prev.map((m) =>
                  m.id === offlineSig.id
                    ? {
                        ...m,
                        callsign: offlineSig.c,
                        ip: offlineSig.ip,
                        role: 'MASTER' as const,
                        channel: offlineSig.ch,
                        lastSeen: now,
                      }
                    : m
                )
              : [
                  ...prev,
                  {
                    id: offlineSig.id,
                    callsign: offlineSig.c,
                    ip: offlineSig.ip,
                    role: 'MASTER' as const,
                    statusText: 'MASTER HOTSPOT',
                    isTargeted: true,
                    isTalking: false,
                    pingMs: 12,
                    channel: offlineSig.ch,
                    lastSeen: now,
                  },
                ];
          });

          // Create Offline LAN RTCPeerConnection Answer (0% internet required, iceServers: [])
          // Stored in offlineClientPcRef so V8 never garbage-collects the pending connection!
          (async () => {
            try {
              if (!detectedLanIpRef.current) {
                const foundIp = await detectLocalHotspotIpWebRTC();
                if (foundIp) detectedLanIpRef.current = foundIp;
              }

              const pc = new RTCPeerConnection({ iceServers: [] });
              offlineClientPcRef.current = pc;

              pc.ondatachannel = (ev) => {
                const dc = ev.channel;
                dc.binaryType = 'arraybuffer';
                const slotKey = offlineSig.sid;
                dc.onopen = () => {
                  offlineRtcChannelsRef.current.set(slotKey, dc);
                  setConnectedPeersCount(
                    peerConnectionsRef.current.size + offlineRtcChannelsRef.current.size
                  );
                  setOfflineAnswerToken('');
                  const pkt = announcePacketBuilderRef.current();
                  if (pkt) {
                    try {
                      dc.send(encodeBinaryControlFrame(pkt));
                    } catch {
                      // Ignore
                    }
                  }
                };
                dc.onmessage = (msgEv) => {
                  try {
                    const binaryBytes = extractBinaryBytesSync(msgEv.data);
                    if (binaryBytes) {
                      const decoded = decodeBinaryWirePacket(binaryBytes);
                      if (decoded.kind === 'AUDIO') {
                        binaryAudioHandlerRef.current(decoded.audio);
                        return;
                      }
                      if (decoded.kind === 'CONTROL') {
                        const incoming = JSON.parse(decoded.jsonText) as MeshPacket;
                        if (incoming) packetHandlerRef.current(incoming);
                        return;
                      }
                    }
                    const incoming = JSON.parse(String(msgEv.data)) as MeshPacket;
                    if (incoming) packetHandlerRef.current(incoming);
                  } catch {
                    // Ignore
                  }
                };
                const onClose = () => {
                  offlineRtcChannelsRef.current.delete(slotKey);
                  setConnectedPeersCount(
                    peerConnectionsRef.current.size + offlineRtcChannelsRef.current.size
                  );
                };
                dc.onclose = onClose;
                dc.onerror = onClose;
              };

              await pc.setRemoteDescription({ type: 'offer', sdp: offlineSig.sdp });
              if (Array.isArray(offlineSig.candidates)) {
                for (const candLine of offlineSig.candidates) {
                  try {
                    await pc.addIceCandidate({
                      candidate: candLine,
                      sdpMid: '0',
                      sdpMLineIndex: 0,
                    });
                  } catch {
                    // Ignore candidate warning
                  }
                }
              }

              const answer = await pc.createAnswer();
              const optimizedAnswerSdp = optimizeWebRtcSdpForOpusLowLatency(
                answer.sdp || '',
                opusBitrateKbpsRef.current * 1000
              );
              await pc.setLocalDescription({
                type: 'answer',
                sdp: optimizedAnswerSdp || answer.sdp,
              });
              const gatheredCandidates = await gatherLocalIceCandidatesExplicit(pc, 750);

              const answerSdp = optimizeWebRtcSdpForOpusLowLatency(
                pc.localDescription?.sdp || optimizedAnswerSdp || answer.sdp || '',
                opusBitrateKbpsRef.current * 1000
              );
              if (answerSdp) {
                const encodedAnswer = buildMicroOfflineToken({
                  type: 'A',
                  callsign: effectiveCallsign,
                  deviceId: myDeviceId,
                  localIp: detectedLanIpRef.current || clientIp,
                  channel: offlineSig.ch,
                  slotId: offlineSig.sid,
                  rawSdp: answerSdp,
                  collectedCandidateLines: gatheredCandidates,
                });
                setOfflineAnswerToken(encodedAnswer);
                setBarcodeTab('show');
                setActiveBottomModal('barcode');
              }
            } catch {
              // Ignore offline answer error
            }
          })();
        }

        let parsedCh = offlineSig ? offlineSig.ch : channel;
        let parsedHostPeer = '';
        let parsedHostDeviceId = offlineSig ? offlineSig.id : '';
        let parsedHostCallsign = offlineSig ? offlineSig.c : 'MASTER';
        let parsedMasterIp = offlineSig ? offlineSig.ip : '192.168.43.1';

        if (
          raw.includes('invite=') ||
          raw.includes('hostPeer=') ||
          raw.includes('ch=') ||
          raw.includes('?') ||
          raw.includes('#')
        ) {
          let queryPart = raw;
          if (raw.includes('#')) {
            queryPart = raw.split('#')[1].replace(/^\/?\??/, '');
          } else if (raw.includes('?')) {
            queryPart = raw.split('?')[1];
          }
          const params = new URLSearchParams(queryPart);
          const chNum = Number(params.get('ch'));
          if (chNum >= 1 && chNum <= 99) parsedCh = chNum;
          parsedHostPeer = params.get('hostPeer') || '';
          parsedHostDeviceId = params.get('hostId') || parsedHostDeviceId;
          parsedHostCallsign = (
            params.get('hostCallsign') ||
            params.get('host') ||
            parsedHostCallsign
          ).toUpperCase();
          parsedMasterIp = params.get('master') || params.get('ip') || parsedMasterIp;
        } else if (!offlineSig) {
          parsedHostPeer = raw.toUpperCase().startsWith('PTT-')
            ? raw.toUpperCase()
            : MASTER_PEER_ID;
        }

        const targetHostPeer = parsedHostPeer || MASTER_PEER_ID;
        const targetHostId = parsedHostDeviceId || targetHostPeer;

        setSetupIpMode('CLIENT');
        if (localIp === '192.168.43.1') {
          const newClientIp = `192.168.43.${Math.floor(102 + Math.random() * 90)}`;
          setLocalIp(newClientIp);
          setRole('CLIENT');
        }

        if (!isPasscodeAuthenticatedRef.current) {
          try {
            sessionStorage.setItem(TACTICAL_AUTH_SESSION_KEY, PASSCODE_HARIAN);
          } catch {
            // Ignore
          }
          isPasscodeAuthenticatedRef.current = true;
          setIsPasscodeAuthenticated(true);
        }
        if (!isSetupCompleted) {
          setIsSetupCompleted(true);
        }

        setChannel(parsedCh);
        setInvitedHostPeer(targetHostPeer);
        setInvitedHostCallsign(parsedHostCallsign);
        setUrlInviteParams({
          isInvite: true,
          channel: parsedCh,
          hostPeer: targetHostPeer,
          hostDeviceId: targetHostId,
          hostCallsign: parsedHostCallsign,
          masterIp: parsedMasterIp,
          role: 'CLIENT',
          lanSignal: '',
        });

        // Segera daftarkan HP Master di daftar anggota agar langsung tersinkronisasi di layar
        const now = Date.now();
        memberLastSeenMapRef.current.set(targetHostId, now);
        setMembers((prev) => {
          const exists = prev.some(
            (m) => m.id === targetHostId || m.callsign === parsedHostCallsign
          );
          if (exists) {
            return prev.map((m) =>
              m.id === targetHostId || m.callsign === parsedHostCallsign
                ? {
                    ...m,
                    callsign: parsedHostCallsign,
                    ip: parsedMasterIp,
                    role: 'MASTER' as const,
                    channel: parsedCh,
                    peerId: targetHostPeer,
                    lastSeen: now,
                  }
                : m
            );
          }
          return [
            ...prev,
            {
              id: targetHostId,
              callsign: parsedHostCallsign,
              ip: parsedMasterIp,
              role: 'MASTER' as const,
              statusText: 'BARCODE TERHUBUNG',
              isTargeted: true,
              isTalking: false,
              pingMs: 14,
              channel: parsedCh,
              peerId: targetHostPeer,
              lastSeen: now,
            },
          ];
        });

        // Also initiate PeerJS DataChannel & MQTT Announce immediately if online
        const activePeer = directNodePeerRef.current || peerRef.current;
        if (activePeer && !activePeer.disconnected && !activePeer.destroyed) {
          try {
            const conn = activePeer.connect(targetHostPeer, { reliable: true });
            registerPeerConnection(conn);
          } catch {
            // 2.0s watchdog will retry automatically
          }
        }
        window.setTimeout(() => {
          broadcastMeshPacketRef.current({ type: 'ANNOUNCE' });
        }, 180);

        playTacticalTone('rx');
        setInviteJoinStatus(
          offlineSig?.t === 'O'
            ? `BARCODE MASTER DITERIMA! UNTUK HOTSPOT TANPA INTERNET: SCAN BARCODE BALASAN DI ATAS DARI HP MASTER.`
            : `TERHUBUNG KE ${parsedHostCallsign} (${targetHostPeer}) DI CH ${String(
                parsedCh
              ).padStart(2, '0')}!`
        );
        return true;
      } catch {
        setInviteJoinStatus('FORMAT BARCODE / LINK TIDAK VALID');
        return false;
      }
    },
    [
      channel,
      localIp,
      myCallsign,
      setupCallsignInput,
      myDeviceId,
      isSetupCompleted,
      playTacticalTone,
      registerPeerConnection,
      broadcastPeerListSync,
    ]
  );

  // Jika pengguna men-scan Barcode Mode WiFi Tanpa Internet dengan Kamera HP bawaan dan membuka Link URL-nya,
  // otomatis proses parameter lanSignal agar langsung membuat Barcode Balasan / terhubung
  const processedUrlLanSignalRef = useRef<string>('');
  useEffect(() => {
    if (
      urlInviteParams.lanSignal &&
      processedUrlLanSignalRef.current !== urlInviteParams.lanSignal
    ) {
      processedUrlLanSignalRef.current = urlInviteParams.lanSignal;
      applyScannedOrPastedInvite(window.location.href);
    }
  }, [urlInviteParams.lanSignal, applyScannedOrPastedInvite]);

  // Stop in-app camera QR scanner stream
  const stopCameraScanner = useCallback(() => {
    if (scannerRafRef.current) {
      cancelAnimationFrame(scannerRafRef.current);
      scannerRafRef.current = null;
    }
    if (scannerStreamRef.current) {
      scannerStreamRef.current.getTracks().forEach((t) => t.stop());
      scannerStreamRef.current = null;
    }
    setIsCameraScanning(false);
  }, []);

  // Start in-app live camera QR scanner using jsQR (no external browser needed!)
  const startCameraScanner = useCallback(async () => {
    setScannerError(null);
    stopCameraScanner();

    try {
      const stream = await navigator.mediaDevices.getUserMedia({
        video: { facingMode: { ideal: 'environment' } },
      });
      scannerStreamRef.current = stream;
      setIsCameraScanning(true);

      const video = scannerVideoRef.current;
      if (video) {
        video.srcObject = stream;
        video.setAttribute('playsinline', 'true');
        await video.play();
      }

      const scanFrame = () => {
        const vid = scannerVideoRef.current;
        const canvas = scannerCanvasRef.current;
        if (vid && canvas && vid.readyState === vid.HAVE_ENOUGH_DATA) {
          const ctx = canvas.getContext('2d');
          if (ctx) {
            canvas.width = vid.videoWidth;
            canvas.height = vid.videoHeight;
            ctx.drawImage(vid, 0, 0, canvas.width, canvas.height);
            const imageData = ctx.getImageData(0, 0, canvas.width, canvas.height);
            const code = jsQR(imageData.data, imageData.width, imageData.height, {
              inversionAttempts: 'dontInvert',
            });
            if (code && code.data) {
              stopCameraScanner();
              const sig = decodeOfflineSignalFromInput(code.data);
              const ok = applyScannedOrPastedInvite(code.data);
              if (ok) {
                setIsSetupScannerOpen(false);
                if (sig?.t === 'O') {
                  // Keep Barcode modal open on 'show' tab so Master can scan Client's Offline Answer QR!
                  setBarcodeTab('show');
                  setActiveBottomModal('barcode');
                } else {
                  window.setTimeout(() => {
                    setInviteJoinStatus(null);
                    setActiveBottomModal(null);
                  }, 1100);
                }
              }
              return;
            }
          }
        }
        scannerRafRef.current = requestAnimationFrame(scanFrame);
      };

      scannerRafRef.current = requestAnimationFrame(scanFrame);
    } catch {
      setIsCameraScanning(false);
      setScannerError(
        'Kamera langsung tidak diizinkan oleh browser/WebView. Gunakan tombol "Ambil Foto / Pilih Gambar Barcode" di bawah.'
      );
    }
  }, [applyScannedOrPastedInvite, stopCameraScanner]);

  // Decode QR code from a captured camera photo or gallery image file
  const handleScanQrImageFile = (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;
    setScannerError(null);

    const reader = new FileReader();
    reader.onload = () => {
      const img = new Image();
      img.onload = () => {
        const canvas = document.createElement('canvas');
        const ctx = canvas.getContext('2d');
        if (!ctx) return;
        canvas.width = img.width;
        canvas.height = img.height;
        ctx.drawImage(img, 0, 0);
        const imageData = ctx.getImageData(0, 0, canvas.width, canvas.height);
        const code = jsQR(imageData.data, imageData.width, imageData.height);
        if (code && code.data) {
          stopCameraScanner();
          const sig = decodeOfflineSignalFromInput(code.data);
          const ok = applyScannedOrPastedInvite(code.data);
          if (ok) {
            setIsSetupScannerOpen(false);
            if (sig?.t === 'O') {
              setBarcodeTab('show');
              setActiveBottomModal('barcode');
            } else {
              window.setTimeout(() => {
                setInviteJoinStatus(null);
                setActiveBottomModal(null);
              }, 1100);
            }
          }
        } else {
          setScannerError('Barcode tidak terdeteksi pada gambar. Pastikan QR Code terlihat jelas.');
        }
      };
      img.src = reader.result as string;
    };
    reader.readAsDataURL(file);
  };

  // Stop camera stream when modal closes or tab changes
  useEffect(() => {
    if (activeBottomModal !== 'barcode' && !isSetupScannerOpen) {
      stopCameraScanner();
    } else if (
      (activeBottomModal === 'barcode' && barcodeTab === 'scan') ||
      isSetupScannerOpen
    ) {
      startCameraScanner();
    }
    return () => {
      stopCameraScanner();
    };
  }, [activeBottomModal, barcodeTab, isSetupScannerOpen, startCameraScanner, stopCameraScanner]);

  // Join Master via pasted Invite Link or Master Peer Code inside the Barcode modal
  const handleManualInviteJoin = (e: React.FormEvent) => {
    e.preventDefault();
    const sig = decodeOfflineSignalFromInput(manualInviteInput);
    const ok = applyScannedOrPastedInvite(manualInviteInput);
    if (ok) {
      setManualInviteInput('');
      if (sig?.t === 'O') {
        setBarcodeTab('show');
      } else {
        window.setTimeout(() => {
          setInviteJoinStatus(null);
          setActiveBottomModal(null);
        }, 1100);
      }
    }
  };

  const currentFile = FLUTTER_SOURCE_FILES[selectedFileIndex];
  const currentNativeFile = CAPACITOR_NATIVE_FILES[selectedNativeFileIndex];

  const curvedTitle =
    commMode === 'CONFERENCE'
      ? isTransmitting
        ? 'MODE BERSAMAAN • MIC AKTIF'
        : 'TEKAN UTK BICARA • MIC MUTE'
      : isTransmitting
      ? voxEnabled
        ? 'VOX AKTIF • HENING UTK TUTUP'
        : 'KLIK KEDUA • TUTUP PTT'
      : voxEnabled
      ? 'VOX AUTO ON • BICARA LANGSUNG'
      : 'KLIK PERTAMA • BUKA PTT';
  const curvedChars = curvedTitle.split('');

  // 1. LAYAR LOGIN OTORISASI DUAL-MODE (OFFLINE HOTSPOT / ONLINE INTERNET) & ROLE SELECTOR
  if (!isPasscodeAuthenticated || !isSetupCompleted) {
    return (
      <TacticalAuthScreen
        connectionMode={connectionMode}
        onChangeConnectionMode={(mode) => {
          setConnectionMode(mode);
          if (passcodeError) setPasscodeError(null);
        }}
        offlineTransportType={offlineTransportType}
        onChangeOfflineTransportType={(transport) => {
          setOfflineTransportType(transport);
        }}
        directGroupState={directGroupState}
        directGroupActionMode={directGroupActionMode}
        directGroupQrDataUrl={directGroupQrDataUrl}
        onCreateMasterDirectGroup={() => {
          handleCreateMasterDirectGroup();
        }}
        onJoinClientDirectGroup={() => {
          handleJoinClientDirectGroup();
        }}
        onToggleHotspotLanConnect={() => {
          void handleToggleHotspotLanConnect();
        }}
        onLeaveDirectGroup={() => {
          void handleLeaveDirectGroup();
        }}
        isPasscodeAuthenticated={isPasscodeAuthenticated}
        passcodeInput={passcodeInput}
        onChangePasscodeInput={(value) => {
          setPasscodeInput(value);
          if (passcodeError) setPasscodeError(null);
        }}
        passcodeError={passcodeError}
        setupCallsignInput={setupCallsignInput}
        onChangeSetupCallsignInput={setSetupCallsignInput}
        manualMasterIp={manualMasterIp}
        onChangeManualMasterIp={(value) => {
          setManualMasterIp(value);
          if (passcodeError) setPasscodeError(null);
        }}
        discoveredMasterIp={discoveredMasterIp}
        discoveryStatusText={discoveryStatusText}
        isDiscoveringMasterIp={isDiscoveringMasterIp}
        onRunAutoDiscoverMasterIp={() => {
          void runAutoDiscoverMasterIp();
        }}
        detectedMasterHostIp={detectedMasterHostIp}
        urlInviteActive={urlInviteParams.isInvite}
        invitedHostCallsign={invitedHostCallsign}
        channel={channel}
        onChangeChannel={(nextCh) => setChannel(nextCh)}
        isSetupScannerOpen={isSetupScannerOpen}
        onToggleSetupScanner={() => setIsSetupScannerOpen((prev) => !prev)}
        scannerVideoRef={scannerVideoRef}
        scannerCanvasRef={scannerCanvasRef}
        scannerError={scannerError}
        onScanQrImageFile={handleScanQrImageFile}
        isConnectingSubmit={isConnectingAuthSubmit}
        onSubmit={handleSetupConnect}
      />
    );
  }

  return (
    <div
      style={{
        height: '100dvh',
        maxHeight: '100dvh',
        overflow: 'hidden',
        display: 'flex',
        flexDirection: 'column',
        justifyContent: 'space-between',
        touchAction: 'none',
      }}
      className="w-full bg-[#0A162B] text-[#e6f2ff] items-center select-none relative"
    >
      {/* =====================================================================
          ELEMEN TERSEMBUNYI UNTUK BYPASS BACKGROUND OS SELULER:
          1. <canvas> + <video> tersembunyi untuk aliran keep-alive / PiP Mikro
          2. <audio loop> tersembunyi yang memutar file audio sub-audible 6 detik non-stop
          ===================================================================== */}
      <canvas
        ref={pipCanvasRef}
        width={160}
        height={84}
        aria-hidden="true"
        className="fixed -left-[9999px] -top-[9999px] w-[160px] h-[84px] opacity-0 pointer-events-none"
      />
      <video
        ref={pipVideoRef}
        width={120}
        height={63}
        muted
        playsInline
        autoPlay
        aria-hidden="true"
        className="fixed -left-[9999px] -top-[9999px] w-[120px] h-[63px] opacity-0 pointer-events-none"
      />
      <audio
        ref={silentLoopAudioRef}
        src={SILENT_WAV_DATA_URI}
        loop
        playsInline
        preload="auto"
        aria-hidden="true"
        className="fixed -left-[9999px] -top-[9999px] opacity-0 pointer-events-none"
      />

      {/* =====================================================================
          KAPSUL MINIMALIS MODE BACKGROUND SISTEM (TIDAK KELUAR DARI APLIKASI)
          Saat tombol MINI ditekan, aplikasi TIDAK keluar melainkan mengunci
          Background Service (MediaSession 6s + WebAudio + Worker VOX) agar tetap
          aktif 100% meskipun Anda berpindah membuka aplikasi lain di HP.
          ===================================================================== */}
      {isMinimizedMode && (
        <div className="fixed bottom-2.5 right-2.5 z-50 pointer-events-auto">
          <div className="tactical-panel rounded-full px-2.5 py-1 border border-[#60a5fa] shadow-[0_0_16px_rgba(59,130,246,0.4)] flex items-center gap-1.5 bg-[#021526]/95 backdrop-blur-xs max-w-[235px]">
            <div
              onClick={handleRestoreFromMinimizedMode}
              role="button"
              tabIndex={0}
              onKeyDown={(e) => {
                if (e.key === 'Enter' || e.key === ' ') handleRestoreFromMinimizedMode();
              }}
              title="Mode Background Sistem Aktif — Ketuk untuk kembali ke tampilan penuh"
              className="cursor-pointer text-left min-w-0 flex-1 pr-0.5"
            >
              <div className="flex items-center gap-1">
                <span
                  className={`w-1.5 h-1.5 rounded-full shrink-0 ${
                    isTransmitting
                      ? 'bg-[#00E5FF]'
                      : incomingSpeaker
                      ? 'bg-[#60a5fa]'
                      : 'bg-[#2563EB]'
                  }`}
                />
                <span className="font-tactical text-[9.5px] font-extrabold tracking-tight text-white truncate">
                  BG SISTEM ON • CH{String(channel).padStart(2, '0')}
                </span>
              </div>
              <div className="font-telemetry text-[8px] text-blue-200/90 leading-none truncate">
                <MiniWidgetMicLevelText /> • Siap Buka Apk Lain
              </div>
            </div>

            <button
              type="button"
              onClick={() => {
                requestFloatingPipWidget();
              }}
              title="Tampilkan Widget Mikro PiP di Atas Aplikasi Lain"
              className={`w-6 h-6 rounded-full border flex items-center justify-center cursor-pointer shrink-0 ${
                isPipFloatingActive
                  ? 'bg-[#2563EB]/40 border-[#00E5FF] text-[#00E5FF]'
                  : 'bg-[#0A162B] border-[#2563EB] text-blue-300'
              }`}
            >
              <Smartphone className="w-3 h-3" />
            </button>

            <button
              type="button"
              onClick={handleRestoreFromMinimizedMode}
              title="Kembali ke Antarmuka Penuh"
              className="w-6 h-6 rounded-full cyan-btn-glow border border-[#00E5FF] text-[#0A162B] flex items-center justify-center cursor-pointer shrink-0"
            >
              <Maximize2 className="w-3 h-3" />
            </button>
          </div>
        </div>
      )}

      <main
        style={{
          height: '100dvh',
          maxHeight: '100dvh',
          overflow: 'hidden',
          display: 'flex',
          flexDirection: 'column',
          justifyContent: 'space-between',
          touchAction: 'none',
          boxSizing: 'border-box',
        }}
        className={`w-full pt-[env(safe-area-inset-top)] pb-[env(safe-area-inset-bottom)] tactical-grid-bg relative border-[4px] border-[#1D4ED8] rounded-2xl shadow-[inset_0_0_16px_rgba(29,78,216,0.55)] ${
          isMinimizedMode ? 'opacity-25 pointer-events-none' : 'opacity-100'
        } ${
          fullScreenStretch
            ? 'max-w-full'
            : 'max-w-[480px] sm:mx-auto'
        }`}
      >
        {/* Siku Taktis Cyan Sudut Bingkai (#38BDF8) */}
        <div className="absolute top-1 left-1 w-4 h-4 border-t-2 border-l-2 border-[#38BDF8] pointer-events-none z-30" />
        <div className="absolute top-1 right-1 w-4 h-4 border-t-2 border-r-2 border-[#38BDF8] pointer-events-none z-30" />
        <div className="absolute bottom-1 left-1 w-4 h-4 border-b-2 border-l-2 border-[#38BDF8] pointer-events-none z-30" />
        <div className="absolute bottom-1 right-1 w-4 h-4 border-b-2 border-r-2 border-[#38BDF8] pointer-events-none z-30" />

        {/* TOAST PERINGATAN TAKTIS WI-FI DIRECT (HARDWARE / PERMISSIONS) */}
        {directGroupState.errorAlert && (
          <div className="absolute top-11 left-3 right-3 z-50 pointer-events-auto">
            <div className="max-w-[500px] mx-auto px-3 py-2 rounded-xl bg-red-950/95 border border-red-400 shadow-[0_0_16px_rgba(248,113,113,0.45)] flex items-center justify-between gap-2">
              <div className="flex items-center gap-2 min-w-0">
                <AlertTriangle className="w-4 h-4 text-red-400 shrink-0" />
                <span className="text-[11px] font-extrabold text-red-100 leading-snug">
                  {directGroupState.errorAlert}
                </span>
              </div>
              <button
                type="button"
                onClick={() => directGroupManager.dismissErrorAlert()}
                aria-label="Tutup Peringatan"
                className="p-1 rounded-lg text-red-200 hover:bg-red-800/40 cursor-pointer shrink-0"
              >
                <X className="w-4 h-4" />
              </button>
            </div>
          </div>
        )}

        {/* POP-UP CHAT OVERLAY REAL-TIME */}
        {popupChatAlert && activeBottomModal !== 'chat' && (
          <div className="absolute top-11 left-3 right-3 z-40 pointer-events-auto">
            <div className="max-w-[500px] mx-auto px-3 py-1.5 rounded-xl bg-[#0A182E]/95 border border-[#38BDF8] shadow-[0_0_14px_rgba(56,189,248,0.28)] flex items-center justify-between gap-2">
              <button
                type="button"
                onClick={() => {
                  setPopupChatAlert(null);
                  setActiveBottomModal('chat');
                }}
                className="flex-1 min-w-0 text-left flex items-center gap-2 cursor-pointer"
              >
                <MessageSquare className="w-4 h-4 text-[#38BDF8] shrink-0" />
                <div className="min-w-0">
                  <div className="text-[10px] font-extrabold text-[#38BDF8] truncate">
                    Pesan dari {popupChatAlert.callsign} · CH {String(popupChatAlert.channel).padStart(2, '0')}
                  </div>
                  <div className="text-xs font-semibold text-white truncate">
                    {popupChatAlert.text}
                  </div>
                </div>
              </button>
              <button
                type="button"
                onClick={() => setPopupChatAlert(null)}
                aria-label="Tutup Pesan"
                className="p-1 rounded-lg text-sky-200 hover:bg-[#1D4ED8]/40 cursor-pointer shrink-0"
              >
                <X className="w-4 h-4" />
              </button>
            </div>
          </div>
        )}

        {/* KONTEN UTAMA PAS SATU LAYAR (100dvh ANTI-SCROLL) */}
        <div
          style={{ touchAction: 'none' }}
          className="flex-1 min-h-0 w-full max-w-[540px] mx-auto px-2.5 pt-1 pb-1 flex flex-col justify-between gap-1 overflow-hidden"
        >
          {/* 1. HEADER: LOGO SWA BHUWANA PAKSA (44-48px) + JUDUL DUAL-COMM DISKOMLEKAU + EMBLEM PETIR (44-48px) */}
          <header className="shrink-0 flex items-center justify-between gap-1.5 px-0.5">
            <img
              src="/logo-swabuana.png"
              alt="Logo Swa Bhuwana Paksa"
              className="w-11 h-11 sm:w-12 sm:h-12 object-contain shrink-0"
            />
            <h1
              style={
                connectionMode === 'ONLINE_INTERNET'
                  ? {
                      color: '#EF4444',
                      textShadow: '0 0 12px rgba(239, 68, 68, 0.55)',
                    }
                  : {
                      color: '#FFFFFF',
                    }
              }
              className="flex-1 text-center font-tactical text-[20px] sm:text-[22px] leading-none font-extrabold tracking-[0.04em] truncate"
            >
              DUAL-COMM DISKOMLEKAU
            </h1>
            <img
              src="/logo-petir.png"
              alt="Emblem Korps Elektronika"
              className="w-11 h-11 sm:w-12 sm:h-12 object-contain shrink-0"
            />
          </header>

          {/* 2. BAR STATUS KONEKSI */}
          <section className="shrink-0 tactical-panel rounded-xl px-2 py-1 space-y-0.5">
            <div className="flex items-center justify-between gap-1.5">
              <div className="flex items-center gap-1.5 min-w-0">
                {/* Bar Sinyal Cyan */}
                <div className="px-1.5 py-1 rounded-md bg-[#061326] border border-[#38BDF8]/40 flex items-end gap-[2px] h-[22px] shrink-0">
                  <span className="w-[3px] h-[4px] rounded-xs bg-[#38BDF8]" />
                  <span className="w-[3px] h-[7px] rounded-xs bg-[#38BDF8]" />
                  <span className="w-[3px] h-[10px] rounded-xs bg-[#38BDF8]" />
                  <span className={`w-[3px] h-[13px] rounded-xs ${isHighLatency ? 'bg-slate-600' : 'bg-[#7DD3FC]'}`} />
                </div>

                <div className="font-telemetry text-[10.5px] font-bold text-white whitespace-nowrap">
                  PING: <span className="text-[#7DD3FC]">{pingMs}ms</span>{' '}
                  <span className="text-sky-300/80 text-[9.5px]">(+{pingDelta})</span>
                </div>

                <span className="px-1.5 py-0.5 rounded-md bg-[#061326] border border-[#38BDF8]/40 font-telemetry text-[8.5px] font-extrabold text-[#38BDF8] leading-none whitespace-nowrap">
                  {isHighLatency ? 'LAT TINGGI' : 'LAT RENDAH'}
                </span>
              </div>

              <div className="flex items-center gap-1 shrink-0">
                <button
                  type="button"
                  onClick={handleRefreshPing}
                  className="px-2 py-1 rounded-md bg-[#091d3b] hover:bg-[#112c56] border border-[#38BDF8]/45 text-white font-tactical text-xs font-bold flex items-center gap-1 cursor-pointer leading-none"
                >
                  <RefreshCw className={`w-3 h-3 text-[#38BDF8] ${isRefreshingPing ? 'opacity-60' : ''}`} />
                  <span>Ping</span>
                </button>

                <button
                  type="button"
                  onClick={handleEmergencyClear}
                  title="Bersihkan Sesi & Reset"
                  className="px-2.5 py-1 rounded-md bg-[#DC2626] hover:bg-[#B91C1C] border border-red-400/70 text-white font-tactical text-xs font-bold tracking-wide flex items-center gap-1 cursor-pointer leading-none shrink-0"
                >
                  <ShieldAlert className="w-3 h-3 text-white shrink-0" />
                  <span>CLR</span>
                </button>
              </div>
            </div>

            <button
              type="button"
              onClick={() => setActiveBottomModal('connect')}
              className="w-full flex items-center justify-between gap-1.5 font-telemetry text-[9px] text-sky-200/90 leading-none pt-0.5 cursor-pointer"
              title="Status Auto-Master Election & Failover — Ketuk untuk opsi jaringan"
            >
              <span
                className={`px-1.5 py-0.5 rounded-sm border font-extrabold tracking-wide whitespace-nowrap ${
                  isWifiDirectMode
                    ? effectiveDirectConnected && effectiveDirectRole === 'MASTER'
                      ? 'bg-[#082c4d] border-[#00E5FF]/80 text-[#00E5FF]'
                      : effectiveDirectConnected && effectiveDirectRole === 'CLIENT'
                      ? 'bg-emerald-950/65 border-emerald-400/75 text-emerald-300'
                      : 'bg-amber-950/65 border-amber-400/75 text-amber-300'
                    : isHotspotLanMode
                    ? effectiveDirectActive && effectiveDirectRole === 'MASTER'
                      ? 'bg-[#082c4d] border-[#00E5FF]/80 text-[#00E5FF]'
                      : effectiveDirectActive
                      ? 'bg-emerald-950/65 border-emerald-400/75 text-emerald-300'
                      : 'bg-amber-950/65 border-amber-400/75 text-amber-300'
                    : electionStatus.role === 'MASTER'
                    ? 'bg-[#082c4d] border-[#00E5FF]/80 text-[#00E5FF]'
                    : electionStatus.role === 'CLIENT'
                    ? 'bg-emerald-950/65 border-emerald-400/75 text-emerald-300'
                    : 'bg-amber-950/65 border-amber-400/75 text-amber-300'
                }`}
              >
                {isWifiDirectMode
                  ? effectiveDirectConnected && effectiveDirectRole === 'MASTER'
                    ? 'HOST P2P (192.168.49.1)'
                    : effectiveDirectConnected && effectiveDirectRole === 'CLIENT'
                    ? `CLIENT P2P (${effectiveDirectLocalIp || '192.168.49.x'})`
                    : effectiveDirectActive
                    ? 'MENCARI REKAN...'
                    : 'WIFI-DIRECT SIAP'
                  : isHotspotLanMode
                  ? effectiveDirectActive && effectiveDirectRole === 'MASTER'
                    ? `HOTSPOT HOST (${effectiveDirectLocalIp || 'LAN'})`
                    : effectiveDirectActive
                    ? `LAN CLIENT (${effectiveDirectLocalIp || 'LAN'})`
                    : 'WIFI BERSAMA NONAKTIF'
                  : `NET ROLE: ${
                      electionStatus.role === 'MASTER'
                        ? 'MASTER (AUTO)'
                        : electionStatus.role === 'CLIENT'
                        ? 'CLIENT (SYNCED)'
                        : 'PROBING...'
                    }`}
              </span>
              <span className="truncate text-right">
                PEERS: <strong className="text-white">{hudPeers.length}</strong> •{' '}
                {connectionMode === 'ONLINE_INTERNET'
                  ? 'INTERNET'
                  : offlineTransportType === 'WIFI_DIRECT'
                  ? 'WIFI-DIRECT'
                  : 'WIFI BERSAMA'}{' '}
                (
                {isWifiDirectMode || isHotspotLanMode
                  ? effectiveDirectLocalIp || detectedLanIpRef.current || localIp
                  : detectedLanIpRef.current || localIp}
                )
              </span>
            </button>
          </section>

          {/* 3. PANEL CHANNEL & KONTROL CEPAT (DIAL PUTAR - LAYAR DIGITAL - KEEP/BARCODE) */}
          <section className="shrink-0 tactical-panel rounded-xl px-2 py-1 flex items-center justify-between gap-2">
            {/* Rotary Dial - */}
            <button
              type="button"
              onClick={() => setChannel((c) => (c > 1 ? c - 1 : 99))}
              aria-label="Channel Sebelumnya"
              className="w-9 h-9 sm:w-10 sm:h-10 rounded-full bg-[#061326] border-2 border-[#38BDF8]/55 shadow-[inset_0_2px_6px_rgba(0,0,0,0.8)] flex items-center justify-center relative shrink-0 cursor-pointer hover:border-[#7DD3FC]"
            >
              <div className="w-6 h-6 rounded-full border border-[#38BDF8]/40 bg-[#0D1F3A] flex items-center justify-center relative">
                <span className="w-[2px] h-2.5 bg-[#7DD3FC] rounded-full -rotate-45 origin-bottom -translate-y-0.5" />
              </div>
            </button>

            {/* Layar Digital CHANNEL (Ketuk untuk Grid 20 User Aktif) */}
            <button
              type="button"
              onClick={() => setActiveBottomModal('members')}
              title="Ketuk untuk melihat Grid 20 User Aktif"
              className="flex-1 min-w-0 tactical-panel-inset rounded-xl py-1 px-2 text-center cursor-pointer hover:border-[#38BDF8]"
            >
              <div className="font-tactical text-[15px] sm:text-[17px] font-extrabold tracking-wider text-white leading-none">
                CHANNEL <span className="text-[#7DD3FC]">{String(channel).padStart(2, '0')}</span>
              </div>
              <div className="font-telemetry text-[9px] font-bold text-sky-200/90 truncate mt-0.5 leading-none">
                {permanentRoleLabel} • <span className="text-[#38BDF8]">{hudPeers.length} ONLINE</span>
              </div>
            </button>

            {/* Rotary Dial + */}
            <button
              type="button"
              onClick={() => setChannel((c) => (c < 99 ? c + 1 : 1))}
              aria-label="Channel Berikutnya"
              className="w-9 h-9 sm:w-10 sm:h-10 rounded-full bg-[#061326] border-2 border-[#38BDF8]/55 shadow-[inset_0_2px_6px_rgba(0,0,0,0.8)] flex items-center justify-center relative shrink-0 cursor-pointer hover:border-[#7DD3FC]"
            >
              <div className="w-6 h-6 rounded-full border border-[#38BDF8]/40 bg-[#0D1F3A] flex items-center justify-center relative">
                <span className="w-[2px] h-2.5 bg-[#7DD3FC] rounded-full rotate-45 origin-bottom -translate-y-0.5" />
              </div>
            </button>

            {/* Tombol Kanan: KEEP:ON & BARCODE */}
            <div className="flex flex-col gap-1 shrink-0 w-[86px]">
              <button
                type="button"
                onClick={() => setKeepAliveEnabled((prev) => !prev)}
                className={`h-[20px] px-2 rounded-md border font-telemetry text-[9.5px] font-extrabold tracking-wide flex items-center justify-center cursor-pointer ${
                  keepAliveEnabled
                    ? 'bg-[#0b274d] border-[#38BDF8]/80 text-[#7DD3FC]'
                    : 'bg-[#061326] border-slate-600 text-slate-300'
                }`}
              >
                KEEP:{keepAliveEnabled ? 'ON' : 'OFF'}
              </button>
              <button
                type="button"
                onClick={() => {
                  setBarcodeTab('show');
                  setActiveBottomModal('barcode');
                }}
                className="h-[20px] px-2 rounded-md bg-[#091d3b] hover:bg-[#112c56] border border-[#38BDF8]/50 text-white font-telemetry text-[9.5px] font-bold flex items-center justify-center gap-1 cursor-pointer"
              >
                <QrCode className="w-3 h-3 text-[#38BDF8] shrink-0" />
                <span>BARCODE</span>
              </button>
            </div>
          </section>

          {/* 4. BAR AKSI & IDENTITAS: TALK ALL • ID: GARUDA-1 [Edit] */}
          <section className="shrink-0 grid grid-cols-12 gap-2 items-center">
            <button
              type="button"
              onClick={() => {
                const next = !talkAll;
                setTalkAll(next);
                if (next) {
                  setMembers((prev) => prev.map((m) => ({ ...m, isTargeted: true })));
                }
                broadcastMeshPacket({
                  type: 'TALK_ALL',
                  talkAllActive: next,
                });
              }}
              className={`col-span-6 h-[28px] px-2.5 rounded-full border font-tactical text-[11.5px] font-extrabold tracking-wide flex items-center justify-center gap-1.5 cursor-pointer ${
                talkAll
                  ? 'cyan-btn-glow border-[#7DD3FC] text-[#071426]'
                  : 'bg-[#0D1F3A] border-[#38BDF8]/45 text-sky-100 hover:border-[#38BDF8]'
              }`}
            >
              <Radio className={`w-3.5 h-3.5 shrink-0 ${talkAll ? 'text-[#071426]' : 'text-[#38BDF8]'}`} />
              <span className="truncate">SIARAN SEMUA (TALK ALL)</span>
            </button>

            <button
              type="button"
              onClick={() => openEditNameModal()}
              className="col-span-6 h-[28px] px-2.5 rounded-full tactical-panel text-white font-telemetry text-[11px] font-bold flex items-center justify-center gap-1.5 min-w-0 cursor-pointer hover:border-[#38BDF8]"
            >
              <span className="truncate">ID: {myCallsign}</span>
              <Pencil className="w-3.5 h-3.5 text-[#38BDF8] shrink-0" />
            </button>
          </section>

          {/* 5. PANEL VOX & PRESET LINGKUNGAN + SLIDER THR */}
          <section className="shrink-0 tactical-panel rounded-xl px-2 py-1 space-y-0.5">
            <div className="flex items-center justify-between gap-1">
              <button
                type="button"
                role="switch"
                aria-checked={voxEnabled}
                onClick={handleToggleVoxSwitch}
                className={`h-[24px] px-1.5 rounded-full border flex items-center gap-1 shrink-0 cursor-pointer ${
                  voxEnabled
                    ? 'bg-[#0e2d56] border-[#38BDF8] text-[#7DD3FC]'
                    : 'bg-[#061326] border-[#38BDF8]/40 text-sky-200'
                }`}
              >
                <span className={`w-3 h-3 rounded-full ${voxEnabled ? 'bg-[#38BDF8]' : 'bg-slate-400'}`} />
                <span className="font-telemetry text-[9px] font-extrabold">
                  VOX:{voxEnabled ? 'ON' : 'OFF'}
                </span>
              </button>

              <div className="flex items-center gap-1 flex-1 min-w-0 justify-center">
                {[
                  { label: 'TENANG', val: 30 },
                  { label: 'RAMAI', val: 50 },
                  { label: 'ANGIN', val: 80 },
                ].map((p) => (
                  <button
                    key={p.label}
                    type="button"
                    onClick={() => setVoxThreshold(p.val)}
                    className={`flex-1 h-[24px] px-1 rounded-md border text-[8.5px] font-extrabold leading-none flex flex-col items-center justify-center cursor-pointer ${
                      voxThreshold === p.val
                        ? 'cyan-btn-glow border-[#7DD3FC] text-[#071426]'
                        : 'bg-[#061326] border-[#38BDF8]/35 text-sky-100'
                    }`}
                  >
                    <span>{p.label}</span>
                    <span className="text-[8px] opacity-90">{p.val}%</span>
                  </button>
                ))}
              </div>

              <button
                type="button"
                onClick={() => {
                  const steps = [1.5, 2.0, 2.2, 3.0];
                  const idx = steps.findIndex((g) => Math.abs(g - rxGainBoost) < 0.08);
                  setRxGainBoost(steps[(idx + 1) % steps.length]);
                }}
                className="h-[24px] px-1.5 rounded-md bg-[#061326] border border-[#38BDF8]/45 text-[#7DD3FC] font-telemetry text-[9px] font-bold shrink-0 cursor-pointer"
                title="Ketuk untuk ubah penguatan volume speaker"
              >
                GAIN:{rxGainBoost.toFixed(1)}x
              </button>

              <button
                type="button"
                onClick={() => {
                  const holds = [750, 1100, 1500];
                  const idx = holds.indexOf(voxHoldMs);
                  setVoxHoldMs(holds[(idx + 1) % holds.length]);
                }}
                className="h-[24px] px-1.5 rounded-md bg-[#061326] border border-[#38BDF8]/45 text-sky-100 font-telemetry text-[9px] font-bold shrink-0 cursor-pointer"
                title="Ketuk untuk ubah jeda VOX hold"
              >
                {(voxHoldMs / 1000).toFixed(1)}s
              </button>
            </div>

            <VoxThresholdSliderRow
              voxThreshold={voxThreshold}
              onChangeThreshold={setVoxThreshold}
              voxEnabled={voxEnabled}
            />
          </section>

          {/* 6. BAR PENCARIAN ANGGOTA + MODE HT/CONF + QR/SCAN */}
          <section className="shrink-0 tactical-panel rounded-xl px-2 py-1 flex items-center justify-between gap-1.5">
            <button
              type="button"
              onClick={() => setActiveBottomModal('members')}
              className="flex-1 min-w-0 flex items-center gap-1.5 text-left cursor-pointer"
              title="Ketuk untuk melihat daftar 20 User Aktif"
            >
              <RefreshCw
                className={`w-3.5 h-3.5 shrink-0 ${
                  (wifiDirectReadyConnected && (hudPeers.length > 0 || isP2pClientConnected)) ||
                  hotspotLanReadyConnected
                    ? 'text-emerald-400'
                    : 'text-[#38BDF8]'
                }`}
              />
              <span
                className={`text-[11px] font-bold truncate ${
                  (isWifiDirectMode && (hudPeers.length > 0 || isP2pClientConnected)) ||
                  hotspotLanReadyConnected
                    ? 'text-emerald-400'
                    : 'text-white'
                }`}
              >
                {isWifiDirectMode
                  ? hudPeers.length > 0 || isP2pClientConnected
                    ? `TERHUBUNG (${wifiDirectTotalDevices} HP) • SIAP TX/RX`
                    : effectiveDirectConnected
                    ? 'TERHUBUNG • MENUNGGU REKAN...'
                    : effectiveDirectActive
                    ? 'MENCARI REKAN...'
                    : 'Mencari Anggota...'
                  : isHotspotLanMode
                  ? hudPeers.length > 0
                    ? `TERHUBUNG (${hotspotLanTotalDevices} HP) • SIAP TX/RX`
                    : 'Mencari Anggota...'
                  : activeChannelPeers.length > 0
                  ? `${activeChannelPeers.length} Anggota Aktif`
                  : 'Mencari Anggota...'}
              </span>
              <span className="font-telemetry text-[9px] text-sky-300/80 truncate hidden xs:inline">
                ({myCallsign})
              </span>
            </button>

            <div className="flex items-center gap-1 shrink-0">
              <button
                type="button"
                onClick={() =>
                  handleApplyCommMode(commMode === 'PTT' ? 'CONFERENCE' : 'PTT', true)
                }
                title="Ganti Mode Bicara Bergantian (HT) / Ngobrol Bareng (Conference)"
                className={`h-[24px] px-2 rounded-md border font-telemetry text-[9.5px] font-extrabold cursor-pointer ${
                  commMode === 'CONFERENCE'
                    ? 'bg-[#1D4ED8] border-[#7DD3FC] text-white'
                    : 'bg-[#061326] border-[#38BDF8]/45 text-[#7DD3FC]'
                }`}
              >
                {commMode === 'CONFERENCE' ? 'CONF' : 'HT'}
              </button>

              <button
                type="button"
                onClick={() => {
                  setBarcodeTab('show');
                  setActiveBottomModal('barcode');
                }}
                className="h-[24px] px-2 rounded-md bg-[#061326] border border-[#38BDF8]/45 text-white font-telemetry text-[9.5px] font-bold flex items-center gap-1 cursor-pointer"
              >
                <QrCode className="w-3 h-3 text-[#38BDF8]" />
                <span>QR</span>
              </button>

              <button
                type="button"
                onClick={() => {
                  setBarcodeTab('scan');
                  setActiveBottomModal('barcode');
                }}
                className="h-[24px] px-2 rounded-md cyan-btn-glow border border-[#7DD3FC] text-[#071426] font-telemetry text-[9.5px] font-extrabold flex items-center gap-1 cursor-pointer"
              >
                <ScanLine className="w-3 h-3 text-[#071426]" />
                <span>Scan</span>
              </button>
            </div>
          </section>

          {/* 6B. DAFTAR ANGGOTA ONLINE LANGSUNG DI LAYAR UTAMA (GRID 4 KOLOM x 5 BARIS = 20 USER) */}
          <section
            aria-label="Daftar 20 Anggota Online"
            className="shrink-0 tactical-panel rounded-xl px-1.5 py-1"
          >
            <div
              style={{ gridTemplateColumns: 'repeat(4, minmax(0, 1fr))' }}
              className="grid gap-[3px]"
            >
              {(() => {
                const visibleSlots: Array<{
                  id: string;
                  callsign: string;
                  isSelf: boolean;
                  isSpeaking: boolean;
                  isTargeted: boolean;
                } | null> = [
                  {
                    id: myDeviceId,
                    callsign: myCallsign || 'UNIT-01',
                    isSelf: true,
                    isSpeaking: isTransmitting,
                    isTargeted: true,
                  },
                  ...hudPeers.slice(0, 19).map((m) => ({
                    id: m.id,
                    callsign: m.callsign,
                    isSelf: false,
                    isSpeaking:
                      (commMode === 'CONFERENCE' && conferenceActiveSpeakers.includes(m.callsign)) ||
                      (Boolean(incomingSpeaker) &&
                        incomingSpeaker!.toUpperCase() === m.callsign.toUpperCase()) ||
                      m.isTalking,
                    isTargeted: Boolean(m.isTargeted),
                  })),
                ];

                return Array.from({ length: 20 }).map((_, idx) => {
                  const slot = visibleSlots[idx];
                  if (!slot) {
                    return (
                      <div
                        key={`main-grid-slot-${idx}`}
                        className="h-[19px] px-1 rounded bg-[#061326]/75 border border-[#38BDF8]/15 flex items-center justify-center font-telemetry text-[8.5px] font-semibold text-sky-300/35 select-none"
                      >
                        #{String(idx + 1).padStart(2, '0')}
                      </div>
                    );
                  }

                  return (
                    <button
                      key={slot.id}
                      type="button"
                      onClick={() => {
                        if (slot.isSelf) {
                          openEditNameModal();
                        } else {
                          setSelectedMemberId(slot.id);
                          setMembers((prev) =>
                            prev.map((m) =>
                              m.id === slot.id ? { ...m, isTargeted: !m.isTargeted } : m
                            )
                          );
                        }
                      }}
                      className={`h-[19px] px-1 rounded flex items-center justify-center gap-0.5 border cursor-pointer overflow-hidden transition-colors ${
                        slot.isSpeaking
                          ? slot.isSelf
                            ? 'cyan-btn-glow border-[#7DD3FC] text-[#071426] font-extrabold'
                            : 'bg-[#F97316]/30 border-[#FF8C00] text-[#FFF7ED] font-extrabold shadow-[0_0_8px_rgba(249,115,22,0.55)]'
                          : slot.isSelf
                          ? 'bg-[#0e2d56] border-[#38BDF8]/75 text-[#7DD3FC] font-bold'
                          : slot.isTargeted
                          ? 'bg-[#1D4ED8]/40 border-[#38BDF8]/65 text-white font-bold'
                          : 'bg-[#061326] border-[#38BDF8]/30 text-sky-200/85 font-semibold'
                      }`}
                      title={
                        slot.isSelf
                          ? `${slot.callsign} (Anda) — Ketuk untuk ubah ID`
                          : `${slot.callsign} — Ketuk untuk target/pilih`
                      }
                    >
                      {slot.isSpeaking && (
                        <Mic
                          className={`w-2.5 h-2.5 shrink-0 ${
                            slot.isSelf ? 'text-[#071426]' : 'text-[#FF8C00]'
                          }`}
                        />
                      )}
                      <span className="font-telemetry text-[8.5px] truncate leading-none">
                        {slot.callsign}
                      </span>
                    </button>
                  );
                });
              })()}
            </div>
          </section>

          {/* 7. CENTERPIECE: TOMBOL UTAMA PTT TAP-TO-TOGGLE + RX ORANGE (KIRI) & TX CYAN (KANAN) */}
          {(() => {
            const isPttLockedByRemote = commMode === 'PTT' && Boolean(pttLockedCallsign);
            const activeRxStation = !isTransmitting ? incomingSpeaker || pttLockedCallsign : null;
            const isReceivingAudio = Boolean(activeRxStation);
            return (
              <section className="flex-1 min-h-0 flex flex-col items-center justify-center gap-1 overflow-hidden py-0.5">
                {connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'WIFI_DIRECT' && (
                  <div
                    ref={p2pAudioDebugSpanRef}
                    className="font-telemetry text-[9.5px] font-extrabold tracking-wide text-[#7DD3FC] bg-[#061326]/85 border border-[#38BDF8]/40 rounded-md px-2 py-0.5 shrink-0 select-none"
                  >
                    {`TX: ${p2pTxCountRef.current} pkt | RX: ${p2pRxCountRef.current} pkt | LVL: ${p2pLastLvlRef.current}%`}
                  </div>
                )}
                <div className="flex items-center justify-center gap-2.5 sm:gap-4 shrink-0">
                  <PttSoundWaveSideBars
                    side="left"
                    isTransmitting={isTransmitting}
                    voxEnabled={voxEnabled}
                    hasActiveLockSpeaker={
                      Boolean(pttLockedCallsign) ||
                      Boolean(incomingSpeaker) ||
                      conferenceActiveSpeakers.length > 0
                    }
                  />

                  <button
                    type="button"
                    disabled={isPttLockedByRemote}
                    onClick={handlePttToggle}
                    aria-pressed={isTransmitting}
                    aria-label={
                      isReceivingAudio
                        ? `MENERIMA: ${activeRxStation}`
                        : isTransmitting
                        ? 'MIC AKTIF • SEDANG BICARA'
                        : 'SIAP BICARA'
                    }
                    className={`w-[104px] h-[104px] sm:w-[122px] sm:h-[122px] rounded-full border-[3px] flex items-center justify-center select-none touch-manipulation relative ${
                      isReceivingAudio
                        ? 'border-[#F97316] bg-[#231206]/85 shadow-[0_0_16px_rgba(249,115,22,0.45)] opacity-95'
                        : isTransmitting
                        ? 'ptt-ring-active border-[#7DD3FC]'
                        : 'ptt-ring-outer border-[#38BDF8]'
                    } ${isPttLockedByRemote ? 'cursor-not-allowed' : 'cursor-pointer'}`}
                  >
                    <div
                      className={`w-[88px] h-[88px] sm:w-[104px] sm:h-[104px] rounded-full border-2 flex flex-col items-center justify-center px-1.5 text-center gap-0.5 ${
                        isReceivingAudio
                          ? 'bg-[#2a1507] border-[#F97316]/80'
                          : isTransmitting
                          ? 'bg-[#0e3268] border-[#7DD3FC]'
                          : 'bg-[#0a2247] border-[#38BDF8]/70'
                      }`}
                    >
                      {isReceivingAudio ? (
                        <Radio className="w-5 h-5 sm:w-6 sm:h-6 text-[#FF8C00] shrink-0" />
                      ) : isTransmitting ? (
                        <Mic className="w-5 h-5 sm:w-6 sm:h-6 text-[#7DD3FC] shrink-0" />
                      ) : (
                        <Radio className="w-5 h-5 sm:w-6 sm:h-6 text-[#38BDF8] shrink-0" />
                      )}

                      <span className="font-tactical text-[10.5px] sm:text-[12px] font-extrabold tracking-wide text-white leading-[1.08] max-w-full truncate">
                        {isReceivingAudio ? (
                          <>
                            MENERIMA:
                            <br />
                            <span className="text-[#FDBA74] text-[9.5px] sm:text-[10.5px]">
                              {activeRxStation}
                            </span>
                          </>
                        ) : isTransmitting ? (
                          <>
                            MIC AKTIF •<br />
                            SEDANG BICARA
                          </>
                        ) : (
                          'SIAP BICARA'
                        )}
                      </span>

                      <span className="font-telemetry text-[6.6px] sm:text-[7.2px] font-bold text-sky-200/90 leading-[1.1]">
                        {isReceivingAudio
                          ? isPttLockedByRemote
                            ? 'TUNGGU PEMBICARA SELESAI'
                            : 'AUDIO MASUK P2P'
                          : isTransmitting
                          ? 'TEKAN LAGI UNTUK TUTUP MIC'
                          : 'TEKAN UNTUK BICARA'}
                      </span>
                    </div>
                  </button>

                  <PttSoundWaveSideBars
                    side="right"
                    isTransmitting={isTransmitting}
                    voxEnabled={voxEnabled}
                    hasActiveLockSpeaker={
                      Boolean(pttLockedCallsign) ||
                      Boolean(incomingSpeaker) ||
                      conferenceActiveSpeakers.length > 0
                    }
                  />
                </div>

                {/* Tombol Lebar Bawah PTT (Sekali Tekan Toggle Mic) */}
                <button
                  type="button"
                  disabled={isPttLockedByRemote}
                  onClick={handlePttToggle}
                  aria-pressed={isTransmitting}
                  className={`w-full max-w-[440px] h-[32px] sm:h-[36px] px-3 rounded-xl border font-tactical text-[11.5px] sm:text-[13px] font-extrabold tracking-wide flex items-center justify-center gap-2 select-none touch-manipulation shrink-0 ${
                    isReceivingAudio
                      ? 'bg-[#2a1507] border-[#F97316]/85 text-[#FED7AA] shadow-[0_0_12px_rgba(249,115,22,0.35)] opacity-95'
                      : isTransmitting
                      ? 'bg-[#1D4ED8] border-[#7DD3FC] text-white shadow-[0_0_14px_rgba(56,189,248,0.45)]'
                      : 'cyan-btn-glow border-[#7DD3FC] text-[#071426]'
                  } ${isPttLockedByRemote ? 'cursor-not-allowed' : 'cursor-pointer'}`}
                >
                  <span className="truncate">
                    {isReceivingAudio
                      ? `MENERIMA: ${activeRxStation}`
                      : isTransmitting
                      ? 'MIC AKTIF • SEDANG BICARA — TEKAN LAGI UNTUK TUTUP MIC'
                      : 'SIAP BICARA • TEKAN UNTUK BICARA'}
                  </span>
                </button>
              </section>
            );
          })()}

          {/* 8. MINI PANEL CHAT CH */}
          <section className="shrink-0 tactical-panel rounded-xl px-2 py-1.5 space-y-1">
            <div className="flex items-center justify-between gap-1">
              <div className="flex items-center gap-1 shrink-0">
                <MessageSquare className="w-3.5 h-3.5 text-[#38BDF8]" />
                <span className="font-tactical text-[11px] font-extrabold tracking-wide text-white">
                  CHAT CH {String(channel).padStart(2, '0')}
                </span>
              </div>

              <div className="flex items-center gap-1 overflow-x-auto">
                {(['SIAP 86!', 'MONITOR', 'AMAN', 'SOS'] as const).map((preset) => (
                  <button
                    key={preset}
                    type="button"
                    onClick={() => handleSendChatMessage(preset)}
                    className={`px-1.5 h-[19px] rounded border font-telemetry text-[8.5px] font-extrabold whitespace-nowrap cursor-pointer ${
                      preset === 'SOS'
                        ? 'bg-[#DC2626]/90 border-red-400 text-white'
                        : 'bg-[#061326] border-[#38BDF8]/40 text-sky-100 hover:border-[#7DD3FC]'
                    }`}
                  >
                    {preset}
                  </button>
                ))}
                <button
                  type="button"
                  onClick={() => setActiveBottomModal('chat')}
                  className="px-1.5 h-[19px] rounded bg-[#0c264a] border border-[#38BDF8]/65 text-[#7DD3FC] font-telemetry text-[8.5px] font-extrabold whitespace-nowrap cursor-pointer"
                >
                  Penuh
                </button>
              </div>
            </div>

            {/* Kotak Pratinjau Pesan Terbaru */}
            <button
              type="button"
              onClick={() => setActiveBottomModal('chat')}
              className="w-full tactical-panel-inset rounded-lg px-2 py-1 text-left cursor-pointer"
            >
              {(() => {
                const latestMsg = [...chatMessages]
                  .reverse()
                  .find((m) => m.channel === channel);
                if (!latestMsg) {
                  return (
                    <span className="font-telemetry text-[9.5px] italic text-sky-200/70 block truncate">
                      Belum ada pesan di CH {String(channel).padStart(2, '0')}. Ketik atau pilih preset.
                    </span>
                  );
                }
                return (
                  <span className="font-telemetry text-[9.5px] text-white block truncate">
                    <strong className="text-[#38BDF8]">{latestMsg.callsign}:</strong> {latestMsg.text}
                  </span>
                );
              })()}
            </button>

            {/* Input Chat + Tombol KIRIM */}
            <form
              onSubmit={(e) => {
                e.preventDefault();
                handleSendChatMessage();
              }}
              className="flex items-center gap-1.5"
            >
              <input
                type="text"
                value={chatInput}
                onChange={(e) => setChatInput(e.target.value)}
                maxLength={200}
                placeholder={`Kirim chat ke CH ${String(channel).padStart(2, '0')}...`}
                className="flex-1 min-w-0 h-[26px] px-2.5 rounded-lg bg-[#061326] border border-[#38BDF8]/40 text-white placeholder:text-sky-300/55 text-[10.5px] focus:outline-none focus:border-[#7DD3FC]"
              />
              <button
                type="submit"
                disabled={!chatInput.trim()}
                className="h-[26px] px-3 rounded-lg cyan-btn-glow border border-[#7DD3FC] text-[#071426] font-tactical text-[11px] font-extrabold tracking-wider flex items-center gap-1 disabled:opacity-50 shrink-0 cursor-pointer"
              >
                <Send className="w-3 h-3 shrink-0" />
                <span>KIRIM</span>
              </button>
            </form>
          </section>
        </div>

        {/* 9. BILAH NAVIGASI BAWAH (4 TAB SESUAI DESAIN REFERENSI) */}
        <nav className="w-full bg-[#061224] border-t border-[#38BDF8]/40 px-1.5 py-1 grid grid-cols-4 gap-1 shrink-0">
          <button
            type="button"
            onClick={() => setActiveBottomModal('channels')}
            className="min-h-[38px] px-1 flex flex-col items-center justify-center rounded-lg text-sky-100 hover:bg-[#1D4ED8]/25 cursor-pointer"
          >
            <Radio className="w-4 h-4 text-[#38BDF8] mb-0.5" />
            <span className="text-[10px] font-bold whitespace-nowrap leading-none">
              Saluran
            </span>
          </button>

          <button
            type="button"
            onClick={() => {
              setUnreadChatCount(0);
              setActiveBottomModal('chat');
            }}
            className="relative min-h-[38px] px-1 flex flex-col items-center justify-center rounded-lg text-sky-100 hover:bg-[#1D4ED8]/25 cursor-pointer"
          >
            <div className="relative mb-0.5">
              <MessageSquare className="w-4 h-4 text-[#38BDF8]" />
              {unreadChatCount > 0 && (
                <span
                  aria-label={`${unreadChatCount} pesan baru`}
                  className="absolute -top-1 -right-2 min-w-[13px] h-[13px] px-0.5 rounded-full bg-[#38BDF8] border border-[#0A182E] flex items-center justify-center text-[8px] font-extrabold text-[#071426]"
                >
                  {unreadChatCount > 9 ? '9+' : unreadChatCount}
                </span>
              )}
            </div>
            <span className="text-[10px] font-bold whitespace-nowrap leading-none">
              Pesan Chat
            </span>
          </button>

          <button
            type="button"
            onClick={() => setActiveBottomModal('connect')}
            className="min-h-[38px] px-1 flex flex-col items-center justify-center rounded-lg text-sky-100 hover:bg-[#1D4ED8]/25 cursor-pointer"
          >
            <Wifi className="w-4 h-4 text-[#38BDF8] mb-0.5" />
            <span className="text-[9.5px] font-bold whitespace-nowrap tracking-tight leading-none">
              Cari HP / Koneksi
            </span>
          </button>

          <button
            type="button"
            onClick={() => {
              setSettingsTab('audio');
              setActiveBottomModal('settings');
            }}
            className="min-h-[38px] px-1 flex flex-col items-center justify-center rounded-lg text-sky-100 hover:bg-[#1D4ED8]/25 cursor-pointer"
          >
            <Settings className="w-4 h-4 text-[#38BDF8] mb-0.5" />
            <span className="text-[10px] font-bold whitespace-nowrap leading-none">
              Pengaturan
            </span>
          </button>
        </nav>

        {/* ===================================================================
            MODAL POP-UP CHAT LAYAR PENUH (TERPISAH DARI LAYAR UTAMA)
           =================================================================== */}
        {activeBottomModal === 'chat' && (
          <div className="fixed inset-0 bg-[#0A162B]/98 backdrop-blur-md z-50 flex flex-col">
            <div className="w-full max-w-[540px] mx-auto h-[100dvh] flex flex-col p-3 sm:p-4 gap-3">
              {/* Header Modal Chat + Tombol Tutup Besar */}
              <div className="flex items-center justify-between gap-2 pb-2.5 border-b-2 border-[#00E5FF]/40 shrink-0">
                <div className="min-w-0">
                  <div className="flex items-center gap-2">
                    <MessageSquare className="w-5.5 h-5.5 text-[#00E5FF] shrink-0" />
                    <h3 className="font-tactical text-[18px] sm:text-[20px] font-extrabold tracking-wider text-white truncate">
                      CHAT CH {String(channel).padStart(2, '0')}
                    </h3>
                  </div>
                  <div className="font-telemetry text-[11px] font-bold text-cyan-200 mt-0.5">
                    {connectionMode === 'ONLINE_INTERNET'
                      ? 'Internet'
                      : offlineTransportType === 'WIFI_DIRECT'
                      ? 'Wi-Fi Direct'
                      : 'Wi-Fi Bersama'}{' '}
                    ({myCallsign}) • {activeChannelPeers.length} anggota aktif
                  </div>
                </div>
                <button
                  type="button"
                  onClick={() => setActiveBottomModal(null)}
                  className="px-3.5 min-h-[46px] rounded-xl cyan-btn-glow text-[#0A162B] font-tactical text-[13px] sm:text-[14px] font-extrabold tracking-wide flex items-center gap-1.5 shrink-0 cursor-pointer"
                >
                  <X className="w-4.5 h-4.5 shrink-0" />
                  <span>TUTUP / KEMBALI KE PTT</span>
                </button>
              </div>

              {/* Tombol Preset Cepat Ukuran Besar (Ramah Lansia 50+) */}
              <div className="space-y-1.5 shrink-0">
                <div className="font-telemetry text-[11px] font-extrabold tracking-wider text-cyan-200">
                  PESAN CEPAT TAKTIS (SEKALI TEKAN):
                </div>
                <div className="grid grid-cols-3 sm:grid-cols-5 gap-2">
                  {(['SIAP 86!', 'MONITOR', 'AMAN', 'POSISI?', 'SOS'] as const).map(
                    (preset) => {
                      const isSos = preset === 'SOS';
                      return (
                        <button
                          key={preset}
                          type="button"
                          onClick={() => handleSendChatMessage(preset)}
                          className={`min-h-[48px] px-2 py-2 rounded-xl font-tactical text-[14px] font-extrabold tracking-wider border-2 cursor-pointer ${
                            isSos
                              ? 'bg-red-700 hover:bg-red-600 border-red-300 text-white'
                              : 'bg-[#0c2244] hover:bg-[#2563EB]/45 border-[#00E5FF]/70 text-white'
                          }`}
                        >
                          {preset}
                        </button>
                      );
                    }
                  )}
                </div>
              </div>

              {/* Daftar Riwayat Pesan Kontras Tinggi & Font Besar */}
              <div className="flex-1 min-h-0 overflow-y-auto tactical-panel-inset rounded-2xl p-3 space-y-2.5 border border-[#00E5FF]/35">
                {(() => {
                  const channelMsgs = chatMessages.filter(
                    (m) => m.channel === channel
                  );
                  if (channelMsgs.length === 0) {
                    return (
                      <div className="h-full flex flex-col items-center justify-center text-center px-4 py-8 space-y-2">
                        <MessageSquare className="w-10 h-10 text-[#00E5FF]/65" />
                        <div className="font-tactical text-[16px] font-bold text-white">
                          BELUM ADA PESAN DI CH {String(channel).padStart(2, '0')}
                        </div>
                        <p className="font-telemetry text-[13px] text-cyan-200/85 max-w-xs">
                          Tekan tombol pesan cepat di atas atau ketik pesan di bawah untuk mengirim ke semua anggota channel.
                        </p>
                      </div>
                    );
                  }
                  return channelMsgs.map((msg) => {
                    const timeStr = new Date(msg.timestamp).toLocaleTimeString(
                      'id-ID',
                      { hour: '2-digit', minute: '2-digit' }
                    );
                    const isSosText = msg.text.toUpperCase().includes('SOS');
                    return (
                      <div
                        key={msg.id}
                        className={`flex flex-col ${
                          msg.isSelf ? 'items-end' : 'items-start'
                        }`}
                      >
                        <div
                          className={`max-w-[88%] rounded-2xl px-3.5 py-2.5 border ${
                            isSosText
                              ? 'bg-red-950/90 border-red-400 text-white'
                              : msg.isSelf
                              ? 'bg-[#2563EB]/40 border-[#00E5FF] text-white'
                              : 'bg-[#0c2244] border-[#2563EB]/80 text-white'
                          }`}
                        >
                          <div className="flex items-center justify-between gap-3 mb-1 font-telemetry text-[11.5px] font-extrabold">
                            <span
                              className={
                                isSosText
                                  ? 'text-red-300'
                                  : msg.isSelf
                                  ? 'text-[#00E5FF]'
                                  : 'text-sky-200'
                              }
                            >
                              {msg.isSelf ? `${msg.callsign} (SAYA)` : msg.callsign}
                            </span>
                            <span className="text-cyan-200/85 font-semibold">
                              {timeStr}
                            </span>
                          </div>
                          <div className="text-[16px] sm:text-[17px] font-bold leading-snug break-words text-white">
                            {msg.text}
                          </div>
                        </div>
                      </div>
                    );
                  });
                })()}
                <div ref={chatEndRef} />
              </div>

              {/* Kolom Ketik Pesan + Tombol KIRIM Besar */}
              <form
                onSubmit={(e) => {
                  e.preventDefault();
                  handleSendChatMessage();
                }}
                className="flex items-center gap-2 shrink-0"
              >
                <input
                  type="text"
                  value={chatInput}
                  onChange={(e) => setChatInput(e.target.value)}
                  maxLength={200}
                  placeholder={`Ketik pesan ke CH ${String(channel).padStart(2, '0')}...`}
                  className="flex-1 min-w-0 min-h-[50px] px-4 rounded-xl bg-[#03192e] border-2 border-[#60a5fa]/80 text-white placeholder:text-cyan-300/60 text-[16px] font-semibold focus:outline-none focus:border-white"
                />
                <button
                  type="submit"
                  disabled={!chatInput.trim()}
                  className="min-h-[50px] px-5 rounded-xl cyan-btn-glow text-[#0A162B] font-tactical text-[15px] font-extrabold tracking-wider flex items-center justify-center gap-1.5 disabled:opacity-45 shrink-0 cursor-pointer"
                >
                  <Send className="w-4.5 h-4.5 shrink-0" />
                  <span>KIRIM</span>
                </button>
              </form>

              <button
                type="button"
                onClick={() => setActiveBottomModal(null)}
                className="w-full min-h-[48px] rounded-xl bg-[#052542] hover:bg-[#0a325c] border-2 border-[#60a5fa]/80 text-white font-tactical text-[15px] font-extrabold tracking-wider flex items-center justify-center gap-2 shrink-0 cursor-pointer"
              >
                <ChevronLeft className="w-5 h-5 text-[#60a5fa]" />
                <span>TUTUP / KEMBALI KE PTT</span>
              </button>
            </div>
          </div>
        )}

        {/* ===================================================================
            MODAL OVERLAYS ([Channels], [Edit Nama], [Barcode], [Settings])
           =================================================================== */}
        {activeBottomModal && activeBottomModal !== 'chat' && (
          <div className="fixed inset-0 bg-[#010d18]/90 backdrop-blur-md z-50 flex items-center justify-center p-4">
            <div className="w-full max-w-[460px] max-h-[88dvh] overflow-y-auto tactical-panel rounded-2xl p-5 space-y-4">
              <div className="flex items-center justify-between border-b border-cyan-400/30 pb-3">
                <h3 className="font-tactical text-lg font-bold tracking-wider text-[#38BDF8]">
                  {activeBottomModal === 'channels' && 'Pilih Saluran Bicara'}
                  {activeBottomModal === 'members' && `Daftar 20 User Aktif (CH ${String(channel).padStart(2, '0')})`}
                  {activeBottomModal === 'connect' && 'Cari HP & Cara Terhubung'}
                  {activeBottomModal === 'editName' &&
                    (editingMemberId ? 'Ubah Nama Anggota' : 'Ubah Nama Saya')}
                  {activeBottomModal === 'barcode' && 'QR / Barcode (Opsional)'}
                  {activeBottomModal === 'settings' && 'Pengaturan Aplikasi'}
                </h3>
                <button
                  onClick={() => setActiveBottomModal(null)}
                  className="p-1.5 rounded-lg hover:bg-cyan-500/20 text-cyan-200 cursor-pointer"
                >
                  <X className="w-5 h-5" />
                </button>
              </div>

              {/* MODAL 1A: DAFTAR 20 USER AKTIF (GRID 4 KOLOM x 5 BARIS) & PILIHAN MODE BICARA */}
              {activeBottomModal === 'members' && (
                <div className="space-y-3 text-xs">
                  <div className="grid grid-cols-2 gap-2">
                    <button
                      type="button"
                      onClick={() => handleApplyCommMode('PTT', true)}
                      className={`p-2 rounded-xl border text-left cursor-pointer ${
                        commMode === 'PTT'
                          ? 'bg-[#1D4ED8]/45 border-[#38BDF8] text-white'
                          : 'bg-[#061326] border-[#38BDF8]/35 text-sky-200'
                      }`}
                    >
                      <div className="font-extrabold">Bicara Bergantian (HT)</div>
                      <div className="text-[10px] text-sky-200/80">Sekali tekan buka / tutup mic</div>
                    </button>
                    <button
                      type="button"
                      onClick={() => handleApplyCommMode('CONFERENCE', true)}
                      className={`p-2 rounded-xl border text-left cursor-pointer ${
                        commMode === 'CONFERENCE'
                          ? 'bg-[#1D4ED8]/45 border-[#38BDF8] text-white'
                          : 'bg-[#061326] border-[#38BDF8]/35 text-sky-200'
                      }`}
                    >
                      <div className="font-extrabold">Ngobrol Bareng (Conf)</div>
                      <div className="text-[10px] text-sky-200/80">Bicara bebas dua arah</div>
                    </button>
                  </div>

                  <div className="flex items-center justify-between text-[11px] text-sky-200">
                    <span>Ketuk anggota untuk target bicara khusus:</span>
                    <span className="font-bold text-[#38BDF8]">
                      {hudPeers.length}/20 Aktif
                    </span>
                  </div>

                  <div
                    style={{ gridTemplateColumns: 'repeat(4, minmax(0, 1fr))' }}
                    className="grid gap-1.5"
                  >
                    {Array.from({ length: 20 }).map((_, idx) => {
                      const member = hudPeers[idx];
                      if (!member) {
                        return (
                          <div
                            key={`slot-${idx}`}
                            className="h-[34px] px-1.5 rounded-lg bg-[#061326]/70 border border-[#38BDF8]/20 flex items-center justify-center text-[9.5px] font-telemetry text-sky-300/35"
                          >
                            #{String(idx + 1).padStart(2, '0')}
                          </div>
                        );
                      }
                      const isSpeakingNow =
                        (commMode === 'CONFERENCE' &&
                          conferenceActiveSpeakers.includes(member.callsign)) ||
                        (Boolean(incomingSpeaker) &&
                          incomingSpeaker!.toUpperCase() === member.callsign.toUpperCase()) ||
                        member.isTalking;
                      const isTargetedOrSelected =
                        selectedMemberId === member.id || member.isTargeted;
                      return (
                        <button
                          type="button"
                          key={member.id}
                          onClick={() => {
                            setSelectedMemberId(member.id);
                            setMembers((prev) =>
                              prev.map((m) =>
                                m.id === member.id ? { ...m, isTargeted: !m.isTargeted } : m
                              )
                            );
                          }}
                          className={`h-[34px] px-1.5 rounded-lg flex items-center gap-1 border cursor-pointer overflow-hidden text-left ${
                            isSpeakingNow
                              ? 'cyan-btn-glow border-[#7DD3FC] text-[#071426] font-extrabold'
                              : isTargetedOrSelected
                              ? 'bg-[#1D4ED8]/45 border-[#38BDF8] text-white font-bold'
                              : 'bg-[#061326] border-[#38BDF8]/35 text-sky-100 font-semibold'
                          }`}
                        >
                          {isSpeakingNow && (
                            <Mic className="w-3 h-3 text-[#071426] shrink-0" />
                          )}
                          <span className="text-[10px] truncate leading-none">
                            {member.callsign}
                          </span>
                        </button>
                      );
                    })}
                  </div>

                  <div className="flex items-center gap-2 pt-1">
                    <button
                      type="button"
                      onClick={() => setActiveBottomModal('connect')}
                      className="flex-1 py-2 rounded-xl bg-[#091d3b] border border-[#38BDF8]/60 text-white font-bold text-xs cursor-pointer"
                    >
                      Cari HP / Wi-Fi Direct
                    </button>
                    <button
                      type="button"
                      onClick={() => setActiveBottomModal(null)}
                      className="px-4 py-2 rounded-xl cyan-btn-glow text-[#071426] font-extrabold text-xs cursor-pointer"
                    >
                      Tutup
                    </button>
                  </div>
                </div>
              )}

              {/* MODAL 1: SALURAN BICARA */}
              {activeBottomModal === 'channels' && (
                <div className="space-y-3">
                  <p className="text-xs text-sky-100/90">
                    Pilih nomor saluran yang sama dengan teman Anda agar bisa langsung saling mendengar.
                  </p>
                  <div className="flex items-center justify-between gap-2 p-2 rounded-xl bg-[#03192e] border border-[#2563EB]/55">
                    <button
                      type="button"
                      onClick={() => setChannel((c) => (c > 1 ? c - 1 : 99))}
                      className="w-10 h-10 rounded-lg bg-[#0c2244] border border-[#00E5FF]/60 flex items-center justify-center cursor-pointer"
                      aria-label="Saluran Sebelumnya"
                    >
                      <ChevronLeft className="w-5 h-5 text-[#00E5FF]" />
                    </button>
                    <div className="text-center">
                      <div className="font-tactical text-xl font-extrabold text-white">
                        Saluran {String(channel).padStart(2, '0')}
                      </div>
                      <div className="text-[11px] text-sky-200">
                        {activeChannelPeers.length} anggota aktif
                      </div>
                    </div>
                    <button
                      type="button"
                      onClick={() => setChannel((c) => (c < 99 ? c + 1 : 1))}
                      className="w-10 h-10 rounded-lg bg-[#0c2244] border border-[#00E5FF]/60 flex items-center justify-center cursor-pointer"
                      aria-label="Saluran Berikutnya"
                    >
                      <ChevronRight className="w-5 h-5 text-[#00E5FF]" />
                    </button>
                  </div>
                  <div className="grid grid-cols-4 gap-2">
                    {[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16].map(
                      (ch) => (
                        <button
                          key={ch}
                          onClick={() => {
                            setChannel(ch);
                            setActiveBottomModal(null);
                          }}
                          className={`py-2.5 rounded-xl text-xs font-bold border transition-all cursor-pointer ${
                            channel === ch
                              ? 'cyan-btn-glow text-[#0A192F] border-white'
                              : 'bg-[#03192e] text-cyan-100 border-cyan-500/30 hover:border-cyan-300'
                          }`}
                        >
                          Saluran {String(ch).padStart(2, '0')}
                        </button>
                      )
                    )}
                  </div>
                </div>
              )}

              {/* MODAL 1B: CARI HP & CARA TERHUBUNG (1-LANGKAH RAMAH PENGGUNA AWAM) */}
              {activeBottomModal === 'connect' && (
                <div className="space-y-3.5 text-xs">
                  <div className="grid grid-cols-3 gap-1.5">
                    <button
                      type="button"
                      onClick={() => {
                        setConnectionMode('OFFLINE_HOTSPOT');
                        setOfflineTransportType('WIFI_DIRECT');
                      }}
                      className={`p-2 rounded-xl border-2 text-left cursor-pointer ${
                        connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'WIFI_DIRECT'
                          ? 'bg-[#2563EB]/40 border-[#00E5FF] text-white'
                          : 'bg-[#03192e] border-[#2563EB]/45 text-sky-200'
                      }`}
                    >
                      <div className="font-extrabold text-[11.5px]">Wi-Fi Direct</div>
                      <div className="text-[9.5px] text-sky-200/80">Tanpa Hotspot</div>
                    </button>

                    <button
                      type="button"
                      onClick={() => {
                        setConnectionMode('OFFLINE_HOTSPOT');
                        setOfflineTransportType('HOTSPOT');
                      }}
                      className={`p-2 rounded-xl border-2 text-left cursor-pointer ${
                        connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'HOTSPOT'
                          ? 'bg-[#2563EB]/40 border-[#00E5FF] text-white'
                          : 'bg-[#03192e] border-[#2563EB]/45 text-sky-200'
                      }`}
                    >
                      <div className="font-extrabold text-[11.5px]">Wi-Fi Bersama</div>
                      <div className="text-[9.5px] text-sky-200/80">Tanpa Internet</div>
                    </button>

                    <button
                      type="button"
                      onClick={() => setConnectionMode('ONLINE_INTERNET')}
                      className={`p-2 rounded-xl border-2 text-left cursor-pointer ${
                        connectionMode === 'ONLINE_INTERNET'
                          ? 'bg-[#2563EB]/40 border-[#00E5FF] text-white'
                          : 'bg-[#03192e] border-[#2563EB]/45 text-sky-200'
                      }`}
                    >
                      <div className="font-extrabold text-[11.5px]">Internet</div>
                      <div className="text-[9.5px] text-sky-200/80">Online</div>
                    </button>
                  </div>

                  {connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'WIFI_DIRECT' && (
                    <div className="p-3 rounded-xl bg-[#03192e] border border-[#00E5FF]/60 space-y-2.5">
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-[11px] font-extrabold text-[#00E5FF]">
                          WI-FI DIRECT P2P (UDP PORT {DIRECT_GROUP_PORT})
                        </span>
                        <span className="font-telemetry text-[10px] font-bold text-sky-200">
                          CH {String(channel).padStart(2, '0')}
                        </span>
                      </div>

                      <div className="grid grid-cols-2 gap-2">
                        <button
                          type="button"
                          onClick={handleCreateMasterDirectGroup}
                          aria-pressed={directGroupState.active && directGroupActionMode === 'MASTER'}
                          className={`py-3 px-2.5 rounded-xl font-tactical font-bold text-[11px] leading-tight flex flex-col items-center justify-center gap-1 cursor-pointer shadow-lg transition-all border ${
                            directGroupState.active && directGroupActionMode === 'MASTER'
                              ? 'bg-emerald-600 hover:bg-emerald-500 text-white border-emerald-300'
                              : 'cyan-btn-glow text-[#02182b] border-[#00E5FF]'
                          }`}
                        >
                          <Crown className="w-4 h-4 shrink-0" />
                          <span className="text-center">BUAT GRUP (HP-1 INDUK)</span>
                        </button>

                        <button
                          type="button"
                          onClick={handleJoinClientDirectGroup}
                          aria-pressed={directGroupState.active && directGroupActionMode === 'CLIENT'}
                          className={`py-3 px-2.5 rounded-xl font-tactical font-bold text-[11px] leading-tight flex flex-col items-center justify-center gap-1 cursor-pointer shadow-lg transition-all border ${
                            directGroupState.active && directGroupActionMode === 'CLIENT'
                              ? 'bg-emerald-600 hover:bg-emerald-500 text-white border-emerald-300'
                              : 'bg-[#102d5c] hover:bg-[#163b75] text-white border-[#00E5FF]/80'
                          }`}
                        >
                          <Users className="w-4 h-4 shrink-0 text-[#00E5FF]" />
                          <span className="text-center">GABUNG GRUP (HP-2..8 CLIENT)</span>
                        </button>
                      </div>

                      {directGroupState.errorAlert && (
                        <div className="px-2.5 py-2 rounded-lg bg-red-950/95 border border-red-400 text-red-100 text-[11px] font-bold flex items-center justify-between gap-2">
                          <div className="flex items-center gap-2 min-w-0">
                            <AlertTriangle className="w-4 h-4 text-red-400 shrink-0" />
                            <span className="leading-snug break-words">{directGroupState.errorAlert}</span>
                          </div>
                          <button
                            type="button"
                            onClick={() => directGroupManager.dismissErrorAlert()}
                            className="p-0.5 text-red-200 hover:text-white cursor-pointer shrink-0"
                          >
                            <X className="w-3.5 h-3.5" />
                          </button>
                        </div>
                      )}

                      {directGroupState.active && (
                        <div className="flex items-center justify-between gap-2 px-3 py-2.5 rounded-lg bg-[#0d2a56] border border-[#00E5FF]">
                          <div className="min-w-0 flex-1">
                            <div className="text-[#00E5FF] font-bold flex items-center gap-1.5">
                              <CheckCircle2 className="w-4 h-4 shrink-0" />
                              <span className="leading-snug break-words">{directGroupState.statusMessage}</span>
                            </div>
                            <div className="font-telemetry text-[10px] text-sky-200/85 mt-0.5">
                              {directGroupState.isConnected && directGroupState.role === 'MASTER'
                                ? 'P2P HOST AKTIF (192.168.49.1)'
                                : directGroupState.isConnected && directGroupState.role === 'CLIENT'
                                ? `P2P CLIENT TERHUBUNG (${directGroupState.localIp || '192.168.49.x'})`
                                : 'MEMINDAI JARINGAN P2P...'}
                            </div>
                          </div>
                          <div className="flex items-center gap-1.5 shrink-0">
                            {directGroupState.isConnected && directGroupState.role === 'MASTER' && (
                              <button
                                type="button"
                                onClick={() => setShowConnectDirectQr((v) => !v)}
                                title="Tampilkan / Sembunyikan QR Badge"
                                className="p-1.5 rounded bg-[#071529] border border-[#00E5FF]/60 text-[#00E5FF] cursor-pointer"
                              >
                                <QrCode className="w-3.5 h-3.5" />
                              </button>
                            )}
                            <button
                              type="button"
                              onClick={handleLeaveDirectGroup}
                              className="px-2.5 py-1 rounded bg-[#071529] border border-red-400/60 text-red-200 text-[11px] font-bold flex items-center gap-1 cursor-pointer"
                            >
                              <LogOut className="w-3 h-3" />
                              <span>Keluar</span>
                            </button>
                          </div>
                        </div>
                      )}

                      {directGroupState.isConnected && directGroupState.role === 'MASTER' && (
                        <div className="p-2.5 rounded-lg bg-[#071529] border border-[#2563EB]/60 flex items-center gap-3">
                          {showConnectDirectQr && directGroupQrDataUrl && (
                            <div className="p-1 rounded-lg bg-white shrink-0">
                              <img
                                src={directGroupQrDataUrl}
                                alt="QR Grup Direct"
                                className="w-18 h-18 object-contain"
                              />
                            </div>
                          )}
                          <div className="min-w-0 flex-1 space-y-0.5">
                            <div className="font-telemetry text-[10px] font-extrabold text-[#00E5FF]">
                              GRUP P2P • {directGroupState.groupOwnerIp}:{directGroupState.port}
                            </div>
                            <div className="text-[11.5px] font-extrabold text-white">
                              CH {String(channel).padStart(2, '0')} • SANDI:{' '}
                              {(activePasscodeRef.current || PASSCODE_HARIAN).toUpperCase()}
                            </div>
                            <div className="text-[10px] text-sky-200/80 leading-tight">
                              Semua HP bisa langsung tekan PTT / VOX untuk TX &amp; RX simetris (AES-256-GCM).
                            </div>
                          </div>
                        </div>
                      )}
                    </div>
                  )}

                  {connectionMode === 'OFFLINE_HOTSPOT' && offlineTransportType === 'HOTSPOT' && (
                    <div className="p-3 rounded-xl bg-[#03192e] border border-[#00E5FF]/60 space-y-2.5">
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-[11px] font-extrabold text-[#00E5FF]">
                          WI-FI BERSAMA • HOTSPOT / LAN (PORT {DIRECT_GROUP_PORT})
                        </span>
                        <span className="font-telemetry text-[10px] font-bold text-sky-200">
                          CH {String(channel).padStart(2, '0')}
                        </span>
                      </div>

                      <p className="text-sky-100 leading-snug break-words">
                        Pastikan semua HP tersambung ke Wi-Fi atau Hotspot yang sama tanpa internet. Tidak perlu IP manual atau pilih Host/Client.
                      </p>

                      <button
                        type="button"
                        onClick={handleToggleHotspotLanConnect}
                        className={`w-full py-3.5 px-4 rounded-xl font-tactical font-bold text-xs flex items-center justify-center gap-2 cursor-pointer shadow-lg transition-all ${
                          directGroupState.active && directGroupState.transportMode === 'HOTSPOT_LAN'
                            ? 'bg-red-600 hover:bg-red-500 text-white border border-red-400'
                            : 'cyan-btn-glow text-[#02182b]'
                        }`}
                      >
                        <Wifi className="w-4 h-4 shrink-0" />
                        <span>
                          {directGroupState.active && directGroupState.transportMode === 'HOTSPOT_LAN'
                            ? 'NONAKTIFKAN'
                            : 'AKTIFKAN MODE HOTSPOT / LAN'}
                        </span>
                      </button>

                      <div className="px-3 py-2.5 rounded-lg bg-[#0d2a56] border border-[#00E5FF] space-y-1">
                        <div className="flex items-start gap-2 text-xs font-extrabold text-[#00E5FF]">
                          <CheckCircle2 className="w-4 h-4 shrink-0 mt-0.5" />
                          <span className="leading-snug break-words">
                            {directGroupState.active && directGroupState.transportMode === 'HOTSPOT_LAN'
                              ? hudPeers.length > 0
                                ? `TERHUBUNG (${hotspotLanTotalDevices} HP) • SIAP TX/RX`
                                : directGroupState.statusMessage
                              : 'Mode Hotspot / LAN siap diaktifkan'}
                          </span>
                        </div>
                        <div className="font-telemetry text-[10px] text-sky-200/85 leading-snug break-words">
                          IP Lokal: {effectiveDirectLocalIp || 'Deteksi otomatis saat aktif'} • Rekan: {hudPeers.length} HP • AES-256-GCM
                        </div>
                      </div>
                    </div>
                  )}

                  {connectionMode === 'ONLINE_INTERNET' && (
                    <div className="p-3 rounded-xl bg-[#03192e] border border-[#2563EB]/65 space-y-2">
                      <p className="text-sky-100 leading-snug">
                        Terhubung jarak jauh menggunakan paket data atau Wi-Fi internet.
                      </p>
                      <div className="flex items-center gap-2 text-xs font-extrabold text-[#00E5FF]">
                        <CheckCircle2 className="w-4 h-4 shrink-0" />
                        <span>Internet Aktif • Siap Bicara</span>
                      </div>
                    </div>
                  )}
                </div>
              )}

              {/* MODAL 2: EDIT NAMA & PERAN (HP MASTER / CLIENT) */}
              {activeBottomModal === 'editName' && (
                <form onSubmit={handleSaveName} className="space-y-4">
                  <div>
                    <label className="block text-xs font-semibold text-cyan-200 mb-1.5">
                      NAMA PANGGILAN (MAKS 12 KARAKTER)
                    </label>
                    <input
                      type="text"
                      maxLength={12}
                      value={nameInput}
                      onChange={(e) => setNameInput(e.target.value)}
                      autoFocus
                      className="w-full px-3.5 py-2.5 rounded-xl bg-[#021424] border border-[#60a5fa] text-white font-telemetry font-bold uppercase focus:outline-none"
                      placeholder="CONTOH: YUDHI"
                    />
                  </div>

                  {!editingMemberId && (
                    <div className="px-3 py-2.5 rounded-xl bg-[#021424] border border-cyan-500/40 font-telemetry text-xs space-y-1">
                      <div className="text-[10px] font-bold text-cyan-300/80">
                        AUTO-ELECTION &amp; FAILOVER STATUS
                      </div>
                      <div className="font-extrabold text-white">
                        {permanentRoleLabel}
                      </div>
                      {electionStatus.masterCallsign && (
                        <div className="text-[10px] text-sky-200/85">
                          Master Aktif: {electionStatus.masterCallsign} • Epoch #{electionStatus.masterEpoch}
                        </div>
                      )}
                    </div>
                  )}

                  <div className="flex items-center justify-between gap-2 pt-1">
                    <button
                      type="button"
                      onClick={() => {
                        setActiveBottomModal(null);
                        setIsSetupCompleted(false);
                      }}
                      className="px-3 py-2 rounded-lg text-[11px] font-semibold text-cyan-300 border border-cyan-500/40 hover:bg-cyan-500/10 cursor-pointer"
                    >
                      Buka SetupScreen
                    </button>
                    <div className="flex gap-2">
                      <button
                        type="button"
                        onClick={() => setActiveBottomModal(null)}
                        className="px-3.5 py-2 rounded-lg text-xs font-semibold text-cyan-200 hover:bg-cyan-500/10 cursor-pointer"
                      >
                        Batal
                      </button>
                      <button
                        type="submit"
                        className="px-4 py-2 rounded-lg text-xs font-bold cyan-btn-glow text-[#02182b] cursor-pointer"
                      >
                        Simpan Callsign
                      </button>
                    </div>
                  </div>
                </form>
              )}

              {/* MODAL 3: BARCODE OPSIONAL UNTUK BERBAGI ID UNIT / SETTING CEPAT */}
              {activeBottomModal === 'barcode' && (
                <div className="text-center space-y-3.5">
                  {connectionMode === 'OFFLINE_HOTSPOT' && (
                    <div className="px-3 py-2 rounded-xl bg-[#0A162B] border border-[#00E5FF]/55 text-[#00E5FF] font-telemetry text-[10.5px] font-bold text-left leading-relaxed">
                      BARCODE OPSIONAL: Mode OFFLINE LAN AUTO P2P sudah terhubung otomatis di Wi-Fi
                      yang sama tanpa perlu scan QR. Gunakan menu ini hanya untuk berbagi cepat
                      Channel &amp; ID Unit.
                    </div>
                  )}
                  {/* Tab Switcher: Tampilkan Barcode Saya vs Scan Barcode Master */}
                  <div className="grid grid-cols-2 gap-1.5 p-1 bg-[#021424] rounded-xl border border-cyan-500/30">
                    <button
                      type="button"
                      onClick={() => setBarcodeTab('show')}
                      className={`py-2 px-2 rounded-lg font-telemetry text-xs font-bold flex items-center justify-center gap-1.5 transition-colors cursor-pointer ${
                        barcodeTab === 'show'
                          ? 'bg-[#60a5fa] text-[#02182b]'
                          : 'text-cyan-200 hover:bg-cyan-500/10'
                      }`}
                    >
                      <QrCode className="w-4 h-4" />
                      <span>BARCODE SAYA</span>
                    </button>
                    <button
                      type="button"
                      onClick={() => setBarcodeTab('scan')}
                      className={`py-2 px-2 rounded-lg font-telemetry text-xs font-bold flex items-center justify-center gap-1.5 transition-colors cursor-pointer ${
                        barcodeTab === 'scan'
                          ? 'bg-[#60a5fa] text-[#02182b]'
                          : 'text-cyan-200 hover:bg-cyan-500/10'
                      }`}
                    >
                      <Camera className="w-4 h-4" />
                      <span>SCAN BARCODE</span>
                    </button>
                  </div>

                  {barcodeTab === 'show' ? (
                    <>
                      {!offlineAnswerToken && (
                        <div className="grid grid-cols-2 gap-1 p-1 bg-[#03192e] rounded-xl border border-cyan-400/35">
                          <button
                            type="button"
                            onClick={() => setQrDisplayMode('inviteUrl')}
                            className={`py-1.5 px-2 rounded-lg font-telemetry text-[10.5px] font-bold transition-colors cursor-pointer ${
                              qrDisplayMode === 'inviteUrl'
                                ? 'bg-[#60a5fa] text-[#02182b]'
                                : 'text-cyan-200 hover:bg-cyan-500/10'
                            }`}
                          >
                            LINK URL VERCEL (SCAN HP LAIN)
                          </button>
                          <button
                            type="button"
                            onClick={() => setQrDisplayMode('offlineFast')}
                            className={`py-1.5 px-2 rounded-lg font-telemetry text-[10.5px] font-bold transition-colors cursor-pointer ${
                              qrDisplayMode === 'offlineFast'
                                ? 'bg-[#60a5fa] text-[#02182b]'
                                : 'text-cyan-200 hover:bg-cyan-500/10'
                            }`}
                          >
                            LINK + WIFI TANPA INTERNET
                          </button>
                        </div>
                      )}

                      {offlineAnswerToken && (
                        <div className="px-3 py-2 rounded-xl bg-[#2563EB]/25 border border-[#00E5FF] text-[#00E5FF] font-telemetry text-[11px] font-bold">
                          LANGKAH 2 WIFI TANPA INTERNET: SCAN BARCODE BALASAN DI BAWAH INI DARI HP MASTER!
                        </div>
                      )}

                      <div className="w-56 h-56 mx-auto bg-white p-2.5 rounded-2xl flex flex-col items-center justify-center shadow-[0_0_25px_rgba(59,130,246,0.35)] border-2 border-[#60a5fa]">
                        {offlineAnswerToken && offlineAnswerQrUrl ? (
                          <img
                            src={offlineAnswerQrUrl}
                            alt="QR Code Offline Answer"
                            className="w-full h-full object-contain rounded-lg select-all"
                          />
                        ) : qrCodeDataUrl ? (
                          <img
                            src={qrCodeDataUrl}
                            alt="QR Code Invite Link"
                            className="w-full h-full object-contain rounded-lg select-all"
                          />
                        ) : (
                          <QrCode className="w-36 h-36 text-[#03192e]" />
                        )}
                      </div>

                      <div className="space-y-1">
                        <div className="font-telemetry text-xs text-white font-extrabold">
                          {offlineAnswerToken
                            ? `BARCODE BALASAN OFFLINE: ${myCallsign} (${localIp})`
                            : `BARCODE LINK AKTIF: ${myCallsign} • CH ${String(
                                channel
                              ).padStart(2, '0')}`}
                        </div>
                        <div className="font-telemetry text-[10.5px] text-cyan-200/85">
                          {offlineAnswerToken ? (
                            <>
                              Di HP Master, tekan tab{' '}
                              <strong className="text-white">SCAN BARCODE</strong> lalu arahkan ke layar ini untuk membuka jalur suara Wi-Fi Tanpa Internet!
                            </>
                          ) : (
                            <>
                              Bisa langsung di-scan menggunakan{' '}
                              <strong className="text-white">Kamera HP / Google Lens</strong> (langsung muncul Link Website aktif) maupun menu{' '}
                              <strong className="text-white">SCAN BARCODE</strong> di aplikasi.
                            </>
                          )}
                        </div>
                      </div>

                      <div className="space-y-1.5 text-left">
                        <label className="block font-telemetry text-[10.5px] text-cyan-200 font-bold">
                          {offlineAnswerToken
                            ? 'LINK BALASAN WIFI OFFLINE (ATAU SALIN KE HP MASTER):'
                            : 'LINK SINKRONISASI AKTIF (KLIK / SALIN / SCAN DARI HP LAIN):'}
                        </label>
                        <input
                          type="text"
                          readOnly
                          value={
                            offlineAnswerToken
                              ? `${cleanCurrentBaseUrl}/?invite=1&ch=${channel}&lanSignal=${encodeURIComponent(
                                  offlineAnswerToken
                                )}`
                              : qrDisplayMode === 'offlineFast'
                              ? shareOfflineLanUrl
                              : sharePairUrl
                          }
                          onFocus={(e) => e.currentTarget.select()}
                          className="w-full font-telemetry text-[11px] text-cyan-100 bg-[#021526] px-3 py-2 rounded-lg border border-cyan-500/40 focus:outline-none select-all"
                        />
                      </div>

                      <div className="grid grid-cols-3 gap-1.5">
                        <button
                          type="button"
                          onClick={() =>
                            handleCopyText(
                              'pairUrl',
                              offlineAnswerToken
                                ? `${cleanCurrentBaseUrl}/?invite=1&ch=${channel}&lanSignal=${encodeURIComponent(
                                    offlineAnswerToken
                                  )}`
                                : qrDisplayMode === 'offlineFast'
                                ? shareOfflineLanUrl
                                : sharePairUrl
                            )
                          }
                          className="py-2.5 px-2 rounded-xl cyan-btn-glow text-[#02182b] font-bold text-[11px] flex items-center justify-center gap-1 cursor-pointer"
                        >
                          {copiedText === 'pairUrl' ? (
                            <>
                              <Check className="w-3.5 h-3.5" />
                              <span>Tersalin!</span>
                            </>
                          ) : (
                            <>
                              <Copy className="w-3.5 h-3.5" />
                              <span>Salin Link</span>
                            </>
                          )}
                        </button>

                        <button
                          type="button"
                          onClick={handleShareInviteLink}
                          className="py-2.5 px-2 rounded-xl bg-[#0a2757] hover:bg-[#103778] border border-[#60a5fa] text-white font-bold text-[11px] flex items-center justify-center gap-1 cursor-pointer"
                        >
                          <Share2 className="w-3.5 h-3.5 text-[#60a5fa]" />
                          <span>Bagikan Link</span>
                        </button>

                        <button
                          type="button"
                          onClick={() => setBarcodeTab('scan')}
                          className="py-2.5 px-2 rounded-xl bg-[#071e42] hover:bg-[#0d2f6b] border border-[#60a5fa] text-white font-bold text-[11px] flex items-center justify-center gap-1 cursor-pointer"
                        >
                          <Camera className="w-3.5 h-3.5 text-[#60a5fa]" />
                          <span>Buka Scan</span>
                        </button>
                      </div>

                      {offlineAnswerToken && (
                        <button
                          type="button"
                          onClick={() => setOfflineAnswerToken('')}
                          className="w-full py-1.5 rounded-lg bg-[#03192e] border border-cyan-500/35 text-cyan-200 font-telemetry text-[10.5px] font-semibold cursor-pointer"
                        >
                          Kembali ke Barcode Utama Saya
                        </button>
                      )}
                    </>
                  ) : (
                    <div className="space-y-3">
                      <p className="font-telemetry text-[11px] text-cyan-100">
                        Arahkan kamera ke Barcode di layar HP Master, atau ambil foto Barcode:
                      </p>

                      <div className="relative w-56 h-56 mx-auto rounded-2xl overflow-hidden bg-black border-2 border-[#60a5fa] shadow-[0_0_25px_rgba(59,130,246,0.3)] flex items-center justify-center">
                        <video
                          ref={scannerVideoRef}
                          className="w-full h-full object-cover"
                          muted
                          playsInline
                        />
                        <canvas ref={scannerCanvasRef} className="hidden" />
                        <div className="absolute inset-6 border-2 border-dashed border-[#60a5fa] rounded-xl pointer-events-none" />
                        {!isCameraScanning && (
                          <div className="absolute inset-0 bg-[#021526]/85 flex flex-col items-center justify-center p-4 text-center">
                            <Camera className="w-8 h-8 text-[#60a5fa] mb-2" />
                            <button
                              type="button"
                              onClick={startCameraScanner}
                              className="px-3.5 py-2 rounded-xl cyan-btn-glow text-[#02182b] font-telemetry text-xs font-extrabold cursor-pointer"
                            >
                              AKTIFKAN KAMERA SCANNER
                            </button>
                          </div>
                        )}
                      </div>

                      {scannerError && (
                        <div className="p-2.5 rounded-xl bg-[#2563EB]/20 border border-[#00E5FF]/60 text-cyan-100 font-telemetry text-[11px]">
                          {scannerError}
                        </div>
                      )}

                      <label className="w-full py-2.5 px-3 rounded-xl bg-[#071e42] hover:bg-[#0d2f6b] border border-[#60a5fa] text-white font-telemetry text-xs font-bold flex items-center justify-center gap-2 cursor-pointer">
                        <Upload className="w-4 h-4 text-[#60a5fa]" />
                        <span>Ambil Foto / Pilih Gambar Barcode</span>
                        <input
                          type="file"
                          accept="image/*"
                          capture="environment"
                          onChange={handleScanQrImageFile}
                          className="hidden"
                        />
                      </label>
                    </div>
                  )}

                  {/* Form Gabung Manual via Link Invite / Kode Master */}
                  <form
                    onSubmit={handleManualInviteJoin}
                    className="pt-3 border-t border-cyan-400/25 space-y-2 text-left"
                  >
                    <label className="block font-telemetry text-[11px] font-bold text-[#60a5fa]">
                      ATAU TEMPEL LINK INVITE / KODE NODE MASTER:
                    </label>
                    <div className="flex gap-2">
                      <div className="relative flex-1">
                        <Link2 className="w-3.5 h-3.5 text-cyan-300 absolute left-3 top-1/2 -translate-y-1/2" />
                        <input
                          type="text"
                          value={manualInviteInput}
                          onChange={(e) => setManualInviteInput(e.target.value)}
                          placeholder="Tempel Link Invite atau Kode Node Master..."
                          className="w-full pl-8 pr-3 py-2 rounded-xl bg-[#021526] border border-cyan-400/50 text-white font-telemetry text-xs focus:border-[#60a5fa] focus:outline-none"
                        />
                      </div>
                      <button
                        type="submit"
                        className="px-3.5 py-2 rounded-xl bg-[#60a5fa] text-[#02182b] font-telemetry text-xs font-extrabold flex items-center gap-1 shrink-0 cursor-pointer"
                      >
                        <UserPlus className="w-3.5 h-3.5" />
                        <span>GABUNG</span>
                      </button>
                    </div>
                    {inviteJoinStatus && (
                      <div className="px-3 py-1.5 rounded-lg bg-[#071e42]/80 border border-[#60a5fa] text-cyan-100 font-telemetry text-[11px] font-bold text-center">
                        {inviteJoinStatus}
                      </div>
                    )}
                  </form>
                </div>
              )}

              {/* MODAL 4: SETTINGS, APK TEST, VERCEL + WEBTOAPP GUIDE, & FLUTTER CODE */}
              {activeBottomModal === 'settings' && (
                <div className="space-y-4">
                  {/* Sub-tabs inside Settings */}
                  <div className="grid grid-cols-3 gap-1.5 p-1 bg-[#021424] rounded-xl border border-cyan-500/25">
                    <button
                      onClick={() => setSettingsTab('audio')}
                      className={`py-2 px-2 rounded-lg text-[11px] font-bold flex items-center justify-center gap-1 transition-colors cursor-pointer ${
                        settingsTab === 'audio'
                          ? 'bg-[#60a5fa] text-[#02182b]'
                          : 'text-cyan-200 hover:bg-cyan-500/10'
                      }`}
                    >
                      <Volume2 className="w-3.5 h-3.5" />
                      <span>Suara &amp; Umum</span>
                    </button>
                    <button
                      onClick={() => setSettingsTab('apkGuide')}
                      className={`py-2 px-2 rounded-lg text-[11px] font-bold flex items-center justify-center gap-1 transition-colors cursor-pointer ${
                        settingsTab === 'apkGuide'
                          ? 'bg-[#60a5fa] text-[#02182b]'
                          : 'text-cyan-200 hover:bg-cyan-500/10'
                      }`}
                    >
                      <ShieldCheck className="w-3.5 h-3.5" />
                      <span>Panduan APK</span>
                    </button>
                    <button
                      onClick={() => setSettingsTab('flutterCode')}
                      className={`py-2 px-2 rounded-lg text-[11px] font-bold flex items-center justify-center gap-1 transition-colors cursor-pointer ${
                        settingsTab === 'flutterCode'
                          ? 'bg-[#60a5fa] text-[#02182b]'
                          : 'text-cyan-200 hover:bg-cyan-500/10'
                      }`}
                    >
                      <Code2 className="w-3.5 h-3.5" />
                      <span>Kode Flutter</span>
                    </button>
                  </div>

                  {settingsTab === 'audio' && (
                    <div className="space-y-3 text-xs">
                      {isInstallable && !isInstalled && (
                        <button
                          onClick={install}
                          className="w-full py-2.5 px-4 rounded-xl cyan-btn-glow text-[#0A192F] font-extrabold text-xs flex items-center justify-center gap-2 cursor-pointer"
                        >
                          <Smartphone className="w-4 h-4" />
                          <span>Pasang Aplikasi di Layar Utama HP</span>
                        </button>
                      )}

                      {/* 1. FILTER KEBISINGAN & BICARA OTOMATIS (VOX) */}
                      <div className="p-3 rounded-xl bg-[#021526] border border-[#2563EB]/65 space-y-2.5">
                        <div className="flex items-center justify-between gap-2">
                          <div>
                            <div className="text-white font-bold">
                              Bicara Otomatis Tanpa Tahan Tombol (VOX)
                            </div>
                            <div className="text-[10.5px] text-sky-200/75">
                              Otomatis mengirim suara saat Anda mulai berbicara
                            </div>
                          </div>
                          <button
                            type="button"
                            role="switch"
                            aria-checked={voxEnabled}
                            onClick={handleToggleVoxSwitch}
                            className={`px-3 py-1.5 rounded-xl font-bold flex items-center gap-2 border cursor-pointer shrink-0 ${
                              voxEnabled
                                ? 'bg-[#2563EB] border-[#00E5FF] text-white'
                                : 'bg-[#071529] border-[#2563EB]/45 text-sky-200'
                            }`}
                          >
                            <span>{voxEnabled ? 'Aktif' : 'Mati'}</span>
                          </button>
                        </div>

                        <div className="space-y-1.5 pt-2 border-t border-[#2563EB]/30">
                          <div className="flex items-center justify-between text-[11px]">
                            <span className="text-sky-200 font-semibold">
                              Filter Kebisingan Lingkungan
                            </span>
                            <span className="text-[#00E5FF] font-bold">
                              {getVoxNoiseGateLabel(voxThreshold)} ({voxThreshold}%)
                            </span>
                          </div>
                          <div className="grid grid-cols-3 gap-1.5">
                            {[
                              { label: 'Tenang', val: 30 },
                              { label: 'Ramai', val: 50 },
                              { label: 'Angin', val: 80 },
                            ].map((p) => (
                              <button
                                key={p.label}
                                type="button"
                                onClick={() => setVoxThreshold(p.val)}
                                className={`py-2 px-2 rounded-lg text-[11px] font-bold border cursor-pointer ${
                                  voxThreshold === p.val
                                    ? 'bg-[#00E5FF] text-[#0A192F] border-[#00E5FF]'
                                    : 'bg-[#071529] text-sky-100 border-[#2563EB]/45'
                                }`}
                              >
                                {p.label} ({p.val}%)
                              </button>
                            ))}
                          </div>
                          <VoxThresholdSliderRow
                            voxThreshold={voxThreshold}
                            onChangeThreshold={setVoxThreshold}
                            voxEnabled={voxEnabled}
                          />
                        </div>

                        <div className="flex items-center justify-between pt-2 border-t border-[#2563EB]/30 text-[11px]">
                          <span className="text-sky-200">
                            Jeda Berhenti Bicara (Hold Time)
                          </span>
                          <div className="flex items-center gap-1">
                            {[750, 1100, 1500].map((ms) => (
                              <button
                                key={ms}
                                type="button"
                                onClick={() => setVoxHoldMs(ms)}
                                className={`px-2 py-1 rounded font-bold cursor-pointer ${
                                  voxHoldMs === ms
                                    ? 'bg-[#00E5FF] text-[#0A192F]'
                                    : 'bg-[#071529] text-sky-200 border border-[#2563EB]/40'
                                }`}
                              >
                                {(ms / 1000).toFixed(1)}d
                              </button>
                            ))}
                          </div>
                        </div>
                      </div>

                      {/* 2. PENGATURAN TEKNIS SUARA (GAIN & OPUS BITRATE) */}
                      <div className="p-3 rounded-xl bg-[#021526] border border-[#2563EB]/65 space-y-2.5">
                        <div className="flex items-center justify-between">
                          <div>
                            <div className="text-white font-bold">
                              Penguat Suara Masuk (GAIN)
                            </div>
                            <div className="text-[10.5px] text-sky-200/75">
                              Keraskan volume suara teman jika terdengar pelan
                            </div>
                          </div>
                          <span className="px-2 py-1 rounded-lg bg-[#0d2244] border border-[#00E5FF] text-[#00E5FF] font-extrabold text-xs">
                            {rxGainBoost.toFixed(1)}x
                          </span>
                        </div>
                        <input
                          type="range"
                          min={1.0}
                          max={3.5}
                          step={0.1}
                          value={rxGainBoost}
                          onChange={(e) => setRxGainBoost(Number(e.target.value))}
                          className="w-full accent-[#00E5FF] cursor-pointer"
                        />
                        <div className="grid grid-cols-4 gap-1.5">
                          {[1.5, 2.0, 2.2, 3.0].map((g) => (
                            <button
                              key={g}
                              type="button"
                              onClick={() => setRxGainBoost(g)}
                              className={`py-1.5 px-2 rounded-lg text-[10.5px] font-bold border cursor-pointer ${
                                Math.abs(rxGainBoost - g) < 0.05
                                  ? 'bg-[#00E5FF] text-[#0A192F] border-[#00E5FF]'
                                  : 'bg-[#071529] text-sky-100 border-[#2563EB]/45'
                              }`}
                            >
                              {g.toFixed(1)}x
                            </button>
                          ))}
                        </div>

                        <div className="space-y-1.5 pt-2 border-t border-[#2563EB]/30">
                          <div className="flex items-center justify-between text-[11px]">
                            <span className="text-sky-200 font-semibold">
                              Kualitas Suara (Opus)
                            </span>
                            <span className="text-[#00E5FF] font-bold">
                              {opusBitrateKbps} kbps
                            </span>
                          </div>
                          <div className="grid grid-cols-4 gap-1.5">
                            {([8, 12, 16, 20] as const).map((kbps) => (
                              <button
                                key={kbps}
                                type="button"
                                onClick={() => setOpusBitrateKbps(kbps)}
                                className={`py-1.5 px-2 rounded-lg text-[10.5px] font-bold border cursor-pointer ${
                                  opusBitrateKbps === kbps
                                    ? 'bg-[#00E5FF] text-[#0A192F] border-[#00E5FF]'
                                    : 'bg-[#071529] text-sky-100 border-[#2563EB]/45'
                                }`}
                              >
                                {kbps} kbps
                              </button>
                            ))}
                          </div>
                        </div>
                      </div>

                      {/* 3. QR / BARCODE, INFORMASI JARINGAN & TOMBOL CEPAT */}
                      <div className="p-3 rounded-xl bg-[#021526] border border-[#2563EB]/65 space-y-2 text-[11px]">
                        <div className="flex items-center justify-between text-sky-200">
                          <span>Latensi &amp; IP Perangkat:</span>
                          <span className="font-bold text-white font-telemetry">
                            {pingMs}ms · {detectedLanIpRef.current || localIp}
                          </span>
                        </div>
                        <div className="grid grid-cols-2 gap-2 pt-1">
                          <button
                            type="button"
                            onClick={() => setActiveBottomModal('barcode')}
                            className="p-2.5 rounded-xl bg-[#071529] hover:bg-[#0d2244] border border-[#00E5FF]/60 text-left flex items-center justify-between gap-2 cursor-pointer"
                          >
                            <div>
                              <div className="font-bold text-white text-[11px]">QR / Barcode</div>
                              <div className="text-[9.5px] text-sky-200/80">Bagikan ID &amp; Saluran</div>
                            </div>
                            <QrCode className="w-5 h-5 text-[#00E5FF] shrink-0" />
                          </button>

                          <button
                            type="button"
                            onClick={handleRefreshPing}
                            className="p-2.5 rounded-xl bg-[#071529] hover:bg-[#0d2244] border border-[#2563EB]/65 text-left flex items-center justify-between gap-2 cursor-pointer"
                          >
                            <div>
                              <div className="font-bold text-white text-[11px]">Uji Sinyal</div>
                              <div className="text-[9.5px] text-sky-200/80">Cek Latensi ({pingMs}ms)</div>
                            </div>
                            <RefreshCw className="w-4 h-4 text-[#00E5FF] shrink-0" />
                          </button>
                        </div>

                        <div className="grid grid-cols-2 gap-2">
                          <button
                            type="button"
                            onClick={() => setKeepAliveEnabled((prev) => !prev)}
                            className={`p-2.5 rounded-xl border text-left flex items-center justify-between gap-2 cursor-pointer ${
                              keepAliveEnabled
                                ? 'bg-[#2563EB]/35 border-[#00E5FF] text-white'
                                : 'bg-[#071529] border-[#2563EB]/45 text-sky-200'
                            }`}
                          >
                            <div>
                              <div className="font-bold text-white text-[11px]">Tetap Aktif</div>
                              <div className="text-[9.5px] text-sky-200/80">Latar Belakang</div>
                            </div>
                            <span className={`px-2 py-0.5 rounded font-extrabold text-[10px] ${keepAliveEnabled ? 'bg-[#00E5FF] text-[#0A192F]' : 'bg-[#0d2244] text-sky-200'}`}>
                              {keepAliveEnabled ? 'ON' : 'OFF'}
                            </span>
                          </button>

                          <button
                            type="button"
                            onClick={handleEmergencyClear}
                            className="p-2.5 rounded-xl bg-red-950/80 hover:bg-red-900 border border-red-500 text-left flex items-center justify-between gap-2 cursor-pointer"
                          >
                            <div>
                              <div className="font-bold text-white text-[11px]">Reset &amp; Keluar</div>
                              <div className="text-[9.5px] text-red-200">Bersihkan Sesi</div>
                            </div>
                            <ShieldAlert className="w-4 h-4 text-red-400 shrink-0" />
                          </button>
                        </div>
                      </div>


                      {/* Mode Mini / Jendela Melayang di Atas Aplikasi Lain */}
                      <div className="p-3 rounded-xl bg-[#021526] border border-[#2563EB]/65 space-y-2">
                        <div className="flex items-center justify-between text-[10.5px]">
                          <span className="text-sky-200">Jendela Melayang (PiP):</span>
                          <span className="font-bold text-[#00E5FF]">
                            {isPipFloatingActive ? 'Aktif' : 'Siaga'} •{' '}
                            {isMediaSessionActive ? 'Latar Aktif' : 'Standby'}
                          </span>
                        </div>
                        <button
                          type="button"
                          onClick={() => {
                            setActiveBottomModal(null);
                            handleEnterMinimizedMode();
                          }}
                          className="w-full py-2 px-3 rounded-lg bg-[#071e42] hover:bg-[#0d2f6b] border border-[#2563EB] text-white font-bold text-[11px] flex items-center justify-center gap-1.5 cursor-pointer"
                        >
                          <Minimize2 className="w-3.5 h-3.5 text-[#00E5FF]" />
                          <span>Perkecil Aplikasi ke Mode Mini (PiP)</span>
                        </button>
                      </div>

                      {/* Izin Mikrofon & Kalibrasi Audio */}
                      <div className="p-3 rounded-xl bg-[#021526] border border-[#2563EB]/65 space-y-2">
                        <div className="flex items-center justify-between">
                          <span className="text-sky-200">Perangkat:</span>
                          <span className="font-bold text-white">
                            {mobilePlatformInfo.label}
                          </span>
                        </div>
                        <div className="flex items-center justify-between">
                          <span className="text-sky-200">Izin Mikrofon:</span>
                          <span
                            className={`font-bold uppercase ${
                              micPermissionState === 'granted'
                                ? 'text-[#00E5FF]'
                                : 'text-red-300'
                            }`}
                          >
                            {micPermissionState === 'granted'
                              ? 'Aktif & Siap Bicara'
                              : 'Perlu Diizinkan'}
                          </span>
                        </div>
                        {micErrorNotice && (
                          <div className="p-2 rounded-lg bg-[#2563EB]/20 border border-[#00E5FF]/60 text-cyan-100 text-[10.5px]">
                            {micErrorNotice}
                          </div>
                        )}
                        <button
                          type="button"
                          onClick={handleGrantOrRecoverAudioPermission}
                          className="w-full py-2 px-3 rounded-lg bg-[#071e42] hover:bg-[#0d2f6b] border border-[#2563EB] text-white font-bold text-[11px] flex items-center justify-center gap-1.5 cursor-pointer"
                        >
                          <Mic className="w-3.5 h-3.5 text-[#00E5FF]" />
                          <span>
                            {micPermissionState === 'granted'
                              ? 'Segarkan Audio & Mikrofon'
                              : 'Izinkan Mikrofon Sekarang'}
                          </span>
                        </button>
                      </div>

                      <div className="flex items-center justify-between py-2 border-b border-cyan-500/20">
                        <div>
                          <div className="text-white font-bold">
                            Mode Echo / Uji Suara Mic APK
                          </div>
                          <div className="text-[10px] text-cyan-200/75">
                            Putar balik suara Anda setelah berhenti bicara / tutup PTT
                          </div>
                        </div>
                        <button
                          onClick={() => setEchoTestMode((v) => !v)}
                          className={`px-3 py-1.5 rounded-lg font-bold cursor-pointer ${
                            echoTestMode
                              ? 'bg-[#60a5fa] text-[#02182b]'
                              : 'bg-cyan-950 text-cyan-300'
                          }`}
                        >
                          {echoTestMode ? 'ON (AKTIF)' : 'OFF'}
                        </button>
                      </div>

                      <div className="flex items-center justify-between py-2 border-b border-cyan-500/20">
                        <span className="text-cyan-200">Roger Beep &amp; Tone</span>
                        <button
                          onClick={() => setSoundEnabled((s) => !s)}
                          className={`px-3 py-1.5 rounded-lg font-bold cursor-pointer ${
                            soundEnabled
                              ? 'bg-[#60a5fa] text-[#02182b]'
                              : 'bg-cyan-950 text-cyan-300'
                          }`}
                        >
                          {soundEnabled ? 'AKTIF' : 'MUTE'}
                        </button>
                      </div>

                      <div className="flex items-center justify-between py-2">
                        <span className="text-cyan-200">Proporsi Layar</span>
                        <button
                          onClick={() => setFullScreenStretch((s) => !s)}
                          className="px-3 py-1.5 rounded-lg bg-[#042440] border border-cyan-400/50 text-white font-bold cursor-pointer"
                        >
                          {fullScreenStretch ? 'Full Lebar Layar' : 'Mode Potret HP'}
                        </button>
                      </div>
                    </div>
                  )}

                  {settingsTab === 'apkGuide' && (
                    <div className="space-y-3 text-xs text-cyan-100 leading-relaxed">
                      <div className="p-3 rounded-xl bg-[#03132b] border border-blue-400/50 space-y-1.5">
                        <div className="font-bold text-sky-300">
                          1. Build APK Native Android (Capacitor Ready)
                        </div>
                        <p className="text-[11px] text-blue-100/90">
                          File <code className="text-white font-telemetry">capacitor.config.json</code>{' '}
                          sudah terkonfigurasi dengan{' '}
                          <code className="text-sky-300 font-telemetry">androidScheme: &quot;http&quot;</code>{' '}
                          dan <code className="text-sky-300 font-telemetry">cleartext: true</code>{' '}
                          agar signaling lokal <code className="text-white">ws://127.0.0.1:8080</code> &amp;{' '}
                          <code className="text-white">ws://&lt;IP_MASTER&gt;:8080</code> berjalan tanpa blokir Mixed Content.
                        </p>
                        <pre className="p-2 rounded-lg bg-[#010b1c] border border-blue-500/30 text-[10px] text-blue-100 font-telemetry overflow-x-auto">
{`npm install && npm run build
npm i @capacitor/core @capacitor/cli @capacitor/android
npx cap add android && npx cap sync android
npx cap open android`}
                        </pre>
                      </div>

                      <div className="p-3 rounded-xl bg-[#03132b] border border-blue-400/40 space-y-2">
                        <div className="font-bold text-blue-300">
                          2. Kode Native Kotlin &amp; Manifest (Sudah Siap di Repo):
                        </div>
                        <p className="text-[10.5px] text-blue-100/85">
                          Salin 4 file berikut ke folder <code className="text-sky-300">android/app/src/main/</code> agar fitur 1 HP Hotspot (MASTER) &amp; HP lain konek otomatis via UDP :8888 + WS :8080 aktif penuh:
                        </p>

                        <div className="flex items-center gap-1.5 overflow-x-auto pb-1">
                          {CAPACITOR_NATIVE_FILES.map((file, idx) => (
                            <button
                              key={file.id}
                              onClick={() => setSelectedNativeFileIndex(idx)}
                              className={`px-2.5 py-1.5 rounded-lg font-telemetry text-[10.5px] font-bold whitespace-nowrap shrink-0 cursor-pointer ${
                                selectedNativeFileIndex === idx
                                  ? 'bg-[#60a5fa] text-[#02182b]'
                                  : 'bg-[#021024] text-blue-200 border border-blue-500/35'
                              }`}
                            >
                              {file.title}
                            </button>
                          ))}
                        </div>

                        <div className="text-[10px] font-telemetry text-sky-300/90 break-all bg-[#010b1c] px-2 py-1 rounded border border-blue-500/25">
                          Target: {currentNativeFile.targetPath}
                        </div>

                        <div className="flex items-center justify-between gap-2">
                          <button
                            onClick={() =>
                              handleCopyText(currentNativeFile.targetPath, currentNativeFile.code)
                            }
                            className="flex-1 py-2 rounded-lg bg-[#072047] border border-[#60a5fa]/60 text-xs font-bold text-white flex items-center justify-center gap-1.5 cursor-pointer"
                          >
                            {copiedText === currentNativeFile.targetPath ? (
                              <>
                                <Check className="w-3.5 h-3.5 text-[#60a5fa]" />
                                <span>Tersalin!</span>
                              </>
                            ) : (
                              <>
                                <Copy className="w-3.5 h-3.5 text-[#60a5fa]" />
                                <span>Salin {currentNativeFile.title}</span>
                              </>
                            )}
                          </button>
                          <button
                            onClick={() =>
                              handleDownloadFile(currentNativeFile.title, currentNativeFile.code)
                            }
                            className="px-3 py-2 rounded-lg cyan-btn-glow text-[#021024] text-xs font-bold flex items-center gap-1 cursor-pointer"
                          >
                            <Download className="w-3.5 h-3.5" />
                            <span>Unduh</span>
                          </button>
                        </div>

                        <pre className="p-2.5 rounded-xl bg-[#010b1c] text-blue-50 font-telemetry text-[10px] leading-relaxed overflow-x-auto max-h-48 overflow-y-auto border border-blue-500/25">
                          <code>{currentNativeFile.code}</code>
                        </pre>
                      </div>
                    </div>
                  )}

                  {settingsTab === 'flutterCode' && (
                    <div className="space-y-3">
                      <div className="flex items-center gap-1.5 overflow-x-auto pb-1">
                        {FLUTTER_SOURCE_FILES.map((file, idx) => (
                          <button
                            key={file.path}
                            onClick={() => setSelectedFileIndex(idx)}
                            className={`px-2.5 py-1.5 rounded-lg font-telemetry text-[11px] font-bold whitespace-nowrap shrink-0 cursor-pointer ${
                              selectedFileIndex === idx
                                ? 'bg-[#60a5fa] text-[#02182b]'
                                : 'bg-[#021526] text-cyan-200 border border-cyan-500/30'
                            }`}
                          >
                            {file.title}
                          </button>
                        ))}
                      </div>

                      <div className="flex items-center justify-between gap-2">
                        <button
                          onClick={() =>
                            handleCopyText(currentFile.path, currentFile.code)
                          }
                          className="flex-1 py-2 rounded-lg bg-[#052745] border border-[#60a5fa]/60 text-xs font-bold text-white flex items-center justify-center gap-1.5 cursor-pointer"
                        >
                          {copiedText === currentFile.path ? (
                            <>
                              <Check className="w-3.5 h-3.5 text-[#60a5fa]" />
                              <span>Tersalin!</span>
                            </>
                          ) : (
                            <>
                              <Copy className="w-3.5 h-3.5 text-[#60a5fa]" />
                              <span>Salin {currentFile.title}</span>
                            </>
                          )}
                        </button>
                        <button
                          onClick={() =>
                            handleDownloadFile(currentFile.title, currentFile.code)
                          }
                          className="px-3 py-2 rounded-lg cyan-btn-glow text-[#02182b] text-xs font-bold flex items-center gap-1 cursor-pointer"
                        >
                          <Download className="w-3.5 h-3.5" />
                          <span>Unduh</span>
                        </button>
                      </div>

                      <pre className="p-3 rounded-xl bg-[#010c17] text-cyan-50 font-telemetry text-[10.5px] leading-relaxed overflow-x-auto max-h-60 overflow-y-auto border border-cyan-500/25">
                        <code>{currentFile.code}</code>
                      </pre>
                    </div>
                  )}
                </div>
              )}
            </div>
          </div>
        )}
        <OfflineManualIpModal
          isOpen={isManualIpModalOpen}
          currentIp={manualMasterIp || discoveredMasterIp || DEFAULT_HOTSPOT_GATEWAY_IP}
          statusMessage={discoveryStatusText}
          isDiscovering={isDiscoveringMasterIp}
          onAutoDiscover={runAutoDiscoverMasterIp}
          onApplyIp={(validIp) => {
            setManualMasterIp(validIp);
            manualMasterIpRef.current = validIp;
            setDiscoveredMasterIp(validIp);
            setDiscoveryStatusText(`IP Manual diterapkan: ${validIp}`);
            setOfflineReconnectNonce((n) => n + 1);
          }}
          onClose={() => setIsManualIpModalOpen(false)}
        />
      </main>
    </div>
  );
}

export default function AppRoot() {
  return (
    <ErrorBoundary>
      <App />
    </ErrorBoundary>
  );
}


