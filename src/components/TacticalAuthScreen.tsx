import React, { useEffect, useState } from 'react';
import {
  Camera,
  Globe,
  KeyRound,
  Lock,
  Radio,
  RefreshCw,
  Server,
  Shield,
  ShieldAlert,
  Smartphone,
  Upload,
  Wifi,
  WifiOff,
  AlertTriangle,
  Pencil,
} from 'lucide-react';
import {
  ConnectionMode,
  LOCAL_UDP_DISCOVERY_PORT,
  LOCAL_WS_SIGNALING_PORT,
  NetworkRole,
  OfflineTransportType,
  WifiDirectState,
  hasAndroidBridge,
} from '../utils/androidBridge';
import { MAX_STAR_CLIENTS } from '../utils/hybridSignaling';
import { PASSCODE_HARIAN, deriveLocalPasscodeFingerprint } from '../utils/tacticalCrypto';

interface TacticalAuthScreenProps {
  connectionMode: ConnectionMode;
  onChangeConnectionMode: (mode: ConnectionMode) => void;
  offlineTransportType: OfflineTransportType;
  onChangeOfflineTransportType: (transport: OfflineTransportType) => void;
  wifiDirectState: WifiDirectState;
  onStartWifiDirectScan: () => void;
  onConnectWifiDirectPeer: (deviceAddress: string) => void;
  onCreateWifiDirectGroup: () => void;
  onDisconnectWifiDirect: () => void;
  setupRole: NetworkRole;
  onChangeSetupRole: (role: NetworkRole) => void;
  isPasscodeAuthenticated: boolean;
  passcodeInput: string;
  onChangePasscodeInput: (value: string) => void;
  passcodeError: string | null;
  setupCallsignInput: string;
  onChangeSetupCallsignInput: (value: string) => void;
  manualMasterIp: string;
  onChangeManualMasterIp: (value: string) => void;
  discoveredMasterIp: string | null;
  discoveryStatusText: string;
  isDiscoveringMasterIp: boolean;
  onRunAutoDiscoverMasterIp: () => void;
  detectedMasterHostIp: string;
  urlInviteActive: boolean;
  invitedHostCallsign: string;
  channel: number;
  isSetupScannerOpen: boolean;
  onToggleSetupScanner: () => void;
  scannerVideoRef: React.RefObject<HTMLVideoElement | null>;
  scannerCanvasRef: React.RefObject<HTMLCanvasElement | null>;
  scannerError: string | null;
  onScanQrImageFile: (e: React.ChangeEvent<HTMLInputElement>) => void;
  isConnectingSubmit: boolean;
  onSubmit: (e: React.FormEvent) => void;
}

export const TacticalAuthScreen: React.FC<TacticalAuthScreenProps> = ({
  connectionMode,
  onChangeConnectionMode,
  offlineTransportType,
  onChangeOfflineTransportType,
  wifiDirectState,
  onStartWifiDirectScan,
  onConnectWifiDirectPeer,
  onCreateWifiDirectGroup,
  onDisconnectWifiDirect,
  setupRole,
  onChangeSetupRole,
  isPasscodeAuthenticated,
  passcodeInput,
  onChangePasscodeInput,
  passcodeError,
  setupCallsignInput,
  onChangeSetupCallsignInput,
  manualMasterIp,
  onChangeManualMasterIp,
  discoveredMasterIp,
  discoveryStatusText,
  isDiscoveringMasterIp,
  onRunAutoDiscoverMasterIp,
  detectedMasterHostIp,
  urlInviteActive,
  invitedHostCallsign,
  channel,
  isSetupScannerOpen,
  onToggleSetupScanner,
  scannerVideoRef,
  scannerCanvasRef,
  scannerError,
  onScanQrImageFile,
  isConnectingSubmit,
  onSubmit,
}) => {
  const nativeBridgeReady = hasAndroidBridge();
  const [showManualIpInput, setShowManualIpInput] = useState<boolean>(!nativeBridgeReady);
  const [localKeyFingerprint, setLocalKeyFingerprint] = useState<string>('MENUNGGU');

  const isOffline = connectionMode === 'OFFLINE_HOTSPOT';
  const effectivePasscode = isPasscodeAuthenticated ? PASSCODE_HARIAN : passcodeInput;

  useEffect(() => {
    let active = true;
    const trimmed = effectivePasscode.trim();
    if (!trimmed) {
      setLocalKeyFingerprint('MENUNGGU');
      return;
    }
    deriveLocalPasscodeFingerprint(trimmed).then((fp) => {
      if (active) setLocalKeyFingerprint(fp);
    });
    return () => {
      active = false;
    };
  }, [effectivePasscode]);

  const effectiveTargetIp = (manualMasterIp || discoveredMasterIp || '192.168.43.1').trim();

  return (
    <div className="min-h-[100dvh] w-full tactical-grid-bg text-[#e6f2ff] flex items-center justify-center px-3 pt-[max(0.75rem,env(safe-area-inset-top))] pb-[max(0.75rem,env(safe-area-inset-bottom))] select-none overflow-y-auto">
      <div className="w-full max-w-[440px] tactical-panel rounded-3xl p-3.5 sm:p-5 space-y-2.5 shadow-[0_0_50px_rgba(59,130,246,0.28)] my-auto">
        {/* HEADER IDENTITAS SISTEM DENGAN LOGO SWABUANA (KIRI ATAS) & LOGO PETIR (KANAN ATAS) TRANSPARAN */}
        <div className="space-y-1.5">
          <div className="flex items-center justify-between gap-2">
            <img
              src="/logo-swabuana.png"
              alt="Logo Swa Bhuwana Paksa"
              className="w-10 h-10 sm:w-13 sm:h-13 object-contain shrink-0 bg-transparent drop-shadow-[0_0_10px_rgba(96,165,250,0.65)]"
            />
            <div className="flex-1 text-center min-w-0">
              <h1 className="font-tactical text-[18px] sm:text-[21px] font-extrabold tracking-wider text-white cyan-glow-text leading-tight">
                DUAL-COMM
                <span className="block text-[14px] sm:text-[16px] text-sky-200 tracking-[0.14em]">
                  DISKOMLEKAU
                </span>
              </h1>
            </div>
            <img
              src="/logo-petir.png"
              alt="Logo Petir Komlek"
              className="w-10 h-10 sm:w-12 sm:h-12 object-contain shrink-0 bg-transparent drop-shadow-[0_0_10px_rgba(96,165,250,0.65)]"
            />
          </div>

          <div className="flex flex-wrap items-center justify-center gap-1.5 font-telemetry text-[9.5px] font-bold">
            <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded bg-[#062047] border border-blue-400/60 text-blue-300">
              <Shield className="w-3 h-3" />
              <span>AES-256-GCM E2EE</span>
            </span>
            <span
              className={`inline-flex items-center gap-1 px-2 py-0.5 rounded border ${
                isOffline
                  ? 'bg-blue-950/90 border-blue-400/80 text-blue-200'
                  : 'bg-[#082c61] border-sky-400/80 text-sky-200'
              }`}
            >
              {isOffline ? 'OFFLINE LAN • HYBRID' : 'ONLINE NET • HYBRID'}
            </span>
            {nativeBridgeReady && (
              <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded bg-blue-900/80 border border-blue-300/70 text-blue-100">
                <Smartphone className="w-3 h-3" />
                <span>APK NATIVE</span>
              </span>
            )}
          </div>

          {urlInviteActive && (
            <div className="w-full mt-1 px-3 py-1.5 rounded-xl bg-[#0a2f66] border border-blue-400 text-[11px] font-telemetry text-white font-bold text-center">
              TERHUBUNG BARCODE MASTER: {invitedHostCallsign} • CHANNEL{' '}
              {String(channel).padStart(2, '0')}
            </div>
          )}
        </div>

        <form onSubmit={onSubmit} className="space-y-2.5">
          {/* 1. PEMILIH MODE KONEKSI (WAJIB DI ATAS SEBELUM PASSCODE & CALLSIGN) */}
          <div className="p-2.5 rounded-2xl bg-[#03132b]/95 border border-blue-400/45 space-y-1.5">
            <div className="flex items-center justify-between">
              <label className="font-telemetry text-[10px] font-extrabold text-blue-200 tracking-wide">
                1. MODE KONEKSI JARINGAN:
              </label>
              <span
                className={`font-telemetry text-[9px] font-bold px-1.5 py-0.5 rounded border ${
                  isOffline
                    ? 'bg-blue-950/90 border-blue-400/70 text-blue-200'
                    : 'bg-[#082c61] border-sky-400/60 text-sky-300'
                }`}
              >
                {isOffline ? 'ICE: LOKAL ONLY' : 'STUN / TURN'}
              </span>
            </div>

            <div className="grid grid-cols-2 gap-2 font-telemetry">
              <button
                type="button"
                onClick={() => onChangeConnectionMode('OFFLINE_HOTSPOT')}
                aria-pressed={isOffline}
                className={`p-2.5 rounded-xl border-2 text-left transition-all cursor-pointer flex flex-col gap-0.5 ${
                  isOffline
                    ? 'bg-gradient-to-b from-[#113a7a] to-[#062049] border-blue-400 text-white shadow-[0_0_16px_rgba(59,130,246,0.42)]'
                    : 'bg-[#020f24] border-blue-500/25 text-blue-200/70 hover:border-blue-400/55'
                }`}
              >
                <div className="flex items-center justify-between gap-1">
                  <span
                    className={`font-tactical text-[13px] font-extrabold tracking-wide leading-none ${
                      isOffline ? 'text-blue-200' : 'text-blue-100'
                    }`}
                  >
                    OFFLINE HOTSPOT
                  </span>
                  <WifiOff
                    className={`w-3.5 h-3.5 shrink-0 ${
                      isOffline ? 'text-blue-300' : 'text-blue-400/55'
                    }`}
                  />
                </div>
                <span className="text-[9px] leading-tight text-blue-100/80">
                  P2P/LAN Wi-Fi Hotspot tanpa internet
                </span>
              </button>

              <button
                type="button"
                onClick={() => onChangeConnectionMode('ONLINE_INTERNET')}
                aria-pressed={!isOffline}
                className={`p-2.5 rounded-xl border-2 text-left transition-all cursor-pointer flex flex-col gap-0.5 ${
                  !isOffline
                    ? 'bg-gradient-to-b from-[#0e448a] to-[#06234e] border-sky-400 text-white shadow-[0_0_16px_rgba(56,189,248,0.4)]'
                    : 'bg-[#020f24] border-blue-500/25 text-blue-200/70 hover:border-sky-400/55'
                }`}
              >
                <div className="flex items-center justify-between gap-1">
                  <span
                    className={`font-tactical text-[13px] font-extrabold tracking-wide leading-none ${
                      !isOffline ? 'text-sky-300' : 'text-blue-100'
                    }`}
                  >
                    ONLINE INTERNET
                  </span>
                  <Globe
                    className={`w-3.5 h-3.5 shrink-0 ${
                      !isOffline ? 'text-sky-300' : 'text-blue-400/55'
                    }`}
                  />
                </div>
                <span className="text-[9px] leading-tight text-blue-100/80">
                  Seluler / Wi-Fi jarak jauh (STUN/TURN)
                </span>
              </button>
            </div>

            {isOffline && (
              <div className="pt-1.5 border-t border-blue-400/25 space-y-1.5 font-telemetry">
                <div className="flex items-center justify-between text-[9px] font-bold text-cyan-200">
                  <span>JALUR OFFLINE (0% INTERNET):</span>
                  <span className="text-[#00E5FF]">
                    {offlineTransportType === 'WIFI_DIRECT'
                      ? 'WI-FI SAJA • TANPA HOTSPOT'
                      : 'HOTSPOT • 1-20 HP'}
                  </span>
                </div>
                <div className="grid grid-cols-2 gap-1.5">
                  <button
                    type="button"
                    onClick={() => onChangeOfflineTransportType('HOTSPOT')}
                    className={`px-2 py-1.5 rounded-lg border text-left cursor-pointer ${
                      offlineTransportType === 'HOTSPOT'
                        ? 'bg-[#2563EB]/45 border-[#00E5FF] text-white'
                        : 'bg-[#020f24] border-blue-500/25 text-blue-200/75'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-1 text-[10px] font-extrabold">
                      <span>HOTSPOT LAN</span>
                      <Radio className="w-3 h-3 text-[#00E5FF]" />
                    </div>
                    <div className="text-[8.5px] text-blue-100/75 leading-tight">
                      1 HP nyalakan Hotspot
                    </div>
                  </button>
                  <button
                    type="button"
                    onClick={() => onChangeOfflineTransportType('WIFI_DIRECT')}
                    className={`px-2 py-1.5 rounded-lg border text-left cursor-pointer ${
                      offlineTransportType === 'WIFI_DIRECT'
                        ? 'bg-[#2563EB]/45 border-[#00E5FF] text-white'
                        : 'bg-[#020f24] border-blue-500/25 text-blue-200/75'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-1 text-[10px] font-extrabold">
                      <span>WI-FI DIRECT</span>
                      <Wifi className="w-3 h-3 text-[#00E5FF]" />
                    </div>
                    <div className="text-[8.5px] text-blue-100/75 leading-tight">
                      Nyalakan Wi-Fi saja (2 HP)
                    </div>
                  </button>
                </div>

                {offlineTransportType === 'WIFI_DIRECT' && (
                  <div className="p-2 rounded-xl bg-[#041b3d] border border-[#00E5FF]/45 space-y-1.5">
                    <div className="flex items-center justify-between gap-1.5">
                      <span className="text-[9.5px] font-bold text-[#00E5FF] truncate">
                        {wifiDirectState.isConnected
                          ? wifiDirectState.isGroupOwner
                            ? `P2P TERHUBUNG • MASTER (${wifiDirectState.groupOwnerAddress || '192.168.49.1'})`
                            : `P2P TERHUBUNG • CLIENT -> ${wifiDirectState.groupOwnerAddress || '192.168.49.1'}`
                          : 'SAMBUNG LANGSUNG TANPA HOTSPOT'}
                      </span>
                      <div className="flex items-center gap-1 shrink-0">
                        <button
                          type="button"
                          onClick={onStartWifiDirectScan}
                          className="px-2 py-1 rounded bg-[#2563EB] border border-[#00E5FF]/80 text-white text-[9px] font-extrabold flex items-center gap-1 cursor-pointer"
                        >
                          <RefreshCw className="w-2.5 h-2.5" />
                          <span>{wifiDirectState.isDiscovering ? 'Memindai...' : 'Scan HP'}</span>
                        </button>
                        {wifiDirectState.isConnected ? (
                          <button
                            type="button"
                            onClick={onDisconnectWifiDirect}
                            className="px-2 py-1 rounded bg-red-950/90 border border-red-400/70 text-red-100 text-[9px] font-extrabold cursor-pointer"
                          >
                            Putus
                          </button>
                        ) : (
                          <button
                            type="button"
                            onClick={onCreateWifiDirectGroup}
                            className="px-2 py-1 rounded bg-[#082c61] border border-blue-400/60 text-cyan-100 text-[9px] font-extrabold cursor-pointer"
                          >
                            Host P2P
                          </button>
                        )}
                      </div>
                    </div>

                    <div className="text-[8.5px] text-blue-100/85 leading-snug">
                      {wifiDirectState.statusMessage}
                    </div>

                    {wifiDirectState.peers.length > 0 && (
                      <div className="space-y-1 max-h-24 overflow-y-auto pt-0.5">
                        {wifiDirectState.peers.map((peer) => (
                          <div
                            key={peer.deviceAddress}
                            className="flex items-center justify-between gap-2 px-2 py-1 rounded-lg bg-[#021129] border border-blue-400/35"
                          >
                            <div className="min-w-0">
                              <div className="text-[10px] font-bold text-white truncate">
                                {peer.deviceName || peer.deviceAddress}
                              </div>
                              <div className="text-[8px] text-cyan-300/80">
                                {peer.statusLabel} • {peer.deviceAddress}
                              </div>
                            </div>
                            <button
                              type="button"
                              onClick={() => onConnectWifiDirectPeer(peer.deviceAddress)}
                              className="px-2 py-1 rounded bg-[#2563EB] border border-[#00E5FF] text-white text-[9px] font-extrabold shrink-0 cursor-pointer"
                            >
                              {peer.status === 0 ? 'Terhubung' : 'Sambung'}
                            </button>
                          </div>
                        ))}
                      </div>
                    )}
                  </div>
                )}
              </div>
            )}
          </div>

          {/* 2. PEMILIH PERAN JARINGAN (MASTER MAX 20 CLIENT / CLIENT) */}
          <div className="p-2.5 rounded-2xl bg-[#03132b]/95 border border-blue-400/45 space-y-1.5">
            <div className="flex items-center justify-between">
              <label className="font-telemetry text-[10px] font-extrabold text-blue-200 tracking-wide">
                2. PERAN JARINGAN (STAR TOPOLOGY):
              </label>
              <span className="font-telemetry text-[9px] font-bold text-blue-300">
                MAX {MAX_STAR_CLIENTS} CLIENT
              </span>
            </div>

            <div className="grid grid-cols-2 gap-2 font-telemetry text-xs">
              <button
                type="button"
                onClick={() => onChangeSetupRole('MASTER')}
                aria-pressed={setupRole === 'MASTER'}
                className={`py-2 px-2.5 rounded-xl border-2 font-bold text-left transition-all cursor-pointer ${
                  setupRole === 'MASTER'
                    ? 'bg-[#0b316b] border-blue-400 text-white shadow-[0_0_12px_rgba(59,130,246,0.38)]'
                    : 'bg-[#020f24] border-blue-500/25 text-blue-200/70'
                }`}
              >
                <div className="flex items-center justify-between">
                  <span
                    className={`font-tactical text-[13.5px] font-extrabold tracking-wide ${
                      setupRole === 'MASTER' ? 'text-sky-300' : 'text-blue-100'
                    }`}
                  >
                    MASTER
                  </span>
                  <Server className="w-3.5 h-3.5 text-blue-300 shrink-0" />
                </div>
                <div className="text-[9px] text-blue-100/80 leading-tight mt-0.5">
                  {isOffline
                    ? `Host WS:${LOCAL_WS_SIGNALING_PORT} • UDP:${LOCAL_UDP_DISCOVERY_PORT}`
                    : `Host • Maks. ${MAX_STAR_CLIENTS} Client`}
                </div>
              </button>

              <button
                type="button"
                onClick={() => onChangeSetupRole('CLIENT')}
                aria-pressed={setupRole === 'CLIENT'}
                className={`py-2 px-2.5 rounded-xl border-2 font-bold text-left transition-all cursor-pointer ${
                  setupRole === 'CLIENT'
                    ? 'bg-[#0b316b] border-blue-400 text-white shadow-[0_0_12px_rgba(59,130,246,0.38)]'
                    : 'bg-[#020f24] border-blue-500/25 text-blue-200/70'
                }`}
              >
                <div className="flex items-center justify-between">
                  <span
                    className={`font-tactical text-[13.5px] font-extrabold tracking-wide ${
                      setupRole === 'CLIENT' ? 'text-sky-300' : 'text-blue-100'
                    }`}
                  >
                    CLIENT
                  </span>
                  <Smartphone className="w-3.5 h-3.5 text-blue-300 shrink-0" />
                </div>
                <div className="text-[9px] text-blue-100/80 leading-tight mt-0.5">
                  {isOffline ? 'Auto-Discover IP Master' : 'ID: PTT-CLIENT-[NAMA]'}
                </div>
              </button>
            </div>

            {/* Panel Kontekstual Offline Hotspot (Info Server Master / Auto-Discovery Client / Fallback Browser) */}
            {isOffline && (
              <div className="pt-1.5 space-y-1.5 border-t border-blue-400/25 font-telemetry">
                {!nativeBridgeReady && (
                  <div className="px-2.5 py-1.5 rounded-lg bg-blue-950/90 border border-blue-400/60 text-blue-100 text-[9.5px] leading-snug flex items-start gap-1.5">
                    <AlertTriangle className="w-3.5 h-3.5 text-sky-300 shrink-0 mt-0.5" />
                    <span>
                      <strong>Mode Browser:</strong>{' '}
                      {offlineTransportType === 'WIFI_DIRECT'
                        ? 'Wi-Fi Direct (tanpa Hotspot) berjalan penuh pada build APK Android; di browser tetap tersedia fallback WebSocket LAN manual.'
                        : `Hotspot penuh (Server WS:${LOCAL_WS_SIGNALING_PORT} & UDP Discovery:${LOCAL_UDP_DISCOVERY_PORT}) memerlukan versi APK Android. Fallback WebSocket IP manual tetap aktif.`}
                    </span>
                  </div>
                )}

                {setupRole === 'MASTER' ? (
                  <div className="px-2.5 py-1.5 rounded-lg bg-[#051f47] border border-blue-400/50 text-[9.5px] text-blue-100 flex items-center justify-between gap-2">
                    <span className="truncate">
                      Signaling:{' '}
                      <strong className="text-sky-300">
                        ws://127.0.0.1:{LOCAL_WS_SIGNALING_PORT}
                      </strong>
                    </span>
                    <span className="shrink-0 text-blue-200 font-bold">
                      IP: {detectedMasterHostIp}
                    </span>
                  </div>
                ) : (
                  <div className="space-y-1.5">
                    <div className="px-2.5 py-1.5 rounded-lg bg-[#041b3d] border border-blue-400/50 flex items-center justify-between gap-1.5">
                      <div className="min-w-0 text-[9.5px]">
                        <div className="text-sky-300 font-bold truncate">
                          Target: ws://{effectiveTargetIp}:{LOCAL_WS_SIGNALING_PORT}
                        </div>
                        <div className="text-[8.5px] text-blue-200/80 truncate">
                          {discoveryStatusText}
                        </div>
                      </div>
                      <div className="flex items-center gap-1 shrink-0">
                        <button
                          type="button"
                          onClick={onRunAutoDiscoverMasterIp}
                          disabled={isDiscoveringMasterIp}
                          title="Auto-Discovery IP Master via Wi-Fi Gateway / UDP Broadcast"
                          className="px-1.5 py-1 rounded bg-blue-900/80 hover:bg-blue-800 border border-blue-400/65 text-blue-100 text-[8.5px] font-bold flex items-center gap-1 cursor-pointer"
                        >
                          <RefreshCw
                            className={`w-2.5 h-2.5 ${
                              isDiscoveringMasterIp ? 'animate-spin' : ''
                            }`}
                          />
                          <span>Scan</span>
                        </button>
                        <button
                          type="button"
                          onClick={() => setShowManualIpInput((v) => !v)}
                          className={`px-1.5 py-1 rounded border text-[8.5px] font-bold flex items-center gap-1 cursor-pointer ${
                            showManualIpInput
                              ? 'bg-blue-400 text-[#021024] border-blue-100'
                              : 'bg-[#062654] text-blue-100 border-blue-400/50 hover:bg-[#0a3673]'
                          }`}
                        >
                          <Pencil className="w-2.5 h-2.5" />
                          <span>Input IP Manual</span>
                        </button>
                      </div>
                    </div>

                    {showManualIpInput && (
                      <div className="flex items-center gap-1.5">
                        <input
                          type="text"
                          inputMode="decimal"
                          value={manualMasterIp}
                          onChange={(e) => onChangeManualMasterIp(e.target.value)}
                          placeholder="IP Master (mis. 192.168.43.1)"
                          aria-label="Input IP Manual Master WebSocket"
                          className="flex-1 px-2.5 py-1.5 rounded-lg bg-[#010b1c] border border-blue-400/80 text-white text-[11px] font-bold tracking-wide focus:outline-none focus:ring-1 focus:ring-blue-400"
                        />
                        <span className="text-[10px] font-bold text-sky-300 shrink-0">
                          :{LOCAL_WS_SIGNALING_PORT}
                        </span>
                      </div>
                    )}
                  </div>
                )}
              </div>
            )}
          </div>

          {/* 3. INPUT PASSCODE OPERASIONAL HARIAN (PBKDF2 + AES-256-GCM 100% LOKAL) */}
          <div className="p-2.5 rounded-2xl bg-[#03132b]/95 border-2 border-blue-400/85 space-y-1.5 shadow-[inset_0_0_16px_rgba(59,130,246,0.16)]">
            <div className="flex items-center justify-between gap-1">
              <label className="font-telemetry text-[10.5px] font-extrabold text-sky-300 flex items-center gap-1.5">
                <KeyRound className="w-3.5 h-3.5" />
                <span>3. PASSCODE HARIAN (E2EE):</span>
              </label>
              <span className="font-telemetry text-[8.5px] px-1.5 py-0.5 rounded bg-[#082a5c] text-blue-200 border border-blue-400/50 font-bold">
                {isPasscodeAuthenticated
                  ? 'TERVERIFIKASI'
                  : `PBKDF2 • ${localKeyFingerprint}`}
              </span>
            </div>
            <input
              type="password"
              required={!isPasscodeAuthenticated}
              value={effectivePasscode}
              onChange={(e) => onChangePasscodeInput(e.target.value)}
              placeholder="MASUKKAN SANDI HARIAN..."
              autoComplete="off"
              className="w-full px-3 py-2 rounded-xl bg-[#010b1c] border border-blue-400 text-white font-telemetry text-sm font-extrabold uppercase tracking-[0.2em] focus:outline-none focus:ring-2 focus:ring-blue-400"
            />
            {passcodeError ? (
              <div className="px-2.5 py-1.5 rounded-lg bg-red-950/90 border border-red-400 text-red-200 font-telemetry text-[10px] font-bold flex items-center gap-1.5">
                <ShieldAlert className="w-4 h-4 text-red-400 shrink-0" />
                <span>{passcodeError}</span>
              </div>
            ) : (
              <p className="font-telemetry text-[9px] text-blue-200/85 leading-tight">
                Kunci <strong className="text-sky-300">AES-256-GCM</strong> diturunkan{' '}
                <strong className="text-blue-200">100% lokal via Web Crypto API (PBKDF2)</strong>{' '}
                tanpa verifikasi server internet.
              </p>
            )}
          </div>

          {/* 4. INPUT CALLSIGN */}
          <div>
            <label className="block font-telemetry text-[10.5px] font-extrabold text-blue-100 mb-1">
              4. NAMA / CALLSIGN UNIT ANDA:
            </label>
            <input
              type="text"
              required
              maxLength={12}
              value={setupCallsignInput}
              onChange={(e) => onChangeSetupCallsignInput(e.target.value)}
              placeholder="CONTOH: YUDHI / GARUDA-1"
              className="w-full px-3 py-2 rounded-xl bg-[#03132b] border-2 border-blue-400/70 focus:border-blue-300 text-white font-telemetry text-sm font-extrabold uppercase tracking-wider focus:outline-none"
            />
          </div>

          {/* 5. IN-APP CAMERA SCANNER BARCODE */}
          <div>
            <button
              type="button"
              onClick={onToggleSetupScanner}
              className="w-full py-1.5 px-3 rounded-xl bg-[#06244f] hover:bg-[#0a3570] border border-blue-400/75 text-white font-telemetry text-[10.5px] font-bold flex items-center justify-center gap-2 cursor-pointer"
            >
              <Camera className="w-3.5 h-3.5 text-sky-300" />
              <span>
                {isSetupScannerOpen
                  ? 'TUTUP KAMERA SCANNER BARCODE'
                  : 'SCAN BARCODE DARI HP MASTER (P2P / LAN)'}
              </span>
            </button>

            {isSetupScannerOpen && (
              <div className="mt-2 p-2.5 rounded-2xl bg-[#03132b] border border-blue-400 space-y-2 text-center">
                <div className="relative w-full aspect-square max-w-[190px] mx-auto rounded-xl overflow-hidden bg-black border-2 border-blue-400">
                  <video
                    ref={scannerVideoRef}
                    className="w-full h-full object-cover"
                    muted
                    playsInline
                  />
                  <canvas ref={scannerCanvasRef} className="hidden" />
                  <div className="absolute inset-5 border-2 border-dashed border-blue-400/80 rounded-xl pointer-events-none" />
                </div>
                {scannerError && (
                  <p className="font-telemetry text-[10px] text-blue-200">{scannerError}</p>
                )}
                <label className="w-full py-1.5 px-3 rounded-xl bg-[#082f66] hover:bg-[#0d428a] border border-blue-400/60 text-white font-telemetry text-[10.5px] font-bold flex items-center justify-center gap-1.5 cursor-pointer">
                  <Upload className="w-3.5 h-3.5 text-sky-300" />
                  <span>Ambil Foto / Pilih Gambar Barcode</span>
                  <input
                    type="file"
                    accept="image/*"
                    capture="environment"
                    onChange={onScanQrImageFile}
                    className="hidden"
                  />
                </label>
              </div>
            )}
          </div>

          {/* TOMBOL SUBMIT OTORISASI */}
          <button
            type="submit"
            disabled={isConnectingSubmit}
            className="w-full py-3 rounded-xl cyan-btn-glow text-white font-tactical text-base font-extrabold tracking-wider flex items-center justify-center gap-2 cursor-pointer transition-all active:scale-[0.99] disabled:opacity-70 border border-blue-200/40"
          >
            <Lock className="w-4 h-4" />
            <span>
              {isConnectingSubmit
                ? 'MENURUNKAN KUNCI AES-256-GCM...'
                : isOffline
                ? `OTORISASI • ${setupRole} (OFFLINE LAN)`
                : `OTORISASI • ${setupRole} (ONLINE NET)`}
            </span>
          </button>
        </form>
      </div>
    </div>
  );
};
