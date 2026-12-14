import React, { useState } from 'react';
import {
  Camera,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  Crown,
  Globe,
  KeyRound,
  Lock,
  LogOut,
  QrCode,
  Radio,
  ShieldAlert,
  Smartphone,
  Upload,
  Users,
  Wifi,
} from 'lucide-react';
import {
  ConnectionMode,
  NetworkRole,
  OfflineTransportType,
} from '../utils/androidBridge';
import { DirectGroupStateSnapshot } from '../utils/directGroupManager';
import { PASSCODE_HARIAN } from '../utils/tacticalCrypto';

interface TacticalAuthScreenProps {
  connectionMode: ConnectionMode;
  onChangeConnectionMode: (mode: ConnectionMode) => void;
  offlineTransportType: OfflineTransportType;
  onChangeOfflineTransportType: (transport: OfflineTransportType) => void;
  directGroupState: DirectGroupStateSnapshot;
  directGroupActionMode: 'MASTER' | 'CLIENT' | null;
  directGroupQrDataUrl: string;
  onCreateDirectMasterGroup: () => void;
  onJoinDirectClientGroup: () => void;
  onLeaveDirectGroup: () => void;
  setupRole?: NetworkRole;
  onChangeSetupRole?: (role: NetworkRole) => void;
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
  onChangeChannel: (nextChannel: number) => void;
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
  directGroupState,
  directGroupActionMode,
  directGroupQrDataUrl,
  onCreateDirectMasterGroup,
  onJoinDirectClientGroup,
  onLeaveDirectGroup,
  isPasscodeAuthenticated,
  passcodeInput,
  onChangePasscodeInput,
  passcodeError,
  setupCallsignInput,
  onChangeSetupCallsignInput,
  urlInviteActive,
  invitedHostCallsign,
  channel,
  onChangeChannel,
  isSetupScannerOpen,
  onToggleSetupScanner,
  scannerVideoRef,
  scannerCanvasRef,
  scannerError,
  onScanQrImageFile,
  isConnectingSubmit,
  onSubmit,
}) => {
  const [showQrBadge, setShowQrBadge] = useState<boolean>(true);
  const isOffline = connectionMode === 'OFFLINE_HOTSPOT';
  const selectedNetworkKey: 'WIFI_DIRECT' | 'WIFI_BERSAMA' | 'ONLINE' = !isOffline
    ? 'ONLINE'
    : offlineTransportType === 'WIFI_DIRECT'
    ? 'WIFI_DIRECT'
    : 'WIFI_BERSAMA';

  const effectivePasscode = isPasscodeAuthenticated ? PASSCODE_HARIAN : passcodeInput;
  const displayPasscode = (effectivePasscode || PASSCODE_HARIAN).trim().toUpperCase();
  const isMasterSelected =
    directGroupState.role === 'MASTER' || directGroupActionMode === 'MASTER';
  const isClientSelected =
    directGroupState.role === 'CLIENT' || directGroupActionMode === 'CLIENT';

  const selectNetworkChoice = (choice: 'WIFI_DIRECT' | 'WIFI_BERSAMA' | 'ONLINE') => {
    if (choice === 'WIFI_DIRECT') {
      onChangeConnectionMode('OFFLINE_HOTSPOT');
      onChangeOfflineTransportType('WIFI_DIRECT');
    } else if (choice === 'WIFI_BERSAMA') {
      onChangeConnectionMode('OFFLINE_HOTSPOT');
      onChangeOfflineTransportType('HOTSPOT');
    } else {
      onChangeConnectionMode('ONLINE_INTERNET');
    }
  };

  return (
    <div className="min-h-[100dvh] w-full bg-[#0A192F] text-[#e6f2ff] flex items-center justify-center px-3 pt-[max(0.75rem,env(safe-area-inset-top))] pb-[max(0.75rem,env(safe-area-inset-bottom))] select-none overflow-y-auto">
      <div className="w-full max-w-[440px] bg-[#0c203d] border-4 border-[#2563EB] rounded-2xl p-4 sm:p-5 space-y-3.5 shadow-[inset_0_0_14px_rgba(37,99,235,0.45)] my-auto relative">
        {/* Corner brackets */}
        <div className="absolute top-1.5 left-1.5 w-3.5 h-3.5 border-t-2 border-l-2 border-[#00E5FF] pointer-events-none" />
        <div className="absolute top-1.5 right-1.5 w-3.5 h-3.5 border-t-2 border-r-2 border-[#00E5FF] pointer-events-none" />
        <div className="absolute bottom-1.5 left-1.5 w-3.5 h-3.5 border-b-2 border-l-2 border-[#00E5FF] pointer-events-none" />
        <div className="absolute bottom-1.5 right-1.5 w-3.5 h-3.5 border-b-2 border-r-2 border-[#00E5FF] pointer-events-none" />

        {/* Header Aplikasi */}
        <div className="flex items-center justify-between gap-2.5 pt-1">
          <img
            src="/logo-swabuana.png"
            alt="Logo Swa Bhuwana Paksa"
            className="w-11 h-11 object-contain shrink-0 bg-transparent"
          />
          <div className="flex-1 text-center min-w-0">
            <h1 className="font-tactical text-[20px] sm:text-[22px] font-extrabold tracking-wide text-white leading-tight">
              DUAL-COMM DISKOMLEKAU
            </h1>
            <p className="text-[11px] text-sky-200/85 mt-0.5">
              Pilih cara terhubung lalu masukkan nama Anda
            </p>
          </div>
          <img
            src="/logo-petir.png"
            alt="Logo Petir Komlek"
            className="w-11 h-11 object-contain shrink-0 bg-transparent"
          />
        </div>

        {urlInviteActive && (
          <div className="w-full px-3 py-2 rounded-xl bg-[#102d5c] border border-[#00E5FF] text-xs text-white font-semibold text-center">
            Terhubung ke {invitedHostCallsign} · Saluran {String(channel).padStart(2, '0')}
          </div>
        )}

        <form onSubmit={onSubmit} className="space-y-3">
          {/* 1. 3 Pilihan Cara Terhubung */}
          <div className="space-y-2">
            <label className="block text-xs font-bold text-sky-100">
              1. Pilih Cara Terhubung
            </label>

            <div className="grid grid-cols-3 gap-1.5">
              <button
                type="button"
                onClick={() => selectNetworkChoice('WIFI_DIRECT')}
                aria-pressed={selectedNetworkKey === 'WIFI_DIRECT'}
                className={`p-2 rounded-xl border-2 text-left cursor-pointer flex flex-col justify-between gap-1 min-h-[72px] ${
                  selectedNetworkKey === 'WIFI_DIRECT'
                    ? 'bg-[#2563EB]/40 border-[#00E5FF] text-white'
                    : 'bg-[#071529] border-[#2563EB]/40 text-sky-200 hover:border-[#00E5FF]/60'
                }`}
              >
                <div className="flex items-center justify-between gap-1">
                  <Wifi
                    className={`w-4 h-4 shrink-0 ${
                      selectedNetworkKey === 'WIFI_DIRECT' ? 'text-[#00E5FF]' : 'text-sky-300/70'
                    }`}
                  />
                </div>
                <div>
                  <div className="text-[11.5px] font-extrabold leading-tight">Wi-Fi Direct</div>
                  <div className="text-[9.5px] text-sky-200/85 leading-tight mt-0.5">
                    Zero-Hotspot
                  </div>
                </div>
              </button>

              <button
                type="button"
                onClick={() => selectNetworkChoice('WIFI_BERSAMA')}
                aria-pressed={selectedNetworkKey === 'WIFI_BERSAMA'}
                className={`p-2 rounded-xl border-2 text-left cursor-pointer flex flex-col justify-between gap-1 min-h-[72px] ${
                  selectedNetworkKey === 'WIFI_BERSAMA'
                    ? 'bg-[#2563EB]/40 border-[#00E5FF] text-white'
                    : 'bg-[#071529] border-[#2563EB]/40 text-sky-200 hover:border-[#00E5FF]/60'
                }`}
              >
                <div className="flex items-center justify-between gap-1">
                  <Smartphone
                    className={`w-4 h-4 shrink-0 ${
                      selectedNetworkKey === 'WIFI_BERSAMA' ? 'text-[#00E5FF]' : 'text-sky-300/70'
                    }`}
                  />
                </div>
                <div>
                  <div className="text-[11.5px] font-extrabold leading-tight">Wi-Fi Bersama</div>
                  <div className="text-[9.5px] text-sky-200/85 leading-tight mt-0.5">
                    Tanpa Internet
                  </div>
                </div>
              </button>

              <button
                type="button"
                onClick={() => selectNetworkChoice('ONLINE')}
                aria-pressed={selectedNetworkKey === 'ONLINE'}
                className={`p-2 rounded-xl border-2 text-left cursor-pointer flex flex-col justify-between gap-1 min-h-[72px] ${
                  selectedNetworkKey === 'ONLINE'
                    ? 'bg-[#2563EB]/40 border-[#00E5FF] text-white'
                    : 'bg-[#071529] border-[#2563EB]/40 text-sky-200 hover:border-[#00E5FF]/60'
                }`}
              >
                <div className="flex items-center justify-between gap-1">
                  <Globe
                    className={`w-4 h-4 shrink-0 ${
                      selectedNetworkKey === 'ONLINE' ? 'text-[#00E5FF]' : 'text-sky-300/70'
                    }`}
                  />
                </div>
                <div>
                  <div className="text-[11.5px] font-extrabold leading-tight">Internet</div>
                  <div className="text-[9.5px] text-sky-200/85 leading-tight mt-0.5">Online</div>
                </div>
              </button>
            </div>

            {/* Alur Zero-Hotspot Wi-Fi Direct: BUAT GRUP (AUTO MASTER) vs GABUNG GRUP (AUTO CLIENT) */}
            {selectedNetworkKey === 'WIFI_DIRECT' && (
              <div className="p-3 rounded-xl bg-[#071529] border border-[#00E5FF]/60 space-y-2.5">
                <div className="flex items-center justify-between gap-2">
                  <div className="flex items-center gap-1.5 text-[11px] font-extrabold text-[#00E5FF]">
                    <Radio className="w-3.5 h-3.5 shrink-0" />
                    <span>GRUP LANGSUNG (TANPA HOTSPOT)</span>
                  </div>
                  <div className="flex items-center gap-1 bg-[#0c203d] border border-[#2563EB]/60 rounded-lg px-1 py-0.5">
                    <button
                      type="button"
                      onClick={() => onChangeChannel(channel > 1 ? channel - 1 : 99)}
                      aria-label="Channel Sebelumnya"
                      className="p-0.5 text-sky-200 hover:text-[#00E5FF] cursor-pointer"
                    >
                      <ChevronLeft className="w-3.5 h-3.5" />
                    </button>
                    <span className="font-telemetry text-[10.5px] font-extrabold text-white px-1">
                      CH {String(channel).padStart(2, '0')}
                    </span>
                    <button
                      type="button"
                      onClick={() => onChangeChannel(channel < 99 ? channel + 1 : 1)}
                      aria-label="Channel Berikutnya"
                      className="p-0.5 text-sky-200 hover:text-[#00E5FF] cursor-pointer"
                    >
                      <ChevronRight className="w-3.5 h-3.5" />
                    </button>
                  </div>
                </div>

                {/* Dua Tombol Taktis Utama */}
                <div className="grid grid-cols-2 gap-2">
                  <button
                    type="button"
                    onClick={onCreateDirectMasterGroup}
                    className={`min-h-[54px] px-2.5 py-2 rounded-xl border-2 text-left cursor-pointer flex flex-col justify-between gap-1 transition-all ${
                      isMasterSelected
                        ? 'bg-[#00E5FF]/20 border-[#00E5FF] text-white shadow-[0_0_12px_rgba(0,229,255,0.25)]'
                        : 'bg-[#0c203d] border-[#2563EB]/70 hover:border-[#00E5FF] text-sky-100'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-1">
                      <Crown
                        className={`w-4 h-4 shrink-0 ${
                          isMasterSelected ? 'text-[#00E5FF]' : 'text-sky-300'
                        }`}
                      />
                      <span className="font-telemetry text-[9px] font-bold text-[#00E5FF]">
                        :8765
                      </span>
                    </div>
                    <div>
                      <div className="text-[11px] font-extrabold leading-tight">BUAT GRUP</div>
                      <div className="text-[9px] font-bold text-[#00E5FF] leading-tight">
                        (AUTO MASTER)
                      </div>
                    </div>
                  </button>

                  <button
                    type="button"
                    onClick={onJoinDirectClientGroup}
                    className={`min-h-[54px] px-2.5 py-2 rounded-xl border-2 text-left cursor-pointer flex flex-col justify-between gap-1 transition-all ${
                      isClientSelected
                        ? 'bg-[#2563EB]/35 border-[#00E5FF] text-white shadow-[0_0_12px_rgba(37,99,235,0.3)]'
                        : 'bg-[#0c203d] border-[#2563EB]/70 hover:border-[#00E5FF] text-sky-100'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-1">
                      <Users
                        className={`w-4 h-4 shrink-0 ${
                          isClientSelected ? 'text-[#00E5FF]' : 'text-sky-300'
                        }`}
                      />
                      <span className="font-telemetry text-[9px] font-bold text-sky-300">
                        AUTO P2P
                      </span>
                    </div>
                    <div>
                      <div className="text-[11px] font-extrabold leading-tight">GABUNG GRUP</div>
                      <div className="text-[9px] font-bold text-[#00E5FF] leading-tight">
                        (AUTO CLIENT)
                      </div>
                    </div>
                  </button>
                </div>

                {/* Peringatan Taktis Hardware/Izin Wi-Fi Direct */}
                {directGroupState.errorAlert && (
                  <div className="px-2.5 py-2 rounded-lg bg-red-950/95 border border-red-400 text-red-100 text-[11px] font-bold flex items-center gap-2">
                    <ShieldAlert className="w-4 h-4 text-red-400 shrink-0" />
                    <span className="leading-snug">{directGroupState.errorAlert}</span>
                  </div>
                )}

                {/* Status Grup & Banner Failover Non-Blocking */}
                {directGroupState.takeoverBanner && (
                  <div className="px-2.5 py-1.5 rounded-lg bg-amber-950/90 border border-amber-400 text-amber-200 text-[10.5px] font-extrabold text-center">
                    {directGroupState.takeoverBanner}
                  </div>
                )}

                {directGroupState.active && (
                  <div className="flex items-center justify-between gap-2 px-2.5 py-1.5 rounded-lg bg-[#0d2a56] border border-[#00E5FF]/80 text-[11px]">
                    <div className="min-w-0 flex items-center gap-1.5">
                      <CheckCircle2 className="w-3.5 h-3.5 text-[#00E5FF] shrink-0" />
                      <span className="text-white font-bold truncate">
                        {directGroupState.statusMessage}
                      </span>
                    </div>
                    <div className="flex items-center gap-1 shrink-0">
                      {directGroupState.role === 'MASTER' && (
                        <button
                          type="button"
                          onClick={() => setShowQrBadge((v) => !v)}
                          title="Tampilkan / Sembunyikan QR Badge"
                          className="p-1 rounded bg-[#071529] border border-[#00E5FF]/60 text-[#00E5FF] cursor-pointer"
                        >
                          <QrCode className="w-3.5 h-3.5" />
                        </button>
                      )}
                      <button
                        type="button"
                        onClick={onLeaveDirectGroup}
                        className="px-2 py-1 rounded bg-[#071529] border border-red-400/60 text-red-200 text-[10px] font-extrabold flex items-center gap-1 cursor-pointer"
                      >
                        <LogOut className="w-3 h-3" />
                        <span>Keluar</span>
                      </button>
                    </div>
                  </div>
                )}

                {/* Badge Channel/Passcode + QR Code Opsional saat Master membuat grup */}
                {(isMasterSelected || directGroupState.role === 'MASTER') && (
                  <div className="p-2 rounded-lg bg-[#0c203d] border border-[#2563EB]/60 flex items-center gap-2.5">
                    {showQrBadge && directGroupQrDataUrl && (
                      <div className="p-1 rounded-lg bg-white shrink-0">
                        <img
                          src={directGroupQrDataUrl}
                          alt="QR Grup Direct"
                          className="w-16 h-16 object-contain"
                        />
                      </div>
                    )}
                    <div className="min-w-0 flex-1 space-y-0.5">
                      <div className="font-telemetry text-[10px] font-extrabold text-[#00E5FF]">
                        BADGE GRUP MASTER • {directGroupState.groupOwnerIp}:{directGroupState.port}
                      </div>
                      <div className="text-[11px] font-extrabold text-white">
                        CH {String(channel).padStart(2, '0')} • SANDI: {displayPasscode}
                      </div>
                      <div className="text-[10px] text-sky-200/80 leading-tight">
                        Perangkat lain cukup pilih CH &amp; Sandi yang sama lalu tekan GABUNG GRUP.
                      </div>
                    </div>
                  </div>
                )}
              </div>
            )}

            {selectedNetworkKey === 'WIFI_BERSAMA' && (
              <div className="p-3 rounded-xl bg-[#071529] border border-[#00E5FF]/60 space-y-1.5">
                <p className="text-[11.5px] text-sky-100 leading-snug">
                  Pastikan semua HP tersambung ke Wi-Fi atau Hotspot yang sama. Pemilihan Master &amp; Failover berjalan otomatis.
                </p>
                <div className="flex items-center gap-2 text-xs font-extrabold text-[#00E5FF]">
                  <CheckCircle2 className="w-4 h-4 shrink-0" />
                  <span>Terhubung • Auto-Master Siap (AES-256-GCM)</span>
                </div>
              </div>
            )}

            {selectedNetworkKey === 'ONLINE' && (
              <div className="p-3 rounded-xl bg-[#071529] border border-[#2563EB]/70 space-y-1.5">
                <p className="text-[11.5px] text-sky-100 leading-snug">
                  Gunakan paket data seluler atau Wi-Fi internet. Penentuan Master &amp; Failover berjalan otomatis.
                </p>
                <div className="flex items-center gap-2 text-xs font-extrabold text-[#00E5FF]">
                  <CheckCircle2 className="w-4 h-4 shrink-0" />
                  <span>Auto-Election Aktif • Enkripsi AES-256-GCM</span>
                </div>
              </div>
            )}
          </div>

          {/* 2. Sandi Masuk */}
          <div className="space-y-1">
            <div className="flex items-center justify-between gap-2">
              <label className="text-xs font-bold text-sky-100 flex items-center gap-1.5">
                <KeyRound className="w-3.5 h-3.5 text-[#00E5FF]" />
                <span>2. Sandi Masuk</span>
              </label>
              {isPasscodeAuthenticated && (
                <span className="text-[10.5px] font-bold text-[#00E5FF]">Terverifikasi</span>
              )}
            </div>
            <input
              type="password"
              required={!isPasscodeAuthenticated}
              value={effectivePasscode}
              onChange={(e) => onChangePasscodeInput(e.target.value)}
              placeholder="Masukkan sandi masuk..."
              autoComplete="off"
              className="w-full min-h-[42px] px-3 rounded-xl bg-[#071529] border border-[#2563EB] focus:border-[#00E5FF] text-white text-sm font-bold uppercase tracking-widest focus:outline-none"
            />
            {passcodeError && (
              <div className="px-2.5 py-1.5 rounded-lg bg-red-950/90 border border-red-400 text-red-200 text-[11px] font-semibold flex items-center gap-1.5">
                <ShieldAlert className="w-4 h-4 text-red-400 shrink-0" />
                <span>{passcodeError}</span>
              </div>
            )}
          </div>

          {/* 3. Nama Pengguna */}
          <div className="space-y-1">
            <label className="block text-xs font-bold text-sky-100">
              3. Nama Anda (Tampil di Daftar Anggota)
            </label>
            <input
              type="text"
              required
              maxLength={12}
              value={setupCallsignInput}
              onChange={(e) => onChangeSetupCallsignInput(e.target.value)}
              placeholder="Contoh: GARUDA-16"
              className="w-full min-h-[42px] px-3 rounded-xl bg-[#071529] border border-[#2563EB] focus:border-[#00E5FF] text-white text-sm font-bold uppercase tracking-wide focus:outline-none"
            />
          </div>

          {/* Tombol Masuk Utama */}
          <button
            type="submit"
            disabled={isConnectingSubmit}
            className="w-full min-h-[48px] rounded-xl cyan-btn-glow text-[#0A192F] font-tactical text-lg font-extrabold tracking-wide flex items-center justify-center gap-2 cursor-pointer disabled:opacity-70 border border-[#00E5FF]"
          >
            <Lock className="w-4 h-4" />
            <span>{isConnectingSubmit ? 'Menyiapkan Suara...' : 'Masuk & Siap Bicara'}</span>
          </button>

          {/* Opsi Tambahan Scan Barcode (Opsional) */}
          <div className="pt-1 text-center">
            <button
              type="button"
              onClick={onToggleSetupScanner}
              className="inline-flex items-center gap-1.5 text-[11px] font-semibold text-sky-200/85 hover:text-[#00E5FF] cursor-pointer py-1"
            >
              <Camera className="w-3.5 h-3.5" />
              <span>{isSetupScannerOpen ? 'Tutup Kamera Barcode' : 'Atau Scan Barcode Teman (Opsional)'}</span>
            </button>

            {isSetupScannerOpen && (
              <div className="mt-2 p-2.5 rounded-xl bg-[#071529] border border-[#2563EB] space-y-2">
                <div className="relative w-full aspect-square max-w-[180px] mx-auto rounded-xl overflow-hidden bg-black border border-[#00E5FF]">
                  <video
                    ref={scannerVideoRef}
                    className="w-full h-full object-cover"
                    muted
                    playsInline
                  />
                  <canvas ref={scannerCanvasRef} className="hidden" />
                </div>
                {scannerError && <p className="text-[11px] text-sky-200">{scannerError}</p>}
                <label className="w-full py-2 px-3 rounded-lg bg-[#0c203d] border border-[#2563EB] text-white text-[11px] font-bold flex items-center justify-center gap-1.5 cursor-pointer">
                  <Upload className="w-3.5 h-3.5 text-[#00E5FF]" />
                  <span>Pilih Gambar Barcode</span>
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
        </form>
      </div>
    </div>
  );
};
