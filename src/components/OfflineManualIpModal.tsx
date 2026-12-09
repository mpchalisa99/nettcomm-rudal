import React, { useState, useEffect } from 'react';
import { RefreshCw, WifiOff, X, AlertTriangle, Check } from 'lucide-react';
import {
  LOCAL_WS_SIGNALING_PORT,
  hasAndroidBridge,
  sanitizeLanIpAddress,
} from '../utils/androidBridge';

interface OfflineManualIpModalProps {
  isOpen: boolean;
  currentIp: string;
  statusMessage: string;
  isDiscovering: boolean;
  onAutoDiscover: () => Promise<string | null>;
  onApplyIp: (validIp: string) => void;
  onClose: () => void;
}

const COMMON_HOTSPOT_IPS = ['192.168.43.1', '192.168.137.1', '192.168.1.1', '10.0.0.1'];

export const OfflineManualIpModal: React.FC<OfflineManualIpModalProps> = ({
  isOpen,
  currentIp,
  statusMessage,
  isDiscovering,
  onAutoDiscover,
  onApplyIp,
  onClose,
}) => {
  const [draftIp, setDraftIp] = useState<string>(currentIp);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const nativeBridgeReady = hasAndroidBridge();

  useEffect(() => {
    if (isOpen) {
      setDraftIp(currentIp);
      setErrorMsg(null);
    }
  }, [isOpen, currentIp]);

  if (!isOpen) return null;

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    const valid = sanitizeLanIpAddress(draftIp);
    if (!valid) {
      setErrorMsg('Format IP tidak valid. Gunakan IPv4 LAN, contoh: 192.168.43.1');
      return;
    }
    setErrorMsg(null);
    onApplyIp(valid);
    onClose();
  };

  return (
    <div className="fixed inset-0 z-50 bg-[#010917]/85 backdrop-blur-xs flex items-center justify-center p-4">
      <div className="w-full max-w-[380px] tactical-panel rounded-2xl p-4 space-y-3 border-2 border-blue-400/85 shadow-[0_0_32px_rgba(59,130,246,0.35)]">
        <div className="flex items-center justify-between gap-2 border-b border-blue-400/30 pb-2">
          <div className="flex items-center gap-2">
            <WifiOff className="w-4 h-4 text-sky-300" />
            <h2 className="font-tactical text-base font-extrabold tracking-wider text-white">
              INPUT IP MASTER (OFFLINE LAN)
            </h2>
          </div>
          <button
            type="button"
            onClick={onClose}
            aria-label="Tutup modal IP Master"
            className="w-7 h-7 rounded-lg bg-[#06214a] border border-blue-400/50 text-blue-100 flex items-center justify-center cursor-pointer hover:bg-[#0a3470]"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        {!nativeBridgeReady && (
          <div className="px-2.5 py-2 rounded-xl bg-blue-950/90 border border-blue-400/65 text-blue-100 font-telemetry text-[10px] leading-snug flex items-start gap-2">
            <AlertTriangle className="w-4 h-4 text-sky-300 shrink-0 mt-0.5" />
            <span>
              Browser biasa terdeteksi (tanpa <strong>AndroidBridge</strong>). Auto-discovery UDP &amp; server lokal penuh memerlukan APK Android Capacitor. Gunakan fallback IP WebSocket manual di bawah.
            </span>
          </div>
        )}

        <form onSubmit={handleSubmit} className="space-y-2.5 font-telemetry">
          <div className="space-y-1">
            <label className="block text-[10.5px] font-bold text-blue-200">
              Alamat IP WebSocket Signaling Master:
            </label>
            <div className="flex items-center gap-1.5">
              <span className="text-[11px] font-bold text-blue-300">ws://</span>
              <input
                type="text"
                inputMode="decimal"
                value={draftIp}
                onChange={(e) => {
                  setDraftIp(e.target.value);
                  if (errorMsg) setErrorMsg(null);
                }}
                placeholder="192.168.43.1"
                className="flex-1 px-2.5 py-2 rounded-xl bg-[#010b1c] border border-blue-400 text-white text-xs font-extrabold tracking-wider focus:outline-none focus:ring-2 focus:ring-blue-400"
              />
              <span className="text-[11px] font-bold text-sky-300">
                :{LOCAL_WS_SIGNALING_PORT}
              </span>
            </div>
            {errorMsg && <p className="text-[10px] text-red-300 font-bold">{errorMsg}</p>}
            <p className="text-[9.5px] text-blue-200/80">{statusMessage}</p>
          </div>

          <div className="grid grid-cols-2 gap-1.5">
            {COMMON_HOTSPOT_IPS.map((ip) => (
              <button
                key={ip}
                type="button"
                onClick={() => {
                  setDraftIp(ip);
                  setErrorMsg(null);
                }}
                className={`py-1.5 px-2 rounded-lg border text-[10px] font-bold cursor-pointer ${
                  draftIp.trim() === ip
                    ? 'bg-blue-500/30 border-blue-300 text-white'
                    : 'bg-[#031633] border-blue-500/35 text-blue-200 hover:border-blue-400/60'
                }`}
              >
                {ip}
              </button>
            ))}
          </div>

          <div className="flex items-center gap-2 pt-1">
            <button
              type="button"
              disabled={isDiscovering}
              onClick={async () => {
                const found = await onAutoDiscover();
                if (found) {
                  setDraftIp(found);
                  setErrorMsg(null);
                }
              }}
              className="flex-1 py-2 px-3 rounded-xl bg-[#06244f] hover:bg-[#0a3673] border border-blue-400/65 text-blue-100 text-[10.5px] font-bold flex items-center justify-center gap-1.5 cursor-pointer"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${isDiscovering ? 'animate-spin' : ''}`} />
              <span>Auto-Discover</span>
            </button>
            <button
              type="submit"
              className="flex-1 py-2 px-3 rounded-xl cyan-btn-glow text-white text-[10.5px] font-extrabold flex items-center justify-center gap-1.5 cursor-pointer border border-blue-200/40"
            >
              <Check className="w-3.5 h-3.5" />
              <span>Sambung WS</span>
            </button>
          </div>
        </form>
      </div>
    </div>
  );
};
