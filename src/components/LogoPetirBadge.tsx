import React from 'react';

interface LogoPetirBadgeProps {
  isOnlineActive: boolean;
  className?: string;
}

export const LogoPetirBadge: React.FC<LogoPetirBadgeProps> = ({
  isOnlineActive,
  className = 'w-9 h-9',
}) => {
  return (
    <div
      className={`relative shrink-0 inline-flex items-center justify-center select-none ${className}`}
      title={
        isOnlineActive
          ? 'Status Koneksi: TERSAMBUNG / ONLINE (Petir Merah Aktif)'
          : 'Status Koneksi: STANDBY'
      }
    >
      <img
        src="/logo-petir.png"
        alt="Logo Petir Komlek"
        className={`w-full h-full object-contain bg-transparent transition-all duration-300 ${
          isOnlineActive
            ? 'drop-shadow-[0_0_8px_rgba(239,68,68,0.6)]'
            : 'drop-shadow-[0_0_8px_rgba(96,165,250,0.65)]'
        }`}
      />
      {isOnlineActive && (
        <img
          src="/logo-petir-red-bolt.png"
          alt=""
          aria-hidden="true"
          className="absolute inset-0 w-full h-full object-contain bg-transparent petir-bolt-red-flash pointer-events-none"
        />
      )}
    </div>
  );
};
