package id.tniau.subdisrudal.tacticalptt;

import android.Manifest;
import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.content.pm.ServiceInfo;
import android.net.wifi.WifiManager;
import android.os.Build;
import android.os.IBinder;
import android.os.PowerManager;
import androidx.core.app.NotificationCompat;
import androidx.core.content.ContextCompat;

/**
 * Android Foreground Service Anti-Putus (Java) untuk DUAL-COMM DISKOMLEKAU.
 * Menjaga mikrofon, sensor VOX, WebSocket LAN, dan koneksi audio tetap aktif
 * saat layar HP dikunci atau aplikasi masuk mode latar belakang.
 */
public class ForegroundPTTService extends Service {

    public static final String ACTION_START = "id.tniau.subdisrudal.tacticalptt.ACTION_START_PTT";
    public static final String ACTION_STOP = "id.tniau.subdisrudal.tacticalptt.ACTION_STOP_PTT";
    public static final String EXTRA_CALLSIGN = "callsign";
    public static final String EXTRA_MODE = "connectionMode";
    public static final String EXTRA_ROLE = "role";
    private static final String CHANNEL_ID = "tactical_ptt_channel";
    private static final int NOTIFICATION_ID = 4086;

    private PowerManager.WakeLock wakeLock;
    private WifiManager.WifiLock wifiLock;

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (intent != null && ACTION_STOP.equals(intent.getAction())) {
            releaseLocks();
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
                stopForeground(STOP_FOREGROUND_REMOVE);
            } else {
                @SuppressWarnings("deprecation")
                boolean remove = true;
                stopForeground(remove);
            }
            stopSelf();
            return START_NOT_STICKY;
        }

        String callsign = (intent != null && intent.getStringExtra(EXTRA_CALLSIGN) != null)
            ? intent.getStringExtra(EXTRA_CALLSIGN)
            : "UNIT";
        String mode = (intent != null && intent.getStringExtra(EXTRA_MODE) != null)
            ? intent.getStringExtra(EXTRA_MODE)
            : "OFFLINE_HOTSPOT";
        String role = (intent != null && intent.getStringExtra(EXTRA_ROLE) != null)
            ? intent.getStringExtra(EXTRA_ROLE)
            : "CLIENT";

        createNotificationChannel();
        Notification notification = buildNotification(callsign, mode, role);

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            int serviceType = ServiceInfo.FOREGROUND_SERVICE_TYPE_MEDIA_PLAYBACK;
            boolean hasRecordAudio = ContextCompat.checkSelfPermission(
                this,
                Manifest.permission.RECORD_AUDIO
            ) == PackageManager.PERMISSION_GRANTED;
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R && hasRecordAudio) {
                serviceType = serviceType | ServiceInfo.FOREGROUND_SERVICE_TYPE_MICROPHONE;
            }
            startForeground(NOTIFICATION_ID, notification, serviceType);
        } else {
            startForeground(NOTIFICATION_ID, notification);
        }

        acquireLocks();
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
        releaseLocks();
        super.onDestroy();
    }

    private void createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            NotificationChannel channel = new NotificationChannel(
                CHANNEL_ID,
                "Tactical PTT Radio Service",
                NotificationManager.IMPORTANCE_LOW
            );
            channel.setDescription("Menjaga koneksi audio PTT & VOX tetap aktif di latar belakang");
            channel.setShowBadge(false);
            NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm != null) {
                nm.createNotificationChannel(channel);
            }
        }
    }

    private Notification buildNotification(String callsign, String mode, String role) {
        Intent launchIntent = getPackageManager().getLaunchIntentForPackage(getPackageName());
        int pendingFlags = (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M)
            ? (PendingIntent.FLAG_UPDATE_CURRENT | PendingIntent.FLAG_IMMUTABLE)
            : PendingIntent.FLAG_UPDATE_CURRENT;
        PendingIntent pendingIntent = launchIntent != null
            ? PendingIntent.getActivity(this, 0, launchIntent, pendingFlags)
            : null;

        String modeLabel = "OFFLINE_HOTSPOT".equals(mode) ? "OFFLINE HOTSPOT LAN" : "ONLINE INTERNET";
        NotificationCompat.Builder builder = new NotificationCompat.Builder(this, CHANNEL_ID)
            .setContentTitle("DUAL-COMM DISKOMLEKAU • " + callsign + " [" + role + "]")
            .setContentText(modeLabel + " aktif — Mic/VOX & audio standby")
            .setSmallIcon(android.R.drawable.ic_btn_speak_now)
            .setOngoing(true)
            .setPriority(NotificationCompat.PRIORITY_LOW);
        if (pendingIntent != null) {
            builder.setContentIntent(pendingIntent);
        }
        return builder.build();
    }

    private void acquireLocks() {
        try {
            if (wakeLock == null) {
                PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
                if (pm != null) {
                    wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "TacticalPTT::RadioWakeLock");
                    if (wakeLock != null) {
                        wakeLock.setReferenceCounted(false);
                        wakeLock.acquire(12L * 60L * 60L * 1000L);
                    }
                }
            }
        } catch (Exception ignored) {
        }

        try {
            if (wifiLock == null) {
                Context appCtx = getApplicationContext();
                WifiManager wm = appCtx != null ? (WifiManager) appCtx.getSystemService(Context.WIFI_SERVICE) : null;
                if (wm != null) {
                    int lockMode = (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q)
                        ? WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                        : WifiManager.WIFI_MODE_FULL_HIGH_PERF;
                    wifiLock = wm.createWifiLock(lockMode, "TacticalPTT::WifiLock");
                    if (wifiLock != null) {
                        wifiLock.setReferenceCounted(false);
                        wifiLock.acquire();
                    }
                }
            }
        } catch (Exception ignored) {
        }
    }

    private void releaseLocks() {
        try {
            if (wakeLock != null && wakeLock.isHeld()) {
                wakeLock.release();
            }
        } catch (Exception ignored) {
        }
        wakeLock = null;

        try {
            if (wifiLock != null && wifiLock.isHeld()) {
                wifiLock.release();
            }
        } catch (Exception ignored) {
        }
        wifiLock = null;
    }
}
