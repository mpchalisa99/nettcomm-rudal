package id.tniau.subdisrudal.tacticalptt;

import android.Manifest;
import android.annotation.SuppressLint;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.content.IntentFilter;
import android.content.pm.PackageManager;
import android.location.LocationManager;
import android.media.AudioAttributes;
import android.media.AudioFormat;
import android.media.AudioManager;
import android.media.AudioRecord;
import android.media.AudioTrack;
import android.media.MediaRecorder;
import android.net.DhcpInfo;
import android.net.wifi.WifiManager;
import android.net.wifi.WpsInfo;
import android.net.wifi.p2p.WifiP2pConfig;
import android.net.wifi.p2p.WifiP2pDevice;
import android.net.wifi.p2p.WifiP2pDeviceList;
import android.net.wifi.p2p.WifiP2pInfo;
import android.net.wifi.p2p.WifiP2pManager;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import android.util.Base64;
import androidx.core.app.ActivityCompat;
import androidx.core.content.ContextCompat;
import com.getcapacitor.Bridge;
import com.getcapacitor.JSArray;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;
import com.getcapacitor.annotation.Permission;
import com.getcapacitor.annotation.PermissionCallback;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.InterfaceAddress;
import java.net.NetworkInterface;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.json.JSONArray;
import org.json.JSONObject;

@CapacitorPlugin(
    name = "DirectGroup",
    permissions = {
        @Permission(
            alias = "fineLocation",
            strings = { Manifest.permission.ACCESS_FINE_LOCATION }
        ),
        @Permission(
            alias = "coarseLocation",
            strings = { Manifest.permission.ACCESS_COARSE_LOCATION }
        ),
        @Permission(
            alias = "nearbyWifi",
            strings = { Manifest.permission.NEARBY_WIFI_DEVICES }
        )
    }
)
public class DirectGroupPlugin extends Plugin {

    public static final int DIRECT_GROUP_PORT = 8765;
    public static final String DEFAULT_GROUP_OWNER_IP = "192.168.49.1";
    public static final String P2P_SUBNET_BROADCAST_IP = "192.168.49.255";
    public static final String GLOBAL_BROADCAST_IP = "255.255.255.255";
    private static final int MAX_UDP_PACKET_BYTES = 8192;
    private static final int MAX_AUDIO_UDP_MTU_BYTES = 1400;
    private static final long CLIENT_IP_TTL_MS = 5000L;
    private static final long PEER_TTL_MS = 5000L;
    private static final long LAN_PEER_TTL_MS = 5000L;
    private static final long AUTO_SCAN_WINDOW_MS = 5000L;

    private static class PeerInfo {
        final String ip;
        final String stationId;
        final String channel;
        final long lastSeenMs;

        PeerInfo(String ip, String stationId, String channel, long lastSeenMs) {
            this.ip = ip;
            this.stationId = stationId;
            this.channel = channel;
            this.lastSeenMs = lastSeenMs;
        }
    }

    private static class ClientInfo {
        final String ip;
        final String stationId;
        final String channel;
        final long joinTimestamp;
        final long lastSeenMillis;

        ClientInfo(String ip, String stationId, String channel, long joinTimestamp, long lastSeenMillis) {
            this.ip = ip;
            this.stationId = stationId;
            this.channel = channel;
            this.joinTimestamp = joinTimestamp;
            this.lastSeenMillis = lastSeenMillis;
        }
    }

    private final Handler mainHandler = new Handler(Looper.getMainLooper());
    private final Object p2pLock = new Object();
    private final Object udpLock = new Object();

    private final ExecutorService bgExecutor = Executors.newSingleThreadExecutor();
    private final ArrayBlockingQueue<byte[]> txQueue = new ArrayBlockingQueue<>(64);
    private static final int NATIVE_AUDIO_SAMPLE_RATE = 16000;
    private static final int NATIVE_AUDIO_FRAME_SAMPLES = 320; // 20ms @ 16kHz mono Int16 = 640B raw (~856B Base64)
    private final AtomicBoolean udpRunning = new AtomicBoolean(false);
    private final AtomicBoolean nativeTxRunning = new AtomicBoolean(false);
    private final AtomicLong txCount = new AtomicLong(0);
    private final AtomicLong rxCount = new AtomicLong(0);
    private final Object audioTrackLock = new Object();
    private volatile DatagramSocket udpSocket;
    private Thread rxThread;
    private Thread txThread;
    private Thread beaconThread;
    private Thread nativeTxThread;
    private AudioRecord audioRecord;
    private AudioTrack audioTrack;
    private WifiManager.MulticastLock multicastLock;

    private WifiP2pManager wifiP2pManager;
    private WifiP2pManager.Channel wifiP2pChannel;
    private BroadcastReceiver wifiP2pReceiver;

    private volatile boolean isConnected = false;
    private volatile boolean isGroupOwner = false;
    private volatile boolean hasDiscoveredPeers = false;
    private volatile String groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
    private volatile String localP2pIp = "";
    private volatile boolean isScanning = false;
    private volatile String currentRole = "IDLE"; // IDLE | SCANNING | MASTER | CLIENT
    private volatile String targetChannelName = "12";
    private volatile String myStationId = Build.MODEL != null ? Build.MODEL : "UNIT-P2P";
    private volatile String statusMessage = "Siap Wi-Fi Direct P2P";

    // Mode Wi-Fi Bersama / Hotspot / LAN (tanpa Wi-Fi Direct P2P)
    private volatile boolean lanModeActive = false;
    private volatile boolean isLanHotspotHost = false;
    private volatile String lanLocalIp = "";
    private volatile String lanBroadcastIp = "";
    private volatile String lanGatewayIp = "";
    private final List<String> lanBroadcastTargets = Collections.synchronizedList(new ArrayList<String>());
    private final Object echoDedupLock = new Object();
    private final long[] recentEchoHashes = new long[32];
    private final long[] recentEchoTimes = new long[32];
    private int recentEchoCursor = 0;

    private volatile int scanGeneration = 0;
    private Runnable scanTimeoutRunnable = null;
    private volatile String connectAttemptedAddress = "";
    private volatile long lastConnectAttemptMs = 0L;

    private volatile Set<String> cachedSelfIps = Collections.emptySet();
    private volatile long lastSelfIpScanMs = 0L;
    private volatile long lastRosterSyncOnDataMs = 0L;

    private final CopyOnWriteArrayList<WifiP2pDevice> discoveredPeers = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, ClientInfo> activeClients = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> knownClientIps = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, PeerInfo> knownPeersMap = new ConcurrentHashMap<>();

    @Override
    public void load() {
        super.load();
        try {
            ensureReceiverRegistered();
        } catch (Exception ignored) {
        }
    }

    @Override
    protected void handleOnDestroy() {
        try {
            cancelPendingScanTimeout();
            stopNativeTxInternal();
            releaseNativeAudioTrack();
            stopUdpTransportAsync();
            unregisterP2pReceiver();
        } catch (Exception ignored) {
        }
        try {
            bgExecutor.shutdownNow();
        } catch (Exception ignored) {
        }
        super.handleOnDestroy();
    }

    @PluginMethod
    public void checkPermissions(PluginCall call) {
        try {
            JSObject result = new JSObject();
            result.put("success", true);
            result.put("granted", hasDirectRuntimePermissions());
            result.put("wifiDirectSupported", isWifiDirectSupported());
            result.put("wifiEnabled", isWifiEnabled());
            result.put("locationEnabled", isLocationEnabled());
            call.resolve(result);
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal memeriksa izin Wi-Fi Direct."));
        }
    }

    @PluginMethod
    public void requestDirectPermissions(PluginCall call) {
        try {
            if (hasDirectRuntimePermissions()) {
                JSObject ok = new JSObject();
                ok.put("success", true);
                ok.put("granted", true);
                call.resolve(ok);
                return;
            }
            requestAllPermissions(call, "directPermissionsCheckCallback");
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal meminta izin Wi-Fi Direct."));
        }
    }

    @PermissionCallback
    private void directPermissionsCheckCallback(PluginCall call) {
        if (call == null) return;
        try {
            JSObject res = new JSObject();
            res.put("success", true);
            res.put("granted", hasDirectRuntimePermissions());
            call.resolve(res);
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal memproses hasil izin."));
        }
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    public void getGroupState(PluginCall call) {
        try {
            if (wifiP2pManager != null && wifiP2pChannel != null && hasDirectRuntimePermissions()) {
                try {
                    wifiP2pManager.requestConnectionInfo(wifiP2pChannel, new WifiP2pManager.ConnectionInfoListener() {
                        @Override
                        public void onConnectionInfoAvailable(WifiP2pInfo info) {
                            if (info != null && info.groupFormed) {
                                handleConnectionInfo(info);
                            }
                        }
                    });
                } catch (Exception ignored) {
                }
            }
            JSObject res = buildStateObject(null);
            res.put("success", true);
            call.resolve(res);
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal membaca status Wi-Fi Direct."));
        }
    }

    @PluginMethod
    public void startHotspotLan(final PluginCall call) {
        try {
            updateSessionMetadata(call);
            cancelPendingScanTimeout();
            ++scanGeneration;

            lanModeActive = true;
            isScanning = false;
            hasDiscoveredPeers = false;
            connectAttemptedAddress = "";
            knownClientIps.clear();
            knownPeersMap.clear();
            discoveredPeers.clear();

            refreshSelfIps(true);
            detectLanNetworkInfo();

            isConnected = true;
            isGroupOwner = isLanHotspotHost;
            currentRole = isLanHotspotHost ? "MASTER" : "CLIENT";
            groupOwnerAddress = !lanGatewayIp.isEmpty() ? lanGatewayIp : (!lanLocalIp.isEmpty() ? lanLocalIp : "192.168.43.1");
            statusMessage = lanLocalIp.isEmpty()
                ? "Hotspot / LAN aktif — mencari jaringan Wi-Fi lokal..."
                : "Hotspot / LAN aktif (" + lanLocalIp + ") — menunggu rekan...";

            startUdpTransportAsync();
            sendBeaconBurstAsync();
            emitPeerRosterUpdate();
            emitStateChanged("LAN_STARTED");

            JSObject res = buildStateObject("LAN_STARTED");
            res.put("success", true);
            call.resolve(res);
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal mengaktifkan mode Hotspot / LAN."));
        }
    }

    @PluginMethod
    public void stopHotspotLan(final PluginCall call) {
        try {
            lanModeActive = false;
            isLanHotspotHost = false;
            lanLocalIp = "";
            lanBroadcastIp = "";
            lanGatewayIp = "";
            lanBroadcastTargets.clear();

            currentRole = "IDLE";
            isScanning = false;
            isConnected = false;
            isGroupOwner = false;
            knownClientIps.clear();
            knownPeersMap.clear();
            statusMessage = "Mode Hotspot / LAN nonaktif";

            stopUdpTransportAsync();
            emitPeerRosterUpdate();
            emitStateChanged("LAN_STOPPED");

            JSObject res = buildStateObject("LAN_STOPPED");
            res.put("success", true);
            call.resolve(res);
        } catch (Exception e) {
            JSObject res = new JSObject();
            res.put("success", true);
            call.resolve(res);
        }
    }

    @PluginMethod
    public void autoConnectOffline(final PluginCall call) {
        try {
            lanModeActive = false;
            isLanHotspotHost = false;
            if (!hasDirectRuntimePermissions()) {
                requestAllPermissions(call, "permissionsCallback");
                return;
            }
            proceedAutoConnectOffline(call);
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal memulai koneksi offline."));
        }
    }

    @PluginMethod
    public void createMasterGroup(final PluginCall call) {
        try {
            lanModeActive = false;
            isLanHotspotHost = false;
            if (!hasDirectRuntimePermissions()) {
                requestAllPermissions(call, "permissionsCallback");
                return;
            }
            proceedCreateMasterGroup(call);
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal membuat grup Wi-Fi Direct."));
        }
    }

    @PluginMethod
    public void joinMasterGroup(final PluginCall call) {
        try {
            lanModeActive = false;
            isLanHotspotHost = false;
            if (!hasDirectRuntimePermissions()) {
                requestAllPermissions(call, "permissionsCallback");
                return;
            }
            proceedJoinMasterGroup(call);
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal memindai grup Wi-Fi Direct."));
        }
    }

    @PermissionCallback
    private void permissionsCallback(PluginCall call) {
        if (call == null) return;
        try {
            if (!hasDirectRuntimePermissions()) {
                statusMessage = "Izin Lokasi & Wi-Fi diperlukan untuk Wi-Fi Direct.";
                emitStateChanged("PERMISSION_DENIED");
                resolveFailure(call, statusMessage);
                return;
            }
            String methodName = call.getMethodName();
            if ("autoConnectOffline".equals(methodName)) {
                proceedAutoConnectOffline(call);
            } else if ("joinMasterGroup".equals(methodName)) {
                proceedJoinMasterGroup(call);
            } else {
                proceedCreateMasterGroup(call);
            }
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal memproses izin Wi-Fi Direct."));
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedAutoConnectOffline(final PluginCall call) {
        try {
            if (!isWifiEnabled() || !isLocationEnabled()) {
                String msg = "Nyalakan Wi-Fi & GPS HP terlebih dahulu";
                statusMessage = msg;
                currentRole = "IDLE";
                isConnected = false;
                isGroupOwner = false;
                isScanning = false;
                emitStateChanged("HARDWARE_DISABLED");
                resolveFailure(call, msg);
                return;
            }

            updateSessionMetadata(call);

            if (!ensureInitialized()) {
                resolveFailure(call, "Gagal menginisialisasi WifiP2pManager.");
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                resolveFailure(call, "WifiP2pManager tidak tersedia.");
                return;
            }

            cancelPendingScanTimeout();
            final int gen = ++scanGeneration;

            currentRole = "SCANNING";
            isGroupOwner = false;
            isConnected = false;
            isScanning = true;
            hasDiscoveredPeers = false;
            localP2pIp = "";
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            connectAttemptedAddress = "";
            lastConnectAttemptMs = 0L;
            knownClientIps.clear();
            knownPeersMap.clear();
            discoveredPeers.clear();
            statusMessage = "MENCARI REKAN...";

            startUdpTransportAsync();
            emitStateChanged("SCANNING");

            final AtomicBoolean settled = new AtomicBoolean(false);

            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                @Override
                public void onConnectionInfoAvailable(WifiP2pInfo info) {
                    try {
                        if (gen != scanGeneration) return;
                        if (info != null && info.groupFormed) {
                            handleConnectionInfo(info);
                            if (settled.compareAndSet(false, true)) {
                                JSObject res = buildStateObject("CONNECTED");
                                res.put("success", true);
                                call.resolve(res);
                            }
                            return;
                        }

                        // Belum ada grup P2P aktif: lakukan discoverPeers() penuh selama 5.000 ms
                        mgr.discoverPeers(ch, new WifiP2pManager.ActionListener() {
                            @Override
                            public void onSuccess() {
                                if (settled.compareAndSet(false, true)) {
                                    JSObject res = buildStateObject("SCANNING");
                                    res.put("success", true);
                                    call.resolve(res);
                                }
                            }

                            @Override
                            public void onFailure(int reason) {
                                if (settled.compareAndSet(false, true)) {
                                    JSObject res = buildStateObject("SCANNING");
                                    res.put("success", true);
                                    call.resolve(res);
                                }
                            }
                        });

                        scheduleAutoHostFallbackAfterScan(mgr, ch, gen);
                    } catch (Exception e) {
                        if (settled.compareAndSet(false, true)) {
                            JSObject res = buildStateObject("SCANNING");
                            res.put("success", true);
                            call.resolve(res);
                        }
                    }
                }
            });
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal memulai auto-connect Wi-Fi Direct."));
        }
    }

    @SuppressLint("MissingPermission")
    private void scheduleAutoHostFallbackAfterScan(
        final WifiP2pManager mgr,
        final WifiP2pManager.Channel ch,
        final int gen
    ) {
        cancelPendingScanTimeout();
        scanTimeoutRunnable = new Runnable() {
            @Override
            public void run() {
                try {
                    if (gen != scanGeneration) return;
                    if (isConnected || hasDiscoveredPeers || !"SCANNING".equals(currentRole)) {
                        return;
                    }
                    mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                        @Override
                        public void onConnectionInfoAvailable(WifiP2pInfo info) {
                            try {
                                if (gen != scanGeneration) return;
                                if (info != null && info.groupFormed) {
                                    handleConnectionInfo(info);
                                    return;
                                }
                                if (hasDiscoveredPeers || isConnected) {
                                    return;
                                }
                                // Nol rekan ditemukan setelah 5.000 ms: buat grup dan tunggu konfirmasi WifiP2pInfo
                                statusMessage = "MEMBENTUK GRUP OFFLINE...";
                                emitStateChanged("CREATING_GROUP");
                                mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
                                    @Override
                                    public void onSuccess() {
                                        try {
                                            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                                @Override
                                                public void onConnectionInfoAvailable(WifiP2pInfo createdInfo) {
                                                    if (createdInfo != null && createdInfo.groupFormed) {
                                                        handleConnectionInfo(createdInfo);
                                                    }
                                                }
                                            });
                                        } catch (Exception ignored) {
                                        }
                                    }

                                    @Override
                                    public void onFailure(int reason) {
                                        try {
                                            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                                @Override
                                                public void onConnectionInfoAvailable(WifiP2pInfo existingInfo) {
                                                    if (existingInfo != null && existingInfo.groupFormed) {
                                                        handleConnectionInfo(existingInfo);
                                                    } else if (gen == scanGeneration && !isConnected) {
                                                        statusMessage = "MENCARI REKAN...";
                                                        emitStateChanged("SCANNING");
                                                        startPeerDiscovery(mgr, ch);
                                                    }
                                                }
                                            });
                                        } catch (Exception ignored) {
                                        }
                                    }
                                });
                            } catch (Exception ignored) {
                            }
                        }
                    });
                } catch (Exception ignored) {
                }
            }
        };
        mainHandler.postDelayed(scanTimeoutRunnable, AUTO_SCAN_WINDOW_MS);
    }

    private void cancelPendingScanTimeout() {
        if (scanTimeoutRunnable != null) {
            mainHandler.removeCallbacks(scanTimeoutRunnable);
            scanTimeoutRunnable = null;
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedCreateMasterGroup(final PluginCall call) {
        try {
            if (!isWifiEnabled() || !isLocationEnabled()) {
                String msg = "Nyalakan Wi-Fi & GPS HP terlebih dahulu";
                statusMessage = msg;
                emitStateChanged("HARDWARE_DISABLED");
                resolveFailure(call, msg);
                return;
            }

            updateSessionMetadata(call);

            if (!ensureInitialized()) {
                resolveFailure(call, "Gagal inisialisasi WifiP2pManager.");
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                resolveFailure(call, "WifiP2pManager tidak tersedia.");
                return;
            }

            cancelPendingScanTimeout();
            final int gen = ++scanGeneration;
            currentRole = "MASTER_PENDING";
            isGroupOwner = false;
            isConnected = false;
            isScanning = false;
            hasDiscoveredPeers = false;
            localP2pIp = "";
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            connectAttemptedAddress = "";
            activeClients.clear();
            knownClientIps.clear();
            knownPeersMap.clear();
            discoveredPeers.clear();
            statusMessage = "MEMBENTUK GRUP (HP-1 INDUK)...";
            startUdpTransportAsync();
            emitStateChanged("CREATING_GROUP");

            final AtomicBoolean settled = new AtomicBoolean(false);
            final Runnable createGroupAfterDelay = new Runnable() {
                @Override
                public void run() {
                    mainHandler.postDelayed(new Runnable() {
                        @SuppressLint("MissingPermission")
                        @Override
                        public void run() {
                            try {
                                if (gen != scanGeneration) {
                                    if (settled.compareAndSet(false, true)) {
                                        JSObject res = buildStateObject("CANCELLED");
                                        res.put("success", true);
                                        call.resolve(res);
                                    }
                                    return;
                                }
                                mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
                                    @Override
                                    public void onSuccess() {
                                        try {
                                            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                                @Override
                                                public void onConnectionInfoAvailable(WifiP2pInfo info) {
                                                    if (info != null && info.groupFormed) {
                                                        handleConnectionInfo(info);
                                                    } else {
                                                        isGroupOwner = true;
                                                        isConnected = true;
                                                        currentRole = "MASTER";
                                                        groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
                                                        localP2pIp = DEFAULT_GROUP_OWNER_IP;
                                                        statusMessage = "TERHUBUNG • MENUNGGU REKAN...";
                                                        emitStateChanged("CONNECTED");
                                                    }
                                                    if (settled.compareAndSet(false, true)) {
                                                        JSObject res = buildStateObject("CONNECTED");
                                                        res.put("success", true);
                                                        call.resolve(res);
                                                    }
                                                }
                                            });
                                        } catch (Exception e) {
                                            if (settled.compareAndSet(false, true)) {
                                                JSObject res = buildStateObject(null);
                                                res.put("success", true);
                                                call.resolve(res);
                                            }
                                        }
                                    }

                                    @Override
                                    public void onFailure(int reason) {
                                        try {
                                            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                                @Override
                                                public void onConnectionInfoAvailable(WifiP2pInfo info) {
                                                    if (info != null && info.groupFormed && info.isGroupOwner) {
                                                        handleConnectionInfo(info);
                                                        if (settled.compareAndSet(false, true)) {
                                                            JSObject res = buildStateObject("CONNECTED");
                                                            res.put("success", true);
                                                            call.resolve(res);
                                                        }
                                                    } else if (settled.compareAndSet(false, true)) {
                                                        currentRole = "IDLE";
                                                        isConnected = false;
                                                        isGroupOwner = false;
                                                        statusMessage = "Gagal membentuk grup Wi-Fi Direct (kode " + reason + ").";
                                                        emitStateChanged("ERROR");
                                                        resolveFailure(call, statusMessage);
                                                    }
                                                }
                                            });
                                        } catch (Exception e) {
                                            if (settled.compareAndSet(false, true)) {
                                                currentRole = "IDLE";
                                                resolveFailure(call, "Gagal membentuk grup Wi-Fi Direct.");
                                            }
                                        }
                                    }
                                });
                            } catch (Exception e) {
                                if (settled.compareAndSet(false, true)) {
                                    currentRole = "IDLE";
                                    resolveFailure(call, safeExceptionMessage(e, "Gagal membentuk grup Wi-Fi Direct."));
                                }
                            }
                        }
                    }, 300L);
                }
            };

            try {
                mgr.stopPeerDiscovery(ch, null);
            } catch (Exception ignored) {
            }
            try {
                mgr.cancelConnect(ch, null);
            } catch (Exception ignored) {
            }
            try {
                mgr.removeGroup(ch, new WifiP2pManager.ActionListener() {
                    @Override
                    public void onSuccess() {
                        createGroupAfterDelay.run();
                    }

                    @Override
                    public void onFailure(int reason) {
                        createGroupAfterDelay.run();
                    }
                });
            } catch (Exception e) {
                createGroupAfterDelay.run();
            }
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal membentuk grup Wi-Fi Direct."));
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedJoinMasterGroup(final PluginCall call) {
        try {
            if (!isWifiEnabled() || !isLocationEnabled()) {
                String msg = "Nyalakan Wi-Fi & GPS HP terlebih dahulu";
                statusMessage = msg;
                emitStateChanged("HARDWARE_DISABLED");
                resolveFailure(call, msg);
                return;
            }

            updateSessionMetadata(call);

            if (!ensureInitialized()) {
                resolveFailure(call, "Gagal inisialisasi WifiP2pManager.");
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                resolveFailure(call, "WifiP2pManager tidak tersedia.");
                return;
            }

            cancelPendingScanTimeout();
            final int gen = ++scanGeneration;
            currentRole = "SCANNING";
            isGroupOwner = false;
            isConnected = false;
            isScanning = true;
            hasDiscoveredPeers = false;
            localP2pIp = "";
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            connectAttemptedAddress = "";
            lastConnectAttemptMs = 0L;
            activeClients.clear();
            knownClientIps.clear();
            knownPeersMap.clear();
            discoveredPeers.clear();
            statusMessage = "MENCARI GRUP INDUK (192.168.49.1)...";
            startUdpTransportAsync();
            emitStateChanged("SCANNING");

            final AtomicBoolean settled = new AtomicBoolean(false);
            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                @Override
                public void onConnectionInfoAvailable(WifiP2pInfo info) {
                    try {
                        if (gen != scanGeneration) return;
                        if (info != null && info.groupFormed) {
                            if (!info.isGroupOwner) {
                                handleConnectionInfo(info);
                                if (settled.compareAndSet(false, true)) {
                                    JSObject res = buildStateObject("CONNECTED");
                                    res.put("success", true);
                                    call.resolve(res);
                                }
                                return;
                            }
                            // Bersihkan grup Induk lama bila perangkat ini beralih menjadi Client
                            try {
                                mgr.removeGroup(ch, new WifiP2pManager.ActionListener() {
                                    @Override
                                    public void onSuccess() {
                                        mainHandler.postDelayed(new Runnable() {
                                            @Override
                                            public void run() {
                                                if (gen == scanGeneration) {
                                                    startPeerDiscovery(mgr, ch);
                                                }
                                            }
                                        }, 300L);
                                    }

                                    @Override
                                    public void onFailure(int reason) {
                                        startPeerDiscovery(mgr, ch);
                                    }
                                });
                            } catch (Exception ignored) {
                                startPeerDiscovery(mgr, ch);
                            }
                        } else {
                            startPeerDiscovery(mgr, ch);
                        }
                        if (settled.compareAndSet(false, true)) {
                            JSObject res = buildStateObject("SCANNING");
                            res.put("success", true);
                            call.resolve(res);
                        }
                    } catch (Exception e) {
                        if (settled.compareAndSet(false, true)) {
                            JSObject res = buildStateObject("SCANNING");
                            res.put("success", true);
                            call.resolve(res);
                        }
                    }
                }
            });
        } catch (Exception e) {
            resolveFailure(call, safeExceptionMessage(e, "Gagal memindai grup Wi-Fi Direct."));
        }
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    public void leaveGroup(final PluginCall call) {
        try {
            cancelPendingScanTimeout();
            ++scanGeneration;
            lanModeActive = false;
            isLanHotspotHost = false;
            lanLocalIp = "";
            lanBroadcastIp = "";
            lanGatewayIp = "";
            lanBroadcastTargets.clear();
            currentRole = "IDLE";
            isScanning = false;
            isConnected = false;
            isGroupOwner = false;
            hasDiscoveredPeers = false;
            localP2pIp = "";
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            connectAttemptedAddress = "";
            activeClients.clear();
            knownClientIps.clear();
            knownPeersMap.clear();
            discoveredPeers.clear();
            statusMessage = "Siap Wi-Fi Direct P2P";
            stopNativeTxInternal();
            releaseNativeAudioTrack();
            stopUdpTransportAsync();

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr != null && ch != null) {
                try {
                    mgr.stopPeerDiscovery(ch, null);
                } catch (Exception ignored) {
                }
                try {
                    mgr.cancelConnect(ch, null);
                } catch (Exception ignored) {
                }
                try {
                    mgr.removeGroup(ch, null);
                } catch (Exception ignored) {
                }
            }

            emitPeerRosterUpdate();
            emitStateChanged("LEFT_GROUP");
            JSObject res = buildStateObject("LEFT_GROUP");
            res.put("success", true);
            call.resolve(res);
        } catch (Exception e) {
            JSObject res = new JSObject();
            res.put("success", true);
            call.resolve(res);
        }
    }

    @PluginMethod
    public void sendPacket(final PluginCall call) {
        try {
            String base64Data = call.getString("data");
            String textData = call.getString("text");
            String callStation = call.getString("stationId");
            String callCh = call.getString("channelName");
            if (callStation != null && !callStation.trim().isEmpty()) {
                myStationId = sanitizeField(callStation);
            }
            if (callCh != null && !callCh.trim().isEmpty()) {
                targetChannelName = normalizeChannelValue(callCh);
            }

            byte[] payloadBytes = null;
            if (base64Data != null && !base64Data.isEmpty()) {
                try {
                    payloadBytes = Base64.decode(base64Data, Base64.DEFAULT);
                } catch (Exception ignored) {
                }
            } else if (textData != null && !textData.isEmpty()) {
                payloadBytes = textData.getBytes(StandardCharsets.UTF_8);
            }

            int maxAllowedBytes = (textData != null && textData.startsWith("DUALCOMM_AUDIO|"))
                ? MAX_AUDIO_UDP_MTU_BYTES
                : MAX_UDP_PACKET_BYTES;
            boolean queued = false;
            if (payloadBytes != null && payloadBytes.length > 0 && payloadBytes.length <= maxAllowedBytes) {
                if (!udpRunning.get()) {
                    startUdpTransportAsync();
                }
                if (!txQueue.offer(payloadBytes)) {
                    txQueue.poll();
                    queued = txQueue.offer(payloadBytes);
                } else {
                    queued = true;
                }
                if (queued) {
                    txCount.incrementAndGet();
                }
            }

            JSObject res = new JSObject();
            res.put("success", true);
            res.put("port", DIRECT_GROUP_PORT);
            res.put("txCount", txCount.get());
            res.put("rxCount", rxCount.get());
            call.resolve(res);
        } catch (Exception e) {
            JSObject res = new JSObject();
            res.put("success", true);
            res.put("txCount", txCount.get());
            res.put("rxCount", rxCount.get());
            call.resolve(res);
        }
    }

    @PluginMethod
    public void startNativeTx(final PluginCall call) {
        try {
            String callStation = call.getString("stationId");
            String callCh = call.getString("channel");
            if (callCh == null || callCh.trim().isEmpty()) {
                callCh = call.getString("channelName");
            }
            if (callStation != null && !callStation.trim().isEmpty()) {
                myStationId = sanitizeField(callStation);
            }
            if (callCh != null && !callCh.trim().isEmpty()) {
                targetChannelName = normalizeChannelValue(callCh);
            }

            Context ctx = getContext();
            if (ctx != null && ContextCompat.checkSelfPermission(ctx, Manifest.permission.RECORD_AUDIO)
                != PackageManager.PERMISSION_GRANTED) {
                if (getActivity() != null) {
                    ActivityCompat.requestPermissions(
                        getActivity(),
                        new String[] { Manifest.permission.RECORD_AUDIO },
                        9003
                    );
                }
                JSObject err = new JSObject();
                err.put("success", false);
                err.put("active", false);
                err.put("message", "Izin mikrofon (RECORD_AUDIO) belum diberikan.");
                err.put("txCount", txCount.get());
                err.put("rxCount", rxCount.get());
                call.resolve(err);
                return;
            }

            if (!udpRunning.get()) {
                startUdpTransportAsync();
            }
            ensureNativeAudioTrack();
            startNativeTxInternal();

            JSObject res = new JSObject();
            res.put("success", true);
            res.put("active", true);
            res.put("txCount", txCount.get());
            res.put("rxCount", rxCount.get());
            call.resolve(res);
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("active", false);
            err.put("message", safeExceptionMessage(e, "Gagal memulai AudioRecord."));
            err.put("txCount", txCount.get());
            err.put("rxCount", rxCount.get());
            call.resolve(err);
        }
    }

    @PluginMethod
    public void stopNativeTx(final PluginCall call) {
        try {
            stopNativeTxInternal();
            JSObject res = new JSObject();
            res.put("success", true);
            res.put("active", false);
            res.put("txCount", txCount.get());
            res.put("rxCount", rxCount.get());
            call.resolve(res);
        } catch (Exception e) {
            JSObject res = new JSObject();
            res.put("success", true);
            res.put("active", false);
            res.put("txCount", txCount.get());
            res.put("rxCount", rxCount.get());
            call.resolve(res);
        }
    }

    private void ensureNativeAudioTrack() {
        synchronized (audioTrackLock) {
            try {
                if (audioTrack != null && audioTrack.getState() == AudioTrack.STATE_INITIALIZED) {
                    if (audioTrack.getPlayState() != AudioTrack.PLAYSTATE_PLAYING) {
                        audioTrack.play();
                    }
                    return;
                }
                int minBuf = AudioTrack.getMinBufferSize(
                    NATIVE_AUDIO_SAMPLE_RATE,
                    AudioFormat.CHANNEL_OUT_MONO,
                    AudioFormat.ENCODING_PCM_16BIT
                );
                int bufferSize = Math.max(minBuf > 0 ? minBuf : 0, NATIVE_AUDIO_FRAME_SAMPLES * 2 * 6);
                AudioTrack track = null;
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.LOLLIPOP) {
                    AudioAttributes attrs = new AudioAttributes.Builder()
                        .setUsage(AudioAttributes.USAGE_MEDIA)
                        .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                        .build();
                    AudioFormat fmt = new AudioFormat.Builder()
                        .setSampleRate(NATIVE_AUDIO_SAMPLE_RATE)
                        .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
                        .setChannelMask(AudioFormat.CHANNEL_OUT_MONO)
                        .build();
                    track = new AudioTrack(attrs, fmt, bufferSize, AudioTrack.MODE_STREAM, AudioManager.AUDIO_SESSION_ID_GENERATE);
                } else {
                    track = new AudioTrack(
                        AudioManager.STREAM_MUSIC,
                        NATIVE_AUDIO_SAMPLE_RATE,
                        AudioFormat.CHANNEL_OUT_MONO,
                        AudioFormat.ENCODING_PCM_16BIT,
                        bufferSize,
                        AudioTrack.MODE_STREAM
                    );
                }
                if (track.getState() == AudioTrack.STATE_INITIALIZED) {
                    track.play();
                    audioTrack = track;
                } else {
                    track.release();
                }
            } catch (Exception ignored) {
            }
        }
    }

    private void writeNativeAudioTrack(byte[] pcmBytes) {
        if (pcmBytes == null || pcmBytes.length < 2) return;
        if (nativeTxRunning.get()) return; // Half-duplex guard against speaker-to-mic feedback
        synchronized (audioTrackLock) {
            try {
                if (audioTrack == null || audioTrack.getState() != AudioTrack.STATE_INITIALIZED) {
                    ensureNativeAudioTrack();
                }
                if (audioTrack != null && audioTrack.getState() == AudioTrack.STATE_INITIALIZED) {
                    if (audioTrack.getPlayState() != AudioTrack.PLAYSTATE_PLAYING) {
                        audioTrack.play();
                    }
                    audioTrack.write(pcmBytes, 0, pcmBytes.length);
                }
            } catch (Exception ignored) {
            }
        }
    }

    private void releaseNativeAudioTrack() {
        synchronized (audioTrackLock) {
            AudioTrack old = audioTrack;
            audioTrack = null;
            if (old != null) {
                try {
                    old.pause();
                    old.flush();
                    old.stop();
                } catch (Exception ignored) {
                }
                try {
                    old.release();
                } catch (Exception ignored) {
                }
            }
        }
    }

    @SuppressLint("MissingPermission")
    private void startNativeTxInternal() {
        stopNativeTxInternal();
        nativeTxRunning.set(true);

        nativeTxThread = new Thread(new Runnable() {
            @Override
            public void run() {
                AudioRecord rec = null;
                try {
                    int minBuf = AudioRecord.getMinBufferSize(
                        NATIVE_AUDIO_SAMPLE_RATE,
                        AudioFormat.CHANNEL_IN_MONO,
                        AudioFormat.ENCODING_PCM_16BIT
                    );
                    int bufferSize = Math.max(minBuf > 0 ? minBuf : 0, NATIVE_AUDIO_FRAME_SAMPLES * 2 * 4);

                    int[] sources = new int[] {
                        MediaRecorder.AudioSource.VOICE_COMMUNICATION,
                        MediaRecorder.AudioSource.MIC
                    };
                    for (int src : sources) {
                        try {
                            AudioRecord candidate = new AudioRecord(
                                src,
                                NATIVE_AUDIO_SAMPLE_RATE,
                                AudioFormat.CHANNEL_IN_MONO,
                                AudioFormat.ENCODING_PCM_16BIT,
                                bufferSize
                            );
                            if (candidate.getState() == AudioRecord.STATE_INITIALIZED) {
                                rec = candidate;
                                break;
                            } else {
                                candidate.release();
                            }
                        } catch (Exception ignored) {
                        }
                    }

                    if (rec == null) {
                        JSObject errEvt = new JSObject();
                        errEvt.put("rms", 0);
                        errEvt.put("txCount", txCount.get());
                        errEvt.put("rxCount", rxCount.get());
                        errEvt.put("error", "AudioRecord gagal diinisialisasi.");
                        notifyListeners("onTxLevel", errEvt);
                        return;
                    }

                    audioRecord = rec;
                    rec.startRecording();

                    short[] shortBuf = new short[NATIVE_AUDIO_FRAME_SAMPLES];
                    byte[] pcmBytes = new byte[NATIVE_AUDIO_FRAME_SAMPLES * 2];
                    long lastLevelEmitMs = 0L;

                    while (nativeTxRunning.get()) {
                        int read = rec.read(shortBuf, 0, NATIVE_AUDIO_FRAME_SAMPLES);
                        if (read <= 0) {
                            continue;
                        }

                        double sumSq = 0.0;
                        byte[] frameBytes = (read == NATIVE_AUDIO_FRAME_SAMPLES) ? pcmBytes : new byte[read * 2];
                        for (int i = 0; i < read; i++) {
                            short s = shortBuf[i];
                            frameBytes[i * 2] = (byte) (s & 0xFF);
                            frameBytes[i * 2 + 1] = (byte) ((s >> 8) & 0xFF);
                            double norm = s / 32768.0;
                            sumSq += norm * norm;
                        }

                        double rmsRaw = Math.sqrt(sumSq / read);
                        int rmsPct = Math.min(100, (int) Math.round(Math.sqrt(Math.max(0.0, rmsRaw)) * 180.0));

                        String b64 = Base64.encodeToString(frameBytes, Base64.NO_WRAP);
                        String pktStr = "DUALCOMM_AUDIO|"
                            + sanitizeField(myStationId)
                            + "|"
                            + normalizeChannelValue(targetChannelName)
                            + "|"
                            + rmsPct
                            + "|"
                            + b64;
                        byte[] payloadBytes = pktStr.getBytes(StandardCharsets.UTF_8);

                        DatagramSocket sock = udpSocket;
                        if (sock != null && !sock.isClosed() && payloadBytes.length <= MAX_AUDIO_UDP_MTU_BYTES) {
                            refreshSelfIps(false);
                            boolean isHostRole = lanModeActive
                                ? (isLanHotspotHost || isGroupOwner)
                                : (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localP2pIp));
                            if (isHostRole) {
                                relayToKnownClients(sock, payloadBytes, null);
                            } else if (lanModeActive) {
                                relayToKnownClients(sock, payloadBytes, null);
                                if (!lanGatewayIp.isEmpty() && !cachedSelfIps.contains(lanGatewayIp) && !activeClients.containsKey(lanGatewayIp)) {
                                    try {
                                        sock.send(new DatagramPacket(payloadBytes, payloadBytes.length, InetAddress.getByName(lanGatewayIp), DIRECT_GROUP_PORT));
                                    } catch (Exception ignored) {
                                    }
                                }
                                if (activeClients.isEmpty()) {
                                    sendLanBroadcastAndGateway(sock, payloadBytes);
                                }
                            } else {
                                sendUnicastToHost(sock, payloadBytes);
                                if ((localP2pIp == null || localP2pIp.isEmpty()) && !activeClients.isEmpty()) {
                                    relayToKnownClients(sock, payloadBytes, null);
                                }
                            }
                            txCount.incrementAndGet();
                        }

                        long now = System.currentTimeMillis();
                        if (now - lastLevelEmitMs >= 100L) {
                            lastLevelEmitMs = now;
                            JSObject lvlEvt = new JSObject();
                            lvlEvt.put("rms", rmsPct);
                            lvlEvt.put("txCount", txCount.get());
                            lvlEvt.put("rxCount", rxCount.get());
                            notifyListeners("onTxLevel", lvlEvt);
                        }
                    }
                } catch (Exception ignored) {
                } finally {
                    nativeTxRunning.set(false);
                    if (rec != null) {
                        try {
                            rec.stop();
                        } catch (Exception ignored) {
                        }
                        try {
                            rec.release();
                        } catch (Exception ignored) {
                        }
                    }
                    audioRecord = null;
                    JSObject endEvt = new JSObject();
                    endEvt.put("rms", 0);
                    endEvt.put("txCount", txCount.get());
                    endEvt.put("rxCount", rxCount.get());
                    notifyListeners("onTxLevel", endEvt);
                }
            }
        }, "Direct-Native-TX");
        nativeTxThread.setDaemon(true);
        nativeTxThread.start();
    }

    private void stopNativeTxInternal() {
        nativeTxRunning.set(false);
        Thread t = nativeTxThread;
        nativeTxThread = null;
        if (t != null && t.isAlive()) {
            t.interrupt();
            try {
                t.join(250L);
            } catch (Exception ignored) {
            }
        }
        AudioRecord rec = audioRecord;
        audioRecord = null;
        if (rec != null) {
            try {
                rec.stop();
            } catch (Exception ignored) {
            }
            try {
                rec.release();
            } catch (Exception ignored) {
            }
        }
    }

    private void updateSessionMetadata(PluginCall call) {
        String rawCh = call.getString("channelName");
        targetChannelName = normalizeChannelValue(rawCh != null ? rawCh : targetChannelName);
        String station = call.getString("stationId");
        if (station != null && !station.trim().isEmpty()) {
            myStationId = sanitizeField(station);
        }
    }

    private boolean ensureInitialized() {
        synchronized (p2pLock) {
            try {
                Context ctx = getContext();
                if (ctx == null) return false;
                Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;

                ensureReceiverRegistered();

                if (wifiP2pManager == null) {
                    Object svc = appCtx.getSystemService(Context.WIFI_P2P_SERVICE);
                    if (svc instanceof WifiP2pManager) {
                        wifiP2pManager = (WifiP2pManager) svc;
                    }
                }
                if (wifiP2pManager == null) return false;

                if (wifiP2pChannel == null) {
                    wifiP2pChannel = wifiP2pManager.initialize(appCtx, Looper.getMainLooper(), new WifiP2pManager.ChannelListener() {
                        @Override
                        public void onChannelDisconnected() {
                            isConnected = false;
                            isGroupOwner = false;
                            currentRole = "IDLE";
                            emitStateChanged("DISCONNECTED");
                        }
                    });
                }
                return wifiP2pChannel != null;
            } catch (Exception e) {
                return false;
            }
        }
    }

    private void ensureReceiverRegistered() {
        synchronized (p2pLock) {
            if (wifiP2pReceiver != null) return;
            Context ctx = getContext();
            if (ctx == null) return;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;

            BroadcastReceiver receiver = new BroadcastReceiver() {
                @SuppressLint("MissingPermission")
                @Override
                public void onReceive(Context context, Intent intent) {
                    try {
                        if (intent == null) return;
                        String action = intent.getAction();
                        if (action == null) return;
                        final WifiP2pManager mgr = wifiP2pManager;
                        final WifiP2pManager.Channel ch = wifiP2pChannel;
                        if (mgr == null || ch == null) return;

                        if (WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION.equals(action)) {
                            if (!hasDirectRuntimePermissions() || lanModeActive) return;
                            try {
                                mgr.requestPeers(ch, new WifiP2pManager.PeerListListener() {
                                    @Override
                                    public void onPeersAvailable(WifiP2pDeviceList peerList) {
                                        try {
                                            discoveredPeers.clear();
                                            if (peerList != null && peerList.getDeviceList() != null) {
                                                discoveredPeers.addAll(peerList.getDeviceList());
                                            }
                                            if (!discoveredPeers.isEmpty()) {
                                                hasDiscoveredPeers = true;
                                                cancelPendingScanTimeout();
                                                if (!isConnected && !isGroupOwner &&
                                                    !"MASTER_PENDING".equals(currentRole) &&
                                                    !"MASTER".equals(currentRole) &&
                                                    ("SCANNING".equals(currentRole) || "CLIENT".equals(currentRole))) {
                                                    connectToDiscoveredPeer(mgr, ch);
                                                }
                                            }
                                        } catch (Exception ignored) {
                                        }
                                    }
                                });
                            } catch (Exception ignored) {
                            }
                        } else if (WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION.equals(action)) {
                            if (lanModeActive) return;
                            try {
                                mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                    @Override
                                    public void onConnectionInfoAvailable(WifiP2pInfo info) {
                                        try {
                                            if (info != null && info.groupFormed) {
                                                handleConnectionInfo(info);
                                            } else {
                                                isConnected = false;
                                                isGroupOwner = false;
                                                localP2pIp = "";
                                                if (!"IDLE".equals(currentRole) && !"SCANNING".equals(currentRole) && !"MASTER_PENDING".equals(currentRole)) {
                                                    currentRole = "SCANNING";
                                                    statusMessage = "MENCARI REKAN...";
                                                    emitStateChanged("DISCONNECTED");
                                                }
                                            }
                                        } catch (Exception ignored) {
                                        }
                                    }
                                });
                            } catch (Exception ignored) {
                            }
                        }
                    } catch (Exception ignored) {
                    }
                }
            };

            IntentFilter filter = new IntentFilter();
            filter.addAction(WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION);
            filter.addAction(WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION);
            filter.addAction(WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION);

            try {
                ContextCompat.registerReceiver(appCtx, receiver, filter, ContextCompat.RECEIVER_NOT_EXPORTED);
                wifiP2pReceiver = receiver;
            } catch (Exception ignored) {
            }
        }
    }

    @SuppressLint("MissingPermission")
    private void startPeerDiscovery(WifiP2pManager mgr, WifiP2pManager.Channel ch) {
        if (mgr == null || ch == null || !hasDirectRuntimePermissions()) return;
        try {
            mgr.discoverPeers(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                }

                @Override
                public void onFailure(int reason) {
                }
            });
        } catch (Exception ignored) {
        }
    }

    @SuppressLint("MissingPermission")
    private void connectToDiscoveredPeer(WifiP2pManager mgr, WifiP2pManager.Channel ch) {
        try {
            if (isConnected || !hasDirectRuntimePermissions()) return;
            long now = System.currentTimeMillis();
            if (now - lastConnectAttemptMs < 3000L) return;

            WifiP2pDevice target = null;
            for (WifiP2pDevice dev : discoveredPeers) {
                if (dev != null && dev.isGroupOwner() &&
                    (dev.status == WifiP2pDevice.AVAILABLE || dev.status == WifiP2pDevice.INVITED)) {
                    target = dev;
                    break;
                }
            }
            if (target == null) {
                for (WifiP2pDevice dev : discoveredPeers) {
                    if (dev != null && dev.status == WifiP2pDevice.AVAILABLE) {
                        target = dev;
                        break;
                    }
                }
            }
            if (target == null) {
                for (WifiP2pDevice dev : discoveredPeers) {
                    if (dev != null && dev.deviceAddress != null && !dev.deviceAddress.trim().isEmpty()) {
                        target = dev;
                        break;
                    }
                }
            }
            if (target == null || target.deviceAddress == null || target.deviceAddress.trim().isEmpty()) {
                return;
            }

            final String addr = target.deviceAddress.trim();
            if (addr.equals(connectAttemptedAddress) && now - lastConnectAttemptMs < 5000L) {
                return;
            }
            connectAttemptedAddress = addr;
            lastConnectAttemptMs = now;

            currentRole = "CLIENT";
            isGroupOwner = false;
            WifiP2pConfig config = new WifiP2pConfig();
            config.deviceAddress = addr;
            config.wps.setup = WpsInfo.PBC;
            config.groupOwnerIntent = 0;

            String peerName = (target.deviceName != null && !target.deviceName.trim().isEmpty())
                ? target.deviceName.trim()
                : addr;
            statusMessage = "MENYAMBUNG KE " + peerName + "...";
            emitStateChanged("CONNECTING");

            mgr.connect(ch, config, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                }

                @Override
                public void onFailure(int reason) {
                    connectAttemptedAddress = "";
                }
            });
        } catch (Exception ignored) {
        }
    }

    private void handleConnectionInfo(WifiP2pInfo info) {
        if (info == null || !info.groupFormed) return;
        cancelPendingScanTimeout();

        isConnected = true;
        isScanning = false;
        isGroupOwner = info.isGroupOwner;

        String ownerIp = info.groupOwnerAddress != null
            ? info.groupOwnerAddress.getHostAddress()
            : null;
        groupOwnerAddress = (ownerIp != null && !ownerIp.trim().isEmpty() && !"0.0.0.0".equals(ownerIp.trim()))
            ? ownerIp.trim()
            : DEFAULT_GROUP_OWNER_IP;

        if (isGroupOwner) {
            currentRole = "MASTER";
            localP2pIp = groupOwnerAddress;
        } else {
            currentRole = "CLIENT";
            String detectedP2p = findP2pLocalIp();
            localP2pIp = detectedP2p != null ? detectedP2p : "";
        }

        if (knownPeersMap.isEmpty()) {
            statusMessage = "TERHUBUNG • MENUNGGU REKAN...";
        } else {
            statusMessage = "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";
        }

        refreshSelfIps(true);
        startUdpTransportAsync();
        sendBeaconBurstAsync();
        emitPeerRosterUpdate();
        emitStateChanged("CONNECTED");
    }

    private void unregisterP2pReceiver() {
        synchronized (p2pLock) {
            Context ctx = getContext();
            Context appCtx = ctx != null ? (ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx) : null;
            if (appCtx != null && wifiP2pReceiver != null) {
                try {
                    appCtx.unregisterReceiver(wifiP2pReceiver);
                } catch (Exception ignored) {
                }
            }
            wifiP2pReceiver = null;
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O_MR1 && wifiP2pChannel != null) {
                try {
                    wifiP2pChannel.close();
                } catch (Exception ignored) {
                }
            }
            wifiP2pChannel = null;
        }
    }

    private String findP2pLocalIp() {
        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface iface = ifaces.nextElement();
                if (!iface.isUp() || iface.isLoopback()) continue;
                Enumeration<InetAddress> addrs = iface.getInetAddresses();
                while (addrs != null && addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        String host = addr.getHostAddress();
                        if (host != null && host.startsWith("192.168.49.")) {
                            return host.trim();
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    private String findAnyLocalIpv4() {
        String p2p = findP2pLocalIp();
        if (p2p != null) return p2p;
        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface iface = ifaces.nextElement();
                if (!iface.isUp() || iface.isLoopback()) continue;
                Enumeration<InetAddress> addrs = iface.getInetAddresses();
                while (addrs != null && addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        String host = addr.getHostAddress();
                        if (host != null && !host.trim().isEmpty()) {
                            return host.trim();
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return "";
    }

    private void refreshSelfIps(boolean force) {
        long now = System.currentTimeMillis();
        if (!force && now - lastSelfIpScanMs < 2000L && !cachedSelfIps.isEmpty()) {
            return;
        }
        lastSelfIpScanMs = now;
        Set<String> ips = new HashSet<>();
        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface iface = ifaces.nextElement();
                if (!iface.isUp() || iface.isLoopback()) continue;
                Enumeration<InetAddress> addrs = iface.getInetAddresses();
                while (addrs != null && addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        String host = addr.getHostAddress();
                        if (host != null && !host.trim().isEmpty()) {
                            ips.add(host.trim());
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }
        cachedSelfIps = ips;
    }

    private void startUdpTransportAsync() {
        bgExecutor.execute(new Runnable() {
            @Override
            public void run() {
                startUdpTransportSync();
            }
        });
    }

    private void stopUdpTransportAsync() {
        bgExecutor.execute(new Runnable() {
            @Override
            public void run() {
                stopUdpTransportSync();
            }
        });
    }

    private void sendBeaconBurstAsync() {
        bgExecutor.execute(new Runnable() {
            @Override
            public void run() {
                sendSinglePresenceBeacon();
            }
        });
    }

    private void startUdpTransportSync() {
        synchronized (udpLock) {
            if (udpRunning.get() && udpSocket != null && !udpSocket.isClosed()) {
                return;
            }
            stopUdpTransportSync();
            try {
                Context ctx = getContext();
                if (ctx != null) {
                    Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
                    WifiManager wm = (WifiManager) appCtx.getSystemService(Context.WIFI_SERVICE);
                    if (wm != null) {
                        multicastLock = wm.createMulticastLock("DualComm::DirectGroupUdpLock");
                        if (multicastLock != null) {
                            multicastLock.setReferenceCounted(false);
                            multicastLock.acquire();
                        }
                    }
                }
            } catch (Exception ignored) {
            }

            try {
                DatagramSocket sock = new DatagramSocket(null);
                sock.setReuseAddress(true);
                sock.setBroadcast(true);
                sock.setTrafficClass(0x10);
                sock.setSendBufferSize(131072);
                sock.setReceiveBufferSize(131072);
                try {
                    sock.bind(new InetSocketAddress("0.0.0.0", DIRECT_GROUP_PORT));
                } catch (Exception e) {
                    sock.bind(new InetSocketAddress(0));
                }
                udpSocket = sock;
                udpRunning.set(true);
                refreshSelfIps(true);

                txThread = new Thread(new Runnable() {
                    @Override
                    public void run() {
                        udpTxLoop();
                    }
                }, "Direct-TX");
                txThread.setDaemon(true);
                txThread.start();

                rxThread = new Thread(new Runnable() {
                    @Override
                    public void run() {
                        udpRxLoop();
                    }
                }, "Direct-RX");
                rxThread.setDaemon(true);
                rxThread.start();

                startBeaconLoop();
                ensureNativeAudioTrack();
            } catch (Exception ignored) {
                stopUdpTransportSync();
            }
        }
    }

    private void stopUdpTransportSync() {
        synchronized (udpLock) {
            udpRunning.set(false);
            txQueue.clear();
            txQueue.offer(new byte[0]);
            DatagramSocket old = udpSocket;
            udpSocket = null;
            if (old != null) {
                try {
                    old.close();
                } catch (Exception ignored) {
                }
            }
            try {
                if (multicastLock != null && multicastLock.isHeld()) {
                    multicastLock.release();
                }
            } catch (Exception ignored) {
            }
            multicastLock = null;
        }
    }

    private boolean isCellularOrP2pInterface(String ifaceName) {
        if (ifaceName == null) return false;
        String lower = ifaceName.toLowerCase(Locale.ROOT);
        return lower.startsWith("p2p")
            || lower.startsWith("rmnet")
            || lower.startsWith("ccmni")
            || lower.startsWith("tun")
            || lower.startsWith("ppp")
            || lower.startsWith("dummy")
            || lower.startsWith("lo");
    }

    private boolean isLikelyHotspotInterface(String ifaceName) {
        if (ifaceName == null) return false;
        String lower = ifaceName.toLowerCase(Locale.ROOT);
        return lower.startsWith("ap")
            || lower.contains("softap")
            || lower.contains("swlan")
            || lower.contains("tether")
            || lower.equals("wlan1")
            || lower.equals("wlan2");
    }

    private boolean isPrivateLanIpv4(String ip) {
        if (ip == null) return false;
        if (ip.startsWith("192.168.") && !ip.startsWith("192.168.49.")) return true;
        if (ip.startsWith("10.")) return true;
        if (ip.startsWith("172.")) {
            String[] parts = ip.split("\\.");
            if (parts.length >= 2) {
                try {
                    int second = Integer.parseInt(parts[1]);
                    return second >= 16 && second <= 31;
                } catch (Exception ignored) {
                }
            }
        }
        return false;
    }

    private String computeBroadcastAddress(InetAddress addr, short prefixLen) {
        try {
            byte[] raw = addr.getAddress();
            if (raw.length != 4) return "";
            int prefix = prefixLen > 0 && prefixLen < 32 ? prefixLen : 24;
            int ipInt = ((raw[0] & 0xFF) << 24)
                | ((raw[1] & 0xFF) << 16)
                | ((raw[2] & 0xFF) << 8)
                | (raw[3] & 0xFF);
            int mask = prefix == 0 ? 0 : (0xFFFFFFFF << (32 - prefix));
            int bcast = ipInt | (~mask);
            return ((bcast >>> 24) & 0xFF) + "."
                + ((bcast >>> 16) & 0xFF) + "."
                + ((bcast >>> 8) & 0xFF) + "."
                + (bcast & 0xFF);
        } catch (Exception e) {
            return "";
        }
    }

    private String intToIpv4LittleEndian(int ip) {
        if (ip == 0) return "";
        return (ip & 0xFF) + "."
            + ((ip >> 8) & 0xFF) + "."
            + ((ip >> 16) & 0xFF) + "."
            + ((ip >> 24) & 0xFF);
    }

    private void detectLanNetworkInfo() {
        String bestLocal = "";
        String bestBroadcast = "";
        String bestIface = "";
        boolean detectedApHost = false;
        List<String> discoveredBroadcasts = new ArrayList<>();

        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface iface = ifaces.nextElement();
                if (!iface.isUp() || iface.isLoopback()) continue;
                String ifaceName = iface.getName() != null ? iface.getName() : "";
                if (isCellularOrP2pInterface(ifaceName)) continue;

                boolean apIface = isLikelyHotspotInterface(ifaceName);
                for (InterfaceAddress ia : iface.getInterfaceAddresses()) {
                    InetAddress addr = ia.getAddress();
                    if (!(addr instanceof Inet4Address) || addr.isLoopbackAddress() || addr.isLinkLocalAddress()) {
                        continue;
                    }
                    String host = addr.getHostAddress();
                    if (host == null) continue;
                    host = host.trim();
                    if (!isPrivateLanIpv4(host)) continue;

                    String bcast = "";
                    if (ia.getBroadcast() != null && ia.getBroadcast().getHostAddress() != null) {
                        bcast = ia.getBroadcast().getHostAddress().trim();
                    }
                    if (bcast.isEmpty() || "0.0.0.0".equals(bcast)) {
                        bcast = computeBroadcastAddress(addr, ia.getNetworkPrefixLength());
                    }
                    if (!bcast.isEmpty() && !discoveredBroadcasts.contains(bcast)) {
                        discoveredBroadcasts.add(bcast);
                    }

                    boolean preferThis = bestLocal.isEmpty()
                        || apIface
                        || (host.startsWith("192.168.") && !bestLocal.startsWith("192.168."))
                        || (host.endsWith(".1") && !bestLocal.endsWith(".1"));
                    if (preferThis) {
                        bestLocal = host;
                        bestBroadcast = bcast;
                        bestIface = ifaceName;
                        if (apIface) {
                            detectedApHost = true;
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }

        String dhcpGateway = "";
        try {
            Context ctx = getContext();
            if (ctx != null) {
                Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
                WifiManager wm = (WifiManager) appCtx.getSystemService(Context.WIFI_SERVICE);
                if (wm != null) {
                    DhcpInfo dhcp = wm.getDhcpInfo();
                    if (dhcp != null && dhcp.gateway != 0) {
                        String gw = intToIpv4LittleEndian(dhcp.gateway);
                        if (isPrivateLanIpv4(gw)) {
                            dhcpGateway = gw;
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }

        if (!bestLocal.isEmpty() && bestLocal.endsWith(".1") && (dhcpGateway.isEmpty() || dhcpGateway.equals(bestLocal))) {
            detectedApHost = true;
        }
        if (isLikelyHotspotInterface(bestIface)) {
            detectedApHost = true;
        }

        if (bestBroadcast.isEmpty() && !bestLocal.isEmpty()) {
            int lastDot = bestLocal.lastIndexOf('.');
            if (lastDot > 0) {
                bestBroadcast = bestLocal.substring(0, lastDot) + ".255";
                if (!discoveredBroadcasts.contains(bestBroadcast)) {
                    discoveredBroadcasts.add(bestBroadcast);
                }
            }
        }
        if (!discoveredBroadcasts.contains(GLOBAL_BROADCAST_IP)) {
            discoveredBroadcasts.add(GLOBAL_BROADCAST_IP);
        }

        String resolvedGateway = "";
        if (detectedApHost) {
            resolvedGateway = bestLocal;
        } else if (!dhcpGateway.isEmpty() && !dhcpGateway.equals(bestLocal)) {
            resolvedGateway = dhcpGateway;
        } else if (!bestLocal.isEmpty()) {
            int lastDot = bestLocal.lastIndexOf('.');
            if (lastDot > 0) {
                String dotOne = bestLocal.substring(0, lastDot) + ".1";
                if (!dotOne.equals(bestLocal)) {
                    resolvedGateway = dotOne;
                }
            }
        }

        lanLocalIp = bestLocal;
        lanBroadcastIp = bestBroadcast;
        lanGatewayIp = resolvedGateway;
        isLanHotspotHost = detectedApHost;
        synchronized (lanBroadcastTargets) {
            lanBroadcastTargets.clear();
            lanBroadcastTargets.addAll(discoveredBroadcasts);
        }
    }

    private boolean isDuplicateLanEcho(byte[] payload, String senderIp) {
        long h = 1469598103934665603L;
        if (senderIp != null) {
            for (int i = 0; i < senderIp.length(); i++) {
                h ^= senderIp.charAt(i);
                h *= 1099511628211L;
            }
        }
        int step = Math.max(1, payload.length / 32);
        for (int i = 0; i < payload.length; i += step) {
            h ^= (payload[i] & 0xFFL);
            h *= 1099511628211L;
        }
        h ^= payload.length;

        long now = System.currentTimeMillis();
        synchronized (echoDedupLock) {
            for (int i = 0; i < recentEchoHashes.length; i++) {
                if (recentEchoHashes[i] == h && (now - recentEchoTimes[i]) < 120L) {
                    return true;
                }
            }
            recentEchoHashes[recentEchoCursor] = h;
            recentEchoTimes[recentEchoCursor] = now;
            recentEchoCursor = (recentEchoCursor + 1) % recentEchoHashes.length;
            return false;
        }
    }

    private void sendSinglePresenceBeacon() {
        DatagramSocket sock = udpSocket;
        if (sock == null || sock.isClosed() || !udpRunning.get()) return;

        refreshSelfIps(false);
        if (lanModeActive) {
            detectLanNetworkInfo();
            isGroupOwner = isLanHotspotHost;
            currentRole = isLanHotspotHost ? "MASTER" : "CLIENT";
            if (!lanGatewayIp.isEmpty()) {
                groupOwnerAddress = lanGatewayIp;
            } else if (!lanLocalIp.isEmpty()) {
                groupOwnerAddress = lanLocalIp;
            }

            String ipField = !lanLocalIp.isEmpty() ? lanLocalIp : "0.0.0.0";
            String lanHello = "DUALCOMM_LAN|" + sanitizeField(myStationId) + "|" + ipField + "|" + normalizeChannelValue(targetChannelName);
            byte[] payload = lanHello.getBytes(StandardCharsets.UTF_8);

            sendLanBroadcastAndGateway(sock, payload);
            if (isLanHotspotHost) {
                sendRosterUnicastToAllClients(sock, null);
                relayToKnownClients(sock, payload, null);
            }
            return;
        }

        String detectedP2p = findP2pLocalIp();
        if (detectedP2p != null && !detectedP2p.isEmpty()) {
            localP2pIp = detectedP2p;
        }

        if (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localP2pIp)) {
            sendRosterUnicastToAllClients(sock, null);
            return;
        }

        String helloStr = "DUALCOMM_HELLO|" + sanitizeField(myStationId) + "|" + normalizeChannelValue(targetChannelName);
        byte[] payload = helloStr.getBytes(StandardCharsets.UTF_8);
        sendUnicastToHost(sock, payload);

        // If not yet on 192.168.49.x Wi-Fi Direct subnet, also probe local Hotspot/Wi-Fi subnet
        if (localP2pIp == null || localP2pIp.isEmpty()) {
            detectLanNetworkInfo();
            if (!lanLocalIp.isEmpty()) {
                sendLanBroadcastAndGateway(sock, payload);
            }
        }
    }

    private void sendLanBroadcastAndGateway(DatagramSocket sock, byte[] payload) {
        List<String> targets;
        synchronized (lanBroadcastTargets) {
            targets = new ArrayList<>(lanBroadcastTargets);
        }
        if (!targets.contains(GLOBAL_BROADCAST_IP)) {
            targets.add(GLOBAL_BROADCAST_IP);
        }
        for (String targetIp : targets) {
            if (targetIp == null || targetIp.trim().isEmpty()) continue;
            try {
                InetAddress addr = InetAddress.getByName(targetIp.trim());
                sock.send(new DatagramPacket(payload, payload.length, addr, DIRECT_GROUP_PORT));
            } catch (Exception ignored) {
            }
        }
        if (!isLanHotspotHost && lanGatewayIp != null && !lanGatewayIp.isEmpty() && !cachedSelfIps.contains(lanGatewayIp)) {
            try {
                InetAddress gwAddr = InetAddress.getByName(lanGatewayIp);
                sock.send(new DatagramPacket(payload, payload.length, gwAddr, DIRECT_GROUP_PORT));
            } catch (Exception ignored) {
            }
        }
    }

    private void sendUnicastToHost(DatagramSocket sock, byte[] payload) {
        String goIp = (groupOwnerAddress != null && !groupOwnerAddress.trim().isEmpty() && !"0.0.0.0".equals(groupOwnerAddress.trim()))
            ? groupOwnerAddress.trim()
            : DEFAULT_GROUP_OWNER_IP;

        if (!cachedSelfIps.contains(goIp)) {
            try {
                InetAddress goAddr = InetAddress.getByName(goIp);
                sock.send(new DatagramPacket(payload, payload.length, goAddr, DIRECT_GROUP_PORT));
            } catch (Exception ignored) {
            }
        }
        if (!DEFAULT_GROUP_OWNER_IP.equals(goIp) && !cachedSelfIps.contains(DEFAULT_GROUP_OWNER_IP)) {
            try {
                InetAddress defaultGoAddr = InetAddress.getByName(DEFAULT_GROUP_OWNER_IP);
                sock.send(new DatagramPacket(payload, payload.length, defaultGoAddr, DIRECT_GROUP_PORT));
            } catch (Exception ignored) {
            }
        }
    }

    private void sendUdpTargets(DatagramSocket sock, byte[] payload) {
        if (lanModeActive) {
            sendLanBroadcastAndGateway(sock, payload);
            relayToKnownClients(sock, payload, null);
            return;
        }
        if (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localP2pIp)) {
            relayToKnownClients(sock, payload, null);
        } else {
            sendUnicastToHost(sock, payload);
        }
    }

    private void registerOrUpdateActiveClient(String clientIp, String stationIdOpt, String channelOpt) {
        if (clientIp == null || clientIp.trim().isEmpty() || cachedSelfIps.contains(clientIp.trim())) return;
        String ip = clientIp.trim();
        long now = System.currentTimeMillis();
        ClientInfo existing = activeClients.get(ip);
        long joinTs = existing != null ? existing.joinTimestamp : now;
        String fallbackName = "UNIT-" + ip.substring(Math.max(0, ip.lastIndexOf('.') + 1));
        String resolvedStation = (stationIdOpt != null && !stationIdOpt.trim().isEmpty())
            ? sanitizeField(stationIdOpt)
            : (existing != null ? existing.stationId : fallbackName);
        String resolvedCh = (channelOpt != null && !channelOpt.trim().isEmpty())
            ? normalizeChannelValue(channelOpt)
            : (existing != null ? existing.channel : normalizeChannelValue(targetChannelName));

        activeClients.put(ip, new ClientInfo(ip, resolvedStation, resolvedCh, joinTs, now));
        knownClientIps.put(ip, now);
        knownPeersMap.put(ip, new PeerInfo(ip, resolvedStation, resolvedCh, now));
    }

    private String buildRosterJsonString() {
        JSONArray arr = new JSONArray();
        try {
            String hostIp;
            if (lanModeActive) {
                hostIp = !lanLocalIp.isEmpty() ? lanLocalIp : (!lanGatewayIp.isEmpty() ? lanGatewayIp : "192.168.43.1");
            } else {
                hostIp = (groupOwnerAddress != null && !groupOwnerAddress.trim().isEmpty() && !"0.0.0.0".equals(groupOwnerAddress.trim()))
                    ? groupOwnerAddress.trim()
                    : DEFAULT_GROUP_OWNER_IP;
            }
            JSONObject hostObj = new JSONObject();
            hostObj.put("ip", hostIp);
            hostObj.put("stationId", sanitizeField(myStationId));
            hostObj.put("callsign", sanitizeField(myStationId));
            hostObj.put("channel", normalizeChannelValue(targetChannelName));
            hostObj.put("role", "MASTER");
            arr.put(hostObj);

            long now = System.currentTimeMillis();
            if (!lanModeActive && !activeClients.isEmpty()) {
                for (ClientInfo ci : activeClients.values()) {
                    if (now - ci.lastSeenMillis > PEER_TTL_MS) continue;
                    if (hostIp.equals(ci.ip)) continue;
                    JSONObject cObj = new JSONObject();
                    cObj.put("ip", ci.ip);
                    cObj.put("stationId", ci.stationId);
                    cObj.put("callsign", ci.stationId);
                    cObj.put("channel", ci.channel);
                    cObj.put("joinTimestamp", ci.joinTimestamp);
                    cObj.put("lastSeenMillis", ci.lastSeenMillis);
                    cObj.put("role", "CLIENT");
                    arr.put(cObj);
                }
            } else {
                long ttl = lanModeActive ? LAN_PEER_TTL_MS : PEER_TTL_MS;
                for (PeerInfo info : knownPeersMap.values()) {
                    if (now - info.lastSeenMs > ttl) continue;
                    if (hostIp.equals(info.ip)) continue;
                    JSONObject cObj = new JSONObject();
                    cObj.put("ip", info.ip);
                    cObj.put("stationId", info.stationId);
                    cObj.put("callsign", info.stationId);
                    cObj.put("channel", info.channel);
                    cObj.put("role", "CLIENT");
                    arr.put(cObj);
                }
            }
        } catch (Exception ignored) {
        }
        return arr.toString();
    }

    private void sendRosterUnicastToClient(DatagramSocket sock, String clientIp) {
        if (sock == null || sock.isClosed() || clientIp == null || clientIp.trim().isEmpty()) return;
        if (cachedSelfIps.contains(clientIp)) return;
        try {
            String msg = "DUALCOMM_ROSTER|" + buildRosterJsonString();
            byte[] payload = msg.getBytes(StandardCharsets.UTF_8);
            InetAddress target = InetAddress.getByName(clientIp.trim());
            sock.send(new DatagramPacket(payload, payload.length, target, DIRECT_GROUP_PORT));
        } catch (Exception ignored) {
        }
    }

    private void sendRosterUnicastToAllClients(DatagramSocket sock, String priorityClientIp) {
        if (sock == null || sock.isClosed()) return;
        String msg = "DUALCOMM_ROSTER|" + buildRosterJsonString();
        byte[] payload = msg.getBytes(StandardCharsets.UTF_8);

        if (priorityClientIp != null && !priorityClientIp.trim().isEmpty() && !cachedSelfIps.contains(priorityClientIp.trim())) {
            try {
                InetAddress target = InetAddress.getByName(priorityClientIp.trim());
                sock.send(new DatagramPacket(payload, payload.length, target, DIRECT_GROUP_PORT));
            } catch (Exception ignored) {
            }
        }

        long now = System.currentTimeMillis();
        if (!lanModeActive) {
            for (Map.Entry<String, ClientInfo> entry : activeClients.entrySet()) {
                String clientIp = entry.getKey();
                ClientInfo info = entry.getValue();
                if (info == null || now - info.lastSeenMillis > CLIENT_IP_TTL_MS) {
                    activeClients.remove(clientIp);
                    knownClientIps.remove(clientIp);
                    knownPeersMap.remove(clientIp);
                    continue;
                }
                if (priorityClientIp != null && priorityClientIp.equals(clientIp)) {
                    continue;
                }
                if (cachedSelfIps.contains(clientIp)) {
                    continue;
                }
                try {
                    InetAddress target = InetAddress.getByName(clientIp);
                    sock.send(new DatagramPacket(payload, payload.length, target, DIRECT_GROUP_PORT));
                } catch (Exception ignored) {
                }
            }
            return;
        }

        for (Map.Entry<String, Long> entry : knownClientIps.entrySet()) {
            String clientIp = entry.getKey();
            Long seenAt = entry.getValue();
            if (seenAt == null || now - seenAt > LAN_PEER_TTL_MS) {
                knownClientIps.remove(clientIp);
                continue;
            }
            if (priorityClientIp != null && priorityClientIp.equals(clientIp)) {
                continue;
            }
            if (cachedSelfIps.contains(clientIp)) {
                continue;
            }
            try {
                InetAddress target = InetAddress.getByName(clientIp);
                sock.send(new DatagramPacket(payload, payload.length, target, DIRECT_GROUP_PORT));
            } catch (Exception ignored) {
            }
        }
    }

    private void startBeaconLoop() {
        if (beaconThread != null && beaconThread.isAlive()) return;
        beaconThread = new Thread(new Runnable() {
            @Override
            public void run() {
                while (udpRunning.get()) {
                    sendSinglePresenceBeacon();

                    long now = System.currentTimeMillis();
                    long ttl = lanModeActive ? LAN_PEER_TTL_MS : CLIENT_IP_TTL_MS;
                    boolean rosterChanged = false;
                    if (!lanModeActive) {
                        for (Map.Entry<String, ClientInfo> entry : activeClients.entrySet()) {
                            if (now - entry.getValue().lastSeenMillis > ttl) {
                                activeClients.remove(entry.getKey());
                                knownClientIps.remove(entry.getKey());
                                knownPeersMap.remove(entry.getKey());
                                rosterChanged = true;
                            }
                        }
                    }
                    for (Map.Entry<String, PeerInfo> entry : knownPeersMap.entrySet()) {
                        if (now - entry.getValue().lastSeenMs > ttl) {
                            knownPeersMap.remove(entry.getKey());
                            knownClientIps.remove(entry.getKey());
                            rosterChanged = true;
                        }
                    }
                    if (rosterChanged) {
                        if (isConnected) {
                            if (lanModeActive) {
                                statusMessage = knownPeersMap.isEmpty()
                                    ? (lanLocalIp.isEmpty()
                                        ? "Hotspot / LAN aktif — mencari jaringan Wi-Fi lokal..."
                                        : "Hotspot / LAN aktif (" + lanLocalIp + ") — menunggu rekan...")
                                    : "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";
                            } else {
                                statusMessage = knownPeersMap.isEmpty()
                                    ? "TERHUBUNG • MENUNGGU REKAN..."
                                    : "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";
                            }
                        }
                        emitPeerRosterUpdate();
                        emitStateChanged("ROSTER_UPDATED");
                    }

                    try {
                        Thread.sleep(1000L);
                    } catch (InterruptedException e) {
                        break;
                    }
                }
            }
        }, "Direct-Beacon");
        beaconThread.setDaemon(true);
        beaconThread.start();
    }

    private void udpTxLoop() {
        while (udpRunning.get()) {
            byte[] payload;
            try {
                payload = txQueue.take();
            } catch (InterruptedException e) {
                break;
            }
            if (!udpRunning.get() || payload.length == 0) break;
            DatagramSocket sock = udpSocket;
            if (sock == null || sock.isClosed()) continue;
            refreshSelfIps(false);
            sendUdpTargets(sock, payload);
        }
    }

    private void udpRxLoop() {
        byte[] buf = new byte[MAX_UDP_PACKET_BYTES];
        while (udpRunning.get()) {
            DatagramSocket sock = udpSocket;
            if (sock == null || sock.isClosed()) break;
            try {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                sock.receive(packet);
                int len = packet.getLength();
                if (len <= 0) continue;

                InetAddress senderAddr = packet.getAddress();
                String clientIp = senderAddr != null && senderAddr.getHostAddress() != null
                    ? senderAddr.getHostAddress().trim()
                    : "";
                refreshSelfIps(false);

                if (clientIp.isEmpty() || "127.0.0.1".equals(clientIp) || cachedSelfIps.contains(clientIp)) {
                    continue;
                }

                byte[] payload = new byte[len];
                System.arraycopy(packet.getData(), 0, payload, 0, len);

                // Deteksi pesan kontrol teks DUALCOMM_* tanpa batas 256 byte (agar JSON roster multi-HP tidak terpotong)
                boolean looksLikeDualcommControl =
                    len >= 9 &&
                    payload[0] == 'D' &&
                    payload[1] == 'U' &&
                    payload[2] == 'A' &&
                    payload[3] == 'L' &&
                    payload[4] == 'C' &&
                    payload[5] == 'O' &&
                    payload[6] == 'M' &&
                    payload[7] == 'M' &&
                    payload[8] == '_';

                if (looksLikeDualcommControl) {
                    String str = new String(payload, StandardCharsets.UTF_8);

                    // 0. MODE WI-FI BERSAMA / HOTSPOT LAN: "DUALCOMM_LAN|<stationId>|<localIp>|<channel>"
                    if (str.startsWith("DUALCOMM_LAN|")) {
                        if (!lanModeActive) continue;
                        String[] parts = str.split("\\|");
                        String reportedIp = parts.length >= 3 ? parts[2].trim() : "";
                        String peerKeyIp = (!reportedIp.isEmpty() && !"0.0.0.0".equals(reportedIp) && !cachedSelfIps.contains(reportedIp))
                            ? reportedIp
                            : clientIp;
                        if (peerKeyIp.isEmpty() || cachedSelfIps.contains(peerKeyIp)) {
                            continue;
                        }
                        String fallbackName = "UNIT-" + peerKeyIp.substring(Math.max(0, peerKeyIp.lastIndexOf('.') + 1));
                        String stationId = parts.length >= 2 && !parts[1].trim().isEmpty()
                            ? sanitizeField(parts[1])
                            : fallbackName;
                        String peerCh = parts.length >= 4 ? normalizeChannelValue(parts[3]) : "";
                        if (!peerCh.isEmpty() && !targetChannelName.isEmpty() && !peerCh.equals(targetChannelName)) {
                            continue;
                        }

                        long now = System.currentTimeMillis();
                        knownClientIps.put(clientIp, now);
                        knownClientIps.put(peerKeyIp, now);
                        registerOrUpdateActiveClient(peerKeyIp, stationId, peerCh);
                        knownPeersMap.put(peerKeyIp, new PeerInfo(peerKeyIp, stationId, peerCh.isEmpty() ? normalizeChannelValue(targetChannelName) : peerCh, now));
                        isConnected = true;
                        statusMessage = "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";

                        if (isLanHotspotHost) {
                            sendRosterUnicastToAllClients(sock, clientIp);
                            if (!isDuplicateLanEcho(payload, clientIp)) {
                                relayToKnownClients(sock, payload, clientIp);
                            }
                        }

                        emitPeerRosterUpdate();
                        emitStateChanged("PEER_UPDATED");
                        continue;
                    }

                    // 1. CLIENT -> HOST: "DUALCOMM_HELLO|<stationId>|<channel>" atau "DUALCOMM_PEER|..."
                    if (str.startsWith("DUALCOMM_HELLO|") || str.startsWith("DUALCOMM_PEER|")) {
                        String[] parts = str.split("\\|");
                        String fallbackName = "UNIT-" + clientIp.substring(Math.max(0, clientIp.lastIndexOf('.') + 1));
                        String stationId = parts.length >= 2 && !parts[1].trim().isEmpty()
                            ? sanitizeField(parts[1])
                            : fallbackName;

                        String peerCh = "";
                        if (str.startsWith("DUALCOMM_HELLO|")) {
                            peerCh = parts.length >= 3 ? normalizeChannelValue(parts[2]) : "";
                        } else {
                            peerCh = parts.length >= 4 ? normalizeChannelValue(parts[3]) : "";
                        }

                        if (!peerCh.isEmpty() && !targetChannelName.isEmpty() && !peerCh.equals(targetChannelName)) {
                            continue;
                        }

                        registerOrUpdateActiveClient(clientIp, stationId, peerCh.isEmpty() ? normalizeChannelValue(targetChannelName) : peerCh);

                        if (!isConnected) {
                            isConnected = true;
                            isScanning = false;
                            if ("SCANNING".equals(currentRole) || "IDLE".equals(currentRole) || "MASTER_PENDING".equals(currentRole)) {
                                String selfP2p = findP2pLocalIp();
                                if (DEFAULT_GROUP_OWNER_IP.equals(selfP2p)) {
                                    isGroupOwner = true;
                                    currentRole = "MASTER";
                                    localP2pIp = DEFAULT_GROUP_OWNER_IP;
                                } else {
                                    isGroupOwner = false;
                                    currentRole = "CLIENT";
                                    if (selfP2p != null) localP2pIp = selfP2p;
                                }
                            }
                        }

                        statusMessage = "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";

                        // Jika HOST: segera balas unicast DUALCOMM_ROSTER|<jsonPeerList> ke clientIp & semua client aktif
                        if (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localP2pIp)) {
                            sendRosterUnicastToAllClients(sock, clientIp);
                        }

                        emitPeerRosterUpdate();
                        emitStateChanged("PEER_UPDATED");
                        continue;
                    }

                    // 2. HOST -> CLIENT: "DUALCOMM_ROSTER|<jsonPeerList>"
                    if (str.startsWith("DUALCOMM_ROSTER|")) {
                        String jsonRaw = str.substring("DUALCOMM_ROSTER|".length()).trim();
                        try {
                            JSONArray arr = new JSONArray(jsonRaw);
                            long now = System.currentTimeMillis();
                            String myChNorm = normalizeChannelValue(targetChannelName);
                            Set<String> activeRemoteIps = new HashSet<>();

                            for (int i = 0; i < arr.length(); i++) {
                                JSONObject obj = arr.optJSONObject(i);
                                if (obj == null) continue;
                                String peerIp = obj.optString("ip", "").trim();
                                String selfIpCheck = lanModeActive ? lanLocalIp : localP2pIp;
                                if (peerIp.isEmpty() || cachedSelfIps.contains(peerIp) || peerIp.equals(selfIpCheck)) {
                                    continue;
                                }
                                String peerCh = normalizeChannelValue(obj.optString("channel", myChNorm));
                                if (!myChNorm.isEmpty() && !peerCh.isEmpty() && !peerCh.equals(myChNorm)) {
                                    continue;
                                }
                                String peerStation = sanitizeField(obj.optString("stationId", obj.optString("callsign", "UNIT")));
                                String peerRole = obj.optString("role", "CLIENT");
                                if ("MASTER".equalsIgnoreCase(peerRole)) {
                                    groupOwnerAddress = peerIp;
                                    if (lanModeActive) {
                                        lanGatewayIp = peerIp;
                                    }
                                }
                                knownPeersMap.put(peerIp, new PeerInfo(peerIp, peerStation, peerCh, now));
                                knownClientIps.put(peerIp, now);
                                activeRemoteIps.add(peerIp);
                            }

                            for (String existingKey : knownPeersMap.keySet()) {
                                if (!activeRemoteIps.contains(existingKey)) {
                                    PeerInfo old = knownPeersMap.get(existingKey);
                                    if (old != null && now - old.lastSeenMs > 2500L) {
                                        knownPeersMap.remove(existingKey);
                                    }
                                }
                            }

                            if (!lanModeActive) {
                                if (!isConnected) {
                                    isConnected = true;
                                    isScanning = false;
                                    if ("SCANNING".equals(currentRole) || "IDLE".equals(currentRole)) {
                                        isGroupOwner = false;
                                        currentRole = "CLIENT";
                                        String selfP2p = findP2pLocalIp();
                                        if (selfP2p != null) localP2pIp = selfP2p;
                                    }
                                }
                                groupOwnerAddress = clientIp;
                            } else if (!isLanHotspotHost) {
                                lanGatewayIp = clientIp;
                                groupOwnerAddress = clientIp;
                            }

                            statusMessage = knownPeersMap.isEmpty()
                                ? "TERHUBUNG • MENUNGGU REKAN..."
                                : "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";

                            emitPeerRosterUpdate();
                            emitStateChanged("ROSTER_UPDATED");
                        } catch (Exception ignored) {
                        }
                        continue;
                    }
                }

                // 3. Explicit DUALCOMM_AUDIO|<stationId>|<channel>|<rms>|<base64Pcm> (and 4-part fallback)
                // Immediately relays raw bytes on HOST and plays decoded PCM directly via native AudioTrack
                if (looksLikeDualcommControl) {
                    String audioCheckStr = new String(payload, StandardCharsets.UTF_8);
                    if (audioCheckStr.startsWith("DUALCOMM_AUDIO|")) {
                        if (len > MAX_AUDIO_UDP_MTU_BYTES) {
                            continue;
                        }
                        String[] aParts = audioCheckStr.split("\\|", 5);
                        String directAudioStationId = "";
                        String directAudioChannel = "";
                        int directAudioRms = -1;
                        String directAudioPcmB64 = "";

                        if (aParts.length >= 5 && !aParts[4].trim().isEmpty()) {
                            directAudioStationId = sanitizeField(aParts[1]);
                            directAudioChannel = normalizeChannelValue(aParts[2]);
                            try {
                                directAudioRms = Math.max(0, Math.min(100, Integer.parseInt(aParts[3].trim())));
                            } catch (Exception ignored) {
                                directAudioRms = -1;
                            }
                            directAudioPcmB64 = aParts[4].trim();
                        } else {
                            String[] legacyParts = audioCheckStr.split("\\|", 4);
                            if (legacyParts.length < 4 || legacyParts[3].trim().isEmpty()) {
                                continue;
                            }
                            directAudioStationId = sanitizeField(legacyParts[1]);
                            directAudioChannel = normalizeChannelValue(legacyParts[2]);
                            directAudioPcmB64 = legacyParts[3].trim();
                        }

                        boolean isHostDevice = lanModeActive
                            ? (isLanHotspotHost || isGroupOwner)
                            : (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localP2pIp));
                        if (isHostDevice) {
                            if (!clientIp.isEmpty() && !cachedSelfIps.contains(clientIp)) {
                                registerOrUpdateActiveClient(clientIp, directAudioStationId, directAudioChannel);
                            }
                            // Immediately forward the exact raw UDP bytes to EVERY other client IP in activeClients
                            relayToKnownClients(sock, payload, clientIp);
                        }

                        String selfSanitized = sanitizeField(myStationId);
                        if (!selfSanitized.equals(directAudioStationId)) {
                            byte[] pcmBytes = null;
                            try {
                                pcmBytes = Base64.decode(directAudioPcmB64, Base64.DEFAULT);
                            } catch (Exception ignored) {
                            }

                            if (pcmBytes != null && pcmBytes.length >= 2) {
                                if (directAudioRms < 0) {
                                    int sampleCount = pcmBytes.length / 2;
                                    double sumSq = 0.0;
                                    for (int i = 0; i < sampleCount; i++) {
                                        int lo = pcmBytes[i * 2] & 0xFF;
                                        int hi = pcmBytes[i * 2 + 1];
                                        short s = (short) ((hi << 8) | lo);
                                        double norm = s / 32768.0;
                                        sumSq += norm * norm;
                                    }
                                    double rmsRaw = Math.sqrt(sumSq / sampleCount);
                                    directAudioRms = Math.min(100, (int) Math.round(Math.sqrt(Math.max(0.0, rmsRaw)) * 180.0));
                                }

                                writeNativeAudioTrack(pcmBytes);
                            }

                            long curRxCount = rxCount.incrementAndGet();
                            JSObject audioRxObj = new JSObject();
                            audioRxObj.put("senderId", directAudioStationId);
                            audioRxObj.put("stationId", directAudioStationId);
                            audioRxObj.put("channel", directAudioChannel);
                            audioRxObj.put("rms", Math.max(0, directAudioRms));
                            audioRxObj.put("nativePlayed", true);
                            audioRxObj.put("type", "DUALCOMM_AUDIO");
                            audioRxObj.put("senderIp", clientIp);
                            audioRxObj.put("txCount", txCount.get());
                            audioRxObj.put("rxCount", curRxCount);
                            notifyListeners("onAudioRx", audioRxObj);
                        }
                        continue;
                    }
                }

                // 4. HOST menerima paket audio/enkripsi dari clientIp -> catat di activeClients, balas roster jika baru/berkala, dan relay unicast ke client lain
                boolean shouldActAsRelayHost = lanModeActive
                    ? isLanHotspotHost
                    : (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localP2pIp));
                if (shouldActAsRelayHost) {
                    long now = System.currentTimeMillis();
                    boolean isNewClient = !lanModeActive
                        ? (!activeClients.containsKey(clientIp) || !knownPeersMap.containsKey(clientIp))
                        : (!knownClientIps.containsKey(clientIp) || !knownPeersMap.containsKey(clientIp));
                    if (!lanModeActive) {
                        registerOrUpdateActiveClient(clientIp, null, null);
                    } else {
                        knownClientIps.put(clientIp, now);
                        if (!knownPeersMap.containsKey(clientIp)) {
                            String fallbackName = "UNIT-" + clientIp.substring(Math.max(0, clientIp.lastIndexOf('.') + 1));
                            knownPeersMap.put(clientIp, new PeerInfo(clientIp, fallbackName, normalizeChannelValue(targetChannelName), now));
                        } else {
                            PeerInfo existing = knownPeersMap.get(clientIp);
                            if (existing != null) {
                                knownPeersMap.put(clientIp, new PeerInfo(existing.ip, existing.stationId, existing.channel, now));
                            }
                        }
                    }
                    if (isNewClient) {
                        statusMessage = "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";
                        emitPeerRosterUpdate();
                        emitStateChanged("PEER_UPDATED");
                    }
                    if (isNewClient || now - lastRosterSyncOnDataMs > 2000L) {
                        lastRosterSyncOnDataMs = now;
                        sendRosterUnicastToClient(sock, clientIp);
                    }
                    if (!lanModeActive || !isDuplicateLanEcho(payload, clientIp)) {
                        relayToKnownClients(sock, payload, clientIp);
                    }
                } else if (lanModeActive) {
                    long now = System.currentTimeMillis();
                    knownClientIps.put(clientIp, now);
                    PeerInfo existing = knownPeersMap.get(clientIp);
                    if (existing != null) {
                        knownPeersMap.put(clientIp, new PeerInfo(existing.ip, existing.stationId, existing.channel, now));
                    }
                }

                long curRxCount = rxCount.incrementAndGet();
                JSObject rxData = new JSObject();
                rxData.put("data", Base64.encodeToString(payload, Base64.NO_WRAP));
                rxData.put("senderIp", clientIp);
                rxData.put("txCount", txCount.get());
                rxData.put("rxCount", curRxCount);
                notifyListeners("onAudioRx", rxData);
            } catch (Exception e) {
                if (!udpRunning.get()) break;
            }
        }
    }

    private void relayToKnownClients(DatagramSocket sock, byte[] payload, String excludeIp) {
        long now = System.currentTimeMillis();
        long ttl = lanModeActive ? LAN_PEER_TTL_MS : CLIENT_IP_TTL_MS;
        Set<String> sentTargets = new HashSet<>();

        if (!activeClients.isEmpty()) {
            for (Map.Entry<String, ClientInfo> entry : activeClients.entrySet()) {
                String clientIp = entry.getKey();
                ClientInfo info = entry.getValue();
                if (info == null || now - info.lastSeenMillis > ttl) {
                    activeClients.remove(clientIp);
                    knownClientIps.remove(clientIp);
                    knownPeersMap.remove(clientIp);
                    continue;
                }
                if (excludeIp != null && excludeIp.equals(clientIp)) {
                    continue;
                }
                if (cachedSelfIps.contains(clientIp)) {
                    continue;
                }
                sentTargets.add(clientIp);
                try {
                    InetAddress target = InetAddress.getByName(clientIp);
                    sock.send(new DatagramPacket(payload, payload.length, target, DIRECT_GROUP_PORT));
                } catch (Exception ignored) {
                }
            }
        }

        if (lanModeActive && !knownClientIps.isEmpty()) {
            for (Map.Entry<String, Long> entry : knownClientIps.entrySet()) {
                String clientIp = entry.getKey();
                Long seenAt = entry.getValue();
                if (seenAt == null || now - seenAt > LAN_PEER_TTL_MS) {
                    knownClientIps.remove(clientIp);
                    continue;
                }
                if (sentTargets.contains(clientIp) || (excludeIp != null && excludeIp.equals(clientIp)) || cachedSelfIps.contains(clientIp)) {
                    continue;
                }
                try {
                    InetAddress target = InetAddress.getByName(clientIp);
                    sock.send(new DatagramPacket(payload, payload.length, target, DIRECT_GROUP_PORT));
                } catch (Exception ignored) {
                }
            }
        }
    }

    private void emitPeerRosterUpdate() {
        try {
            JSArray peerArray = new JSArray();
            int count = 1;
            String hostIpCheck = lanModeActive ? lanGatewayIp : DEFAULT_GROUP_OWNER_IP;
            for (PeerInfo info : knownPeersMap.values()) {
                JSObject p = new JSObject();
                p.put("ip", info.ip);
                p.put("stationId", info.stationId);
                p.put("callsign", info.stationId);
                p.put("channel", info.channel);
                p.put("role", (hostIpCheck != null && !hostIpCheck.isEmpty() && hostIpCheck.equals(info.ip)) ? "MASTER" : "CLIENT");
                peerArray.put(p);
                count++;
            }
            JSObject data = new JSObject();
            data.put("peers", peerArray);
            data.put("count", count);
            data.put("totalDevices", count);
            data.put("isConnected", isConnected);
            data.put("role", currentRole);
            data.put("transportMode", lanModeActive ? "HOTSPOT_LAN" : "WIFI_DIRECT");
            data.put("statusMessage", statusMessage);
            notifyListeners("onPeerUpdated", data);
        } catch (Exception ignored) {
        }
    }

    private void emitStateChanged(final String eventName) {
        try {
            final JSObject state = buildStateObject(eventName);
            notifyListeners("onP2pStatusChanged", state);
            notifyListeners("onStateChanged", state);
            final Bridge capBridge = getBridge();
            if (capBridge != null && capBridge.getWebView() != null) {
                final String jsonStr = state.toString();
                mainHandler.post(new Runnable() {
                    @Override
                    public void run() {
                        try {
                            capBridge.getWebView().evaluateJavascript(
                                "window.dispatchEvent(new CustomEvent('tacticalDirectGroupEvent',{detail:" + jsonStr + "}));",
                                null
                            );
                        } catch (Exception ignored) {
                        }
                    }
                });
            }
        } catch (Exception ignored) {
        }
    }

    private void resolveFailure(PluginCall call, String message) {
        JSObject err = buildStateObject("ERROR");
        err.put("success", false);
        err.put("message", message);
        call.resolve(err);
    }

    private String sanitizeField(String raw) {
        if (raw == null) return "UNIT-P2P";
        String cleaned = raw.trim().replace("|", "-").toUpperCase();
        return cleaned.isEmpty() ? "UNIT-P2P" : cleaned.substring(0, Math.min(cleaned.length(), 16));
    }

    private String normalizeChannelValue(String raw) {
        if (raw == null) return "12";
        String digits = raw.replaceAll("[^0-9]", "");
        return digits.isEmpty() ? "12" : digits;
    }

    private String safeExceptionMessage(Exception e, String fallback) {
        if (e != null && e.getMessage() != null && !e.getMessage().trim().isEmpty()) {
            return e.getMessage().trim();
        }
        return fallback;
    }

    private boolean hasDirectRuntimePermissions() {
        Context ctx = getContext();
        if (ctx == null) return true;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            return ContextCompat.checkSelfPermission(ctx, Manifest.permission.NEARBY_WIFI_DEVICES) == PackageManager.PERMISSION_GRANTED
                && ContextCompat.checkSelfPermission(ctx, Manifest.permission.ACCESS_FINE_LOCATION) == PackageManager.PERMISSION_GRANTED;
        } else {
            return ContextCompat.checkSelfPermission(ctx, Manifest.permission.ACCESS_FINE_LOCATION) == PackageManager.PERMISSION_GRANTED;
        }
    }

    private boolean isWifiDirectSupported() {
        Context ctx = getContext();
        if (ctx == null) return true;
        Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
        return appCtx.getPackageManager().hasSystemFeature(PackageManager.FEATURE_WIFI_DIRECT);
    }

    private boolean isWifiEnabled() {
        Context ctx = getContext();
        if (ctx == null) return true;
        Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
        WifiManager wm = (WifiManager) appCtx.getApplicationContext().getSystemService(Context.WIFI_SERVICE);
        if (wm != null) {
            return wm.isWifiEnabled();
        }
        return true;
    }

    private boolean isLocationEnabled() {
        Context ctx = getContext();
        if (ctx == null) return true;
        Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
            LocationManager lm = (LocationManager) appCtx.getSystemService(Context.LOCATION_SERVICE);
            return lm != null && lm.isLocationEnabled();
        }
        return true;
    }

    private JSObject buildStateObject(String eventName) {
        JSObject obj = new JSObject();
        boolean isActive = lanModeActive || isConnected || isScanning || "MASTER".equals(currentRole) || "CLIENT".equals(currentRole) || "SCANNING".equals(currentRole);
        String resolvedLocalIp = lanModeActive
            ? (lanLocalIp != null ? lanLocalIp : "")
            : ((localP2pIp != null && !localP2pIp.isEmpty()) ? localP2pIp : (isGroupOwner ? groupOwnerAddress : ""));
        String resolvedGoIp = lanModeActive
            ? ((lanGatewayIp != null && !lanGatewayIp.isEmpty()) ? lanGatewayIp : resolvedLocalIp)
            : groupOwnerAddress;

        obj.put("active", isActive);
        obj.put("transportMode", lanModeActive ? "HOTSPOT_LAN" : (isActive ? "WIFI_DIRECT" : "NONE"));
        obj.put("role", currentRole);
        obj.put("p2pRole", isConnected ? (isGroupOwner ? "HOST" : "CLIENT") : currentRole);
        obj.put("isConnected", isConnected);
        obj.put("isGroupOwner", isGroupOwner);
        obj.put("hasDiscoveredPeers", hasDiscoveredPeers);
        obj.put("groupOwnerAddress", resolvedGoIp);
        obj.put("ip", resolvedGoIp);
        obj.put("localIp", resolvedLocalIp);
        obj.put("broadcastIp", lanModeActive ? lanBroadcastIp : P2P_SUBNET_BROADCAST_IP);
        obj.put("port", DIRECT_GROUP_PORT);
        obj.put("isScanning", isScanning);
        obj.put("peerCount", knownPeersMap.size());
        obj.put("statusMessage", statusMessage);
        if (eventName != null) {
            obj.put("eventName", eventName);
        }
        return obj;
    }
}
