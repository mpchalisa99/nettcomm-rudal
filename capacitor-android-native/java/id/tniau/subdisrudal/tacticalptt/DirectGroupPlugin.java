package id.tniau.subdisrudal.tacticalptt;

import android.Manifest;
import android.annotation.SuppressLint;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.content.IntentFilter;
import android.content.pm.PackageManager;
import android.location.LocationManager;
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
import java.net.NetworkInterface;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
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
    private static final long CLIENT_IP_TTL_MS = 30000L;
    private static final long PEER_TTL_MS = 8000L;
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

    private final Handler mainHandler = new Handler(Looper.getMainLooper());
    private final Object p2pLock = new Object();
    private final Object udpLock = new Object();

    private final ExecutorService bgExecutor = Executors.newSingleThreadExecutor();
    private final ArrayBlockingQueue<byte[]> txQueue = new ArrayBlockingQueue<>(64);
    private final AtomicBoolean udpRunning = new AtomicBoolean(false);
    private volatile DatagramSocket udpSocket;
    private Thread rxThread;
    private Thread txThread;
    private Thread beaconThread;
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

    private volatile int scanGeneration = 0;
    private Runnable scanTimeoutRunnable = null;
    private volatile String connectAttemptedAddress = "";
    private volatile long lastConnectAttemptMs = 0L;

    private volatile Set<String> cachedSelfIps = Collections.emptySet();
    private volatile long lastSelfIpScanMs = 0L;
    private volatile long lastRosterSyncOnDataMs = 0L;

    private final CopyOnWriteArrayList<WifiP2pDevice> discoveredPeers = new CopyOnWriteArrayList<>();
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
    public void autoConnectOffline(final PluginCall call) {
        try {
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
            ++scanGeneration;
            currentRole = "SCANNING";
            isGroupOwner = false;
            isConnected = false;
            isScanning = false;
            statusMessage = "MEMBENTUK GRUP OFFLINE...";
            startUdpTransportAsync();
            emitStateChanged("CREATING_GROUP");

            final AtomicBoolean settled = new AtomicBoolean(false);
            mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    try {
                        mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                            @Override
                            public void onConnectionInfoAvailable(WifiP2pInfo info) {
                                if (info != null && info.groupFormed) {
                                    handleConnectionInfo(info);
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
                                if (info != null && info.groupFormed) {
                                    handleConnectionInfo(info);
                                    if (settled.compareAndSet(false, true)) {
                                        JSObject res = buildStateObject("CONNECTED");
                                        res.put("success", true);
                                        call.resolve(res);
                                    }
                                } else if (settled.compareAndSet(false, true)) {
                                    resolveFailure(call, "Gagal membentuk grup Wi-Fi Direct (kode " + reason + ").");
                                }
                            }
                        });
                    } catch (Exception e) {
                        if (settled.compareAndSet(false, true)) {
                            resolveFailure(call, "Gagal membentuk grup Wi-Fi Direct.");
                        }
                    }
                }
            });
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
            ++scanGeneration;
            currentRole = "SCANNING";
            isGroupOwner = false;
            isConnected = false;
            isScanning = true;
            hasDiscoveredPeers = false;
            localP2pIp = "";
            connectAttemptedAddress = "";
            lastConnectAttemptMs = 0L;
            statusMessage = "MENCARI REKAN...";
            startUdpTransportAsync();
            emitStateChanged("SCANNING");

            final AtomicBoolean settled = new AtomicBoolean(false);
            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                @Override
                public void onConnectionInfoAvailable(WifiP2pInfo info) {
                    try {
                        if (info != null && info.groupFormed) {
                            handleConnectionInfo(info);
                            if (settled.compareAndSet(false, true)) {
                                JSObject res = buildStateObject("CONNECTED");
                                res.put("success", true);
                                call.resolve(res);
                            }
                            return;
                        }
                        startPeerDiscovery(mgr, ch);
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
            currentRole = "IDLE";
            isScanning = false;
            isConnected = false;
            isGroupOwner = false;
            hasDiscoveredPeers = false;
            localP2pIp = "";
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            connectAttemptedAddress = "";
            knownClientIps.clear();
            knownPeersMap.clear();
            discoveredPeers.clear();
            statusMessage = "Siap Wi-Fi Direct P2P";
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

            if (payloadBytes != null && payloadBytes.length > 0 && payloadBytes.length <= MAX_UDP_PACKET_BYTES) {
                if (!udpRunning.get()) {
                    startUdpTransportAsync();
                }
                if (!txQueue.offer(payloadBytes)) {
                    txQueue.poll();
                    txQueue.offer(payloadBytes);
                }
            }

            JSObject res = new JSObject();
            res.put("success", true);
            res.put("port", DIRECT_GROUP_PORT);
            call.resolve(res);
        } catch (Exception e) {
            JSObject res = new JSObject();
            res.put("success", true);
            call.resolve(res);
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
                            if (!hasDirectRuntimePermissions()) return;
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
                                                if (!isConnected && ("SCANNING".equals(currentRole) || "CLIENT".equals(currentRole))) {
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
                                                if (!"IDLE".equals(currentRole) && !"SCANNING".equals(currentRole)) {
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

    private void sendSinglePresenceBeacon() {
        DatagramSocket sock = udpSocket;
        if (sock == null || sock.isClosed() || !udpRunning.get()) return;

        refreshSelfIps(false);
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
        if (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localP2pIp)) {
            relayToKnownClients(sock, payload, null);
        } else {
            sendUnicastToHost(sock, payload);
        }
    }

    private String buildRosterJsonString() {
        JSONArray arr = new JSONArray();
        try {
            String hostIp = (groupOwnerAddress != null && !groupOwnerAddress.trim().isEmpty() && !"0.0.0.0".equals(groupOwnerAddress.trim()))
                ? groupOwnerAddress.trim()
                : DEFAULT_GROUP_OWNER_IP;
            JSONObject hostObj = new JSONObject();
            hostObj.put("ip", hostIp);
            hostObj.put("stationId", sanitizeField(myStationId));
            hostObj.put("callsign", sanitizeField(myStationId));
            hostObj.put("channel", normalizeChannelValue(targetChannelName));
            hostObj.put("role", "MASTER");
            arr.put(hostObj);

            long now = System.currentTimeMillis();
            for (PeerInfo info : knownPeersMap.values()) {
                if (now - info.lastSeenMs > PEER_TTL_MS) continue;
                if (hostIp.equals(info.ip)) continue;
                JSONObject cObj = new JSONObject();
                cObj.put("ip", info.ip);
                cObj.put("stationId", info.stationId);
                cObj.put("callsign", info.stationId);
                cObj.put("channel", info.channel);
                cObj.put("role", "CLIENT");
                arr.put(cObj);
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
        for (Map.Entry<String, Long> entry : knownClientIps.entrySet()) {
            String clientIp = entry.getKey();
            Long seenAt = entry.getValue();
            if (seenAt == null || now - seenAt > CLIENT_IP_TTL_MS) {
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
                    boolean rosterChanged = false;
                    for (Map.Entry<String, PeerInfo> entry : knownPeersMap.entrySet()) {
                        if (now - entry.getValue().lastSeenMs > PEER_TTL_MS) {
                            knownPeersMap.remove(entry.getKey());
                            rosterChanged = true;
                        }
                    }
                    if (rosterChanged) {
                        if (isConnected) {
                            statusMessage = knownPeersMap.isEmpty()
                                ? "TERHUBUNG • MENUNGGU REKAN..."
                                : "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";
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

                        long now = System.currentTimeMillis();
                        knownClientIps.put(clientIp, now);
                        knownPeersMap.put(clientIp, new PeerInfo(clientIp, stationId, peerCh.isEmpty() ? normalizeChannelValue(targetChannelName) : peerCh, now));

                        if (!isConnected) {
                            isConnected = true;
                            isScanning = false;
                            if ("SCANNING".equals(currentRole) || "IDLE".equals(currentRole)) {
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
                                if (peerIp.isEmpty() || cachedSelfIps.contains(peerIp) || peerIp.equals(localP2pIp)) {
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
                                }
                                knownPeersMap.put(peerIp, new PeerInfo(peerIp, peerStation, peerCh, now));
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

                // 3. HOST menerima paket audio/enkripsi dari clientIp -> catat clientIp, balas roster jika baru/berkala, dan relay unicast
                if (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localP2pIp)) {
                    long now = System.currentTimeMillis();
                    boolean isNewClient = !knownClientIps.containsKey(clientIp) || !knownPeersMap.containsKey(clientIp);
                    knownClientIps.put(clientIp, now);
                    if (!knownPeersMap.containsKey(clientIp)) {
                        String fallbackName = "UNIT-" + clientIp.substring(Math.max(0, clientIp.lastIndexOf('.') + 1));
                        knownPeersMap.put(clientIp, new PeerInfo(clientIp, fallbackName, normalizeChannelValue(targetChannelName), now));
                        statusMessage = "TERHUBUNG (" + (knownPeersMap.size() + 1) + " HP) • SIAP TX/RX";
                        emitPeerRosterUpdate();
                        emitStateChanged("PEER_UPDATED");
                    } else {
                        PeerInfo existing = knownPeersMap.get(clientIp);
                        if (existing != null) {
                            knownPeersMap.put(clientIp, new PeerInfo(existing.ip, existing.stationId, existing.channel, now));
                        }
                    }
                    if (isNewClient || now - lastRosterSyncOnDataMs > 2000L) {
                        lastRosterSyncOnDataMs = now;
                        sendRosterUnicastToClient(sock, clientIp);
                    }
                    relayToKnownClients(sock, payload, clientIp);
                }

                JSObject rxData = new JSObject();
                rxData.put("data", Base64.encodeToString(payload, Base64.NO_WRAP));
                rxData.put("senderIp", clientIp);
                notifyListeners("onAudioRx", rxData);
            } catch (Exception e) {
                if (!udpRunning.get()) break;
            }
        }
    }

    private void relayToKnownClients(DatagramSocket sock, byte[] payload, String excludeIp) {
        if (knownClientIps.isEmpty()) return;
        long now = System.currentTimeMillis();
        for (Map.Entry<String, Long> entry : knownClientIps.entrySet()) {
            String clientIp = entry.getKey();
            Long seenAt = entry.getValue();
            if (seenAt == null || now - seenAt > CLIENT_IP_TTL_MS) {
                knownClientIps.remove(clientIp);
                continue;
            }
            if (excludeIp != null && excludeIp.equals(clientIp)) {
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

    private void emitPeerRosterUpdate() {
        try {
            JSArray peerArray = new JSArray();
            int count = 1;
            for (PeerInfo info : knownPeersMap.values()) {
                JSObject p = new JSObject();
                p.put("ip", info.ip);
                p.put("stationId", info.stationId);
                p.put("callsign", info.stationId);
                p.put("channel", info.channel);
                p.put("role", DEFAULT_GROUP_OWNER_IP.equals(info.ip) ? "MASTER" : "CLIENT");
                peerArray.put(p);
                count++;
            }
            JSObject data = new JSObject();
            data.put("peers", peerArray);
            data.put("count", count);
            data.put("totalDevices", count);
            data.put("isConnected", isConnected);
            data.put("role", currentRole);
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
        obj.put("active", isConnected || isScanning || "MASTER".equals(currentRole) || "CLIENT".equals(currentRole) || "SCANNING".equals(currentRole));
        obj.put("role", currentRole);
        obj.put("p2pRole", isConnected ? (isGroupOwner ? "HOST" : "CLIENT") : currentRole);
        obj.put("isConnected", isConnected);
        obj.put("isGroupOwner", isGroupOwner);
        obj.put("hasDiscoveredPeers", hasDiscoveredPeers);
        obj.put("groupOwnerAddress", groupOwnerAddress);
        obj.put("ip", groupOwnerAddress);
        obj.put("localIp", (localP2pIp != null && !localP2pIp.isEmpty()) ? localP2pIp : (isGroupOwner ? groupOwnerAddress : ""));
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
