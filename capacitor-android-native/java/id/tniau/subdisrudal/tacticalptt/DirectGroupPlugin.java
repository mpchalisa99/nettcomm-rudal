package id.tniau.subdisrudal.tacticalptt;

import android.Manifest;
import android.annotation.SuppressLint;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.content.IntentFilter;
import android.content.pm.PackageManager;
import android.location.LocationManager;
import android.net.ConnectivityManager;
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
import com.getcapacitor.PermissionState;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;
import com.getcapacitor.annotation.Permission;
import com.getcapacitor.annotation.PermissionCallback;
import org.json.JSONObject;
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

/**
 * Bulletproof Wi-Fi Direct Plugin (`DirectGroup`) — 100% Standard Java Android SDK.
 *
 * - Wraps WifiP2pManager with runtime permission & Wi-Fi/GPS state pre-checks.
 * - Wraps every plugin method and BroadcastReceiver in try-catch returning clean success/error objects.
 * - Manages symmetric UDP port 8765 TX/RX and Group Owner (192.168.49.1) echo relay.
 */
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
    private static final int MAX_UDP_PACKET_BYTES = 8192;
    private static final long CLIENT_IP_TTL_MS = 30000L;

    private final Handler mainHandler = new Handler(Looper.getMainLooper());
    private final Object p2pLock = new Object();
    private final Object udpLock = new Object();

    private final ExecutorService bgExecutor = Executors.newSingleThreadExecutor();
    private final ArrayBlockingQueue<byte[]> txQueue = new ArrayBlockingQueue<>(64);
    private final AtomicBoolean udpRunning = new AtomicBoolean(false);
    private volatile DatagramSocket udpSocket;
    private Thread rxThread;
    private Thread txThread;

    private WifiP2pManager wifiP2pManager;
    private WifiP2pManager.Channel wifiP2pChannel;
    private BroadcastReceiver wifiP2pReceiver;
    private WifiManager.MulticastLock multicastLock;

    private volatile boolean p2pEnabled = false;
    private volatile boolean isConnected = false;
    private volatile boolean isGroupOwner = false;
    private volatile String groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
    private volatile boolean isScanning = false;
    private volatile String currentRole = "IDLE";
    private volatile String targetChannelName = "CH12";
    private volatile String statusMessage = "WIFI-DIRECT: SIAP";
    private volatile String connectAttemptedAddress = "";
    private volatile long lastConnectAttemptMs = 0L;

    private volatile Set<String> cachedSelfIps = Collections.emptySet();
    private volatile long lastSelfIpScanMs = 0L;

    private final CopyOnWriteArrayList<WifiP2pDevice> discoveredPeers = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, Long> knownClientIps = new ConcurrentHashMap<>();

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
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal memeriksa izin Wi-Fi Direct."));
            call.resolve(err);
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
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal meminta izin Wi-Fi Direct."));
            call.resolve(err);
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
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal memproses hasil izin."));
            call.resolve(err);
        }
    }

    @PluginMethod
    public void getGroupState(PluginCall call) {
        try {
            JSObject state = buildStateObject(null);
            state.put("success", true);
            call.resolve(state);
        } catch (Exception e) {
            JSObject err = buildStateObject(null);
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal membaca status Wi-Fi Direct."));
            call.resolve(err);
        }
    }

    @PluginMethod
    public void createMasterGroup(final PluginCall call) {
        try {
            if (!hasDirectRuntimePermissions()) {
                requestAllPermissions(call, "permissionsCallback");
                return;
            }
            if (!isWifiEnabled() || !isLocationEnabled()) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "Aktifkan Wi-Fi & Lokasi (GPS) HP terlebih dahulu");
                statusMessage = "WIFI-DIRECT ERROR: Aktifkan Wi-Fi & Lokasi (GPS)";
                emitStateChanged("HARDWARE_DISABLED");
                call.resolve(res);
                return;
            }
            proceedCreateMasterGroup(call);
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal membuat grup Wi-Fi Direct."));
            call.resolve(err);
        }
    }

    @PluginMethod
    public void joinMasterGroup(final PluginCall call) {
        try {
            if (!hasDirectRuntimePermissions()) {
                requestAllPermissions(call, "permissionsCallback");
                return;
            }
            if (!isWifiEnabled() || !isLocationEnabled()) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "Aktifkan Wi-Fi & Lokasi (GPS) HP terlebih dahulu");
                statusMessage = "WIFI-DIRECT ERROR: Aktifkan Wi-Fi & Lokasi (GPS)";
                emitStateChanged("HARDWARE_DISABLED");
                call.resolve(res);
                return;
            }
            proceedJoinMasterGroup(call);
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal bergabung ke grup Wi-Fi Direct."));
            call.resolve(err);
        }
    }

    @PermissionCallback
    private void permissionsCallback(PluginCall call) {
        if (call == null) return;
        try {
            if (!hasDirectRuntimePermissions()) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "Aktifkan Wi-Fi & Lokasi (GPS) HP terlebih dahulu");
                statusMessage = "WIFI-DIRECT ERROR: Izin Diperlukan";
                emitStateChanged("PERMISSION_DENIED");
                call.resolve(res);
                return;
            }
            String methodName = call.getMethodName();
            if ("joinMasterGroup".equals(methodName)) {
                proceedJoinMasterGroup(call);
            } else {
                proceedCreateMasterGroup(call);
            }
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal memproses izin Wi-Fi Direct."));
            call.resolve(err);
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedCreateMasterGroup(final PluginCall call) {
        try {
            String rawCh = call.getString("channelName");
            targetChannelName = normalizeChannelName(rawCh != null ? rawCh : "12");

            if (!isWifiDirectSupported()) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "Perangkat tidak mendukung Wi-Fi Direct.");
                call.resolve(res);
                return;
            }
            if (!ensureInitialized()) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "Gagal menginisialisasi WifiP2pManager.");
                call.resolve(res);
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "WifiP2pManager tidak tersedia.");
                call.resolve(res);
                return;
            }

            currentRole = "MASTER";
            isGroupOwner = true;
            isScanning = false;
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            connectAttemptedAddress = "";
            knownClientIps.clear();
            statusMessage = "WIFI-DIRECT: HOST P2P AKTIF (" + DEFAULT_GROUP_OWNER_IP + ")";
            unbindProcessNetworkAsync();
            startUdpTransportAsync();

            final AtomicBoolean settled = new AtomicBoolean(false);
            mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    isConnected = true;
                    isGroupOwner = true;
                    groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
                    statusMessage = "WIFI-DIRECT: HOST P2P AKTIF (" + groupOwnerAddress + ")";
                    emitStateChanged("GROUP_CREATED");
                    if (settled.compareAndSet(false, true)) {
                        JSObject res = buildStateObject(null);
                        res.put("success", true);
                        res.put("ok", true);
                        res.put("role", "MASTER");
                        res.put("ip", groupOwnerAddress);
                        res.put("port", DIRECT_GROUP_PORT);
                        call.resolve(res);
                    }
                }

                @Override
                public void onFailure(final int reason) {
                    try {
                        mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                            @Override
                            public void onConnectionInfoAvailable(WifiP2pInfo info) {
                                try {
                                    if (info != null && info.groupFormed && info.isGroupOwner) {
                                        isConnected = true;
                                        isGroupOwner = true;
                                        String ip = info.groupOwnerAddress != null
                                            ? info.groupOwnerAddress.getHostAddress()
                                            : null;
                                        groupOwnerAddress = (ip != null && !ip.trim().isEmpty() && !"0.0.0.0".equals(ip))
                                            ? ip
                                            : DEFAULT_GROUP_OWNER_IP;
                                        statusMessage = "WIFI-DIRECT: HOST P2P AKTIF (" + groupOwnerAddress + ")";
                                        emitStateChanged("GROUP_CREATED");
                                        if (settled.compareAndSet(false, true)) {
                                            JSObject res = buildStateObject(null);
                                            res.put("success", true);
                                            res.put("ok", true);
                                            res.put("role", "MASTER");
                                            res.put("ip", groupOwnerAddress);
                                            res.put("port", DIRECT_GROUP_PORT);
                                            call.resolve(res);
                                        }
                                        return;
                                    }

                                    if (info != null && info.groupFormed && !info.isGroupOwner) {
                                        mgr.removeGroup(ch, new WifiP2pManager.ActionListener() {
                                            @Override
                                            public void onSuccess() {
                                                retryCreateGroupOnce(mgr, ch, settled, call);
                                            }

                                            @Override
                                            public void onFailure(int r) {
                                                resolveCreateGroupError(reason, settled, call);
                                            }
                                        });
                                        return;
                                    }
                                    resolveCreateGroupError(reason, settled, call);
                                } catch (Exception e) {
                                    resolveCreateGroupError(reason, settled, call);
                                }
                            }
                        });
                    } catch (Exception e) {
                        resolveCreateGroupError(reason, settled, call);
                    }
                }
            });
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal memulai grup Wi-Fi Direct."));
            call.resolve(err);
        }
    }

    @SuppressLint("MissingPermission")
    private void retryCreateGroupOnce(
        WifiP2pManager mgr,
        WifiP2pManager.Channel ch,
        final AtomicBoolean settled,
        final PluginCall call
    ) {
        try {
            mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    isConnected = true;
                    isGroupOwner = true;
                    groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
                    statusMessage = "WIFI-DIRECT: HOST P2P AKTIF (" + groupOwnerAddress + ")";
                    emitStateChanged("GROUP_CREATED");
                    if (settled.compareAndSet(false, true)) {
                        JSObject res = buildStateObject(null);
                        res.put("success", true);
                        res.put("ok", true);
                        res.put("role", "MASTER");
                        res.put("ip", groupOwnerAddress);
                        res.put("port", DIRECT_GROUP_PORT);
                        call.resolve(res);
                    }
                }

                @Override
                public void onFailure(int reason) {
                    resolveCreateGroupError(reason, settled, call);
                }
            });
        } catch (Exception e) {
            resolveCreateGroupError(WifiP2pManager.ERROR, settled, call);
        }
    }

    private void resolveCreateGroupError(int reason, AtomicBoolean settled, PluginCall call) {
        String errStr = formatP2pError(reason, "Gagal membentuk grup Wi-Fi Direct.");
        statusMessage = "WIFI-DIRECT ERROR: " + errStr;
        currentRole = "MASTER";
        isConnected = true; // Stay active to allow fallback P2P exchange
        isGroupOwner = true;
        emitStateChanged("GROUP_REUSED_FALLBACK");
        if (settled.compareAndSet(false, true)) {
            JSObject res = buildStateObject(null);
            res.put("success", true);
            res.put("ok", true);
            res.put("role", "MASTER");
            res.put("ip", DEFAULT_GROUP_OWNER_IP);
            res.put("port", DIRECT_GROUP_PORT);
            call.resolve(res);
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedJoinMasterGroup(final PluginCall call) {
        try {
            String rawCh = call.getString("channelName");
            targetChannelName = normalizeChannelName(rawCh != null ? rawCh : "12");

            if (!isWifiDirectSupported()) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "Perangkat tidak mendukung Wi-Fi Direct.");
                call.resolve(res);
                return;
            }
            if (!ensureInitialized()) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "Gagal menginisialisasi WifiP2pManager.");
                call.resolve(res);
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "WifiP2pManager tidak tersedia.");
                call.resolve(res);
                return;
            }

            currentRole = "CLIENT";
            isGroupOwner = false;
            isScanning = true;
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            connectAttemptedAddress = "";
            lastConnectAttemptMs = 0L;
            statusMessage = "WIFI-DIRECT: MEMINDAI GRUP P2P...";
            unbindProcessNetworkAsync();
            startUdpTransportAsync();

            final AtomicBoolean settled = new AtomicBoolean(false);
            try {
                mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                    @Override
                    public void onConnectionInfoAvailable(WifiP2pInfo info) {
                        try {
                            if (info != null && info.groupFormed) {
                                isConnected = true;
                                isScanning = false;
                                isGroupOwner = info.isGroupOwner;
                                String ownerIp = info.groupOwnerAddress != null
                                    ? info.groupOwnerAddress.getHostAddress()
                                    : null;
                                groupOwnerAddress = (ownerIp != null && !ownerIp.trim().isEmpty() && !"0.0.0.0".equals(ownerIp))
                                    ? ownerIp
                                    : DEFAULT_GROUP_OWNER_IP;
                                statusMessage = "WIFI-DIRECT: TERHUBUNG P2P (" + groupOwnerAddress + ")";
                                emitStateChanged("CONNECTED");
                                if (settled.compareAndSet(false, true)) {
                                    JSObject res = buildStateObject(null);
                                    res.put("success", true);
                                    res.put("ok", true);
                                    res.put("role", isGroupOwner ? "MASTER" : "CLIENT");
                                    res.put("ip", groupOwnerAddress);
                                    res.put("port", DIRECT_GROUP_PORT);
                                    call.resolve(res);
                                }
                                return;
                            }

                            startPeerDiscovery(mgr, ch);
                            emitStateChanged("SCANNING");
                            if (settled.compareAndSet(false, true)) {
                                JSObject res = buildStateObject(null);
                                res.put("success", true);
                                res.put("ok", true);
                                res.put("role", "CLIENT");
                                res.put("ip", DEFAULT_GROUP_OWNER_IP);
                                res.put("port", DIRECT_GROUP_PORT);
                                call.resolve(res);
                            }
                        } catch (Exception e) {
                            if (settled.compareAndSet(false, true)) {
                                JSObject res = buildStateObject(null);
                                res.put("success", true);
                                res.put("ok", true);
                                res.put("role", "CLIENT");
                                res.put("ip", DEFAULT_GROUP_OWNER_IP);
                                res.put("port", DIRECT_GROUP_PORT);
                                call.resolve(res);
                            }
                        }
                    }
                });
            } catch (Exception e) {
                if (settled.compareAndSet(false, true)) {
                    JSObject res = buildStateObject(null);
                    res.put("success", true);
                    res.put("ok", true);
                    res.put("role", "CLIENT");
                    res.put("ip", DEFAULT_GROUP_OWNER_IP);
                    res.put("port", DIRECT_GROUP_PORT);
                    call.resolve(res);
                }
            }
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal bergabung ke grup Wi-Fi Direct."));
            call.resolve(err);
        }
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    public void leaveGroup(final PluginCall call) {
        try {
            currentRole = "IDLE";
            isScanning = false;
            isConnected = false;
            isGroupOwner = false;
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            connectAttemptedAddress = "";
            knownClientIps.clear();
            stopUdpTransportAsync();
            unbindProcessNetworkAsync();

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

            statusMessage = "WIFI-DIRECT: SIAP";
            emitStateChanged("LEFT_GROUP");
            JSObject res = buildStateObject(null);
            res.put("success", true);
            res.put("ok", true);
            call.resolve(res);
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal keluar dari grup Wi-Fi Direct."));
            call.resolve(err);
        }
    }

    @PluginMethod
    public void sendPacket(final PluginCall call) {
        try {
            String base64Data = call.getString("data");
            String textData = call.getString("text");
            byte[] payloadBytes = null;

            if (base64Data != null && !base64Data.isEmpty()) {
                try {
                    payloadBytes = Base64.decode(base64Data, Base64.DEFAULT);
                } catch (Exception ignored) {
                    payloadBytes = null;
                }
            } else if (textData != null && !textData.isEmpty()) {
                payloadBytes = textData.getBytes(StandardCharsets.UTF_8);
            }

            if (payloadBytes == null || payloadBytes.length == 0 || payloadBytes.length > MAX_UDP_PACKET_BYTES) {
                JSObject res = new JSObject();
                res.put("success", false);
                res.put("error", "Payload paket UDP tidak valid.");
                call.resolve(res);
                return;
            }

            if (!udpRunning.get()) {
                startUdpTransportAsync();
            }

            if (!txQueue.offer(payloadBytes)) {
                txQueue.poll();
                txQueue.offer(payloadBytes);
            }

            JSObject res = new JSObject();
            res.put("success", true);
            res.put("ok", true);
            res.put("port", DIRECT_GROUP_PORT);
            res.put("targetIp", isGroupOwner ? P2P_SUBNET_BROADCAST_IP : groupOwnerAddress);
            call.resolve(res);
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("error", e.getClass().getSimpleName() + ": " + safeExceptionMessage(e, "Gagal mengirim paket UDP."));
            call.resolve(err);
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
                            isScanning = false;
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
                        final WifiP2pManager manager = wifiP2pManager;
                        final WifiP2pManager.Channel channel = wifiP2pChannel;
                        if (manager == null || channel == null) return;

                        if (WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION.equals(action)) {
                            int state = intent.getIntExtra(
                                WifiP2pManager.EXTRA_WIFI_STATE,
                                WifiP2pManager.WIFI_P2P_STATE_DISABLED
                            );
                            p2pEnabled = (state == WifiP2pManager.WIFI_P2P_STATE_ENABLED);
                            if (!p2pEnabled) {
                                isConnected = false;
                                isGroupOwner = false;
                                statusMessage = "WIFI-DIRECT ERROR: Wi-Fi Mati";
                                emitStateChanged("WIFI_DISABLED");
                            }
                        } else if (WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION.equals(action)) {
                            if (!hasDirectRuntimePermissions()) return;
                            try {
                                manager.requestPeers(channel, new WifiP2pManager.PeerListListener() {
                                    @Override
                                    public void onPeersAvailable(WifiP2pDeviceList peerList) {
                                        try {
                                            discoveredPeers.clear();
                                            if (peerList != null && peerList.getDeviceList() != null) {
                                                discoveredPeers.addAll(peerList.getDeviceList());
                                            }
                                            if ("CLIENT".equals(currentRole) && isScanning && !isConnected) {
                                                connectToDiscoveredGroupOwner();
                                            }
                                            emitStateChanged("PEERS_UPDATED");
                                        } catch (Exception ignored) {
                                        }
                                    }
                                });
                            } catch (Exception ignored) {
                            }
                        } else if (WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION.equals(action)) {
                            try {
                                manager.requestConnectionInfo(channel, new WifiP2pManager.ConnectionInfoListener() {
                                    @Override
                                    public void onConnectionInfoAvailable(WifiP2pInfo info) {
                                        try {
                                            if (info != null && info.groupFormed) {
                                                isConnected = true;
                                                isScanning = false;
                                                isGroupOwner = info.isGroupOwner;
                                                String ownerIp = info.groupOwnerAddress != null
                                                    ? info.groupOwnerAddress.getHostAddress()
                                                    : null;
                                                groupOwnerAddress = (ownerIp != null && !ownerIp.trim().isEmpty() && !"0.0.0.0".equals(ownerIp))
                                                    ? ownerIp
                                                    : DEFAULT_GROUP_OWNER_IP;
                                                currentRole = info.isGroupOwner ? "MASTER" : "CLIENT";
                                                unbindProcessNetworkAsync();
                                                startUdpTransportAsync();
                                                statusMessage = info.isGroupOwner
                                                    ? "WIFI-DIRECT: HOST P2P AKTIF (" + groupOwnerAddress + ")"
                                                    : "WIFI-DIRECT: TERHUBUNG P2P (" + groupOwnerAddress + ")";
                                                emitStateChanged("CONNECTED");
                                            } else {
                                                isConnected = false;
                                                isGroupOwner = false;
                                                emitStateChanged("DISCONNECTED");
                                            }
                                        } catch (Exception ignored) {
                                        }
                                    }
                                });
                            } catch (Exception ignored) {
                            }
                        }
                    } catch (Exception e) {
                        // Safe catch in broadcast receiver
                    }
                }
            };

            IntentFilter filter = new IntentFilter();
            filter.addAction(WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION);
            filter.addAction(WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION);
            filter.addAction(WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION);
            filter.addAction(WifiP2pManager.WIFI_P2P_THIS_DEVICE_CHANGED_ACTION);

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
                    statusMessage = "WIFI-DIRECT ERROR: " + formatP2pError(reason, "Gagal memindai Wi-Fi Direct.");
                    emitStateChanged("DISCOVERY_FAILED");
                }
            });
        } catch (Exception ignored) {
        }
    }

    @SuppressLint("MissingPermission")
    private void connectToDiscoveredGroupOwner() {
        try {
            if (!"CLIENT".equals(currentRole) || isConnected || !hasDirectRuntimePermissions()) return;
            long now = System.currentTimeMillis();
            if (now - lastConnectAttemptMs < 3000L) return;

            WifiP2pDevice target = null;
            for (WifiP2pDevice dev : discoveredPeers) {
                if (dev.isGroupOwner() && (dev.status == WifiP2pDevice.AVAILABLE || dev.status == WifiP2pDevice.INVITED)) {
                    target = dev;
                    break;
                }
            }
            if (target == null) {
                for (WifiP2pDevice dev : discoveredPeers) {
                    if (dev.status == WifiP2pDevice.AVAILABLE) {
                        target = dev;
                        break;
                    }
                }
            }
            if (target == null || target.deviceAddress == null || target.deviceAddress.trim().isEmpty()) {
                return;
            }

            final String addr = target.deviceAddress;
            if (addr.equals(connectAttemptedAddress) && now - lastConnectAttemptMs < 5000L) {
                return;
            }
            connectAttemptedAddress = addr;
            lastConnectAttemptMs = now;

            WifiP2pManager mgr = wifiP2pManager;
            WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) return;

            WifiP2pConfig config = new WifiP2pConfig();
            config.deviceAddress = addr;
            config.wps.setup = WpsInfo.PBC;
            config.groupOwnerIntent = 0;

            mgr.connect(ch, config, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    statusMessage = "WIFI-DIRECT: MENYAMBUNG KE P2P (" + addr + ")...";
                    emitStateChanged("CONNECTING");
                }

                @Override
                public void onFailure(int reason) {
                    connectAttemptedAddress = "";
                    statusMessage = "WIFI-DIRECT ERROR: " + formatP2pError(reason, "Gagal menyambung ke grup P2P.");
                    emitStateChanged("CONNECT_RETRY");
                }
            });
        } catch (Exception ignored) {
        }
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
                } catch (Exception bindErr) {
                    sock.bind(new InetSocketAddress(0));
                }
                udpSocket = sock;
                udpRunning.set(true);
                refreshP2pSelfIps(true);

                txThread = new Thread(new Runnable() {
                    @Override
                    public void run() {
                        udpTxLoop();
                    }
                }, "DualComm-Direct-TX");
                txThread.setDaemon(true);
                txThread.start();

                rxThread = new Thread(new Runnable() {
                    @Override
                    public void run() {
                        udpRxLoop();
                    }
                }, "DualComm-Direct-RX");
                rxThread.setDaemon(true);
                rxThread.start();
            } catch (Exception e) {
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

            refreshP2pSelfIps(false);

            try {
                InetAddress bcastAddr = InetAddress.getByName(P2P_SUBNET_BROADCAST_IP);
                sock.send(new DatagramPacket(payload, payload.length, bcastAddr, DIRECT_GROUP_PORT));
            } catch (Exception ignored) {
            }

            String goIp = (groupOwnerAddress != null && !groupOwnerAddress.trim().isEmpty())
                ? groupOwnerAddress.trim()
                : DEFAULT_GROUP_OWNER_IP;
            if (!isGroupOwner && !cachedSelfIps.contains(goIp)) {
                try {
                    InetAddress goAddr = InetAddress.getByName(goIp);
                    sock.send(new DatagramPacket(payload, payload.length, goAddr, DIRECT_GROUP_PORT));
                } catch (Exception ignored) {
                }
            }

            if (isGroupOwner || "MASTER".equals(currentRole)) {
                relayToKnownClients(sock, payload, null);
            }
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
                String senderIp = senderAddr != null && senderAddr.getHostAddress() != null
                    ? senderAddr.getHostAddress().trim()
                    : "";
                refreshP2pSelfIps(false);

                if (senderIp.isEmpty() || "127.0.0.1".equals(senderIp) || cachedSelfIps.contains(senderIp)) {
                    continue;
                }

                byte[] payload = new byte[len];
                System.arraycopy(packet.getData(), 0, payload, 0, len);

                if (isGroupOwner || "MASTER".equals(currentRole)) {
                    if (senderIp.startsWith("192.168.49.") && !senderIp.equals(groupOwnerAddress)) {
                        knownClientIps.put(senderIp, System.currentTimeMillis());
                    }
                    relayToKnownClients(sock, payload, senderIp);
                }

                JSObject rxData = new JSObject();
                rxData.put("data", Base64.encodeToString(payload, Base64.NO_WRAP));
                rxData.put("senderIp", senderIp);
                rxData.put("port", packet.getPort());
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

    private void refreshP2pSelfIps(boolean force) {
        long now = System.currentTimeMillis();
        if (!force && now - lastSelfIpScanMs < 2500L && !cachedSelfIps.isEmpty()) {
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

    private void unbindProcessNetworkAsync() {
        bgExecutor.execute(new Runnable() {
            @Override
            public void run() {
                try {
                    Context ctx = getContext();
                    if (ctx == null) return;
                    ConnectivityManager cm = (ConnectivityManager) ctx.getSystemService(Context.CONNECTIVITY_SERVICE);
                    if (cm != null && Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                        cm.bindProcessToNetwork(null);
                    }
                } catch (Exception ignored) {
                }
            }
        });
    }

    private boolean hasDirectRuntimePermissions() {
        try {
            boolean fineGranted = getPermissionState("fineLocation") == PermissionState.GRANTED;
            boolean coarseGranted = getPermissionState("coarseLocation") == PermissionState.GRANTED;
            boolean locationOk = fineGranted || coarseGranted;
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                boolean nearbyOk = getPermissionState("nearbyWifi") == PermissionState.GRANTED;
                return locationOk && nearbyOk;
            }
            return locationOk;
        } catch (Exception e) {
            return true;
        }
    }

    private boolean isWifiEnabled() {
        try {
            Context ctx = getContext();
            if (ctx == null) return true;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
            WifiManager wm = (WifiManager) appCtx.getSystemService(Context.WIFI_SERVICE);
            return wm == null || wm.isWifiEnabled();
        } catch (Exception e) {
            return true;
        }
    }

    private boolean isLocationEnabled() {
        try {
            Context ctx = getContext();
            if (ctx == null) return true;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
            LocationManager lm = (LocationManager) appCtx.getSystemService(Context.LOCATION_SERVICE);
            if (lm == null) return true;
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                return lm.isLocationEnabled();
            }
            return true;
        } catch (Exception e) {
            return true;
        }
    }

    private boolean isWifiDirectSupported() {
        try {
            Context ctx = getContext();
            if (ctx == null) return true;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
            Object svc = appCtx.getSystemService(Context.WIFI_P2P_SERVICE);
            return svc instanceof WifiP2pManager
                && ctx.getPackageManager().hasSystemFeature(PackageManager.FEATURE_WIFI_DIRECT);
        } catch (Exception e) {
            return true;
        }
    }

    private String normalizeChannelName(String raw) {
        if (raw == null) return "CH12";
        String digits = raw.replaceAll("[^0-9A-Za-z]", "").toUpperCase();
        if (digits.isEmpty()) return "CH12";
        return digits.startsWith("CH") ? digits : ("CH" + digits);
    }

    private JSObject buildStateObject(String eventKind) {
        JSArray peersArr = new JSArray();
        for (WifiP2pDevice p : discoveredPeers) {
            JSObject obj = new JSObject();
            String name = (p.deviceName != null && !p.deviceName.isEmpty())
                ? p.deviceName
                : (p.deviceAddress != null ? p.deviceAddress : "HP Android");
            obj.put("deviceName", name);
            obj.put("deviceAddress", p.deviceAddress != null ? p.deviceAddress : "");
            obj.put("status", p.status);
            obj.put("isGroupOwner", p.isGroupOwner());
            peersArr.put(obj);
        }

        JSObject res = new JSObject();
        if (eventKind != null) res.put("event", eventKind);
        res.put("supported", isWifiDirectSupported());
        res.put("p2pEnabled", p2pEnabled);
        res.put("wifiEnabled", isWifiEnabled());
        res.put("locationEnabled", isLocationEnabled());
        res.put("hasPermission", hasDirectRuntimePermissions());
        res.put("isScanning", isScanning);
        res.put("isConnected", isConnected);
        res.put("isGroupOwner", isGroupOwner);
        res.put("groupOwnerAddress", groupOwnerAddress);
        res.put("ip", groupOwnerAddress.isEmpty() ? DEFAULT_GROUP_OWNER_IP : groupOwnerAddress);
        res.put("port", DIRECT_GROUP_PORT);
        res.put("role", currentRole);
        res.put("channelName", targetChannelName);
        res.put("statusMessage", statusMessage);
        res.put("peers", peersArr);
        return res;
    }

    private void emitStateChanged(String eventKind) {
        try {
            JSObject obj = buildStateObject(eventKind);
            notifyListeners("directGroupStateChanged", obj);
            dispatchWindowEvent("tacticalDirectGroupEvent", obj);
        } catch (Exception ignored) {
        }
    }

    private void dispatchWindowEvent(final String name, final JSObject payload) {
        mainHandler.post(new Runnable() {
            @Override
            public void run() {
                try {
                    Bridge b = getBridge();
                    if (b != null && b.getWebView() != null) {
                        String safeJson = JSONObject.quote(payload.toString());
                        b.getWebView().evaluateJavascript(
                            "window.dispatchEvent(new CustomEvent('" + name + "', { detail: JSON.parse(" + safeJson + ") }));",
                            null
                        );
                    }
                } catch (Exception ignored) {
                }
            }
        });
    }

    private String formatP2pError(int reasonCode, String fallback) {
        if (reasonCode == WifiP2pManager.P2P_UNSUPPORTED) {
            return "Perangkat tidak mendukung Wi-Fi Direct.";
        } else if (reasonCode == WifiP2pManager.BUSY) {
            return "Wi-Fi Direct sedang sibuk, silakan coba lagi.";
        } else if (reasonCode == WifiP2pManager.ERROR) {
            return fallback + " Pastikan Wi-Fi & Lokasi HP ON.";
        }
        return fallback + " (Kode " + reasonCode + ")";
    }

    private static String safeExceptionMessage(Exception e, String fallback) {
        if (e != null && e.getMessage() != null && !e.getMessage().trim().isEmpty()) {
            return e.getMessage();
        }
        return fallback;
    }
}
