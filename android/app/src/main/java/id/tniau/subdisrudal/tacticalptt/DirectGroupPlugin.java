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
import android.net.wifi.p2p.nsd.WifiP2pDnsSdServiceInfo;
import android.net.wifi.p2p.nsd.WifiP2pDnsSdServiceRequest;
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
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Native Capacitor Plugin `DirectGroup` (100% Standard Android SDK Java) untuk DUAL-COMM DISKOMLEKAU.
 *
 * - Runtime permission handling via @CapacitorPlugin(permissions = ...) + requestAllPermissions
 * - Android 14+ compliant BroadcastReceiver via ContextCompat.registerReceiver(..., RECEIVER_NOT_EXPORTED)
 * - Hardware pre-check (Wi-Fi + Location/GPS) before WifiP2pManager invocation
 * - 100% background threads (Executors.newCachedThreadPool + dedicated socket lifecycle executor)
 *   for all UDP DatagramSocket(8765), ServerSocket, packet send, and receive loops (zero UI thread blocking)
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
    private static final String SERVICE_TYPE = "_dualcomm._tcp";
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final int MAX_WS_CLIENTS = 16;

    private final Handler mainHandler = new Handler(Looper.getMainLooper());
    private final Object p2pLock = new Object();
    private final Object serverLock = new Object();

    // Background thread pools — NEVER perform socket I/O or binds on the Main UI Thread
    private final ExecutorService networkExecutor = Executors.newCachedThreadPool();
    private final ExecutorService socketLifecycleExecutor = Executors.newSingleThreadExecutor();

    private WifiP2pManager wifiP2pManager;
    private WifiP2pManager.Channel wifiP2pChannel;
    private BroadcastReceiver wifiP2pReceiver;
    private WifiP2pDnsSdServiceInfo localServiceInfo;
    private WifiP2pDnsSdServiceRequest serviceRequest;

    private volatile boolean p2pEnabled = false;
    private volatile boolean isConnected = false;
    private volatile boolean isGroupOwner = false;
    private volatile String groupOwnerAddress = "";
    private volatile boolean isScanning = false;
    private volatile boolean manualLeaveInProgress = false;
    private volatile String currentRole = "IDLE"; // IDLE | MASTER | CLIENT
    private volatile String targetChannelName = "";
    private volatile String targetPasscodeHash = "";
    private volatile String localDeviceId = "";
    private volatile String localCallsign = "";
    private volatile long localJoinedAt = 0L;
    private volatile int localBatteryLevel = 100;
    private volatile int currentEpoch = 1;
    private volatile String statusMessage = "Siap Wi-Fi Direct Zero-Hotspot";
    private volatile String connectAttemptedAddress = "";
    private volatile long lastConnectAttemptMs = 0L;

    private final CopyOnWriteArrayList<WifiP2pDevice> discoveredPeers = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, ServiceRecord> discoveredServices = new ConcurrentHashMap<>();

    // Star-Relay Server on port 8765 (built-in ServerSocket WebSocket + UDP DatagramSocket)
    private final AtomicBoolean relayRunning = new AtomicBoolean(false);
    private volatile ServerSocket wsServerSocket;
    private volatile DatagramSocket udpRelaySocket;

    // Client-side UDP socket & listener state for port 8765
    private final AtomicBoolean clientUdpListening = new AtomicBoolean(false);
    private volatile DatagramSocket udpClientSocket;

    private WifiManager.MulticastLock multicastLock;
    private WifiManager.WifiLock wifiLock;
    private final CopyOnWriteArrayList<RelayWsSession> wsClients = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, InetSocketAddress> udpClientEndpoints = new ConcurrentHashMap<>();

    private static final class ServiceRecord {
        final String deviceAddress;
        final String deviceName;
        final String channelName;
        final String passcodeHash;
        final String masterId;
        final String callsign;
        final long joinedAt;
        final int batteryLevel;
        final int epoch;
        final long seenAt;

        ServiceRecord(
            String deviceAddress,
            String deviceName,
            String channelName,
            String passcodeHash,
            String masterId,
            String callsign,
            long joinedAt,
            int batteryLevel,
            int epoch,
            long seenAt
        ) {
            this.deviceAddress = deviceAddress;
            this.deviceName = deviceName;
            this.channelName = channelName;
            this.passcodeHash = passcodeHash;
            this.masterId = masterId;
            this.callsign = callsign;
            this.joinedAt = joinedAt;
            this.batteryLevel = batteryLevel;
            this.epoch = epoch;
            this.seenAt = seenAt;
        }
    }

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
            stopStarRelayServerSync();
            closeClientUdpSocketSync();
            cleanupP2pDiscoveryAndService();
            unregisterP2pReceiver();
        } catch (Exception ignored) {
        }
        try {
            socketLifecycleExecutor.shutdownNow();
        } catch (Exception ignored) {
        }
        try {
            networkExecutor.shutdownNow();
        } catch (Exception ignored) {
        }
        super.handleOnDestroy();
    }

    @PluginMethod
    public void checkPermissions(PluginCall call) {
        try {
            JSObject result = new JSObject();
            result.put("granted", hasDirectRuntimePermissions());
            result.put("wifiDirectSupported", isWifiDirectSupported());
            result.put("wifiEnabled", isWifiEnabled());
            result.put("locationEnabled", isLocationEnabled());
            call.resolve(result);
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal memeriksa izin Wi-Fi Direct."));
        }
    }

    @PluginMethod
    public void requestDirectPermissions(PluginCall call) {
        try {
            if (hasDirectRuntimePermissions()) {
                JSObject ok = new JSObject();
                ok.put("granted", true);
                call.resolve(ok);
                return;
            }
            requestAllPermissions(call, "directPermissionsCheckCallback");
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal meminta izin Wi-Fi Direct."));
        }
    }

    @PermissionCallback
    private void directPermissionsCheckCallback(PluginCall call) {
        if (call == null) return;
        try {
            JSObject res = new JSObject();
            res.put("granted", hasDirectRuntimePermissions());
            call.resolve(res);
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal memproses hasil izin."));
        }
    }

    @PluginMethod
    public void getGroupState(PluginCall call) {
        try {
            call.resolve(buildStateObject(null));
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal membaca status Wi-Fi Direct."));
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
            call.reject(safeExceptionMessage(e, "Gagal memulai pembuatan grup Wi-Fi Direct."));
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
            call.reject(safeExceptionMessage(e, "Gagal bergabung ke grup Wi-Fi Direct."));
        }
    }

    @PermissionCallback
    private void permissionsCallback(PluginCall call) {
        if (call == null) return;
        try {
            if (!hasDirectRuntimePermissions()) {
                String msg = "Izin Lokasi & Perangkat Wi-Fi Terdekat diperlukan untuk Wi-Fi Direct.";
                statusMessage = msg;
                emitStateChanged("PERMISSION_DENIED");
                call.reject(msg);
                return;
            }
            String methodName = call.getMethodName();
            if ("joinMasterGroup".equals(methodName)) {
                proceedJoinMasterGroup(call);
            } else {
                proceedCreateMasterGroup(call);
            }
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal memproses izin Wi-Fi Direct."));
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedCreateMasterGroup(final PluginCall call) {
        try {
            String rawCh = call.getString("channelName");
            final String channelName = normalizeChannelName(rawCh != null ? rawCh : "12");
            String rawPass = call.getString("passcode");
            String passcode = (rawPass != null ? rawPass : "YES").trim().toUpperCase(Locale.ROOT);

            String devId = call.getString("deviceId");
            if (devId != null) localDeviceId = devId.trim();
            String cs = call.getString("callsign");
            if (cs != null) localCallsign = cs.trim().toUpperCase(Locale.ROOT);

            Double passedJoinedAt = call.getDouble("joinedAt");
            if (passedJoinedAt != null && passedJoinedAt.longValue() > 0L) {
                localJoinedAt = passedJoinedAt.longValue();
            } else if (localJoinedAt <= 0L) {
                localJoinedAt = System.currentTimeMillis();
            }

            Integer bat = call.getInt("batteryLevel");
            if (bat != null) localBatteryLevel = bat;
            Integer ep = call.getInt("epoch");
            currentEpoch = (ep != null) ? ep : (currentEpoch + 1);

            if (!isWifiDirectSupported()) {
                call.reject("Perangkat tidak mendukung Wi-Fi Direct.");
                return;
            }
            if (!isWifiEnabled() || !isLocationEnabled()) {
                String hwMsg = "Aktifkan Wi-Fi dan Lokasi (GPS) HP terlebih dahulu";
                statusMessage = hwMsg;
                currentRole = "IDLE";
                isScanning = false;
                isConnected = false;
                emitStateChanged("HARDWARE_DISABLED");
                call.reject(hwMsg);
                return;
            }
            if (!ensureInitialized()) {
                call.reject("Gagal menginisialisasi WifiP2pManager.");
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                call.reject("WifiP2pManager atau Channel tidak tersedia.");
                return;
            }

            manualLeaveInProgress = false;
            targetChannelName = channelName;
            targetPasscodeHash = computeGroupHash(channelName, passcode);
            currentRole = "MASTER";
            isScanning = false;
            connectAttemptedAddress = "";
            statusMessage = "Membentuk grup Wi-Fi Direct MASTER (" + channelName + ")...";
            unbindProcessNetworkAsync();
            closeClientUdpSocketAsync();
            cleanupP2pDiscoveryAndService();
            startStarRelayServerAsync(DIRECT_GROUP_PORT);

            final AtomicBoolean callSettled = new AtomicBoolean(false);
            final Runnable proceedCreate = new Runnable() {
                @Override
                public void run() {
                    try {
                        mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
                            @Override
                            public void onSuccess() {
                                try {
                                    isConnected = true;
                                    isGroupOwner = true;
                                    groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
                                    registerMasterDnsSdService(channelName, targetPasscodeHash);

                                    mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                        @Override
                                        public void onConnectionInfoAvailable(WifiP2pInfo info) {
                                            try {
                                                if (info != null && info.groupOwnerAddress != null) {
                                                    String resolvedIp = info.groupOwnerAddress.getHostAddress();
                                                    if (resolvedIp != null && !resolvedIp.trim().isEmpty() && !"0.0.0.0".equals(resolvedIp)) {
                                                        groupOwnerAddress = resolvedIp;
                                                    }
                                                }
                                                statusMessage = "MASTER P2P aktif (" + groupOwnerAddress + ":" + DIRECT_GROUP_PORT + ")";
                                                emitStateChanged("GROUP_CREATED");
                                                if (callSettled.compareAndSet(false, true)) {
                                                    JSObject res = buildStateObject(null);
                                                    res.put("ok", true);
                                                    res.put("role", "MASTER");
                                                    res.put("ip", groupOwnerAddress);
                                                    res.put("port", DIRECT_GROUP_PORT);
                                                    res.put("relayStarted", true);
                                                    res.put("serviceTag", targetPasscodeHash);
                                                    call.resolve(res);
                                                }
                                            } catch (Exception e) {
                                                if (callSettled.compareAndSet(false, true)) {
                                                    call.reject(safeExceptionMessage(e, "Gagal membaca info grup Wi-Fi Direct."));
                                                }
                                            }
                                        }
                                    });
                                } catch (Exception e) {
                                    if (callSettled.compareAndSet(false, true)) {
                                        call.reject(safeExceptionMessage(e, "Gagal menyelesaikan pembuatan grup."));
                                    }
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
                                                    String existingIp = info.groupOwnerAddress != null
                                                        ? info.groupOwnerAddress.getHostAddress()
                                                        : null;
                                                    groupOwnerAddress = (existingIp != null && !existingIp.trim().isEmpty() && !"0.0.0.0".equals(existingIp))
                                                        ? existingIp
                                                        : DEFAULT_GROUP_OWNER_IP;
                                                    registerMasterDnsSdService(channelName, targetPasscodeHash);
                                                    statusMessage = "MASTER P2P aktif (" + groupOwnerAddress + ":" + DIRECT_GROUP_PORT + ")";
                                                    emitStateChanged("GROUP_REUSED");
                                                    if (callSettled.compareAndSet(false, true)) {
                                                        JSObject res = buildStateObject(null);
                                                        res.put("ok", true);
                                                        res.put("role", "MASTER");
                                                        res.put("ip", groupOwnerAddress);
                                                        res.put("port", DIRECT_GROUP_PORT);
                                                        res.put("relayStarted", true);
                                                        res.put("serviceTag", targetPasscodeHash);
                                                        call.resolve(res);
                                                    }
                                                } else {
                                                    statusMessage = formatP2pError(reason, "Gagal membentuk grup Wi-Fi Direct.");
                                                    currentRole = "IDLE";
                                                    isConnected = false;
                                                    emitStateChanged("CREATE_FAILED");
                                                    if (callSettled.compareAndSet(false, true)) {
                                                        call.reject(statusMessage);
                                                    }
                                                }
                                            } catch (Exception e) {
                                                if (callSettled.compareAndSet(false, true)) {
                                                    call.reject(safeExceptionMessage(e, "Gagal membentuk grup Wi-Fi Direct."));
                                                }
                                            }
                                        }
                                    });
                                } catch (Exception e) {
                                    if (callSettled.compareAndSet(false, true)) {
                                        call.reject(safeExceptionMessage(e, "Gagal memeriksa grup aktif."));
                                    }
                                }
                            }
                        });
                    } catch (Exception e) {
                        if (callSettled.compareAndSet(false, true)) {
                            call.reject(safeExceptionMessage(e, "Exception createMasterGroup."));
                        }
                    }
                }
            };

            try {
                mgr.removeGroup(ch, new WifiP2pManager.ActionListener() {
                    @Override
                    public void onSuccess() {
                        mainHandler.postDelayed(proceedCreate, 150L);
                    }

                    @Override
                    public void onFailure(int reason) {
                        mainHandler.postDelayed(proceedCreate, 150L);
                    }
                });
            } catch (Exception ignored) {
                mainHandler.postDelayed(proceedCreate, 150L);
            }
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal memulai grup Wi-Fi Direct."));
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedJoinMasterGroup(final PluginCall call) {
        try {
            String rawCh = call.getString("channelName");
            final String channelName = normalizeChannelName(rawCh != null ? rawCh : "12");
            String rawPass = call.getString("passcode");
            String passcode = (rawPass != null ? rawPass : "YES").trim().toUpperCase(Locale.ROOT);

            String devId = call.getString("deviceId");
            if (devId != null) localDeviceId = devId.trim();
            String cs = call.getString("callsign");
            if (cs != null) localCallsign = cs.trim().toUpperCase(Locale.ROOT);

            Double passedJoinedAt = call.getDouble("joinedAt");
            if (passedJoinedAt != null && passedJoinedAt.longValue() > 0L) {
                localJoinedAt = passedJoinedAt.longValue();
            } else if (localJoinedAt <= 0L) {
                localJoinedAt = System.currentTimeMillis();
            }

            Integer bat = call.getInt("batteryLevel");
            if (bat != null) localBatteryLevel = bat;

            if (!isWifiDirectSupported()) {
                call.reject("Perangkat tidak mendukung Wi-Fi Direct.");
                return;
            }
            if (!isWifiEnabled() || !isLocationEnabled()) {
                String hwMsg = "Aktifkan Wi-Fi dan Lokasi (GPS) HP terlebih dahulu";
                statusMessage = hwMsg;
                currentRole = "IDLE";
                isScanning = false;
                isConnected = false;
                emitStateChanged("HARDWARE_DISABLED");
                call.reject(hwMsg);
                return;
            }
            if (!ensureInitialized()) {
                call.reject("Gagal menginisialisasi WifiP2pManager.");
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                call.reject("WifiP2pManager atau Channel tidak tersedia.");
                return;
            }

            manualLeaveInProgress = false;
            targetChannelName = channelName;
            targetPasscodeHash = computeGroupHash(channelName, passcode);
            currentRole = "CLIENT";
            isScanning = true;
            connectAttemptedAddress = "";
            lastConnectAttemptMs = 0L;
            discoveredServices.clear();
            statusMessage = "Mencari grup DUAL-COMM (" + channelName + ") secara otomatis...";
            unbindProcessNetworkAsync();
            stopStarRelayServerAsync();
            startClientUdpListenerAsync();

            final AtomicBoolean callSettled = new AtomicBoolean(false);
            try {
                mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                    @Override
                    public void onConnectionInfoAvailable(WifiP2pInfo info) {
                        try {
                            if (info != null && info.groupFormed && !info.isGroupOwner) {
                                isConnected = true;
                                isGroupOwner = false;
                                String ownerIp = info.groupOwnerAddress != null
                                    ? info.groupOwnerAddress.getHostAddress()
                                    : null;
                                groupOwnerAddress = (ownerIp != null && !ownerIp.trim().isEmpty() && !"0.0.0.0".equals(ownerIp))
                                    ? ownerIp
                                    : DEFAULT_GROUP_OWNER_IP;
                                isScanning = false;
                                statusMessage = "Terhubung ke Master (" + groupOwnerAddress + ":" + DIRECT_GROUP_PORT + ")";
                                emitStateChanged("CLIENT_CONNECTED");
                                if (callSettled.compareAndSet(false, true)) {
                                    JSObject res = buildStateObject(null);
                                    res.put("ok", true);
                                    res.put("role", "CLIENT");
                                    res.put("ip", groupOwnerAddress);
                                    res.put("port", DIRECT_GROUP_PORT);
                                    res.put("serviceTag", targetPasscodeHash);
                                    call.resolve(res);
                                }
                                return;
                            }

                            startDnsSdDiscoveryAndConnect(channelName, targetPasscodeHash);
                            emitStateChanged("SCANNING_MASTER");
                            if (callSettled.compareAndSet(false, true)) {
                                JSObject res = buildStateObject(null);
                                res.put("ok", true);
                                res.put("role", "CLIENT");
                                res.put("ip", DEFAULT_GROUP_OWNER_IP);
                                res.put("port", DIRECT_GROUP_PORT);
                                res.put("serviceTag", targetPasscodeHash);
                                call.resolve(res);
                            }
                        } catch (Exception e) {
                            if (callSettled.compareAndSet(false, true)) {
                                call.reject(safeExceptionMessage(e, "Gagal memproses status koneksi Wi-Fi Direct."));
                            }
                        }
                    }
                });
            } catch (Exception e) {
                if (callSettled.compareAndSet(false, true)) {
                    call.reject(safeExceptionMessage(e, "Gagal memulai pencarian Wi-Fi Direct."));
                }
            }
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal bergabung ke grup Wi-Fi Direct."));
        }
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    public void leaveGroup(final PluginCall call) {
        try {
            Boolean forTakeoverVal = call.getBoolean("forTakeover");
            final boolean isAutoTakeoverCleanup = forTakeoverVal != null && forTakeoverVal;
            manualLeaveInProgress = !isAutoTakeoverCleanup;
            currentRole = "IDLE";
            isScanning = false;
            isConnected = false;
            isGroupOwner = false;
            groupOwnerAddress = "";
            connectAttemptedAddress = "";
            discoveredServices.clear();
            stopStarRelayServerAsync();
            closeClientUdpSocketAsync();
            cleanupP2pDiscoveryAndService();
            unbindProcessNetworkAsync();

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            final AtomicBoolean callSettled = new AtomicBoolean(false);
            if (mgr != null && ch != null) {
                try {
                    mgr.cancelConnect(ch, null);
                } catch (Exception ignored) {
                }
                try {
                    mgr.removeGroup(ch, new WifiP2pManager.ActionListener() {
                        @Override
                        public void onSuccess() {
                            statusMessage = isAutoTakeoverCleanup
                                ? "Membersihkan grup lama untuk Auto-Takeover..."
                                : "Keluar dari grup Wi-Fi Direct.";
                            emitStateChanged(isAutoTakeoverCleanup ? "TAKEOVER_CLEANUP" : "LEFT_GROUP");
                            if (callSettled.compareAndSet(false, true)) {
                                JSObject res = buildStateObject(null);
                                res.put("ok", true);
                                call.resolve(res);
                            }
                        }

                        @Override
                        public void onFailure(int reason) {
                            statusMessage = isAutoTakeoverCleanup
                                ? "Membersihkan grup lama..."
                                : "Grup Wi-Fi Direct ditutup.";
                            emitStateChanged(isAutoTakeoverCleanup ? "TAKEOVER_CLEANUP" : "LEFT_GROUP");
                            if (callSettled.compareAndSet(false, true)) {
                                JSObject res = buildStateObject(null);
                                res.put("ok", true);
                                call.resolve(res);
                            }
                        }
                    });
                    return;
                } catch (Exception ignored) {
                }
            }

            statusMessage = "Grup Wi-Fi Direct ditutup.";
            emitStateChanged(isAutoTakeoverCleanup ? "TAKEOVER_CLEANUP" : "LEFT_GROUP");
            if (callSettled.compareAndSet(false, true)) {
                JSObject res = buildStateObject(null);
                res.put("ok", true);
                call.resolve(res);
            }
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal menutup grup Wi-Fi Direct."));
        }
    }

    /**
     * Mengirim paket terenkripsi langsung via Star-Relay (WebSocket + UDP port 8765)
     * 100% di background CachedThreadPool (tidak pernah di Main UI Thread).
     */
    @PluginMethod
    public void sendPacket(final PluginCall call) {
        try {
            final String base64Data = call.getString("data");
            final String textData = call.getString("text");
            final String fallbackPayload = call.getString("payload");

            final byte[] payloadBytes;
            if (base64Data != null && !base64Data.isEmpty()) {
                byte[] decoded;
                try {
                    decoded = Base64.decode(base64Data, Base64.DEFAULT);
                } catch (Exception e) {
                    decoded = null;
                }
                payloadBytes = decoded;
            } else if (textData != null && !textData.isEmpty()) {
                payloadBytes = textData.getBytes(StandardCharsets.UTF_8);
            } else if (fallbackPayload != null && !fallbackPayload.isEmpty()) {
                payloadBytes = fallbackPayload.getBytes(StandardCharsets.UTF_8);
            } else {
                payloadBytes = null;
            }

            if (payloadBytes == null || payloadBytes.length == 0) {
                call.reject("Payload paket kosong atau tidak valid.");
                return;
            }

            String requestedIp = call.getString("targetIp");
            final String targetIp;
            if (requestedIp != null && !requestedIp.trim().isEmpty()) {
                targetIp = requestedIp.trim();
            } else if (groupOwnerAddress != null && !groupOwnerAddress.trim().isEmpty()) {
                targetIp = groupOwnerAddress;
            } else {
                targetIp = DEFAULT_GROUP_OWNER_IP;
            }

            Integer requestedPort = call.getInt("port");
            final int targetPort = (requestedPort != null && requestedPort > 0) ? requestedPort : DIRECT_GROUP_PORT;
            final boolean isBinary = base64Data != null && !base64Data.isEmpty();

            networkExecutor.execute(new Runnable() {
                @Override
                public void run() {
                    boolean delivered = false;
                    try {
                        if ("MASTER".equals(currentRole) && relayRunning.get()) {
                            int opcode = isBinary ? 0x2 : 0x1;
                            byte[] wireFrame = buildWebSocketWireFrame(opcode, payloadBytes);
                            for (RelayWsSession client : wsClients) {
                                if (client.enqueueWireFrame(wireFrame, false)) {
                                    delivered = true;
                                }
                            }
                            DatagramSocket udpSock = udpRelaySocket;
                            if (udpSock != null && !udpSock.isClosed()) {
                                for (InetSocketAddress endpoint : udpClientEndpoints.values()) {
                                    try {
                                        udpSock.send(new DatagramPacket(
                                            payloadBytes,
                                            payloadBytes.length,
                                            endpoint.getAddress(),
                                            endpoint.getPort()
                                        ));
                                        delivered = true;
                                    } catch (Exception ignored) {
                                    }
                                }
                            }
                        } else {
                            DatagramSocket sock = ensureClientUdpSocketSync();
                            if (sock != null && !sock.isClosed()) {
                                InetAddress addr = InetAddress.getByName(targetIp);
                                sock.send(new DatagramPacket(payloadBytes, payloadBytes.length, addr, targetPort));
                                delivered = true;
                            }
                        }
                    } catch (Exception ignored) {
                    }

                    JSObject res = new JSObject();
                    res.put("ok", delivered);
                    res.put("port", targetPort);
                    res.put("targetIp", targetIp);
                    call.resolve(res);
                }
            });
        } catch (Exception e) {
            call.reject(safeExceptionMessage(e, "Gagal mengirim paket UDP."));
        }
    }

    // -------------------------------------------------------------------------
    // Wi-Fi Direct Initialization, Receiver (Android 14+ safe), DNS-SD Discovery
    // -------------------------------------------------------------------------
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
                            if (!manualLeaveInProgress && "CLIENT".equals(currentRole)) {
                                emitStateChanged("MASTER_LOST");
                            }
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
                                groupOwnerAddress = "";
                                statusMessage = "Wi-Fi HP mati — aktifkan Wi-Fi untuk Wi-Fi Direct.";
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
                                                tryConnectBestDiscoveredPeer();
                                            }
                                            emitStateChanged("PEERS_UPDATED");
                                        } catch (Exception ignored) {
                                        }
                                    }
                                });
                            } catch (Exception ignored) {
                            }
                        } else if (WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION.equals(action)) {
                            final boolean wasConnected = isConnected;
                            final String prevRole = currentRole;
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
                                                unbindProcessNetworkAsync();
                                                if (info.isGroupOwner) {
                                                    currentRole = "MASTER";
                                                    closeClientUdpSocketAsync();
                                                    startStarRelayServerAsync(DIRECT_GROUP_PORT);
                                                    statusMessage = "MASTER P2P aktif (" + groupOwnerAddress + ":" + DIRECT_GROUP_PORT + ")";
                                                } else {
                                                    currentRole = "CLIENT";
                                                    startClientUdpListenerAsync();
                                                    statusMessage = "Terhubung ke Master (" + groupOwnerAddress + ":" + DIRECT_GROUP_PORT + ")";
                                                }
                                                emitStateChanged("CONNECTED");
                                            } else {
                                                isConnected = false;
                                                isGroupOwner = false;
                                                groupOwnerAddress = "";
                                                if (wasConnected && !manualLeaveInProgress && "CLIENT".equals(prevRole)) {
                                                    statusMessage = "MASTER KELUAR — MENGALIHKAN KENDALI JARING...";
                                                    emitStateChanged("MASTER_LOST");
                                                } else {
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
            filter.addAction(WifiP2pManager.WIFI_P2P_THIS_DEVICE_CHANGED_ACTION);

            try {
                ContextCompat.registerReceiver(appCtx, receiver, filter, ContextCompat.RECEIVER_NOT_EXPORTED);
                wifiP2pReceiver = receiver;
            } catch (Exception ignored) {
            }
        }
    }

    @SuppressLint("MissingPermission")
    private void registerMasterDnsSdService(String channelName, String passcodeHash) {
        final WifiP2pManager mgr = wifiP2pManager;
        final WifiP2pManager.Channel ch = wifiP2pChannel;
        if (mgr == null || ch == null) return;
        try {
            Map<String, String> txtRecord = new HashMap<>();
            txtRecord.put("app", "DUALCOMM");
            txtRecord.put("ch", channelName);
            txtRecord.put("hash", passcodeHash);
            txtRecord.put("goIp", groupOwnerAddress.isEmpty() ? DEFAULT_GROUP_OWNER_IP : groupOwnerAddress);
            txtRecord.put("port", String.valueOf(DIRECT_GROUP_PORT));
            txtRecord.put("mid", localDeviceId);
            txtRecord.put("cs", localCallsign);
            txtRecord.put("jts", String.valueOf(localJoinedAt));
            txtRecord.put("bat", String.valueOf(localBatteryLevel));
            txtRecord.put("ep", String.valueOf(currentEpoch));

            String instanceName = "DC_" + channelName + "_" + passcodeHash;
            final WifiP2pDnsSdServiceInfo service = WifiP2pDnsSdServiceInfo.newInstance(
                instanceName,
                SERVICE_TYPE,
                txtRecord
            );
            localServiceInfo = service;
            mgr.clearLocalServices(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    try {
                        mgr.addLocalService(ch, service, null);
                    } catch (Exception ignored) {
                    }
                }

                @Override
                public void onFailure(int reason) {
                    try {
                        mgr.addLocalService(ch, service, null);
                    } catch (Exception ignored) {
                    }
                }
            });

            mgr.setDnsSdResponseListeners(
                ch,
                new WifiP2pManager.DnsSdServiceResponseListener() {
                    @Override
                    public void onDnsSdServiceAvailable(String instanceName, String registrationType, WifiP2pDevice srcDevice) {
                        // No-op on master
                    }
                },
                new WifiP2pManager.DnsSdTxtRecordListener() {
                    @Override
                    public void onDnsSdTxtRecordAvailable(String fullDomainName, Map<String, String> txtRecordMap, WifiP2pDevice srcDevice) {
                        handleDiscoveredServiceRecord(txtRecordMap, srcDevice);
                    }
                }
            );

            final WifiP2pDnsSdServiceRequest req = WifiP2pDnsSdServiceRequest.newInstance();
            serviceRequest = req;
            mgr.clearServiceRequests(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    try {
                        mgr.addServiceRequest(ch, req, new WifiP2pManager.ActionListener() {
                            @Override
                            public void onSuccess() {
                                try {
                                    mgr.discoverServices(ch, null);
                                } catch (Exception ignored) {
                                }
                            }

                            @Override
                            public void onFailure(int reason) {
                            }
                        });
                    } catch (Exception ignored) {
                    }
                }

                @Override
                public void onFailure(int reason) {
                }
            });
        } catch (Exception ignored) {
        }
    }

    @SuppressLint("MissingPermission")
    private void startDnsSdDiscoveryAndConnect(final String channelName, final String passcodeHash) {
        final WifiP2pManager mgr = wifiP2pManager;
        final WifiP2pManager.Channel ch = wifiP2pChannel;
        if (mgr == null || ch == null) return;

        try {
            mgr.setDnsSdResponseListeners(
                ch,
                new WifiP2pManager.DnsSdServiceResponseListener() {
                    @Override
                    public void onDnsSdServiceAvailable(String instanceName, String registrationType, WifiP2pDevice srcDevice) {
                        try {
                            String expectedPrefix = "DC_" + channelName + "_" + passcodeHash;
                            String addr = srcDevice != null ? srcDevice.deviceAddress : null;
                            if (expectedPrefix.equals(instanceName) && addr != null && !addr.trim().isEmpty()
                                && "CLIENT".equals(currentRole) && !isConnected) {
                                connectSilentToDevice(addr);
                            }
                        } catch (Exception ignored) {
                        }
                    }
                },
                new WifiP2pManager.DnsSdTxtRecordListener() {
                    @Override
                    public void onDnsSdTxtRecordAvailable(String fullDomainName, Map<String, String> txtRecordMap, WifiP2pDevice srcDevice) {
                        handleDiscoveredServiceRecord(txtRecordMap, srcDevice);
                    }
                }
            );

            final WifiP2pDnsSdServiceRequest req = WifiP2pDnsSdServiceRequest.newInstance();
            serviceRequest = req;
            mgr.clearServiceRequests(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    try {
                        mgr.addServiceRequest(ch, req, new WifiP2pManager.ActionListener() {
                            @Override
                            public void onSuccess() {
                                try {
                                    mgr.discoverServices(ch, new WifiP2pManager.ActionListener() {
                                        @Override
                                        public void onSuccess() {
                                            safeDiscoverPeers(mgr, ch);
                                        }

                                        @Override
                                        public void onFailure(int reason) {
                                            safeDiscoverPeers(mgr, ch);
                                        }
                                    });
                                } catch (Exception ignored) {
                                    safeDiscoverPeers(mgr, ch);
                                }
                            }

                            @Override
                            public void onFailure(int reason) {
                                safeDiscoverPeers(mgr, ch);
                            }
                        });
                    } catch (Exception ignored) {
                        safeDiscoverPeers(mgr, ch);
                    }
                }

                @Override
                public void onFailure(int reason) {
                    safeDiscoverPeers(mgr, ch);
                }
            });
        } catch (Exception ignored) {
            safeDiscoverPeers(mgr, ch);
        }
    }

    @SuppressLint("MissingPermission")
    private void safeDiscoverPeers(WifiP2pManager mgr, WifiP2pManager.Channel ch) {
        if (mgr == null || ch == null || !hasDirectRuntimePermissions()) return;
        try {
            mgr.discoverPeers(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    // Scanning active
                }

                @Override
                public void onFailure(int reason) {
                    statusMessage = formatP2pError(reason, "Gagal memindai perangkat Wi-Fi Direct.");
                    emitStateChanged("DISCOVERY_FAILED");
                }
            });
        } catch (Exception ignored) {
        }
    }

    private void handleDiscoveredServiceRecord(Map<String, String> txtMap, WifiP2pDevice srcDevice) {
        try {
            if (txtMap == null || srcDevice == null) return;
            if (!"DUALCOMM".equals(txtMap.get("app"))) return;

            String chName = safeStr(txtMap.get("ch"));
            String hash = safeStr(txtMap.get("hash"));
            if (!chName.equals(targetChannelName) || !hash.equals(targetPasscodeHash)) return;

            String remoteMid = safeStr(txtMap.get("mid"));
            String remoteCs = safeStr(txtMap.get("cs"));
            long remoteJoinedAt = parseLongOrDefault(txtMap.get("jts"), Long.MAX_VALUE);
            int remoteBat = parseIntOrDefault(txtMap.get("bat"), 100);
            int remoteEpoch = parseIntOrDefault(txtMap.get("ep"), 1);
            String addr = srcDevice.deviceAddress;
            if (addr == null || addr.isEmpty()) return;

            String devName = (srcDevice.deviceName != null && !srcDevice.deviceName.isEmpty())
                ? srcDevice.deviceName
                : remoteCs;
            ServiceRecord rec = new ServiceRecord(
                addr,
                devName,
                chName,
                hash,
                remoteMid,
                remoteCs,
                remoteJoinedAt,
                remoteBat,
                remoteEpoch,
                System.currentTimeMillis()
            );
            discoveredServices.put(addr, rec);

            if ("MASTER".equals(currentRole) && !remoteMid.isEmpty() && !remoteMid.equals(localDeviceId)) {
                int cmp = compareMasterRank(
                    remoteJoinedAt, remoteBat, remoteMid,
                    localJoinedAt, localBatteryLevel, localDeviceId
                );
                if (cmp < 0) {
                    JSObject detail = new JSObject();
                    detail.put("event", "SPLIT_BRAIN_DEMOTE");
                    detail.put("winningMasterId", remoteMid);
                    detail.put("winningCallsign", remoteCs);
                    detail.put("winningDeviceAddress", addr);
                    detail.put("channelName", chName);
                    notifyListeners("directGroupSplitBrain", detail);
                    dispatchWindowEvent("tacticalDirectGroupEvent", detail);
                }
                return;
            }

            if ("CLIENT".equals(currentRole) && !isConnected) {
                connectSilentToDevice(addr);
            }
        } catch (Exception ignored) {
        }
    }

    @SuppressLint("MissingPermission")
    private void tryConnectBestDiscoveredPeer() {
        try {
            if (!"CLIENT".equals(currentRole) || isConnected) return;
            long now = System.currentTimeMillis();

            ServiceRecord best = null;
            for (ServiceRecord rec : discoveredServices.values()) {
                if (!rec.channelName.equals(targetChannelName) || !rec.passcodeHash.equals(targetPasscodeHash)) {
                    continue;
                }
                if (best == null || compareMasterRank(
                    rec.joinedAt, rec.batteryLevel, rec.masterId,
                    best.joinedAt, best.batteryLevel, best.masterId
                ) < 0) {
                    best = rec;
                }
            }
            if (best != null) {
                connectSilentToDevice(best.deviceAddress);
                return;
            }

            for (WifiP2pDevice dev : discoveredPeers) {
                if (dev.isGroupOwner() && (dev.status == WifiP2pDevice.AVAILABLE || dev.status == WifiP2pDevice.INVITED)) {
                    String goAddr = dev.deviceAddress;
                    if (goAddr != null && !goAddr.trim().isEmpty() && now - lastConnectAttemptMs > 2500L) {
                        connectSilentToDevice(goAddr);
                    }
                    break;
                }
            }
        } catch (Exception ignored) {
        }
    }

    @SuppressLint("MissingPermission")
    private void connectSilentToDevice(final String deviceAddress) {
        try {
            if (deviceAddress == null || deviceAddress.trim().isEmpty() || !hasDirectRuntimePermissions()) return;
            long now = System.currentTimeMillis();
            if (deviceAddress.equals(connectAttemptedAddress) && now - lastConnectAttemptMs < 2500L) {
                return;
            }
            connectAttemptedAddress = deviceAddress;
            lastConnectAttemptMs = now;

            WifiP2pManager mgr = wifiP2pManager;
            WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) return;

            WifiP2pConfig config = new WifiP2pConfig();
            config.deviceAddress = deviceAddress;
            config.wps.setup = WpsInfo.PBC;
            config.groupOwnerIntent = 0;

            mgr.connect(ch, config, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    statusMessage = "Menyambung ke Master Wi-Fi Direct (" + deviceAddress + ")...";
                    emitStateChanged("CONNECTING_MASTER");
                }

                @Override
                public void onFailure(int reason) {
                    connectAttemptedAddress = "";
                    statusMessage = formatP2pError(reason, "Gagal menyambung ke grup Master.");
                    emitStateChanged("CONNECT_RETRY");
                }
            });
        } catch (Exception ignored) {
        }
    }

    @SuppressLint("MissingPermission")
    private void cleanupP2pDiscoveryAndService() {
        WifiP2pManager mgr = wifiP2pManager;
        WifiP2pManager.Channel ch = wifiP2pChannel;
        if (mgr == null || ch == null) return;
        try {
            mgr.stopPeerDiscovery(ch, null);
        } catch (Exception ignored) {
        }
        try {
            mgr.clearLocalServices(ch, null);
        } catch (Exception ignored) {
        }
        try {
            mgr.clearServiceRequests(ch, null);
        } catch (Exception ignored) {
        }
        localServiceInfo = null;
        serviceRequest = null;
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

    // -------------------------------------------------------------------------
    // Background Client UDP Socket & Listener on Port 8765 (Zero UI Thread I/O)
    // -------------------------------------------------------------------------
    private void startClientUdpListenerAsync() {
        socketLifecycleExecutor.execute(new Runnable() {
            @Override
            public void run() {
                startClientUdpListenerSync();
            }
        });
    }

    private void closeClientUdpSocketAsync() {
        socketLifecycleExecutor.execute(new Runnable() {
            @Override
            public void run() {
                closeClientUdpSocketSync();
            }
        });
    }

    private DatagramSocket ensureClientUdpSocketSync() {
        synchronized (serverLock) {
            if (udpClientSocket != null && !udpClientSocket.isClosed()) {
                return udpClientSocket;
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
                udpClientSocket = sock;
                return sock;
            } catch (Exception e) {
                return null;
            }
        }
    }

    private void startClientUdpListenerSync() {
        if (clientUdpListening.get() && udpClientSocket != null && !udpClientSocket.isClosed()) {
            return;
        }
        closeClientUdpSocketSync();
        final DatagramSocket sock = ensureClientUdpSocketSync();
        if (sock == null) return;
        clientUdpListening.set(true);
        networkExecutor.execute(new Runnable() {
            @Override
            public void run() {
                byte[] buf = new byte[8192];
                while (clientUdpListening.get() && !sock.isClosed()) {
                    try {
                        DatagramPacket packet = new DatagramPacket(buf, buf.length);
                        sock.receive(packet);
                        int len = packet.getLength();
                        if (len <= 0) continue;
                        byte[] payload = new byte[len];
                        System.arraycopy(packet.getData(), 0, payload, 0, len);
                        String senderHost = packet.getAddress() != null && packet.getAddress().getHostAddress() != null
                            ? packet.getAddress().getHostAddress()
                            : DEFAULT_GROUP_OWNER_IP;
                        JSObject pktObj = new JSObject();
                        pktObj.put("data", Base64.encodeToString(payload, Base64.NO_WRAP));
                        pktObj.put("senderIp", senderHost);
                        pktObj.put("port", packet.getPort());
                        notifyListeners("directGroupPacket", pktObj);
                    } catch (Exception e) {
                        if (!clientUdpListening.get() || sock.isClosed()) break;
                    }
                }
            }
        });
    }

    private void closeClientUdpSocketSync() {
        synchronized (serverLock) {
            clientUdpListening.set(false);
            DatagramSocket existing = udpClientSocket;
            udpClientSocket = null;
            if (existing != null) {
                try {
                    existing.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Background Star-Relay Audio & Signaling Server on Port 8765
    // -------------------------------------------------------------------------
    private void startStarRelayServerAsync(final int port) {
        socketLifecycleExecutor.execute(new Runnable() {
            @Override
            public void run() {
                startStarRelayServerSync(port);
            }
        });
    }

    private void stopStarRelayServerAsync() {
        socketLifecycleExecutor.execute(new Runnable() {
            @Override
            public void run() {
                stopStarRelayServerSync();
            }
        });
    }

    private void startStarRelayServerSync(int port) {
        synchronized (serverLock) {
            if (relayRunning.get()
                && wsServerSocket != null && !wsServerSocket.isClosed()
                && udpRelaySocket != null && !udpRelaySocket.isClosed()) {
                return;
            }
            stopStarRelayServerSync();
            Context ctx = getContext();
            if (ctx == null) return;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;

            try {
                final ServerSocket server = new ServerSocket();
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("0.0.0.0", port));

                final DatagramSocket udp = new DatagramSocket(null);
                udp.setReuseAddress(true);
                udp.setBroadcast(true);
                udp.setReceiveBufferSize(131072);
                udp.setSendBufferSize(131072);
                udp.setTrafficClass(0x10);
                udp.bind(new InetSocketAddress("0.0.0.0", port));

                try {
                    WifiManager wm = (WifiManager) appCtx.getSystemService(Context.WIFI_SERVICE);
                    if (wm != null) {
                        multicastLock = wm.createMulticastLock("DualComm::DirectGroupMulticast");
                        if (multicastLock != null) {
                            multicastLock.setReferenceCounted(false);
                            multicastLock.acquire();
                        }
                        int lockMode = (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q)
                            ? WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                            : WifiManager.WIFI_MODE_FULL_HIGH_PERF;
                        wifiLock = wm.createWifiLock(lockMode, "DualComm::DirectGroupWifiLock");
                        if (wifiLock != null) {
                            wifiLock.setReferenceCounted(false);
                            wifiLock.acquire();
                        }
                    }
                } catch (Exception ignored) {
                }

                wsServerSocket = server;
                udpRelaySocket = udp;
                relayRunning.set(true);

                networkExecutor.execute(new Runnable() {
                    @Override
                    public void run() {
                        acceptWsLoop(server);
                    }
                });
                networkExecutor.execute(new Runnable() {
                    @Override
                    public void run() {
                        udpStarRelayLoop(udp);
                    }
                });
            } catch (Exception e) {
                stopStarRelayServerSync();
            }
        }
    }

    private void stopStarRelayServerSync() {
        synchronized (serverLock) {
            relayRunning.set(false);
            for (RelayWsSession client : wsClients) {
                client.close();
            }
            wsClients.clear();
            udpClientEndpoints.clear();

            ServerSocket oldServer = wsServerSocket;
            wsServerSocket = null;
            if (oldServer != null) {
                try {
                    oldServer.close();
                } catch (Exception ignored) {
                }
            }

            DatagramSocket oldUdp = udpRelaySocket;
            udpRelaySocket = null;
            if (oldUdp != null) {
                try {
                    oldUdp.close();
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

            try {
                if (wifiLock != null && wifiLock.isHeld()) {
                    wifiLock.release();
                }
            } catch (Exception ignored) {
            }
            wifiLock = null;
        }
    }

    private void udpStarRelayLoop(DatagramSocket socket) {
        byte[] buf = new byte[8192];
        while (relayRunning.get() && !socket.isClosed()) {
            try {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                socket.receive(packet);
                int len = packet.getLength();
                InetAddress addr = packet.getAddress();
                if (addr == null) continue;
                String senderHost = addr.getHostAddress();
                if (senderHost == null) continue;
                String senderKey = senderHost + ":" + packet.getPort();
                udpClientEndpoints.put(senderKey, new InetSocketAddress(addr, packet.getPort()));

                if (len <= 0) continue;
                byte[] payload = new byte[len];
                System.arraycopy(packet.getData(), 0, payload, 0, len);

                for (Map.Entry<String, InetSocketAddress> entry : udpClientEndpoints.entrySet()) {
                    if (!entry.getKey().equals(senderKey)) {
                        InetSocketAddress target = entry.getValue();
                        try {
                            socket.send(new DatagramPacket(payload, payload.length, target.getAddress(), target.getPort()));
                        } catch (Exception ignored) {
                        }
                    }
                }

                byte[] wireFrame = buildWebSocketWireFrame(0x2, payload);
                for (RelayWsSession client : wsClients) {
                    client.enqueueWireFrame(wireFrame, false);
                }

                JSObject pktObj = new JSObject();
                pktObj.put("data", Base64.encodeToString(payload, Base64.NO_WRAP));
                pktObj.put("senderIp", senderHost);
                pktObj.put("port", packet.getPort());
                notifyListeners("directGroupPacket", pktObj);
            } catch (Exception e) {
                if (!relayRunning.get() || socket.isClosed()) break;
            }
        }
    }

    private void acceptWsLoop(ServerSocket server) {
        while (relayRunning.get() && !server.isClosed()) {
            try {
                final Socket socket = server.accept();
                socket.setTcpNoDelay(true);
                try {
                    socket.setTrafficClass(0x10);
                    socket.setSendBufferSize(32768);
                } catch (Exception ignored) {
                }
                if (wsClients.size() >= MAX_WS_CLIENTS) {
                    try {
                        socket.close();
                    } catch (Exception ignored) {
                    }
                    continue;
                }
                networkExecutor.execute(new Runnable() {
                    @Override
                    public void run() {
                        handleWsClient(socket);
                    }
                });
            } catch (Exception e) {
                if (!relayRunning.get() || server.isClosed()) break;
            }
        }
    }

    private void handleWsClient(Socket socket) {
        RelayWsSession session = null;
        try {
            BufferedInputStream input = new BufferedInputStream(socket.getInputStream());
            OutputStream output = socket.getOutputStream();
            Map<String, String> headers = readHttpUpgradeHeaders(input);
            if (headers == null) {
                socket.close();
                return;
            }
            String wsKey = headers.get("sec-websocket-key");
            if (wsKey == null) {
                socket.close();
                return;
            }

            String acceptHash = computeWebSocketAcceptKey(wsKey);
            byte[] handshake = (
                "HTTP/1.1 101 Switching Protocols\r\n" +
                    "Upgrade: websocket\r\n" +
                    "Connection: Upgrade\r\n" +
                    "Sec-WebSocket-Accept: " + acceptHash + "\r\n\r\n"
            ).getBytes(StandardCharsets.UTF_8);
            output.write(handshake);
            output.flush();

            session = new RelayWsSession(socket, output);
            session.startWriter(networkExecutor);
            wsClients.add(session);

            ByteArrayOutputStream fragmented = new ByteArrayOutputStream();
            int opcode = 0x1;
            while (relayRunning.get() && !socket.isClosed()) {
                WsFrame frame = readWebSocketFrame(input);
                if (frame == null) break;
                if (frame.opcode == 0x8) {
                    session.sendControlFrame(0x8, new byte[0]);
                    break;
                } else if (frame.opcode == 0x9) {
                    session.sendControlFrame(0xA, frame.payload);
                } else if (frame.opcode == 0x1 || frame.opcode == 0x2 || frame.opcode == 0x0) {
                    if (frame.opcode != 0x0) opcode = frame.opcode;
                    fragmented.write(frame.payload);
                    if (frame.fin) {
                        byte[] bytes = fragmented.toByteArray();
                        fragmented.reset();
                        broadcastStarRelay(session, opcode, bytes);
                    }
                }
            }
        } catch (Exception ignored) {
        } finally {
            if (session != null) {
                wsClients.remove(session);
                session.close();
            } else {
                try {
                    socket.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    private void broadcastStarRelay(RelayWsSession sender, int opcode, byte[] payload) {
        byte[] wireFrame = buildWebSocketWireFrame(opcode, payload);
        boolean isAudio = opcode == 0x2 && payload.length > 0 && (
            payload[0] == 0x01 || payload[0] == 0x05 || payload[0] == 0x06
        );
        for (RelayWsSession client : wsClients) {
            if (client != sender) {
                if (!client.enqueueWireFrame(wireFrame, isAudio)) {
                    wsClients.remove(client);
                    client.close();
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Hardware Pre-Checks, Permissions, Hashing, Rank, Events, WebSocket Framing
    // -------------------------------------------------------------------------
    private boolean hasDirectRuntimePermissions() {
        boolean fineGranted = getPermissionState("fineLocation") == PermissionState.GRANTED;
        boolean coarseGranted = getPermissionState("coarseLocation") == PermissionState.GRANTED;
        boolean locationOk = fineGranted || coarseGranted;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            boolean nearbyOk = getPermissionState("nearbyWifi") == PermissionState.GRANTED;
            return locationOk && nearbyOk;
        }
        return locationOk;
    }

    private boolean isWifiEnabled() {
        try {
            Context ctx = getContext();
            if (ctx == null) return false;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
            WifiManager wm = (WifiManager) appCtx.getSystemService(Context.WIFI_SERVICE);
            return wm != null && wm.isWifiEnabled();
        } catch (Exception e) {
            return false;
        }
    }

    private boolean isLocationEnabled() {
        try {
            Context ctx = getContext();
            if (ctx == null) return false;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
            LocationManager lm = (LocationManager) appCtx.getSystemService(Context.LOCATION_SERVICE);
            if (lm == null) return false;
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                return lm.isLocationEnabled();
            }
            boolean gpsOn = false;
            boolean netOn = false;
            try {
                gpsOn = lm.isProviderEnabled(LocationManager.GPS_PROVIDER);
            } catch (Exception ignored) {
            }
            try {
                netOn = lm.isProviderEnabled(LocationManager.NETWORK_PROVIDER);
            } catch (Exception ignored) {
            }
            return gpsOn || netOn;
        } catch (Exception e) {
            return false;
        }
    }

    private boolean isWifiDirectSupported() {
        try {
            Context ctx = getContext();
            if (ctx == null) return false;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
            Object svc = appCtx.getSystemService(Context.WIFI_P2P_SERVICE);
            return svc instanceof WifiP2pManager
                && ctx.getPackageManager().hasSystemFeature(PackageManager.FEATURE_WIFI_DIRECT);
        } catch (Exception e) {
            return false;
        }
    }

    private void unbindProcessNetworkAsync() {
        networkExecutor.execute(new Runnable() {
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

    private String normalizeChannelName(String raw) {
        String digits = raw.replaceAll("[^0-9A-Za-z]", "").toUpperCase(Locale.ROOT);
        if (digits.isEmpty()) return "CH12";
        return digits.startsWith("CH") ? digits : ("CH" + digits);
    }

    private String computeGroupHash(String channelName, String passcode) {
        try {
            String input = channelName.toUpperCase(Locale.ROOT) + ":" + passcode.toUpperCase(Locale.ROOT);
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < Math.min(4, digest.length); i++) {
                sb.append(String.format(Locale.US, "%02X", digest[i] & 0xFF));
            }
            return sb.toString();
        } catch (Exception e) {
            return "00000000";
        }
    }

    private int compareMasterRank(long joinedA, int batA, String idA, long joinedB, int batB, String idB) {
        if (joinedA != joinedB) return Long.compare(joinedA, joinedB);
        if (batB != batA) return Integer.compare(batB, batA);
        return idA.compareTo(idB);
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
        res.put("relayRunning", relayRunning.get());
        res.put("role", currentRole);
        res.put("channelName", targetChannelName);
        res.put("serviceTag", targetPasscodeHash);
        res.put("manualLeaveInProgress", manualLeaveInProgress);
        res.put("statusMessage", statusMessage);
        res.put("peers", peersArr);
        return res;
    }

    private void emitStateChanged(String eventKind) {
        try {
            JSObject obj = buildStateObject(eventKind);
            notifyListeners("directGroupStateChanged", obj);
            if ("MASTER_LOST".equals(eventKind)) {
                notifyListeners("directGroupMasterLost", obj);
            }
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
            return "Wi-Fi Direct sedang sibuk, mencoba ulang...";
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

    private Map<String, String> readHttpUpgradeHeaders(InputStream input) throws Exception {
        ByteArrayOutputStream raw = new ByteArrayOutputStream();
        int prev3 = 0, prev2 = 0, prev1 = 0, total = 0;
        while (total < 8192) {
            int b = input.read();
            if (b == -1) return null;
            raw.write(b);
            total++;
            if (prev3 == '\r' && prev2 == '\n' && prev1 == '\r' && b == '\n') {
                break;
            }
            prev3 = prev2;
            prev2 = prev1;
            prev1 = b;
        }
        String text = new String(raw.toByteArray(), StandardCharsets.UTF_8);
        String[] lines = text.split("\r\n");
        Map<String, String> map = new HashMap<>();
        for (int i = 1; i < lines.length; i++) {
            String line = lines[i];
            int idx = line.indexOf(':');
            if (idx > 0) {
                map.put(
                    line.substring(0, idx).trim().toLowerCase(Locale.ROOT),
                    line.substring(idx + 1).trim()
                );
            }
        }
        return map;
    }

    private String computeWebSocketAcceptKey(String clientKey) throws Exception {
        MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        byte[] hash = sha1.digest((clientKey.trim() + WS_GUID).getBytes(StandardCharsets.UTF_8));
        return Base64.encodeToString(hash, Base64.NO_WRAP);
    }

    private static final class WsFrame {
        final boolean fin;
        final int opcode;
        final byte[] payload;

        WsFrame(boolean fin, int opcode, byte[] payload) {
            this.fin = fin;
            this.opcode = opcode;
            this.payload = payload;
        }
    }

    private WsFrame readWebSocketFrame(InputStream input) throws Exception {
        int b0 = input.read();
        int b1 = input.read();
        if (b0 == -1 || b1 == -1) return null;

        boolean fin = (b0 & 0x80) != 0;
        int opcode = b0 & 0x0F;
        boolean masked = (b1 & 0x80) != 0;
        long length = b1 & 0x7F;

        if (length == 126L) {
            int hi = input.read();
            int lo = input.read();
            if (hi == -1 || lo == -1) return null;
            length = ((long) hi << 8) | lo;
        } else if (length == 127L) {
            long ext = 0L;
            for (int i = 0; i < 8; i++) {
                int next = input.read();
                if (next == -1) return null;
                ext = (ext << 8) | next;
            }
            length = ext;
        }

        if (length < 0 || length > 2_097_152L) return null;
        byte[] maskKey = new byte[4];
        if (masked && !readFully(input, maskKey, 4)) return null;

        byte[] payload = new byte[(int) length];
        if (length > 0 && !readFully(input, payload, (int) length)) return null;

        if (masked) {
            for (int i = 0; i < payload.length; i++) {
                payload[i] = (byte) (payload[i] ^ maskKey[i % 4]);
            }
        }
        return new WsFrame(fin, opcode, payload);
    }

    private boolean readFully(InputStream input, byte[] dest, int len) throws Exception {
        int offset = 0;
        while (offset < len) {
            int read = input.read(dest, offset, len - offset);
            if (read <= 0) return false;
            offset += read;
        }
        return true;
    }

    private byte[] buildWebSocketWireFrame(int opcode, byte[] payload) {
        int len = payload.length;
        int headerSize = (len <= 125) ? 2 : ((len <= 65535) ? 4 : 10);
        byte[] frame = new byte[headerSize + len];
        frame[0] = (byte) (0x80 | (opcode & 0x0F));
        if (len <= 125) {
            frame[1] = (byte) len;
        } else if (len <= 65535) {
            frame[1] = 126;
            frame[2] = (byte) ((len >>> 8) & 0xFF);
            frame[3] = (byte) (len & 0xFF);
        } else {
            frame[1] = 127;
            long longLen = len;
            for (int i = 0; i < 8; i++) {
                frame[2 + i] = (byte) ((longLen >>> (56 - i * 8)) & 0xFFL);
            }
        }
        if (len > 0) {
            System.arraycopy(payload, 0, frame, headerSize, len);
        }
        return frame;
    }

    private static String safeStr(String s) {
        return s != null ? s : "";
    }

    private static long parseLongOrDefault(String s, long fallback) {
        if (s == null) return fallback;
        try {
            return Long.parseLong(s.trim());
        } catch (Exception e) {
            return fallback;
        }
    }

    private static int parseIntOrDefault(String s, int fallback) {
        if (s == null) return fallback;
        try {
            return Integer.parseInt(s.trim());
        } catch (Exception e) {
            return fallback;
        }
    }

    private final class RelayWsSession {
        private final Socket socket;
        private final OutputStream output;
        private final ArrayBlockingQueue<byte[]> sendQueue = new ArrayBlockingQueue<>(36);
        private final AtomicBoolean active = new AtomicBoolean(true);

        RelayWsSession(Socket socket, OutputStream output) {
            this.socket = socket;
            this.output = output;
        }

        void startWriter(ExecutorService pool) {
            pool.execute(new Runnable() {
                @Override
                public void run() {
                    try {
                        while (active.get() && !socket.isClosed()) {
                            byte[] first = sendQueue.take();
                            if (first.length == 0 || !active.get() || socket.isClosed()) break;
                            output.write(first);
                            int drained = 0;
                            while (drained < 8) {
                                byte[] next = sendQueue.poll();
                                if (next == null) break;
                                if (next.length == 0) {
                                    active.set(false);
                                    break;
                                }
                                output.write(next);
                                drained++;
                            }
                            output.flush();
                        }
                    } catch (Exception e) {
                        close();
                    }
                }
            });
        }

        boolean sendControlFrame(int opcode, byte[] payload) {
            return enqueueWireFrame(buildWebSocketWireFrame(opcode, payload), false);
        }

        boolean enqueueWireFrame(byte[] wireFrame, boolean isDroppableAudio) {
            if (!active.get() || socket.isClosed()) return false;
            if (isDroppableAudio && sendQueue.size() >= 20) {
                sendQueue.poll();
            }
            if (sendQueue.offer(wireFrame)) return true;
            sendQueue.poll();
            return sendQueue.offer(wireFrame) || isDroppableAudio;
        }

        void close() {
            if (active.compareAndSet(true, false)) {
                sendQueue.clear();
                sendQueue.offer(new byte[0]);
            }
            try {
                socket.close();
            } catch (Exception ignored) {
            }
        }
    }
}
