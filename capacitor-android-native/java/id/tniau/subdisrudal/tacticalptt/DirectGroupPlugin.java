package id.tniau.subdisrudal.tacticalptt;

import android.Manifest;
import android.annotation.SuppressLint;
import android.app.Activity;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.content.IntentFilter;
import android.content.pm.PackageManager;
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
import androidx.core.app.ActivityCompat;
import androidx.core.content.ContextCompat;
import com.getcapacitor.Bridge;
import com.getcapacitor.JSArray;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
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
 * - Zero-Hotspot Wi-Fi Direct (`WifiP2pManager`) + DNS-SD Local Service Matching (Channel + Passcode)
 * - Star-Relay Audio & Signaling Hub pada port `8765` (UDP `DatagramSocket` + built-in RFC 6455 `ServerSocket`)
 * - Zero external Gradle dependencies (tanpa org.java_websocket, okhttp3, ktor, atau Kotlin)
 */
@CapacitorPlugin(name = "DirectGroup")
public class DirectGroupPlugin extends Plugin {

    public static final int DIRECT_GROUP_PORT = 8765;
    public static final String DEFAULT_GROUP_OWNER_IP = "192.168.49.1";
    private static final String SERVICE_TYPE = "_dualcomm._tcp";
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final int MAX_WS_CLIENTS = 16;
    private static final int PERMISSION_REQ_CODE = 9022;

    private final Handler mainHandler = new Handler(Looper.getMainLooper());
    private final Object p2pLock = new Object();
    private final Object serverLock = new Object();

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
    private ExecutorService relayExecutor;
    private ServerSocket wsServerSocket;
    private DatagramSocket udpRelaySocket;

    // Client-side UDP socket & listener thread for port 8765
    private final AtomicBoolean clientUdpListening = new AtomicBoolean(false);
    private DatagramSocket udpClientSocket;
    private Thread clientUdpRxThread;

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
        ensureInitialized();
    }

    @Override
    protected void handleOnDestroy() {
        stopStarRelayServer();
        closeClientUdpSocket();
        cleanupP2pDiscoveryAndService();
        unregisterP2pReceiver();
        super.handleOnDestroy();
    }

    @PluginMethod
    public void checkPermissions(PluginCall call) {
        JSObject result = new JSObject();
        result.put("granted", hasAllRequiredPermissions());
        result.put("wifiDirectSupported", isWifiDirectSupported());
        call.resolve(result);
    }

    @PluginMethod
    public void requestDirectPermissions(PluginCall call) {
        List<String> missing = getMissingPermissions();
        if (missing.isEmpty()) {
            JSObject ok = new JSObject();
            ok.put("granted", true);
            call.resolve(ok);
            return;
        }
        Activity act = getActivity();
        if (act != null) {
            ActivityCompat.requestPermissions(act, missing.toArray(new String[0]), PERMISSION_REQ_CODE);
        }
        JSObject res = new JSObject();
        res.put("granted", hasAllRequiredPermissions());
        call.resolve(res);
    }

    @PluginMethod
    public void getGroupState(PluginCall call) {
        call.resolve(buildStateObject(null));
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    public void createMasterGroup(final PluginCall call) {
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
        if (!hasWifiDirectPermissions()) {
            requestMissingRuntimePermissions();
            call.reject("Izin Lokasi / Perangkat Wi-Fi Terdekat belum diberikan.");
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
        unbindProcessNetwork();
        closeClientUdpSocket();

        cleanupP2pDiscoveryAndService();
        final boolean startHubOk = startStarRelayServer(DIRECT_GROUP_PORT);
        final AtomicBoolean callSettled = new AtomicBoolean(false);

        final Runnable proceedCreate = new Runnable() {
            @Override
            public void run() {
                try {
                    mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
                        @Override
                        public void onSuccess() {
                            isConnected = true;
                            isGroupOwner = true;
                            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
                            registerMasterDnsSdService(channelName, targetPasscodeHash);

                            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                @Override
                                public void onConnectionInfoAvailable(WifiP2pInfo info) {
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
                                        res.put("ip", groupOwnerAddress);
                                        res.put("port", DIRECT_GROUP_PORT);
                                        res.put("relayStarted", startHubOk);
                                        res.put("serviceTag", targetPasscodeHash);
                                        call.resolve(res);
                                    }
                                }
                            });
                        }

                        @Override
                        public void onFailure(final int reason) {
                            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                @Override
                                public void onConnectionInfoAvailable(WifiP2pInfo info) {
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
                                            res.put("ip", groupOwnerAddress);
                                            res.put("port", DIRECT_GROUP_PORT);
                                            res.put("relayStarted", startHubOk);
                                            res.put("serviceTag", targetPasscodeHash);
                                            call.resolve(res);
                                        }
                                    } else {
                                        statusMessage = formatP2pError(reason, "Gagal membentuk grup Wi-Fi Direct.");
                                        emitStateChanged("CREATE_FAILED");
                                        if (callSettled.compareAndSet(false, true)) {
                                            call.reject(statusMessage);
                                        }
                                    }
                                }
                            });
                        }
                    });
                } catch (Exception e) {
                    if (callSettled.compareAndSet(false, true)) {
                        call.reject("Exception createMasterGroup: " + (e.getMessage() != null ? e.getMessage() : "unknown"));
                    }
                }
            }
        };

        try {
            mgr.removeGroup(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    mainHandler.postDelayed(proceedCreate, 120L);
                }

                @Override
                public void onFailure(int reason) {
                    mainHandler.postDelayed(proceedCreate, 120L);
                }
            });
        } catch (Exception ignored) {
            mainHandler.postDelayed(proceedCreate, 120L);
        }
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    public void joinMasterGroup(final PluginCall call) {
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
        if (!hasWifiDirectPermissions()) {
            requestMissingRuntimePermissions();
            call.reject("Izin Lokasi / Perangkat Wi-Fi Terdekat belum diberikan.");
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
        unbindProcessNetwork();
        stopStarRelayServer();
        startClientUdpListener();

        final AtomicBoolean callSettled = new AtomicBoolean(false);
        mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
            @Override
            public void onConnectionInfoAvailable(WifiP2pInfo info) {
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
                    res.put("ip", DEFAULT_GROUP_OWNER_IP);
                    res.put("port", DIRECT_GROUP_PORT);
                    res.put("serviceTag", targetPasscodeHash);
                    call.resolve(res);
                }
            }
        });
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    public void leaveGroup(final PluginCall call) {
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
        stopStarRelayServer();
        closeClientUdpSocket();
        cleanupP2pDiscoveryAndService();
        unbindProcessNetwork();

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
    }

    /**
     * Mengirim paket terenkripsi langsung via Star-Relay (WebSocket + UDP port 8765).
     */
    @PluginMethod
    public void sendPacket(final PluginCall call) {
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

        Runnable runSend = new Runnable() {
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
                        DatagramSocket sock = ensureClientUdpSocket();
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
        };

        ExecutorService exec = relayExecutor;
        if (exec != null && !exec.isShutdown()) {
            exec.execute(runSend);
        } else {
            new Thread(runSend, "DualComm-SendPacket").start();
        }
    }

    // -------------------------------------------------------------------------
    // Wi-Fi Direct Initialization, DNS-SD Discovery & Auto-Connect
    // -------------------------------------------------------------------------
    private boolean ensureInitialized() {
        synchronized (p2pLock) {
            Context ctx = getContext();
            if (ctx == null) return false;
            Context appCtx = ctx.getApplicationContext();
            if (appCtx == null) appCtx = ctx;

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

            if (wifiP2pReceiver == null) {
                BroadcastReceiver receiver = new BroadcastReceiver() {
                    @SuppressLint("MissingPermission")
                    @Override
                    public void onReceive(Context context, Intent intent) {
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
                            if (!hasWifiDirectPermissions()) return;
                            manager.requestPeers(channel, new WifiP2pManager.PeerListListener() {
                                @Override
                                public void onPeersAvailable(WifiP2pDeviceList peerList) {
                                    discoveredPeers.clear();
                                    if (peerList != null && peerList.getDeviceList() != null) {
                                        discoveredPeers.addAll(peerList.getDeviceList());
                                    }
                                    if ("CLIENT".equals(currentRole) && isScanning && !isConnected) {
                                        tryConnectBestDiscoveredPeer();
                                    }
                                    emitStateChanged("PEERS_UPDATED");
                                }
                            });
                        } else if (WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION.equals(action)) {
                            final boolean wasConnected = isConnected;
                            final String prevRole = currentRole;
                            manager.requestConnectionInfo(channel, new WifiP2pManager.ConnectionInfoListener() {
                                @Override
                                public void onConnectionInfoAvailable(WifiP2pInfo info) {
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
                                        unbindProcessNetwork();
                                        if (info.isGroupOwner) {
                                            currentRole = "MASTER";
                                            closeClientUdpSocket();
                                            startStarRelayServer(DIRECT_GROUP_PORT);
                                            statusMessage = "MASTER P2P aktif (" + groupOwnerAddress + ":" + DIRECT_GROUP_PORT + ")";
                                        } else {
                                            currentRole = "CLIENT";
                                            startClientUdpListener();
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
                                }
                            });
                        }
                    }
                };

                IntentFilter filter = new IntentFilter();
                filter.addAction(WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION);
                filter.addAction(WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION);
                filter.addAction(WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION);
                filter.addAction(WifiP2pManager.WIFI_P2P_THIS_DEVICE_CHANGED_ACTION);

                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                    appCtx.registerReceiver(receiver, filter, Context.RECEIVER_EXPORTED);
                } else {
                    appCtx.registerReceiver(receiver, filter);
                }
                wifiP2pReceiver = receiver;
            }
            return wifiP2pChannel != null;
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
                    mgr.addLocalService(ch, service, null);
                }

                @Override
                public void onFailure(int reason) {
                    mgr.addLocalService(ch, service, null);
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
                    mgr.addServiceRequest(ch, req, new WifiP2pManager.ActionListener() {
                        @Override
                        public void onSuccess() {
                            mgr.discoverServices(ch, null);
                        }

                        @Override
                        public void onFailure(int reason) {
                        }
                    });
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
                        String expectedPrefix = "DC_" + channelName + "_" + passcodeHash;
                        String addr = srcDevice != null ? srcDevice.deviceAddress : null;
                        if (expectedPrefix.equals(instanceName) && addr != null && !addr.trim().isEmpty()
                            && "CLIENT".equals(currentRole) && !isConnected) {
                            connectSilentToDevice(addr);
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
                    mgr.addServiceRequest(ch, req, new WifiP2pManager.ActionListener() {
                        @Override
                        public void onSuccess() {
                            mgr.discoverServices(ch, new WifiP2pManager.ActionListener() {
                                @Override
                                public void onSuccess() {
                                    mgr.discoverPeers(ch, null);
                                }

                                @Override
                                public void onFailure(int reason) {
                                    mgr.discoverPeers(ch, null);
                                }
                            });
                        }

                        @Override
                        public void onFailure(int reason) {
                            mgr.discoverPeers(ch, null);
                        }
                    });
                }

                @Override
                public void onFailure(int reason) {
                    mgr.discoverPeers(ch, null);
                }
            });
        } catch (Exception ignored) {
        }
    }

    private void handleDiscoveredServiceRecord(Map<String, String> txtMap, WifiP2pDevice srcDevice) {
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
    }

    @SuppressLint("MissingPermission")
    private void tryConnectBestDiscoveredPeer() {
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
    }

    @SuppressLint("MissingPermission")
    private void connectSilentToDevice(final String deviceAddress) {
        if (deviceAddress == null || deviceAddress.trim().isEmpty() || !hasWifiDirectPermissions()) return;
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
    // Client UDP Socket & Listener on Port 8765
    // -------------------------------------------------------------------------
    private synchronized DatagramSocket ensureClientUdpSocket() {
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

    private synchronized void startClientUdpListener() {
        if (clientUdpListening.get()) return;
        final DatagramSocket sock = ensureClientUdpSocket();
        if (sock == null) return;
        clientUdpListening.set(true);
        clientUdpRxThread = new Thread(new Runnable() {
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
                        if (!clientUdpListening.get()) break;
                    }
                }
            }
        }, "DualComm-DirectClientUdpRx");
        clientUdpRxThread.setDaemon(true);
        clientUdpRxThread.start();
    }

    private synchronized void closeClientUdpSocket() {
        clientUdpListening.set(false);
        if (udpClientSocket != null) {
            try {
                udpClientSocket.close();
            } catch (Exception ignored) {
            }
            udpClientSocket = null;
        }
        clientUdpRxThread = null;
    }

    // -------------------------------------------------------------------------
    // Star-Relay Audio & Signaling Server on Port 8765 (Built-in ServerSocket + UDP)
    // -------------------------------------------------------------------------
    private boolean startStarRelayServer(int port) {
        synchronized (serverLock) {
            stopStarRelayServerInternal();
            Context ctx = getContext();
            if (ctx == null) return false;
            Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;

            try {
                final ExecutorService pool = Executors.newCachedThreadPool();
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

                relayExecutor = pool;
                wsServerSocket = server;
                udpRelaySocket = udp;
                relayRunning.set(true);

                pool.execute(new Runnable() {
                    @Override
                    public void run() {
                        acceptWsLoop(server, pool);
                    }
                });
                pool.execute(new Runnable() {
                    @Override
                    public void run() {
                        udpStarRelayLoop(udp);
                    }
                });
                return true;
            } catch (Exception e) {
                stopStarRelayServerInternal();
                return false;
            }
        }
    }

    private void stopStarRelayServer() {
        synchronized (serverLock) {
            stopStarRelayServerInternal();
        }
    }

    private void stopStarRelayServerInternal() {
        relayRunning.set(false);
        for (RelayWsSession client : wsClients) {
            client.close();
        }
        wsClients.clear();
        udpClientEndpoints.clear();

        if (wsServerSocket != null) {
            try {
                wsServerSocket.close();
            } catch (Exception ignored) {
            }
            wsServerSocket = null;
        }

        if (udpRelaySocket != null) {
            try {
                udpRelaySocket.close();
            } catch (Exception ignored) {
            }
            udpRelaySocket = null;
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

        if (relayExecutor != null) {
            try {
                relayExecutor.shutdownNow();
            } catch (Exception ignored) {
            }
            relayExecutor = null;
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

                // Star-Relay UDP: teruskan ke semua klien terdaftar lainnya
                for (Map.Entry<String, InetSocketAddress> entry : udpClientEndpoints.entrySet()) {
                    if (!entry.getKey().equals(senderKey)) {
                        InetSocketAddress target = entry.getValue();
                        try {
                            socket.send(new DatagramPacket(payload, payload.length, target.getAddress(), target.getPort()));
                        } catch (Exception ignored) {
                        }
                    }
                }

                // Teruskan juga ke WebSocket lokal Master & listener Capacitor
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
                if (!relayRunning.get()) break;
            }
        }
    }

    private void acceptWsLoop(ServerSocket server, final ExecutorService pool) {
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
                pool.execute(new Runnable() {
                    @Override
                    public void run() {
                        handleWsClient(socket, pool);
                    }
                });
            } catch (Exception e) {
                if (!relayRunning.get()) break;
            }
        }
    }

    private void handleWsClient(Socket socket, ExecutorService pool) {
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
            session.startWriter(pool);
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
    // Helpers: Permissions, Hashing, Rank, Events, WebSocket Framing
    // -------------------------------------------------------------------------
    private List<String> getMissingPermissions() {
        Context ctx = getContext();
        List<String> missing = new ArrayList<>();
        if (ctx == null) return missing;

        List<String> required = new ArrayList<>();
        required.add(Manifest.permission.ACCESS_FINE_LOCATION);
        required.add(Manifest.permission.ACCESS_COARSE_LOCATION);
        required.add(Manifest.permission.RECORD_AUDIO);
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            required.add(Manifest.permission.NEARBY_WIFI_DEVICES);
        }
        for (String perm : required) {
            if (ContextCompat.checkSelfPermission(ctx, perm) != PackageManager.PERMISSION_GRANTED) {
                missing.add(perm);
            }
        }
        return missing;
    }

    private boolean hasWifiDirectPermissions() {
        Context ctx = getContext();
        if (ctx == null) return false;
        boolean hasFine = ContextCompat.checkSelfPermission(
            ctx,
            Manifest.permission.ACCESS_FINE_LOCATION
        ) == PackageManager.PERMISSION_GRANTED;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            return ContextCompat.checkSelfPermission(
                ctx,
                Manifest.permission.NEARBY_WIFI_DEVICES
            ) == PackageManager.PERMISSION_GRANTED || hasFine;
        }
        return hasFine;
    }

    private boolean hasAllRequiredPermissions() {
        return getMissingPermissions().isEmpty();
    }

    private void requestMissingRuntimePermissions() {
        List<String> missing = getMissingPermissions();
        Activity act = getActivity();
        if (!missing.isEmpty() && act != null) {
            ActivityCompat.requestPermissions(act, missing.toArray(new String[0]), PERMISSION_REQ_CODE);
        }
    }

    private boolean isWifiDirectSupported() {
        Context ctx = getContext();
        if (ctx == null) return false;
        Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;
        Object svc = appCtx.getSystemService(Context.WIFI_P2P_SERVICE);
        return svc instanceof WifiP2pManager
            && ctx.getPackageManager().hasSystemFeature(PackageManager.FEATURE_WIFI_DIRECT);
    }

    private void unbindProcessNetwork() {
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
        res.put("hasPermission", hasWifiDirectPermissions());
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
        JSObject obj = buildStateObject(eventKind);
        notifyListeners("directGroupStateChanged", obj);
        if ("MASTER_LOST".equals(eventKind)) {
            notifyListeners("directGroupMasterLost", obj);
        }
        dispatchWindowEvent("tacticalDirectGroupEvent", obj);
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
            return fallback + " Pastikan Wi-Fi HP ON.";
        }
        return fallback + " (Kode " + reasonCode + ")";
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
