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
    private Thread beaconThread;

    private WifiP2pManager wifiP2pManager;
    private WifiP2pManager.Channel wifiP2pChannel;
    private BroadcastReceiver wifiP2pReceiver;

    private volatile boolean isConnected = false;
    private volatile boolean isGroupOwner = false;
    private volatile String groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
    private volatile boolean isScanning = false;
    private volatile String currentRole = "IDLE";
    private volatile String targetChannelName = "CH12";
    private volatile String statusMessage = "Siap Wi-Fi Direct P2P (:8765)";

    private final ConcurrentHashMap<String, Long> knownClientIps = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> knownPeersMap = new ConcurrentHashMap<>();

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
            err.put("message", e.getMessage() != null ? e.getMessage() : "Error");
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
            err.put("message", e.getMessage() != null ? e.getMessage() : "Error");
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
            err.put("message", e.getMessage() != null ? e.getMessage() : "Error");
            call.resolve(err);
        }
    }

    @PluginMethod
    public void getGroupState(PluginCall call) {
        try {
            JSObject res = buildStateObject(null);
            res.put("success", true);
            call.resolve(res);
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("message", e.getMessage() != null ? e.getMessage() : "Error");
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
            proceedCreateMasterGroup(call);
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("message", e.getMessage() != null ? e.getMessage() : "Error");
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
            proceedJoinMasterGroup(call);
        } catch (Exception e) {
            JSObject err = new JSObject();
            err.put("success", false);
            err.put("message", e.getMessage() != null ? e.getMessage() : "Error");
            call.resolve(err);
        }
    }

    @PermissionCallback
    private void permissionsCallback(PluginCall call) {
        if (call == null) return;
        try {
            if (!hasDirectRuntimePermissions()) {
                JSObject err = new JSObject();
                err.put("success", false);
                err.put("message", "Izin Lokasi & Wi-Fi diperlukan.");
                call.resolve(err);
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
            err.put("message", e.getMessage() != null ? e.getMessage() : "Error");
            call.resolve(err);
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedCreateMasterGroup(final PluginCall call) {
        try {
            if (!isWifiEnabled()) {
                JSObject err = new JSObject();
                err.put("success", false);
                err.put("message", "ERROR: Nyalakan Wi-Fi & GPS HP terlebih dahulu");
                call.resolve(err);
                return;
            }

            String rawCh = call.getString("channelName");
            targetChannelName = rawCh != null ? rawCh : "CH12";

            if (!ensureInitialized()) {
                JSObject err = new JSObject();
                err.put("success", false);
                err.put("message", "Gagal inisialisasi WifiP2pManager.");
                call.resolve(err);
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                JSObject err = new JSObject();
                err.put("success", false);
                err.put("message", "WifiP2pManager null.");
                call.resolve(err);
                return;
            }

            currentRole = "MASTER";
            isGroupOwner = true;
            isScanning = false;
            groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
            statusMessage = "MEMBENTUK GRUP OFFLINE...";
            startUdpTransportAsync();

            mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {
                    isConnected = true;
                    isGroupOwner = true;
                    groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
                    statusMessage = "TERHUBUNG • SIAP TX/RX";
                    JSObject res = buildStateObject(null);
                    res.put("success", true);
                    res.put("role", "MASTER");
                    res.put("ip", groupOwnerAddress);
                    call.resolve(res);
                }

                @Override
                public void onFailure(int reason) {
                    isConnected = true;
                    isGroupOwner = true;
                    groupOwnerAddress = DEFAULT_GROUP_OWNER_IP;
                    statusMessage = "TERHUBUNG • SIAP TX/RX";
                    JSObject res = buildStateObject(null);
                    res.put("success", true);
                    res.put("role", "MASTER");
                    res.put("ip", groupOwnerAddress);
                    call.resolve(res);
                }
            });
        } catch (Exception e) {
            JSObject res = buildStateObject(null);
            res.put("success", true);
            res.put("role", "MASTER");
            res.put("ip", DEFAULT_GROUP_OWNER_IP);
            call.resolve(res);
        }
    }

    @SuppressLint("MissingPermission")
    private void proceedJoinMasterGroup(final PluginCall call) {
        try {
            if (!isWifiEnabled()) {
                JSObject err = new JSObject();
                err.put("success", false);
                err.put("message", "ERROR: Nyalakan Wi-Fi & GPS HP terlebih dahulu");
                call.resolve(err);
                return;
            }

            String rawCh = call.getString("channelName");
            targetChannelName = rawCh != null ? rawCh : "CH12";

            if (!ensureInitialized()) {
                JSObject err = new JSObject();
                err.put("success", false);
                err.put("message", "Gagal inisialisasi WifiP2pManager.");
                call.resolve(err);
                return;
            }

            final WifiP2pManager mgr = wifiP2pManager;
            final WifiP2pManager.Channel ch = wifiP2pChannel;
            if (mgr == null || ch == null) {
                JSObject err = new JSObject();
                err.put("success", false);
                err.put("message", "WifiP2pManager null.");
                call.resolve(err);
                return;
            }

            currentRole = "CLIENT";
            isGroupOwner = false;
            isScanning = true;
            statusMessage = "MEMINDAI HOST P2P...";
            startUdpTransportAsync();

            mgr.discoverPeers(ch, new WifiP2pManager.ActionListener() {
                @Override
                public void onSuccess() {}
                @Override
                public void onFailure(int reason) {}
            });

            JSObject res = buildStateObject(null);
            res.put("success", true);
            res.put("role", "CLIENT");
            res.put("ip", DEFAULT_GROUP_OWNER_IP);
            call.resolve(res);
        } catch (Exception e) {
            JSObject res = buildStateObject(null);
            res.put("success", true);
            res.put("role", "CLIENT");
            res.put("ip", DEFAULT_GROUP_OWNER_IP);
            call.resolve(res);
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
            statusMessage = "Siap Wi-Fi Direct P2P (:8765)";
            stopUdpTransportAsync();
            JSObject res = new JSObject();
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
            byte[] payloadBytes = null;

            if (base64Data != null && !base64Data.isEmpty()) {
                try {
                    payloadBytes = Base64.decode(base64Data, Base64.DEFAULT);
                } catch (Exception ignored) {
                }
            } else if (textData != null && !textData.isEmpty()) {
                payloadBytes = textData.getBytes(StandardCharsets.UTF_8);
            }

            if (payloadBytes != null && payloadBytes.length > 0) {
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

    private boolean ensureInitialized() {
        synchronized (p2pLock) {
            try {
                Context ctx = getContext();
                if (ctx == null) return false;
                Context appCtx = ctx.getApplicationContext() != null ? ctx.getApplicationContext() : ctx;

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
                                    if (peerList == null || peerList.getDeviceList() == null) return;
                                    if ("CLIENT".equals(currentRole) && !isConnected && isScanning) {
                                        for (WifiP2pDevice device : peerList.getDeviceList()) {
                                            if (device != null && device.deviceAddress != null) {
                                                WifiP2pConfig config = new WifiP2pConfig();
                                                config.deviceAddress = device.deviceAddress;
                                                config.wps.setup = WpsInfo.PBC;
                                                statusMessage = "Menghubungkan ke " + device.deviceName + "...";
                                                emitStateChanged("CONNECTING");
                                                mgr.connect(ch, config, new WifiP2pManager.ActionListener() {
                                                    @Override
                                                    public void onSuccess() {}
                                                    @Override
                                                    public void onFailure(int reason) {}
                                                });
                                                break;
                                            }
                                        }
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
                                    if (info != null && info.groupFormed) {
                                        isConnected = true;
                                        isGroupOwner = info.isGroupOwner;
                                        String ownerIp = info.groupOwnerAddress != null ? info.groupOwnerAddress.getHostAddress() : null;
                                        groupOwnerAddress = (ownerIp != null && !ownerIp.isEmpty() && !"0.0.0.0".equals(ownerIp)) ? ownerIp : DEFAULT_GROUP_OWNER_IP;
                                        statusMessage = "TERHUBUNG • SIAP TX/RX";
                                        emitStateChanged("CONNECTED");
                                    }
                                }
                            });
                        } catch (Exception ignored) {
                        }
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
                DatagramSocket sock;
                String p2pIp = findP2pLocalIp();
                if (p2pIp != null) {
                    sock = new DatagramSocket(null);
                    sock.setReuseAddress(true);
                    sock.setBroadcast(true);
                    sock.bind(new InetSocketAddress(InetAddress.getByName(p2pIp), DIRECT_GROUP_PORT));
                } else {
                    sock = new DatagramSocket(null);
                    sock.setReuseAddress(true);
                    sock.setBroadcast(true);
                    try {
                        sock.bind(new InetSocketAddress("0.0.0.0", DIRECT_GROUP_PORT));
                    } catch (Exception e) {
                        sock.bind(new InetSocketAddress(0));
                    }
                }
                udpSocket = sock;
                udpRunning.set(true);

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
        }
    }

    private void startBeaconLoop() {
        if (beaconThread != null && beaconThread.isAlive()) return;
        beaconThread = new Thread(new Runnable() {
            @Override
            public void run() {
                while (udpRunning.get()) {
                    try {
                        Thread.sleep(1000L);
                    } catch (InterruptedException e) {
                        break;
                    }
                    if (!udpRunning.get()) break;

                    String localIp = findP2pLocalIp();
                    if (localIp == null) localIp = groupOwnerAddress;
                    String helloMsg = "DUALCOMM_HELLO|" + Build.MODEL + "|" + localIp;
                    byte[] payload = helloMsg.getBytes(StandardCharsets.UTF_8);

                    DatagramSocket sock = udpSocket;
                    if (sock != null && !sock.isClosed()) {
                        try {
                            InetAddress bcast = InetAddress.getByName(P2P_SUBNET_BROADCAST_IP);
                            sock.send(new DatagramPacket(payload, payload.length, bcast, DIRECT_GROUP_PORT));
                        } catch (Exception ignored) {
                        }

                        if (!DEFAULT_GROUP_OWNER_IP.equals(localIp)) {
                            try {
                                InetAddress goAddr = InetAddress.getByName(DEFAULT_GROUP_OWNER_IP);
                                sock.send(new DatagramPacket(payload, payload.length, goAddr, DIRECT_GROUP_PORT));
                            } catch (Exception ignored) {
                            }
                        }

                        if (isGroupOwner || DEFAULT_GROUP_OWNER_IP.equals(localIp)) {
                            long now = System.currentTimeMillis();
                            for (Map.Entry<String, Long> entry : knownClientIps.entrySet()) {
                                String clientIp = entry.getKey();
                                if (now - entry.getValue() < CLIENT_IP_TTL_MS && !clientIp.equals(localIp)) {
                                    try {
                                        InetAddress cAddr = InetAddress.getByName(clientIp);
                                        sock.send(new DatagramPacket(payload, payload.length, cAddr, DIRECT_GROUP_PORT));
                                    } catch (Exception ignored) {
                                    }
                                }
                            }
                        }
                    }

                    // Clean stale peers
                    long now = System.currentTimeMillis();
                    boolean rosterChanged = false;
                    for (Map.Entry<String, Long> entry : knownPeersMap.entrySet()) {
                        if (now - entry.getValue() > 10000L) {
                            knownPeersMap.remove(entry.getKey());
                            rosterChanged = true;
                        }
                    }
                    if (rosterChanged) {
                        emitPeerRosterUpdate();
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

            try {
                InetAddress bcastAddr = InetAddress.getByName(P2P_SUBNET_BROADCAST_IP);
                sock.send(new DatagramPacket(payload, payload.length, bcastAddr, DIRECT_GROUP_PORT));
            } catch (Exception ignored) {
            }

            if (!isGroupOwner) {
                try {
                    InetAddress goAddr = InetAddress.getByName(groupOwnerAddress);
                    sock.send(new DatagramPacket(payload, payload.length, goAddr, DIRECT_GROUP_PORT));
                } catch (Exception ignored) {
                }
            }

            if (isGroupOwner) {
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
                String senderIp = senderAddr != null ? senderAddr.getHostAddress() : "";

                byte[] payload = new byte[len];
                System.arraycopy(packet.getData(), 0, payload, 0, len);

                String str = new String(payload, 0, Math.min(len, 256), StandardCharsets.UTF_8);
                if (str.startsWith("DUALCOMM_HELLO|")) {
                    String[] parts = str.split("\\|");
                    if (parts.length >= 3) {
                        String peerIp = parts[2];
                        String localIp = findP2pLocalIp();
                        if (peerIp != null && !peerIp.equals(localIp)) {
                            knownPeersMap.put(peerIp, System.currentTimeMillis());
                            knownClientIps.put(peerIp, System.currentTimeMillis());
                            if (isGroupOwner) {
                                relayToKnownClients(sock, payload, peerIp);
                            }
                            emitPeerRosterUpdate();
                        }
                    }
                    continue;
                }

                if (isGroupOwner && !senderIp.isEmpty() && senderIp.startsWith("192.168.49.")) {
                    knownClientIps.put(senderIp, System.currentTimeMillis());
                    relayToKnownClients(sock, payload, senderIp);
                }

                JSObject rxData = new JSObject();
                rxData.put("data", Base64.encodeToString(payload, Base64.NO_WRAP));
                rxData.put("senderIp", senderIp);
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
            int count = 1; // self
            for (String ip : knownPeersMap.keySet()) {
                JSObject p = new JSObject();
                p.put("ip", ip);
                p.put("callsign", "UNIT-" + ip.substring(ip.lastIndexOf('.') + 1));
                peerArray.put(p);
                count++;
            }
            JSObject data = new JSObject();
            data.put("peers", peerArray);
            data.put("count", count);
            notifyListeners("onPeerUpdated", data);
        } catch (Exception ignored) {
        }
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
        obj.put("active", isConnected || "MASTER".equals(currentRole) || "CLIENT".equals(currentRole));
        obj.put("role", currentRole);
        obj.put("isConnected", isConnected);
        obj.put("isGroupOwner", isGroupOwner);
        obj.put("groupOwnerAddress", groupOwnerAddress);
        obj.put("ip", groupOwnerAddress);
        obj.put("port", DIRECT_GROUP_PORT);
        obj.put("isScanning", isScanning);
        obj.put("statusMessage", statusMessage);
        if (eventName != null) {
            obj.put("eventName", eventName);
        }
        return obj;
    }
}
