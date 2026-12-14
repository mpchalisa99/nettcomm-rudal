package id.tniau.subdisrudal.tacticalptt;

import android.Manifest;
import android.annotation.SuppressLint;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.content.IntentFilter;
import android.content.pm.PackageManager;
import android.net.ConnectivityManager;
import android.net.LinkAddress;
import android.net.LinkProperties;
import android.net.Network;
import android.net.NetworkCapabilities;
import android.net.RouteInfo;
import android.net.wifi.WifiInfo;
import android.net.wifi.WifiManager;
import android.net.wifi.WpsInfo;
import android.net.wifi.p2p.WifiP2pConfig;
import android.net.wifi.p2p.WifiP2pDevice;
import android.net.wifi.p2p.WifiP2pDeviceList;
import android.net.wifi.p2p.WifiP2pInfo;
import android.net.wifi.p2p.WifiP2pManager;
import android.os.Build;
import android.os.Looper;
import android.util.Base64;
import android.webkit.JavascriptInterface;
import androidx.core.content.ContextCompat;
import org.json.JSONArray;
import org.json.JSONObject;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Native JavascriptInterface (`window.AndroidBridge`, Java) untuk DUAL-COMM DISKOMLEKAU.
 */
public class TacticalAndroidBridge {

    private static final String DISCOVERY_REQUEST = "DISKOMLEKAU_DISCOVER_MASTER_V1";
    private static final String DISCOVERY_RESPONSE_PREFIX = "DISKOMLEKAU_MASTER_HERE:";
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final int MAX_WS_CLIENTS = 25;

    private final Context context;
    private final Runnable onWifiDirectChanged;

    private final Object serverLock = new Object();
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    private ExecutorService executor;
    private ServerSocket wsServerSocket;
    private DatagramSocket udpSocket;
    private WifiManager.MulticastLock multicastLock;
    private final CopyOnWriteArrayList<WsClientSession> wsClients = new CopyOnWriteArrayList<>();

    private final Object wifiP2pLock = new Object();
    private WifiP2pManager wifiP2pManager;
    private WifiP2pManager.Channel wifiP2pChannel;
    private BroadcastReceiver wifiP2pReceiver;

    private volatile boolean wifiP2pEnabled = false;
    private volatile boolean wifiP2pDiscovering = false;
    private volatile boolean wifiP2pConnected = false;
    private volatile boolean wifiP2pIsGroupOwner = false;
    private volatile String wifiP2pGroupOwnerIp = null;
    private volatile String wifiP2pLocalDeviceName = "";
    private volatile String wifiP2pStatusMessage = "Siap memindai Wi-Fi Direct (nyalakan Wi-Fi saja)";
    private final CopyOnWriteArrayList<WifiP2pDevice> wifiP2pPeers = new CopyOnWriteArrayList<>();

    public TacticalAndroidBridge(Context context, Runnable onWifiDirectChanged) {
        this.context = context;
        this.onWifiDirectChanged = onWifiDirectChanged;
    }

    @JavascriptInterface
    public String startLocalMasterServer(int wsPort, int udpPort) {
        int safeWsPort = (wsPort >= 1024 && wsPort <= 65535) ? wsPort : 8080;
        int safeUdpPort = (udpPort >= 1024 && udpPort <= 65535) ? udpPort : 8888;

        unbindProcessNetwork();

        synchronized (serverLock) {
            stopLocalMasterServerInternal();

            try {
                final ExecutorService pool = Executors.newCachedThreadPool();
                final ServerSocket server = new ServerSocket();
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("0.0.0.0", safeWsPort));

                final DatagramSocket udp = new DatagramSocket(null);
                udp.setReuseAddress(true);
                udp.setBroadcast(true);
                udp.bind(new InetSocketAddress("0.0.0.0", safeUdpPort));

                try {
                    Context appCtx = context.getApplicationContext();
                    WifiManager wm = appCtx != null ? (WifiManager) appCtx.getSystemService(Context.WIFI_SERVICE) : null;
                    if (wm != null) {
                        multicastLock = wm.createMulticastLock("TacticalPTT::UdpDiscoveryLock");
                        if (multicastLock != null) {
                            multicastLock.setReferenceCounted(false);
                            multicastLock.acquire();
                        }
                    }
                } catch (Exception ignored) {
                }

                executor = pool;
                wsServerSocket = server;
                udpSocket = udp;
                isRunning.set(true);

                pool.execute(new Runnable() {
                    @Override
                    public void run() {
                        acceptWebSocketLoop(server, pool);
                    }
                });
                pool.execute(new Runnable() {
                    @Override
                    public void run() {
                        udpDiscoveryLoop(udp);
                    }
                });

                String localIp = getLocalHotspotIp();
                return (localIp == null || localIp.isEmpty()) ? "192.168.43.1" : localIp;
            } catch (Exception e) {
                stopLocalMasterServerInternal();
                return "ERROR";
            }
        }
    }

    @JavascriptInterface
    public void stopLocalMasterServer() {
        unbindProcessNetwork();
        synchronized (serverLock) {
            stopLocalMasterServerInternal();
        }
    }

    private void stopLocalMasterServerInternal() {
        isRunning.set(false);
        for (WsClientSession session : wsClients) {
            session.close();
        }
        wsClients.clear();

        if (wsServerSocket != null) {
            try {
                wsServerSocket.close();
            } catch (Exception ignored) {
            }
            wsServerSocket = null;
        }
        if (udpSocket != null) {
            try {
                udpSocket.close();
            } catch (Exception ignored) {
            }
            udpSocket = null;
        }
        try {
            if (multicastLock != null && multicastLock.isHeld()) {
                multicastLock.release();
            }
        } catch (Exception ignored) {
        }
        multicastLock = null;
        if (executor != null) {
            try {
                executor.shutdownNow();
            } catch (Exception ignored) {
            }
            executor = null;
        }
    }

    @JavascriptInterface
    public String getLocalHotspotIp() {
        if (wifiP2pConnected && wifiP2pIsGroupOwner && isValidPrivateIpv4(wifiP2pGroupOwnerIp)) {
            return wifiP2pGroupOwnerIp;
        }
        String best = findBestLanIpv4(true);
        return best != null ? best : "";
    }

    @JavascriptInterface
    public String discoverMasterIp() {
        if (wifiP2pConnected && isValidPrivateIpv4(wifiP2pGroupOwnerIp)) {
            unbindProcessNetwork();
            return wifiP2pGroupOwnerIp;
        }

        int udpPort = 8888;
        Network wifiNetwork = findActiveWifiNetwork();
        if (wifiNetwork != null) {
            bindProcessToWifiNetwork(wifiNetwork);
        }

        String wifiOwnIp = findWifiClientIpv4();
        if (wifiOwnIp == null) wifiOwnIp = findBestLanIpv4(false);
        String dhcpGatewayIp = findWifiGatewayIpv4();

        Set<String> targets = new LinkedHashSet<>();
        if (dhcpGatewayIp != null && !dhcpGatewayIp.isEmpty()) {
            targets.add(dhcpGatewayIp);
        }
        if (wifiOwnIp != null && !wifiOwnIp.isEmpty()) {
            String[] parts = wifiOwnIp.split("\\.");
            if (parts.length == 4) {
                targets.add(parts[0] + "." + parts[1] + "." + parts[2] + ".1");
                targets.add(parts[0] + "." + parts[1] + "." + parts[2] + ".255");
            }
        }
        targets.add("255.255.255.255");
        targets.add("192.168.43.1");
        targets.add("192.168.43.255");

        DatagramSocket probeSocket = null;
        try {
            probeSocket = new DatagramSocket();
            probeSocket.setBroadcast(true);
            probeSocket.setSoTimeout(550);
            if (wifiNetwork != null) {
                try {
                    wifiNetwork.bindSocket(probeSocket);
                } catch (Exception ignored) {
                }
            }

            byte[] payload = DISCOVERY_REQUEST.getBytes(StandardCharsets.UTF_8);
            for (int attempt = 0; attempt < 2; attempt++) {
                for (String target : targets) {
                    try {
                        InetAddress addr = InetAddress.getByName(target);
                        probeSocket.send(new DatagramPacket(payload, payload.length, addr, udpPort));
                    } catch (Exception ignored) {
                    }
                }
                byte[] buf = new byte[512];
                DatagramPacket reply = new DatagramPacket(buf, buf.length);
                try {
                    probeSocket.receive(reply);
                    String msg = new String(reply.getData(), 0, reply.getLength(), StandardCharsets.UTF_8).trim();
                    String senderIp = (reply.getAddress() != null && reply.getAddress().getHostAddress() != null)
                        ? reply.getAddress().getHostAddress().trim()
                        : "";
                    if (msg.startsWith(DISCOVERY_RESPONSE_PREFIX)) {
                        String declaredIp = msg.substring(DISCOVERY_RESPONSE_PREFIX.length()).trim();
                        String resolved = isValidPrivateIpv4(senderIp)
                            ? senderIp
                            : (isValidPrivateIpv4(declaredIp) ? declaredIp : "");
                        if (!resolved.isEmpty()) {
                            return resolved;
                        }
                    }
                } catch (SocketTimeoutException ignored) {
                }
            }
        } catch (Exception ignored) {
        } finally {
            if (probeSocket != null) {
                try {
                    probeSocket.close();
                } catch (Exception ignored) {
                }
            }
        }

        Set<String> ipCandidates = new LinkedHashSet<>();
        if (dhcpGatewayIp != null && !dhcpGatewayIp.isEmpty()) ipCandidates.add(dhcpGatewayIp);
        if (wifiOwnIp != null && !wifiOwnIp.isEmpty()) {
            String[] parts = wifiOwnIp.split("\\.");
            if (parts.length == 4) {
                String base = parts[0] + "." + parts[1] + "." + parts[2];
                ipCandidates.add(base + ".151");
                ipCandidates.add(base + ".1");
                ipCandidates.add(base + ".2");
                ipCandidates.add(base + ".100");
                ipCandidates.add(base + ".254");
            }
        }
        ipCandidates.add("192.168.43.1");

        for (String candIp : ipCandidates) {
            if (!isValidPrivateIpv4(candIp)) continue;
            try (Socket sock = new Socket()) {
                sock.connect(new InetSocketAddress(candIp, 8080), 350);
                if (sock.isConnected()) {
                    return candIp;
                }
            } catch (Exception ignored) {
            }
        }

        if (dhcpGatewayIp != null && !dhcpGatewayIp.isEmpty()) {
            return dhcpGatewayIp;
        }
        if (wifiOwnIp != null && !wifiOwnIp.isEmpty()) {
            String[] parts = wifiOwnIp.split("\\.");
            if (parts.length == 4) {
                return parts[0] + "." + parts[1] + "." + parts[2] + ".1";
            }
        }
        return "192.168.43.1";
    }

    @JavascriptInterface
    public boolean startForegroundPTTService(String callsign, String connectionMode, String role) {
        if (!"OFFLINE_HOTSPOT".equals(connectionMode)) {
            unbindProcessNetwork();
        }
        try {
            Intent intent = new Intent(context, ForegroundPTTService.class);
            intent.setAction(ForegroundPTTService.ACTION_START);
            intent.putExtra(
                ForegroundPTTService.EXTRA_CALLSIGN,
                (callsign != null ? callsign : "UNIT").toUpperCase(Locale.ROOT)
            );
            intent.putExtra(
                ForegroundPTTService.EXTRA_MODE,
                connectionMode != null ? connectionMode : "OFFLINE_HOTSPOT"
            );
            intent.putExtra(
                ForegroundPTTService.EXTRA_ROLE,
                role != null ? role : "CLIENT"
            );
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                ContextCompat.startForegroundService(context, intent);
            } else {
                context.startService(intent);
            }
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @JavascriptInterface
    public void stopForegroundPTTService() {
        unbindProcessNetwork();
        try {
            Intent intent = new Intent(context, ForegroundPTTService.class);
            intent.setAction(ForegroundPTTService.ACTION_STOP);
            context.startService(intent);
        } catch (Exception e) {
            try {
                context.stopService(new Intent(context, ForegroundPTTService.class));
            } catch (Exception ignored) {
            }
        }
    }

    // -------------------------------------------------------------------------
    // Wi-Fi Direct (WifiP2pManager)
    // -------------------------------------------------------------------------
    private boolean hasWifiDirectPermission() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            return ContextCompat.checkSelfPermission(
                context,
                Manifest.permission.NEARBY_WIFI_DEVICES
            ) == PackageManager.PERMISSION_GRANTED;
        }
        return ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.ACCESS_FINE_LOCATION
        ) == PackageManager.PERMISSION_GRANTED;
    }

    private boolean ensureWifiDirectInitialized() {
        synchronized (wifiP2pLock) {
            final Context appCtx = context.getApplicationContext();
            if (wifiP2pManager == null) {
                Object svc = appCtx.getSystemService(Context.WIFI_P2P_SERVICE);
                if (svc instanceof WifiP2pManager) {
                    wifiP2pManager = (WifiP2pManager) svc;
                }
            }
            WifiP2pManager manager = wifiP2pManager;
            if (manager == null) return false;

            if (wifiP2pChannel == null) {
                wifiP2pChannel = manager.initialize(appCtx, Looper.getMainLooper(), new WifiP2pManager.ChannelListener() {
                    @Override
                    public void onChannelDisconnected() {
                        wifiP2pDiscovering = false;
                        wifiP2pConnected = false;
                        wifiP2pStatusMessage = "Channel Wi-Fi Direct terputus, tekan Scan lagi.";
                        emitWifiDirectChanged();
                    }
                });
            }

            if (wifiP2pReceiver == null) {
                BroadcastReceiver receiver = new BroadcastReceiver() {
                    @SuppressLint("MissingPermission")
                    @Override
                    public void onReceive(Context ctx, Intent intent) {
                        if (intent == null) return;
                        String action = intent.getAction();
                        if (action == null) return;
                        WifiP2pManager mgr = wifiP2pManager;
                        WifiP2pManager.Channel ch = wifiP2pChannel;
                        if (mgr == null || ch == null) return;

                        if (WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION.equals(action)) {
                            int state = intent.getIntExtra(
                                WifiP2pManager.EXTRA_WIFI_STATE,
                                WifiP2pManager.WIFI_P2P_STATE_DISABLED
                            );
                            wifiP2pEnabled = (state == WifiP2pManager.WIFI_P2P_STATE_ENABLED);
                            if (!wifiP2pEnabled) {
                                wifiP2pDiscovering = false;
                                wifiP2pConnected = false;
                                wifiP2pIsGroupOwner = false;
                                wifiP2pGroupOwnerIp = null;
                                wifiP2pPeers.clear();
                                wifiP2pStatusMessage = "Wi-Fi HP mati — aktifkan Wi-Fi untuk Wi-Fi Direct.";
                            } else if (!wifiP2pConnected) {
                                wifiP2pStatusMessage = "Wi-Fi ON — siap Scan HP Lawan.";
                            }
                            emitWifiDirectChanged();
                        } else if (WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION.equals(action)) {
                            if (!hasWifiDirectPermission()) return;
                            mgr.requestPeers(ch, new WifiP2pManager.PeerListListener() {
                                @Override
                                public void onPeersAvailable(WifiP2pDeviceList peerList) {
                                    wifiP2pPeers.clear();
                                    if (peerList != null && peerList.getDeviceList() != null) {
                                        wifiP2pPeers.addAll(peerList.getDeviceList());
                                    }
                                    if (!wifiP2pConnected) {
                                        wifiP2pStatusMessage = wifiP2pPeers.isEmpty()
                                            ? "Memindai... pastikan HP lawan juga membuka menu Wi-Fi Direct."
                                            : ("Ditemukan " + wifiP2pPeers.size() + " perangkat siap sambung.");
                                    }
                                    emitWifiDirectChanged();
                                }
                            });
                        } else if (WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION.equals(action)) {
                            mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                                @Override
                                public void onConnectionInfoAvailable(WifiP2pInfo info) {
                                    if (info != null && info.groupFormed) {
                                        wifiP2pConnected = true;
                                        wifiP2pDiscovering = false;
                                        wifiP2pIsGroupOwner = info.isGroupOwner;
                                        String ownerIp = info.groupOwnerAddress != null
                                            ? info.groupOwnerAddress.getHostAddress()
                                            : null;
                                        wifiP2pGroupOwnerIp = isValidPrivateIpv4(ownerIp) ? ownerIp : "192.168.49.1";
                                        unbindProcessNetwork();
                                        wifiP2pStatusMessage = info.isGroupOwner
                                            ? ("Terhubung P2P sebagai MASTER (" + wifiP2pGroupOwnerIp + ")")
                                            : ("Terhubung P2P sebagai CLIENT ke " + wifiP2pGroupOwnerIp);
                                    } else {
                                        wifiP2pConnected = false;
                                        wifiP2pIsGroupOwner = false;
                                        wifiP2pGroupOwnerIp = null;
                                        wifiP2pStatusMessage = "Koneksi Wi-Fi Direct terputus.";
                                    }
                                    emitWifiDirectChanged();
                                }
                            });
                        } else if (WifiP2pManager.WIFI_P2P_THIS_DEVICE_CHANGED_ACTION.equals(action)) {
                            WifiP2pDevice device;
                            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                                device = intent.getParcelableExtra(
                                    WifiP2pManager.EXTRA_WIFI_P2P_DEVICE,
                                    WifiP2pDevice.class
                                );
                            } else {
                                @SuppressWarnings("deprecation")
                                WifiP2pDevice legacyDev = intent.getParcelableExtra(WifiP2pManager.EXTRA_WIFI_P2P_DEVICE);
                                device = legacyDev;
                            }
                            if (device != null && device.deviceName != null && !device.deviceName.trim().isEmpty()) {
                                wifiP2pLocalDeviceName = device.deviceName;
                                emitWifiDirectChanged();
                            }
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

    private void emitWifiDirectChanged() {
        try {
            if (onWifiDirectChanged != null) {
                onWifiDirectChanged.run();
            }
        } catch (Exception ignored) {
        }
    }

    private String formatWifiP2pError(int reasonCode, String fallback) {
        if (reasonCode == WifiP2pManager.P2P_UNSUPPORTED) {
            return "Perangkat tidak mendukung Wi-Fi Direct.";
        } else if (reasonCode == WifiP2pManager.BUSY) {
            return "Wi-Fi Direct sedang sibuk, tunggu beberapa detik.";
        } else if (reasonCode == WifiP2pManager.ERROR) {
            return fallback + " Pastikan Wi-Fi HP ON.";
        }
        return fallback + " (Kode " + reasonCode + ")";
    }

    private String deviceStatusLabel(int status) {
        switch (status) {
            case WifiP2pDevice.CONNECTED: return "Terhubung";
            case WifiP2pDevice.INVITED: return "Mengundang...";
            case WifiP2pDevice.FAILED: return "Gagal";
            case WifiP2pDevice.AVAILABLE: return "Siap";
            case WifiP2pDevice.UNAVAILABLE: return "Sibuk";
            default: return "Tersedia";
        }
    }

    private static String jsonActionResult(boolean ok, String message) {
        try {
            return new JSONObject().put("ok", ok).put("message", message).toString();
        } catch (Exception e) {
            return "{\"ok\":" + ok + "}";
        }
    }

    @JavascriptInterface
    public boolean isWifiDirectSupported() {
        Object mgr = context.getApplicationContext().getSystemService(Context.WIFI_P2P_SERVICE);
        return (mgr instanceof WifiP2pManager)
            && context.getPackageManager().hasSystemFeature(PackageManager.FEATURE_WIFI_DIRECT);
    }

    @SuppressLint("MissingPermission")
    @JavascriptInterface
    public String startWifiDirectDiscovery() {
        if (!isWifiDirectSupported()) {
            return jsonActionResult(false, "HP ini tidak mendukung Wi-Fi Direct.");
        }
        if (!hasWifiDirectPermission()) {
            wifiP2pStatusMessage = "Izin Lokasi / Perangkat Terdekat diperlukan untuk scan Wi-Fi Direct.";
            emitWifiDirectChanged();
            return jsonActionResult(false, wifiP2pStatusMessage);
        }
        if (!ensureWifiDirectInitialized()) {
            return jsonActionResult(false, "Gagal inisialisasi WifiP2pManager.");
        }
        final WifiP2pManager mgr = wifiP2pManager;
        final WifiP2pManager.Channel ch = wifiP2pChannel;
        wifiP2pDiscovering = true;
        wifiP2pStatusMessage = "Memindai HP sekitar via Wi-Fi Direct...";
        emitWifiDirectChanged();

        mgr.discoverPeers(ch, new WifiP2pManager.ActionListener() {
            @Override
            public void onSuccess() {
                wifiP2pDiscovering = true;
                if (!wifiP2pConnected) {
                    wifiP2pStatusMessage = wifiP2pPeers.isEmpty()
                        ? "Scan aktif — menunggu HP lawan membuka Wi-Fi Direct..."
                        : ("Ditemukan " + wifiP2pPeers.size() + " HP siap sambung.");
                }
                mgr.requestPeers(ch, new WifiP2pManager.PeerListListener() {
                    @Override
                    public void onPeersAvailable(WifiP2pDeviceList peerList) {
                        wifiP2pPeers.clear();
                        if (peerList != null && peerList.getDeviceList() != null) {
                            wifiP2pPeers.addAll(peerList.getDeviceList());
                        }
                        emitWifiDirectChanged();
                    }
                });
                emitWifiDirectChanged();
            }

            @Override
            public void onFailure(int reason) {
                wifiP2pDiscovering = false;
                wifiP2pStatusMessage = formatWifiP2pError(reason, "Gagal memulai scan Wi-Fi Direct.");
                emitWifiDirectChanged();
            }
        });
        return jsonActionResult(true, wifiP2pStatusMessage);
    }

    @JavascriptInterface
    public void stopWifiDirectDiscovery() {
        WifiP2pManager mgr = wifiP2pManager;
        WifiP2pManager.Channel ch = wifiP2pChannel;
        if (mgr == null || ch == null) return;
        wifiP2pDiscovering = false;
        try {
            mgr.stopPeerDiscovery(ch, null);
        } catch (Exception ignored) {
        }
        emitWifiDirectChanged();
    }

    @SuppressLint("MissingPermission")
    @JavascriptInterface
    public String connectWifiDirectPeer(String deviceAddress, boolean preferGroupOwner) {
        String mac = deviceAddress != null ? deviceAddress.trim() : "";
        if (mac.isEmpty()) {
            return jsonActionResult(false, "Alamat perangkat Wi-Fi Direct kosong.");
        }
        if (!hasWifiDirectPermission()) {
            return jsonActionResult(false, "Izin Lokasi / Perangkat Terdekat belum diberikan.");
        }
        if (!ensureWifiDirectInitialized()) {
            return jsonActionResult(false, "WifiP2pManager belum siap.");
        }
        WifiP2pManager mgr = wifiP2pManager;
        WifiP2pManager.Channel ch = wifiP2pChannel;
        WifiP2pConfig config = new WifiP2pConfig();
        config.deviceAddress = mac;
        config.wps.setup = WpsInfo.PBC;
        config.groupOwnerIntent = preferGroupOwner ? 15 : 0;

        wifiP2pStatusMessage = "Mengirim permintaan sambung ke " + mac + "...";
        emitWifiDirectChanged();

        mgr.connect(ch, config, new WifiP2pManager.ActionListener() {
            @Override
            public void onSuccess() {
                wifiP2pStatusMessage = "Permintaan dikirim — ketuk TERIMA jika muncul pop-up di HP lawan.";
                emitWifiDirectChanged();
            }

            @Override
            public void onFailure(int reason) {
                wifiP2pStatusMessage = formatWifiP2pError(reason, "Gagal menyambung ke perangkat.");
                emitWifiDirectChanged();
            }
        });
        return jsonActionResult(true, wifiP2pStatusMessage);
    }

    @SuppressLint("MissingPermission")
    @JavascriptInterface
    public String createWifiDirectGroup() {
        if (!isWifiDirectSupported()) {
            return jsonActionResult(false, "Wi-Fi Direct tidak didukung.");
        }
        if (!hasWifiDirectPermission()) {
            return jsonActionResult(false, "Izin Lokasi / Perangkat Terdekat diperlukan.");
        }
        if (!ensureWifiDirectInitialized()) {
            return jsonActionResult(false, "WifiP2pManager belum siap.");
        }
        final WifiP2pManager mgr = wifiP2pManager;
        final WifiP2pManager.Channel ch = wifiP2pChannel;
        wifiP2pStatusMessage = "Membentuk grup Wi-Fi Direct (MASTER)...";
        emitWifiDirectChanged();

        mgr.createGroup(ch, new WifiP2pManager.ActionListener() {
            @Override
            public void onSuccess() {
                mgr.requestConnectionInfo(ch, new WifiP2pManager.ConnectionInfoListener() {
                    @Override
                    public void onConnectionInfoAvailable(WifiP2pInfo info) {
                        if (info != null && info.groupFormed) {
                            wifiP2pConnected = true;
                            wifiP2pIsGroupOwner = info.isGroupOwner;
                            String ownerIp = info.groupOwnerAddress != null
                                ? info.groupOwnerAddress.getHostAddress()
                                : null;
                            wifiP2pGroupOwnerIp = isValidPrivateIpv4(ownerIp) ? ownerIp : "192.168.49.1";
                        } else {
                            wifiP2pConnected = true;
                            wifiP2pIsGroupOwner = true;
                            wifiP2pGroupOwnerIp = "192.168.49.1";
                        }
                        unbindProcessNetwork();
                        wifiP2pStatusMessage = "Grup P2P MASTER aktif (" + wifiP2pGroupOwnerIp + "). HP lawan tinggal Scan & Sambung.";
                        emitWifiDirectChanged();
                    }
                });
            }

            @Override
            public void onFailure(int reason) {
                wifiP2pStatusMessage = formatWifiP2pError(reason, "Gagal membentuk grup P2P.");
                emitWifiDirectChanged();
            }
        });
        return jsonActionResult(true, wifiP2pStatusMessage);
    }

    @JavascriptInterface
    public String disconnectWifiDirect() {
        WifiP2pManager mgr = wifiP2pManager;
        WifiP2pManager.Channel ch = wifiP2pChannel;
        wifiP2pDiscovering = false;
        wifiP2pConnected = false;
        wifiP2pIsGroupOwner = false;
        wifiP2pGroupOwnerIp = null;
        if (mgr != null && ch != null) {
            try {
                mgr.cancelConnect(ch, null);
            } catch (Exception ignored) {
            }
            try {
                mgr.removeGroup(ch, new WifiP2pManager.ActionListener() {
                    @Override
                    public void onSuccess() {
                        wifiP2pStatusMessage = "Koneksi Wi-Fi Direct diputus.";
                        emitWifiDirectChanged();
                    }

                    @Override
                    public void onFailure(int reason) {
                        wifiP2pStatusMessage = "Koneksi Wi-Fi Direct dibersihkan.";
                        emitWifiDirectChanged();
                    }
                });
            } catch (Exception ignored) {
            }
        }
        wifiP2pStatusMessage = "Koneksi Wi-Fi Direct diputus.";
        emitWifiDirectChanged();
        return jsonActionResult(true, wifiP2pStatusMessage);
    }

    @JavascriptInterface
    public String getWifiDirectState() {
        try {
            JSONArray peersArray = new JSONArray();
            for (WifiP2pDevice p : wifiP2pPeers) {
                JSONObject obj = new JSONObject();
                String devName = (p.deviceName != null && !p.deviceName.trim().isEmpty())
                    ? p.deviceName
                    : (p.deviceAddress != null ? p.deviceAddress : "HP Android");
                obj.put("deviceName", devName);
                obj.put("deviceAddress", p.deviceAddress != null ? p.deviceAddress : "");
                obj.put("status", p.status);
                obj.put("statusLabel", deviceStatusLabel(p.status));
                obj.put("isGroupOwner", p.isGroupOwner());
                peersArray.put(obj);
            }
            return new JSONObject()
                .put("supported", isWifiDirectSupported())
                .put("p2pEnabled", wifiP2pEnabled)
                .put("hasPermission", hasWifiDirectPermission())
                .put("isDiscovering", wifiP2pDiscovering)
                .put("isConnected", wifiP2pConnected)
                .put("isGroupOwner", wifiP2pIsGroupOwner)
                .put("groupOwnerAddress", wifiP2pGroupOwnerIp != null ? wifiP2pGroupOwnerIp : "")
                .put("localDeviceName", wifiP2pLocalDeviceName)
                .put("peers", peersArray)
                .put("statusMessage", wifiP2pStatusMessage)
                .toString();
        } catch (Exception e) {
            return "{}";
        }
    }

    public void releaseWifiDirect() {
        synchronized (wifiP2pLock) {
            try {
                if (wifiP2pReceiver != null) {
                    context.getApplicationContext().unregisterReceiver(wifiP2pReceiver);
                }
            } catch (Exception ignored) {
            }
            wifiP2pReceiver = null;
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O_MR1 && wifiP2pChannel != null) {
                try {
                    wifiP2pChannel.close();
                } catch (Exception ignored) {
                }
            }
            wifiP2pChannel = null;
            wifiP2pConnected = false;
            wifiP2pDiscovering = false;
        }
    }

    // -------------------------------------------------------------------------
    // UDP Discovery Responder Loop (MASTER :8888)
    // -------------------------------------------------------------------------
    private void udpDiscoveryLoop(DatagramSocket socket) {
        byte[] buf = new byte[512];
        while (isRunning.get() && !socket.isClosed()) {
            try {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                socket.receive(packet);
                String text = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8).trim();
                if (DISCOVERY_REQUEST.equals(text)) {
                    String masterIp = findBestLanIpv4(true);
                    if (masterIp == null) masterIp = "192.168.43.1";
                    String replyText = DISCOVERY_RESPONSE_PREFIX + masterIp;
                    byte[] replyBytes = replyText.getBytes(StandardCharsets.UTF_8);
                    socket.send(new DatagramPacket(replyBytes, replyBytes.length, packet.getAddress(), packet.getPort()));
                }
            } catch (Exception e) {
                if (!isRunning.get()) break;
            }
        }
    }

    // -------------------------------------------------------------------------
    // RFC 6455 Local WebSocket Signaling Server (MASTER :8080)
    // -------------------------------------------------------------------------
    private void acceptWebSocketLoop(ServerSocket server, final ExecutorService pool) {
        while (isRunning.get() && !server.isClosed()) {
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
                        handleWebSocketClient(socket, pool);
                    }
                });
            } catch (Exception e) {
                if (!isRunning.get()) break;
            }
        }
    }

    private void handleWebSocketClient(Socket socket, ExecutorService pool) {
        WsClientSession session = null;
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

            session = new WsClientSession(socket, output);
            session.startWriter(pool);
            wsClients.add(session);

            ByteArrayOutputStream fragmentedBuffer = new ByteArrayOutputStream();
            int fragmentedOpcode = 0x1;
            while (isRunning.get() && !socket.isClosed()) {
                WsFrame frame = readWebSocketFrame(input);
                if (frame == null) break;
                if (frame.opcode == 0x8) {
                    session.sendControlFrame(0x8, new byte[0]);
                    break;
                } else if (frame.opcode == 0x9) {
                    session.sendControlFrame(0xA, frame.payload);
                } else if (frame.opcode == 0x1 || frame.opcode == 0x2 || frame.opcode == 0x0) {
                    if (frame.opcode != 0x0) {
                        fragmentedOpcode = frame.opcode;
                    }
                    fragmentedBuffer.write(frame.payload);
                    if (frame.fin) {
                        byte[] fullBytes = fragmentedBuffer.toByteArray();
                        fragmentedBuffer.reset();
                        if (fragmentedOpcode == 0x2) {
                            broadcastBinaryToOtherClients(session, fullBytes);
                        } else {
                            String textMessage = new String(fullBytes, StandardCharsets.UTF_8);
                            broadcastToOtherClients(session, textMessage);
                        }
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

    private void broadcastToOtherClients(WsClientSession sender, String message) {
        byte[] wireFrame = buildWebSocketWireFrame(0x1, message.getBytes(StandardCharsets.UTF_8));
        for (WsClientSession client : wsClients) {
            if (client != sender) {
                if (!client.enqueueWireFrame(wireFrame, false)) {
                    wsClients.remove(client);
                    client.close();
                }
            }
        }
    }

    private void broadcastBinaryToOtherClients(WsClientSession sender, byte[] payload) {
        byte[] wireFrame = buildWebSocketWireFrame(0x2, payload);
        boolean isAudioFrame = payload.length > 0 && payload[0] == 0x01;
        for (WsClientSession client : wsClients) {
            if (client != sender) {
                if (!client.enqueueWireFrame(wireFrame, isAudioFrame)) {
                    wsClients.remove(client);
                    client.close();
                }
            }
        }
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

    private final class WsClientSession {
        private final Socket socket;
        private final OutputStream output;
        private final ArrayBlockingQueue<byte[]> sendQueue = new ArrayBlockingQueue<>(32);
        private final AtomicBoolean active = new AtomicBoolean(true);

        WsClientSession(Socket socket, OutputStream output) {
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

    // -------------------------------------------------------------------------
    // Wi-Fi Network Binding & Deteksi Interface Hotspot LAN
    // -------------------------------------------------------------------------
    private Network findActiveWifiNetwork() {
        try {
            ConnectivityManager cm = (ConnectivityManager) context.getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return null;
            @SuppressWarnings("deprecation")
            Network[] networks = cm.getAllNetworks();
            if (networks == null) return null;
            for (Network network : networks) {
                NetworkCapabilities caps = cm.getNetworkCapabilities(network);
                if (caps != null && caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) {
                    return network;
                }
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    private void bindProcessToWifiNetwork(Network network) {
        try {
            ConnectivityManager cm = (ConnectivityManager) context.getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm != null && Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                cm.bindProcessToNetwork(network);
            }
        } catch (Exception ignored) {
        }
    }

    private void unbindProcessNetwork() {
        try {
            ConnectivityManager cm = (ConnectivityManager) context.getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm != null && Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                cm.bindProcessToNetwork(null);
            }
        } catch (Exception ignored) {
        }
    }

    private boolean isCellularOrVirtualInterface(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        return lower.contains("rmnet")
            || lower.contains("ccmni")
            || lower.contains("pdp")
            || lower.contains("wwan")
            || lower.contains("clat")
            || lower.startsWith("v4-")
            || lower.startsWith("tun")
            || lower.startsWith("tap")
            || lower.startsWith("ppp")
            || lower.startsWith("dummy")
            || lower.contains("ipsec")
            || "lo".equals(lower);
    }

    private String findWifiClientIpv4() {
        try {
            ConnectivityManager cm = (ConnectivityManager) context.getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm != null) {
                @SuppressWarnings("deprecation")
                Network[] networks = cm.getAllNetworks();
                if (networks != null) {
                    for (Network network : networks) {
                        NetworkCapabilities caps = cm.getNetworkCapabilities(network);
                        if (caps == null || !caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) continue;
                        LinkProperties lp = cm.getLinkProperties(network);
                        if (lp == null) continue;
                        for (LinkAddress linkAddr : lp.getLinkAddresses()) {
                            InetAddress addr = linkAddr.getAddress();
                            if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                                String ip = addr.getHostAddress();
                                if (isValidPrivateIpv4(ip)) return ip;
                            }
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    private String findBestLanIpv4(boolean preferHotspotAp) {
        if (!preferHotspotAp) {
            String wifiIp = findWifiClientIpv4();
            if (wifiIp != null) return wifiIp;
        }

        String bestIp = null;
        int bestScore = Integer.MIN_VALUE;
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            if (interfaces == null) return null;
            while (interfaces.hasMoreElements()) {
                NetworkInterface iface = interfaces.nextElement();
                if (!iface.isUp() || iface.isLoopback()) continue;
                String name = iface.getName().toLowerCase(Locale.ROOT);
                if (isCellularOrVirtualInterface(name)) continue;

                Enumeration<InetAddress> addrs = iface.getInetAddresses();
                while (addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        String ip = addr.getHostAddress();
                        if (!isValidPrivateIpv4(ip)) continue;
                        int score = 10;
                        if (wifiP2pConnected && (name.startsWith("p2p") || ip.startsWith("192.168.49."))) {
                            score += 95;
                        }
                        if (preferHotspotAp) {
                            if (name.startsWith("ap") || name.contains("softap") || name.startsWith("swlan") || name.contains("tether")) {
                                score += 70;
                            } else if (name.startsWith("p2p")) {
                                score += 65;
                            } else if (name.startsWith("wlan1") || name.startsWith("wlan2") || name.contains("bridge")) {
                                score += 60;
                            } else if (name.startsWith("wlan")) {
                                score += 45;
                            } else if (name.startsWith("rndis") || name.startsWith("eth")) {
                                score += 25;
                            }
                            if (ip.endsWith(".1")) {
                                score += 35;
                            }
                        } else {
                            if (name.startsWith("p2p")) score += 65;
                            else if (name.startsWith("wlan")) score += 60;
                            else if (name.startsWith("eth")) score += 30;
                        }

                        if (ip.startsWith("192.168.49.")) score += 50;
                        else if (ip.startsWith("192.168.")) score += 40;
                        else if (ip.startsWith("172.")) score += 15;

                        if (score > bestScore) {
                            bestScore = score;
                            bestIp = ip;
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return bestIp;
    }

    private String findWifiGatewayIpv4() {
        try {
            ConnectivityManager cm = (ConnectivityManager) context.getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm != null) {
                @SuppressWarnings("deprecation")
                Network[] networks = cm.getAllNetworks();
                if (networks != null) {
                    for (Network network : networks) {
                        NetworkCapabilities caps = cm.getNetworkCapabilities(network);
                        if (caps == null || !caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) continue;
                        LinkProperties lp = cm.getLinkProperties(network);
                        if (lp == null) continue;

                        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                            InetAddress dhcpServer = lp.getDhcpServerAddress();
                            if (dhcpServer instanceof Inet4Address) {
                                String ip = dhcpServer.getHostAddress();
                                if (isValidPrivateIpv4(ip)) return ip;
                            }
                        }

                        for (RouteInfo route : lp.getRoutes()) {
                            InetAddress gw = route.getGateway();
                            if (route.isDefaultRoute() && gw instanceof Inet4Address) {
                                String ip = gw.getHostAddress();
                                if (isValidPrivateIpv4(ip)) return ip;
                            }
                        }
                        for (RouteInfo route : lp.getRoutes()) {
                            InetAddress gw = route.getGateway();
                            if (gw instanceof Inet4Address) {
                                String ip = gw.getHostAddress();
                                if (isValidPrivateIpv4(ip)) return ip;
                            }
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }

        try {
            @SuppressWarnings("deprecation")
            WifiManager wm = (WifiManager) context.getApplicationContext().getSystemService(Context.WIFI_SERVICE);
            @SuppressWarnings("deprecation")
            android.net.DhcpInfo dhcp = wm != null ? wm.getDhcpInfo() : null;
            if (dhcp != null) {
                int[] candidates = new int[]{dhcp.serverAddress, dhcp.gateway};
                for (int gwInt : candidates) {
                    if (gwInt != 0) {
                        String ip = String.format(
                            Locale.US,
                            "%d.%d.%d.%d",
                            gwInt & 0xFF,
                            (gwInt >> 8) & 0xFF,
                            (gwInt >> 16) & 0xFF,
                            (gwInt >> 24) & 0xFF
                        );
                        if (isValidPrivateIpv4(ip)) return ip;
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    private boolean isValidPrivateIpv4(String ip) {
        if (ip == null || ip.trim().isEmpty()) return false;
        if ("0.0.0.0".equals(ip) || "127.0.0.1".equals(ip)) return false;
        String[] parts = ip.split("\\.");
        if (parts.length != 4) return false;
        int[] nums = new int[4];
        for (int i = 0; i < 4; i++) {
            try {
                nums[i] = Integer.parseInt(parts[i]);
            } catch (NumberFormatException e) {
                return false;
            }
            if (nums[i] < 0 || nums[i] > 255) return false;
        }
        return nums[0] == 10
            || (nums[0] == 192 && nums[1] == 168)
            || (nums[0] == 172 && nums[1] >= 16 && nums[1] <= 31);
    }
}
