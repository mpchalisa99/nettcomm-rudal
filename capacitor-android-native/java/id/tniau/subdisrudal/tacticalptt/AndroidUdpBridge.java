package id.tniau.subdisrudal.tacticalptt;

import android.content.Context;
import android.net.ConnectivityManager;
import android.net.Network;
import android.net.NetworkCapabilities;
import android.net.wifi.WifiManager;
import android.util.Base64;
import android.webkit.JavascriptInterface;
import org.json.JSONObject;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.InterfaceAddress;
import java.net.NetworkInterface;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Native Android UDP Broadcast Bridge (`window.AndroidUDP`, Java) untuk DUAL-COMM DISKOMLEKAU.
 */
public class AndroidUdpBridge {

    public static final int UDP_MESH_PORT = 45454;
    private static final int MAX_PACKET_BYTES = 8192;

    public interface PacketListener {
        void onPacketReceived(String base64Data, String senderIp);
    }

    private final Context context;
    private final PacketListener packetListener;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ArrayBlockingQueue<byte[]> txQueue = new ArrayBlockingQueue<>(96);

    private DatagramSocket rxSocket;
    private DatagramSocket txSocket;
    private Thread rxThread;
    private Thread txThread;
    private WifiManager.MulticastLock multicastLock;

    private volatile Set<String> cachedSelfIps = Collections.emptySet();
    private volatile List<InetAddress> cachedBroadcastTargets = Collections.emptyList();
    private volatile long lastNetworkScanMs = 0L;

    public AndroidUdpBridge(Context context, PacketListener packetListener) {
        this.context = context;
        this.packetListener = packetListener;
    }

    public static String buildOnUdpPacketJsCall(String base64Data, String senderIp) {
        return "window.onUdpPacket && window.onUdpPacket("
            + JSONObject.quote(base64Data) + ", "
            + JSONObject.quote(senderIp) + ");";
    }

    public void start() {
        if (!running.compareAndSet(false, true)) return;

        try {
            Context appCtx = context.getApplicationContext();
            WifiManager wm = appCtx != null ? (WifiManager) appCtx.getSystemService(Context.WIFI_SERVICE) : null;
            if (wm != null) {
                multicastLock = wm.createMulticastLock("DualComm::UdpMeshLock");
                if (multicastLock != null) {
                    multicastLock.setReferenceCounted(false);
                    multicastLock.acquire();
                }
            }
        } catch (Exception ignored) {
        }

        refreshNetworkAddresses(true);

        try {
            rxSocket = new DatagramSocket(null);
            rxSocket.setReuseAddress(true);
            rxSocket.setBroadcast(true);
            rxSocket.setReceiveBufferSize(131072);
            rxSocket.bind(new InetSocketAddress("0.0.0.0", UDP_MESH_PORT));
        } catch (Exception e) {
            running.set(false);
            return;
        }

        try {
            txSocket = new DatagramSocket();
            txSocket.setBroadcast(true);
            txSocket.setTrafficClass(0x10);
            txSocket.setSendBufferSize(131072);
            Network wifiNet = findActiveWifiNetwork();
            if (wifiNet != null) {
                try {
                    wifiNet.bindSocket(txSocket);
                } catch (Exception ignored) {
                }
            }
        } catch (Exception ignored) {
        }

        txThread = new Thread(new Runnable() {
            @Override
            public void run() {
                txLoop();
            }
        }, "DualComm-UDP-TX");
        txThread.setDaemon(true);
        txThread.start();

        rxThread = new Thread(new Runnable() {
            @Override
            public void run() {
                rxLoop();
            }
        }, "DualComm-UDP-RX");
        rxThread.setDaemon(true);
        rxThread.start();
    }

    public void stop() {
        if (!running.compareAndSet(true, false)) return;
        txQueue.clear();
        txQueue.offer(new byte[0]);

        if (rxSocket != null) {
            try {
                rxSocket.close();
            } catch (Exception ignored) {
            }
            rxSocket = null;
        }
        if (txSocket != null) {
            try {
                txSocket.close();
            } catch (Exception ignored) {
            }
            txSocket = null;
        }
        try {
            if (multicastLock != null && multicastLock.isHeld()) {
                multicastLock.release();
            }
        } catch (Exception ignored) {
        }
        multicastLock = null;
    }

    @JavascriptInterface
    public void sendBroadcast(String base64Payload) {
        if (!running.get() || base64Payload == null || base64Payload.isEmpty()) return;
        byte[] bytes;
        try {
            bytes = Base64.decode(base64Payload, Base64.DEFAULT);
        } catch (Exception e) {
            return;
        }
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_PACKET_BYTES) return;

        if (!txQueue.offer(bytes)) {
            txQueue.poll();
            txQueue.offer(bytes);
        }
    }

    @JavascriptInterface
    public String getLocalIpAddress() {
        refreshNetworkAddresses(false);
        Set<String> ips = cachedSelfIps;
        for (String ip : ips) {
            if (ip.startsWith("192.168.")) return ip;
        }
        for (String ip : ips) {
            return ip;
        }
        return "";
    }

    private void txLoop() {
        while (running.get()) {
            byte[] payload;
            try {
                payload = txQueue.take();
            } catch (InterruptedException e) {
                break;
            }
            if (!running.get() || payload.length == 0) break;

            refreshNetworkAddresses(false);
            List<InetAddress> targets = cachedBroadcastTargets;
            DatagramSocket sock = txSocket;
            if (sock == null) continue;

            for (InetAddress addr : targets) {
                try {
                    sock.send(new DatagramPacket(payload, payload.length, addr, UDP_MESH_PORT));
                } catch (Exception ignored) {
                }
            }
        }
    }

    private void rxLoop() {
        byte[] buf = new byte[MAX_PACKET_BYTES];
        while (running.get()) {
            DatagramSocket sock = rxSocket;
            if (sock == null) break;
            try {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                sock.receive(packet);
                int len = packet.getLength();
                if (len <= 0) continue;

                String senderIp = (packet.getAddress() != null && packet.getAddress().getHostAddress() != null)
                    ? packet.getAddress().getHostAddress().trim()
                    : "";
                refreshNetworkAddresses(false);
                if (senderIp.isEmpty() || "127.0.0.1".equals(senderIp) || cachedSelfIps.contains(senderIp)) {
                    continue;
                }

                String b64 = Base64.encodeToString(packet.getData(), 0, len, Base64.NO_WRAP);
                if (packetListener != null) {
                    packetListener.onPacketReceived(b64, senderIp);
                }
            } catch (Exception e) {
                if (!running.get()) break;
            }
        }
    }

    private void refreshNetworkAddresses(boolean force) {
        long now = System.currentTimeMillis();
        if (!force && now - lastNetworkScanMs < 4000L && !cachedBroadcastTargets.isEmpty()) {
            return;
        }
        lastNetworkScanMs = now;

        Set<String> selfIps = new LinkedHashSet<>();
        Set<InetAddress> targets = new LinkedHashSet<>();

        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface iface = ifaces.nextElement();
                if (!iface.isUp() || iface.isLoopback()) continue;
                String name = iface.getName().toLowerCase(Locale.ROOT);
                if (name.contains("rmnet") || name.contains("ccmni") || name.startsWith("tun") || name.startsWith("dummy")) {
                    continue;
                }
                for (InterfaceAddress ifAddr : iface.getInterfaceAddresses()) {
                    InetAddress addr = ifAddr.getAddress();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        String ip = addr.getHostAddress();
                        if (ip != null && !ip.trim().isEmpty()) {
                            selfIps.add(ip);
                        }
                        InetAddress bcast = ifAddr.getBroadcast();
                        if (bcast instanceof Inet4Address) {
                            targets.add(bcast);
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }

        try {
            targets.add(InetAddress.getByName("255.255.255.255"));
        } catch (Exception ignored) {
        }

        cachedSelfIps = selfIps;
        cachedBroadcastTargets = new ArrayList<>(targets);
    }

    private Network findActiveWifiNetwork() {
        try {
            ConnectivityManager cm = (ConnectivityManager) context.getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return null;
            @SuppressWarnings("deprecation")
            Network[] all = cm.getAllNetworks();
            if (all == null) return null;
            for (Network network : all) {
                NetworkCapabilities caps = cm.getNetworkCapabilities(network);
                if (caps != null && caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) {
                    return network;
                }
            }
        } catch (Exception ignored) {
        }
        return null;
    }
}
