package id.tniau.subdisrudal.tacticalptt

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.wifi.WifiManager
import android.util.Base64
import android.webkit.JavascriptInterface
import org.json.JSONObject
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Native Android UDP Broadcast Bridge (`window.AndroidUDP`) untuk DUAL-COMM DISKOMLEKAU.
 *
 * Mendukung komunikasi Zero-Master Peer-to-Peer 100% offline dalam satu jaringan Wi-Fi:
 * - `window.AndroidUDP.sendBroadcast(base64Payload)` -> kirim paket UDP ke subnet broadcast & 255.255.255.255
 * - `window.onUdpPacket(base64Data, senderIp)` -> callback otomatis ke WebView saat paket UDP masuk
 */
class AndroidUdpBridge(
    private val context: Context,
    private val onPacketReceived: (base64Data: String, senderIp: String) -> Unit
) {
    companion object {
        const val UDP_MESH_PORT = 45454
        private const val MAX_PACKET_BYTES = 8192
    }

    private val running = AtomicBoolean(false)
    private var rxSocket: DatagramSocket? = null
    private var txSocket: DatagramSocket? = null
    private var rxThread: Thread? = null
    private var txThread: Thread? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    private val txQueue = ArrayBlockingQueue<ByteArray>(96)

    @Volatile
    private var cachedSelfIps: Set<String> = emptySet()

    @Volatile
    private var cachedBroadcastTargets: List<InetAddress> = emptyList()

    @Volatile
    private var lastNetworkScanMs: Long = 0L

    fun start() {
        if (!running.compareAndSet(false, true)) return

        try {
            val wm = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
            multicastLock = wm?.createMulticastLock("DualComm::UdpMeshLock")?.apply {
                setReferenceCounted(false)
                acquire()
            }
        } catch (_: Exception) {
        }

        refreshNetworkAddresses(force = true)

        try {
            rxSocket = DatagramSocket(null).apply {
                reuseAddress = true
                broadcast = true
                receiveBufferSize = 131072
                bind(InetSocketAddress("0.0.0.0", UDP_MESH_PORT))
            }
        } catch (_: Exception) {
            running.set(false)
            return
        }

        try {
            txSocket = DatagramSocket().apply {
                broadcast = true
                trafficClass = 0x10 // IPTOS_LOWDELAY
                sendBufferSize = 131072
            }
            findActiveWifiNetwork()?.let { wifiNet ->
                try {
                    wifiNet.bindSocket(txSocket!!)
                } catch (_: Exception) {
                }
            }
        } catch (_: Exception) {
        }

        txThread = Thread({
            txLoop()
        }, "DualComm-UDP-TX").apply {
            isDaemon = true
            start()
        }

        rxThread = Thread({
            rxLoop()
        }, "DualComm-UDP-RX").apply {
            isDaemon = true
            start()
        }
    }

    fun stop() {
        if (!running.compareAndSet(true, false)) return
        txQueue.clear()
        txQueue.offer(ByteArray(0))

        try {
            rxSocket?.close()
        } catch (_: Exception) {
        }
        rxSocket = null

        try {
            txSocket?.close()
        } catch (_: Exception) {
        }
        txSocket = null

        try {
            if (multicastLock?.isHeld == true) {
                multicastLock?.release()
            }
        } catch (_: Exception) {
        }
        multicastLock = null
    }

    @JavascriptInterface
    fun sendBroadcast(base64Payload: String?) {
        if (!running.get() || base64Payload.isNullOrEmpty()) return
        val bytes = try {
            Base64.decode(base64Payload, Base64.DEFAULT)
        } catch (_: Exception) {
            return
        }
        if (bytes.isEmpty() || bytes.size > MAX_PACKET_BYTES) return

        // Non-blocking enqueue: drop oldest packet if queue fills so audio never stalls UI
        if (!txQueue.offer(bytes)) {
            txQueue.poll()
            txQueue.offer(bytes)
        }
    }

    @JavascriptInterface
    fun getLocalIpAddress(): String {
        refreshNetworkAddresses(force = false)
        return cachedSelfIps.firstOrNull { it.startsWith("192.168.") }
            ?: cachedSelfIps.firstOrNull()
            ?: ""
    }

    private fun txLoop() {
        while (running.get()) {
            val payload = try {
                txQueue.take()
            } catch (_: InterruptedException) {
                break
            }
            if (!running.get() || payload.isEmpty()) break

            refreshNetworkAddresses(force = false)
            val targets = cachedBroadcastTargets
            val sock = txSocket ?: continue

            for (addr in targets) {
                try {
                    val pkt = DatagramPacket(payload, payload.size, addr, UDP_MESH_PORT)
                    sock.send(pkt)
                } catch (_: Exception) {
                }
            }
        }
    }

    private fun rxLoop() {
        val buf = ByteArray(MAX_PACKET_BYTES)
        while (running.get()) {
            val sock = rxSocket ?: break
            try {
                val packet = DatagramPacket(buf, buf.size)
                sock.receive(packet)
                val len = packet.length
                if (len <= 0) continue

                val senderIp = packet.address?.hostAddress?.trim().orEmpty()
                refreshNetworkAddresses(force = false)
                if (senderIp.isEmpty() || senderIp == "127.0.0.1" || cachedSelfIps.contains(senderIp)) {
                    continue
                }

                val b64 = Base64.encodeToString(packet.data, 0, len, Base64.NO_WRAP)
                onPacketReceived(b64, senderIp)
            } catch (_: Exception) {
                if (!running.get()) break
            }
        }
    }

    private fun refreshNetworkAddresses(force: Boolean) {
        val now = System.currentTimeMillis()
        if (!force && now - lastNetworkScanMs < 4000L && cachedBroadcastTargets.isNotEmpty()) {
            return
        }
        lastNetworkScanMs = now

        val selfIps = LinkedHashSet<String>()
        val targets = LinkedHashSet<InetAddress>()

        try {
            val ifaces = NetworkInterface.getNetworkInterfaces()
            while (ifaces != null && ifaces.hasMoreElements()) {
                val iface = ifaces.nextElement()
                if (!iface.isUp || iface.isLoopback) continue
                val name = iface.name.lowercase()
                if (name.contains("rmnet") || name.contains("ccmni") || name.startsWith("tun") || name.startsWith("dummy")) {
                    continue
                }
                for (ifAddr in iface.interfaceAddresses) {
                    val addr = ifAddr.address
                    if (addr is Inet4Address && !addr.isLoopbackAddress) {
                        val ip = addr.hostAddress
                        if (!ip.isNullOrBlank()) {
                            selfIps.add(ip)
                        }
                        val bcast = ifAddr.broadcast
                        if (bcast is Inet4Address) {
                            targets.add(bcast)
                        }
                    }
                }
            }
        } catch (_: Exception) {
        }

        try {
            targets.add(InetAddress.getByName("255.255.255.255"))
        } catch (_: Exception) {
        }

        cachedSelfIps = selfIps
        cachedBroadcastTargets = targets.toList()
    }

    private fun findActiveWifiNetwork(): Network? {
        return try {
            val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return null
            @Suppress("DEPRECATION")
            for (network in cm.allNetworks) {
                val caps = cm.getNetworkCapabilities(network) ?: continue
                if (caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) {
                    return network
                }
            }
            null
        } catch (_: Exception) {
            null
        }
    }
}

fun buildOnUdpPacketJsCall(base64Data: String, senderIp: String): String {
    return "window.onUdpPacket && window.onUdpPacket(${JSONObject.quote(base64Data)}, ${JSONObject.quote(senderIp)});"
}
