package id.tniau.subdisrudal.tacticalptt

import android.content.Context
import android.content.Intent
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.NetworkCapabilities
import android.net.wifi.WifiManager
import android.os.Build
import android.util.Base64
import android.webkit.JavascriptInterface
import androidx.core.content.ContextCompat
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketTimeoutException
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Native JavascriptInterface (`window.AndroidBridge`) untuk TACTICAL NET-COMM SUBDISRUDAL.
 *
 * Fitur Offline Hotspot (0% Internet):
 * - MASTER: menyalakan Local WebSocket Signaling Server (TCP port 8080) &
 *   UDP Discovery Responder (UDP port 8888) langsung di HP Android.
 * - CLIENT: mengirim UDP Broadcast probe ke port 8888 + fallback pembacaan DHCP Gateway
 *   agar otomatis menemukan IP HP MASTER tanpa mengetik IP manual.
 * - Background Anti-Putus: menjalankan ForegroundPTTService (Mic + MediaPlayback + WakeLock).
 */
class TacticalAndroidBridge(private val context: Context) {

    companion object {
        private const val DISCOVERY_REQUEST = "DISKOMLEKAU_DISCOVER_MASTER_V1"
        private const val DISCOVERY_RESPONSE_PREFIX = "DISKOMLEKAU_MASTER_HERE:"
        private const val WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        private const val MAX_WS_CLIENTS = 25
    }

    private val serverLock = Any()
    private val isRunning = AtomicBoolean(false)
    private var executor: ExecutorService? = null
    private var wsServerSocket: ServerSocket? = null
    private var udpSocket: DatagramSocket? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    private val wsClients = CopyOnWriteArrayList<WsClientSession>()

    @JavascriptInterface
    fun startLocalMasterServer(wsPort: Int, udpPort: Int): String {
        val safeWsPort = if (wsPort in 1024..65535) wsPort else 8080
        val safeUdpPort = if (udpPort in 1024..65535) udpPort else 8888

        synchronized(serverLock) {
            stopLocalMasterServerInternal()

            return try {
                val pool = Executors.newCachedThreadPool()
                val server = ServerSocket().apply {
                    reuseAddress = true
                    bind(InetSocketAddress("0.0.0.0", safeWsPort))
                }
                val udp = DatagramSocket(null).apply {
                    reuseAddress = true
                    broadcast = true
                    bind(InetSocketAddress("0.0.0.0", safeUdpPort))
                }

                try {
                    val wm = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
                    multicastLock = wm?.createMulticastLock("TacticalPTT::UdpDiscoveryLock")?.apply {
                        setReferenceCounted(false)
                        acquire()
                    }
                } catch (_: Exception) {
                }

                executor = pool
                wsServerSocket = server
                udpSocket = udp
                isRunning.set(true)

                // Thread 1: Accept koneksi WebSocket LAN (Master & hingga 20 Client)
                pool.execute { acceptWebSocketLoop(server, pool) }

                // Thread 2: UDP Discovery Responder (membalas probe dari Client)
                pool.execute { udpDiscoveryLoop(udp) }

                getLocalHotspotIp().ifEmpty { "192.168.43.1" }
            } catch (e: Exception) {
                stopLocalMasterServerInternal()
                "ERROR"
            }
        }
    }

    @JavascriptInterface
    fun stopLocalMasterServer() {
        synchronized(serverLock) {
            stopLocalMasterServerInternal()
        }
    }

    private fun stopLocalMasterServerInternal() {
        isRunning.set(false)
        for (session in wsClients) {
            session.close()
        }
        wsClients.clear()

        try {
            wsServerSocket?.close()
        } catch (_: Exception) {
        }
        wsServerSocket = null

        try {
            udpSocket?.close()
        } catch (_: Exception) {
        }
        udpSocket = null

        try {
            if (multicastLock?.isHeld == true) {
                multicastLock?.release()
            }
        } catch (_: Exception) {
        }
        multicastLock = null

        try {
            executor?.shutdownNow()
        } catch (_: Exception) {
        }
        executor = null
    }

    @JavascriptInterface
    fun getLocalHotspotIp(): String {
        return findBestLanIpv4(preferHotspotAp = true) ?: ""
    }

    @JavascriptInterface
    fun discoverMasterIp(): String {
        val udpPort = 8888
        val targets = linkedSetOf("255.255.255.255")

        // Tambahkan directed broadcast dari subnet Wi-Fi saat ini (mis. 192.168.43.255)
        val ownIp = findBestLanIpv4(preferHotspotAp = false)
        if (!ownIp.isNullOrEmpty()) {
            val parts = ownIp.split('.')
            if (parts.size == 4) {
                targets.add("${parts[0]}.${parts[1]}.${parts[2]}.255")
            }
        }

        // 1. Coba UDP Broadcast Discovery (paling akurat meski Android 12+ mengacak IP Hotspot)
        var probeSocket: DatagramSocket? = null
        try {
            probeSocket = DatagramSocket().apply {
                broadcast = true
                soTimeout = 750
            }
            val payload = DISCOVERY_REQUEST.toByteArray(StandardCharsets.UTF_8)

            repeat(2) {
                for (target in targets) {
                    try {
                        val addr = InetAddress.getByName(target)
                        val pkt = DatagramPacket(payload, payload.size, addr, udpPort)
                        probeSocket.send(pkt)
                    } catch (_: Exception) {
                    }
                }

                val buf = ByteArray(512)
                val reply = DatagramPacket(buf, buf.size)
                try {
                    probeSocket.receive(reply)
                    val msg = String(reply.data, 0, reply.length, StandardCharsets.UTF_8).trim()
                    if (msg.startsWith(DISCOVERY_RESPONSE_PREFIX)) {
                        val declaredIp = msg.removePrefix(DISCOVERY_RESPONSE_PREFIX).trim()
                        val senderIp = reply.address?.hostAddress?.trim().orEmpty()
                        val resolved = when {
                            isValidPrivateIpv4(declaredIp) -> declaredIp
                            isValidPrivateIpv4(senderIp) -> senderIp
                            else -> ""
                        }
                        if (resolved.isNotEmpty()) {
                            return resolved
                        }
                    }
                } catch (_: SocketTimeoutException) {
                    // Coba ulang 1x
                }
            }
        } catch (_: Exception) {
        } finally {
            try {
                probeSocket?.close()
            } catch (_: Exception) {
            }
        }

        // 2. Fallback: baca DHCP Gateway aktif dari ConnectivityManager / WifiManager
        val gatewayIp = findWifiGatewayIpv4()
        if (!gatewayIp.isNullOrEmpty()) {
            return gatewayIp
        }

        // 3. Fallback subnet .1 dari IP lokal Wi-Fi client
        if (!ownIp.isNullOrEmpty()) {
            val parts = ownIp.split('.')
            if (parts.size == 4) {
                return "${parts[0]}.${parts[1]}.${parts[2]}.1"
            }
        }

        return "192.168.43.1"
    }

    @JavascriptInterface
    fun startForegroundPTTService(
        callsign: String?,
        connectionMode: String?,
        role: String?
    ): Boolean {
        return try {
            val intent = Intent(context, ForegroundPTTService::class.java).apply {
                action = ForegroundPTTService.ACTION_START
                putExtra(ForegroundPTTService.EXTRA_CALLSIGN, (callsign ?: "UNIT").uppercase())
                putExtra(ForegroundPTTService.EXTRA_MODE, connectionMode ?: "OFFLINE_HOTSPOT")
                putExtra(ForegroundPTTService.EXTRA_ROLE, role ?: "CLIENT")
            }
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                ContextCompat.startForegroundService(context, intent)
            } else {
                context.startService(intent)
            }
            true
        } catch (_: Exception) {
            false
        }
    }

    @JavascriptInterface
    fun stopForegroundPTTService() {
        try {
            val intent = Intent(context, ForegroundPTTService::class.java).apply {
                action = ForegroundPTTService.ACTION_STOP
            }
            context.startService(intent)
        } catch (_: Exception) {
            try {
                context.stopService(Intent(context, ForegroundPTTService::class.java))
            } catch (_: Exception) {
            }
        }
    }

    // -------------------------------------------------------------------------
    // UDP Discovery Responder Loop (MASTER :8888)
    // -------------------------------------------------------------------------
    private fun udpDiscoveryLoop(socket: DatagramSocket) {
        val buf = ByteArray(512)
        while (isRunning.get() && !socket.isClosed) {
            try {
                val packet = DatagramPacket(buf, buf.size)
                socket.receive(packet)
                val text = String(packet.data, 0, packet.length, StandardCharsets.UTF_8).trim()
                if (text == DISCOVERY_REQUEST) {
                    val masterIp = findBestLanIpv4(preferHotspotAp = true) ?: "192.168.43.1"
                    val replyText = "$DISCOVERY_RESPONSE_PREFIX$masterIp"
                    val replyBytes = replyText.toByteArray(StandardCharsets.UTF_8)
                    val replyPacket = DatagramPacket(
                        replyBytes,
                        replyBytes.size,
                        packet.address,
                        packet.port
                    )
                    socket.send(replyPacket)
                }
            } catch (_: Exception) {
                if (!isRunning.get()) break
            }
        }
    }

    // -------------------------------------------------------------------------
    // Pure-Kotlin RFC 6455 Local WebSocket Signaling Server (MASTER :8080)
    // -------------------------------------------------------------------------
    private fun acceptWebSocketLoop(server: ServerSocket, pool: ExecutorService) {
        while (isRunning.get() && !server.isClosed) {
            try {
                val socket = server.accept()
                socket.tcpNoDelay = true
                if (wsClients.size >= MAX_WS_CLIENTS) {
                    try {
                        socket.close()
                    } catch (_: Exception) {
                    }
                    continue
                }
                pool.execute { handleWebSocketClient(socket) }
            } catch (_: Exception) {
                if (!isRunning.get()) break
            }
        }
    }

    private fun handleWebSocketClient(socket: Socket) {
        var session: WsClientSession? = null
        try {
            val input = BufferedInputStream(socket.getInputStream())
            val output = socket.getOutputStream()

            val headers = readHttpUpgradeHeaders(input) ?: run {
                socket.close()
                return
            }
            val wsKey = headers["sec-websocket-key"] ?: run {
                socket.close()
                return
            }

            val acceptHash = computeWebSocketAcceptKey(wsKey)
            val handshake = (
                "HTTP/1.1 101 Switching Protocols\r\n" +
                    "Upgrade: websocket\r\n" +
                    "Connection: Upgrade\r\n" +
                    "Sec-WebSocket-Accept: $acceptHash\r\n\r\n"
                ).toByteArray(StandardCharsets.UTF_8)
            output.write(handshake)
            output.flush()

            session = WsClientSession(socket, output)
            wsClients.add(session)

            val fragmentedBuffer = ByteArrayOutputStream()
            while (isRunning.get() && !socket.isClosed) {
                val frame = readWebSocketFrame(input) ?: break
                when (frame.opcode) {
                    0x8 -> { // Close
                        session.sendControlFrame(0x8, ByteArray(0))
                        break
                    }
                    0x9 -> { // Ping -> Pong
                        session.sendControlFrame(0xA, frame.payload)
                    }
                    0xA -> { // Pong
                        // Ignore
                    }
                    0x1, 0x0 -> { // Text or Continuation
                        fragmentedBuffer.write(frame.payload)
                        if (frame.fin) {
                            val textMessage = String(
                                fragmentedBuffer.toByteArray(),
                                StandardCharsets.UTF_8
                            )
                            fragmentedBuffer.reset()
                            broadcastToOtherClients(session, textMessage)
                        }
                    }
                }
            }
        } catch (_: Exception) {
            // Client terputus
        } finally {
            if (session != null) {
                wsClients.remove(session)
                session.close()
            } else {
                try {
                    socket.close()
                } catch (_: Exception) {
                }
            }
        }
    }

    private fun broadcastToOtherClients(sender: WsClientSession, message: String) {
        val bytes = message.toByteArray(StandardCharsets.UTF_8)
        for (client in wsClients) {
            if (client !== sender) {
                if (!client.sendTextFrame(bytes)) {
                    wsClients.remove(client)
                    client.close()
                }
            }
        }
    }

    private fun readHttpUpgradeHeaders(input: InputStream): Map<String, String>? {
        val raw = ByteArrayOutputStream()
        var prev3 = 0
        var prev2 = 0
        var prev1 = 0
        var total = 0
        while (total < 8192) {
            val b = input.read()
            if (b == -1) return null
            raw.write(b)
            total++
            if (prev3 == '\r'.code && prev2 == '\n'.code && prev1 == '\r'.code && b == '\n'.code) {
                break
            }
            prev3 = prev2
            prev2 = prev1
            prev1 = b
        }
        val text = String(raw.toByteArray(), StandardCharsets.UTF_8)
        val lines = text.split("\r\n")
        val map = HashMap<String, String>()
        for (i in 1 until lines.size) {
            val line = lines[i]
            val idx = line.indexOf(':')
            if (idx > 0) {
                val key = line.substring(0, idx).trim().lowercase()
                val value = line.substring(idx + 1).trim()
                map[key] = value
            }
        }
        return map
    }

    private fun computeWebSocketAcceptKey(clientKey: String): String {
        val sha1 = MessageDigest.getInstance("SHA-1")
        val hash = sha1.digest((clientKey.trim() + WS_GUID).toByteArray(StandardCharsets.UTF_8))
        return Base64.encodeToString(hash, Base64.NO_WRAP)
    }

    private data class WsFrame(val fin: Boolean, val opcode: Int, val payload: ByteArray)

    private fun readWebSocketFrame(input: InputStream): WsFrame? {
        val b0 = input.read()
        val b1 = input.read()
        if (b0 == -1 || b1 == -1) return null

        val fin = (b0 and 0x80) != 0
        val opcode = b0 and 0x0F
        val masked = (b1 and 0x80) != 0
        var length = (b1 and 0x7F).toLong()

        if (length == 126L) {
            val hi = input.read()
            val lo = input.read()
            if (hi == -1 || lo == -1) return null
            length = ((hi shl 8) or lo).toLong()
        } else if (length == 127L) {
            var ext = 0L
            for (i in 0 until 8) {
                val next = input.read()
                if (next == -1) return null
                ext = (ext shl 8) or next.toLong()
            }
            length = ext
        }

        if (length < 0 || length > 2_097_152L) return null // Batas aman 2 MB

        val maskKey = ByteArray(4)
        if (masked) {
            if (!readFully(input, maskKey, 4)) return null
        }

        val payload = ByteArray(length.toInt())
        if (length > 0 && !readFully(input, payload, length.toInt())) return null

        if (masked) {
            for (i in payload.indices) {
                payload[i] = (payload[i].toInt() xor maskKey[i % 4].toInt()).toByte()
            }
        }
        return WsFrame(fin, opcode, payload)
    }

    private fun readFully(input: InputStream, dest: ByteArray, len: Int): Boolean {
        var offset = 0
        while (offset < len) {
            val read = input.read(dest, offset, len - offset)
            if (read <= 0) return false
            offset += read
        }
        return true
    }

    private class WsClientSession(
        private val socket: Socket,
        private val output: OutputStream
    ) {
        private val writeLock = Any()

        fun sendTextFrame(payload: ByteArray): Boolean = sendFrame(0x1, payload)

        fun sendControlFrame(opcode: Int, payload: ByteArray): Boolean = sendFrame(opcode, payload)

        private fun sendFrame(opcode: Int, payload: ByteArray): Boolean {
            synchronized(writeLock) {
                return try {
                    if (socket.isClosed) return false
                    output.write(0x80 or (opcode and 0x0F))
                    val len = payload.size
                    when {
                        len <= 125 -> output.write(len)
                        len <= 65535 -> {
                            output.write(126)
                            output.write((len ushr 8) and 0xFF)
                            output.write(len and 0xFF)
                        }
                        else -> {
                            output.write(127)
                            val longLen = len.toLong()
                            for (shift in 56 downTo 0 step 8) {
                                output.write(((longLen ushr shift) and 0xFFL).toInt())
                            }
                        }
                    }
                    if (len > 0) {
                        output.write(payload)
                    }
                    output.flush()
                    true
                } catch (_: Exception) {
                    false
                }
            }
        }

        fun close() {
            try {
                socket.close()
            } catch (_: Exception) {
            }
        }
    }

    // -------------------------------------------------------------------------
    // Deteksi Interface IPv4 Hotspot & Gateway DHCP Android
    // -------------------------------------------------------------------------
    private fun findBestLanIpv4(preferHotspotAp: Boolean): String? {
        val candidates = ArrayList<Pair<Int, String>>()
        try {
            val interfaces = NetworkInterface.getNetworkInterfaces() ?: return null
            while (interfaces.hasMoreElements()) {
                val iface = interfaces.nextElement()
                if (!iface.isUp || iface.isLoopback) continue
                val name = iface.name.lowercase()
                val addrs = iface.inetAddresses
                while (addrs.hasMoreElements()) {
                    val addr = addrs.nextElement()
                    if (addr is Inet4Address && !addr.isLoopbackAddress) {
                        val ip = addr.hostAddress ?: continue
                        if (!isValidPrivateIpv4(ip)) continue
                        var score = 10
                        if (preferHotspotAp) {
                            if (name.startsWith("ap") || name.contains("softap") || name.startsWith("swlan")) {
                                score += 60
                            } else if (name.startsWith("wlan")) {
                                score += 40
                            } else if (name.startsWith("rndis") || name.startsWith("eth")) {
                                score += 25
                            }
                            if (ip.endsWith(".1")) {
                                score += 30
                            }
                        } else {
                            if (name.startsWith("wlan")) score += 50
                            else if (name.startsWith("eth")) score += 30
                        }
                        candidates.add(score to ip)
                    }
                }
            }
        } catch (_: Exception) {
        }
        return candidates.maxByOrNull { it.first }?.second
    }

    private fun findWifiGatewayIpv4(): String? {
        // 1. Android ConnectivityManager LinkProperties (akurat di Android 10–15)
        try {
            val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
            if (cm != null) {
                for (network in cm.allNetworks) {
                    val caps = cm.getNetworkCapabilities(network) ?: continue
                    if (!caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) continue
                    val lp: LinkProperties = cm.getLinkProperties(network) ?: continue
                    for (route in lp.routes) {
                        val gw = route.gateway
                        if (route.isDefaultRoute && gw is Inet4Address) {
                            val ip = gw.hostAddress
                            if (isValidPrivateIpv4(ip)) return ip
                        }
                    }
                }
            }
        } catch (_: Exception) {
        }

        // 2. Fallback WifiManager DHCP Gateway
        try {
            @Suppress("DEPRECATION")
            val wm = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
            @Suppress("DEPRECATION")
            val gwInt = wm?.dhcpInfo?.gateway ?: 0
            if (gwInt != 0) {
                val ip = String.format(
                    "%d.%d.%d.%d",
                    gwInt and 0xFF,
                    (gwInt shr 8) and 0xFF,
                    (gwInt shr 16) and 0xFF,
                    (gwInt shr 24) and 0xFF
                )
                if (isValidPrivateIpv4(ip)) return ip
            }
        } catch (_: Exception) {
        }
        return null
    }

    private fun isValidPrivateIpv4(ip: String?): Boolean {
        if (ip.isNullOrBlank()) return false
        if (ip == "0.0.0.0" || ip == "127.0.0.1") return false
        val parts = ip.split('.')
        if (parts.size != 4) return false
        val nums = parts.map { it.toIntOrNull() ?: return false }
        if (nums.any { it !in 0..255 }) return false
        return nums[0] == 10 ||
            (nums[0] == 192 && nums[1] == 168) ||
            (nums[0] == 172 && nums[1] in 16..31)
    }
}
