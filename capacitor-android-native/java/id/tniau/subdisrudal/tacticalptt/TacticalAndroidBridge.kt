package id.tniau.subdisrudal.tacticalptt

import android.content.Context
import android.content.Intent
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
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
import java.util.concurrent.ArrayBlockingQueue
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
 * - CLIENT: memprioritaskan jaringan Wi-Fi Hotspot (bindSocket/bindProcessToNetwork),
 *   mengirim UDP Broadcast + Unicast probe ke port 8888, serta membaca DHCP Server/Gateway
 *   Android agar otomatis menemukan IP HP MASTER meski Mobile Data aktif.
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

        // Pastikan MASTER tidak terikat ke Wi-Fi client tertentu saat menjadi Hotspot AP
        unbindProcessNetwork()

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
            } catch (_: Exception) {
                stopLocalMasterServerInternal()
                "ERROR"
            }
        }
    }

    @JavascriptInterface
    fun stopLocalMasterServer() {
        unbindProcessNetwork()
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
        val wifiNetwork = findActiveWifiNetwork()

        // Ikat WebView/proses ke jaringan Wi-Fi Hotspot agar paket ws:// tidak nyasar ke data seluler (4G/5G)
        if (wifiNetwork != null) {
            bindProcessToWifiNetwork(wifiNetwork)
        }

        val wifiOwnIp = findWifiClientIpv4() ?: findBestLanIpv4(preferHotspotAp = false)
        val dhcpGatewayIp = findWifiGatewayIpv4()

        val targets = linkedSetOf<String>()
        if (!dhcpGatewayIp.isNullOrEmpty()) {
            targets.add(dhcpGatewayIp) // Unicast langsung ke DHCP Server / Gateway Hotspot Master
        }
        if (!wifiOwnIp.isNullOrEmpty()) {
            val parts = wifiOwnIp.split('.')
            if (parts.size == 4) {
                targets.add("${parts[0]}.${parts[1]}.${parts[2]}.1")
                targets.add("${parts[0]}.${parts[1]}.${parts[2]}.255")
            }
        }
        targets.add("255.255.255.255")
        targets.add("192.168.43.1")
        targets.add("192.168.43.255")

        // 1. Coba UDP Broadcast & Unicast Discovery ke port 8888
        var probeSocket: DatagramSocket? = null
        try {
            probeSocket = DatagramSocket().apply {
                broadcast = true
                soTimeout = 550
            }
            if (wifiNetwork != null) {
                try {
                    wifiNetwork.bindSocket(probeSocket)
                } catch (_: Exception) {
                }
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
                    val senderIp = reply.address?.hostAddress?.trim().orEmpty()
                    if (msg.startsWith(DISCOVERY_RESPONSE_PREFIX)) {
                        val declaredIp = msg.removePrefix(DISCOVERY_RESPONSE_PREFIX).trim()
                        val resolved = when {
                            isValidPrivateIpv4(senderIp) -> senderIp
                            isValidPrivateIpv4(declaredIp) -> declaredIp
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

        // 2. TCP Port 8080 fast socket sweep pada kandidat subnet (handal saat UDP broadcast diblokir)
        val ipCandidates = linkedSetOf<String>()
        if (!dhcpGatewayIp.isNullOrEmpty()) ipCandidates.add(dhcpGatewayIp)
        if (!wifiOwnIp.isNullOrEmpty()) {
            val parts = wifiOwnIp.split('.')
            if (parts.size == 4) {
                val base = "${parts[0]}.${parts[1]}.${parts[2]}"
                ipCandidates.add("$base.151")
                ipCandidates.add("$base.1")
                ipCandidates.add("$base.2")
                ipCandidates.add("$base.100")
                ipCandidates.add("$base.254")
            }
        }
        ipCandidates.add("192.168.43.1")

        for (candIp in ipCandidates) {
            if (!isValidPrivateIpv4(candIp)) continue
            try {
                Socket().use { sock ->
                    sock.connect(InetSocketAddress(candIp, 8080), 350)
                    if (sock.isConnected) {
                        return candIp
                    }
                }
            } catch (_: Exception) {
            }
        }

        // 3. Fallback: DHCP Server / Gateway IP aktif dari Android ConnectivityManager / WifiManager
        if (!dhcpGatewayIp.isNullOrEmpty()) {
            return dhcpGatewayIp
        }

        // 4. Fallback subnet .1 dari IP lokal Wi-Fi client
        if (!wifiOwnIp.isNullOrEmpty()) {
            val parts = wifiOwnIp.split('.')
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
        if (connectionMode != "OFFLINE_HOTSPOT") {
            unbindProcessNetwork()
        }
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
        unbindProcessNetwork()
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
                try {
                    socket.trafficClass = 0x10 // IPTOS_LOWDELAY untuk paket suara real-time
                    socket.sendBufferSize = 32768
                } catch (_: Exception) {
                }
                if (wsClients.size >= MAX_WS_CLIENTS) {
                    try {
                        socket.close()
                    } catch (_: Exception) {
                    }
                    continue
                }
                pool.execute { handleWebSocketClient(socket, pool) }
            } catch (_: Exception) {
                if (!isRunning.get()) break
            }
        }
    }

    private fun handleWebSocketClient(socket: Socket, pool: ExecutorService) {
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

            session = WsClientSession(socket, output).also { it.startWriter(pool) }
            wsClients.add(session)

            val fragmentedBuffer = ByteArrayOutputStream()
            var fragmentedOpcode = 0x1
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
                    0x1, 0x2, 0x0 -> { // Text, Binary, or Continuation
                        if (frame.opcode != 0x0) {
                            fragmentedOpcode = frame.opcode
                        }
                        fragmentedBuffer.write(frame.payload)
                        if (frame.fin) {
                            val fullBytes = fragmentedBuffer.toByteArray()
                            fragmentedBuffer.reset()
                            if (fragmentedOpcode == 0x2) {
                                broadcastBinaryToOtherClients(session, fullBytes)
                            } else {
                                val textMessage = String(fullBytes, StandardCharsets.UTF_8)
                                broadcastToOtherClients(session, textMessage)
                            }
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
        val wireFrame = buildWebSocketWireFrame(0x1, message.toByteArray(StandardCharsets.UTF_8))
        for (client in wsClients) {
            if (client !== sender) {
                if (!client.enqueueWireFrame(wireFrame, isDroppableAudio = false)) {
                    wsClients.remove(client)
                    client.close()
                }
            }
        }
    }

    private fun broadcastBinaryToOtherClients(sender: WsClientSession, payload: ByteArray) {
        val wireFrame = buildWebSocketWireFrame(0x2, payload)
        val isAudioFrame = payload.isNotEmpty() && payload[0] == 0x01.toByte()
        for (client in wsClients) {
            if (client !== sender) {
                if (!client.enqueueWireFrame(wireFrame, isDroppableAudio = isAudioFrame)) {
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

    private fun buildWebSocketWireFrame(opcode: Int, payload: ByteArray): ByteArray {
        val len = payload.size
        val headerSize = when {
            len <= 125 -> 2
            len <= 65535 -> 4
            else -> 10
        }
        val frame = ByteArray(headerSize + len)
        frame[0] = (0x80 or (opcode and 0x0F)).toByte()
        when {
            len <= 125 -> frame[1] = len.toByte()
            len <= 65535 -> {
                frame[1] = 126.toByte()
                frame[2] = ((len ushr 8) and 0xFF).toByte()
                frame[3] = (len and 0xFF).toByte()
            }
            else -> {
                frame[1] = 127.toByte()
                val longLen = len.toLong()
                for (i in 0 until 8) {
                    val shift = 56 - i * 8
                    frame[2 + i] = ((longLen ushr shift) and 0xFFL).toByte()
                }
            }
        }
        if (len > 0) {
            System.arraycopy(payload, 0, frame, headerSize, len)
        }
        return frame
    }

    private inner class WsClientSession(
        private val socket: Socket,
        private val output: OutputStream
    ) {
        private val sendQueue = ArrayBlockingQueue<ByteArray>(32)
        private val active = AtomicBoolean(true)

        fun startWriter(pool: ExecutorService) {
            pool.execute {
                try {
                    while (active.get() && !socket.isClosed) {
                        val first = sendQueue.take()
                        if (first.isEmpty() || !active.get() || socket.isClosed) break
                        output.write(first)
                        // Drain immediately available frames before flushing to minimize syscall overhead
                        var drained = 0
                        while (drained < 8) {
                            val next = sendQueue.poll() ?: break
                            if (next.isEmpty()) {
                                active.set(false)
                                break
                            }
                            output.write(next)
                            drained++
                        }
                        output.flush()
                    }
                } catch (_: Exception) {
                    close()
                }
            }
        }

        fun sendControlFrame(opcode: Int, payload: ByteArray): Boolean {
            return enqueueWireFrame(buildWebSocketWireFrame(opcode, payload), isDroppableAudio = false)
        }

        fun enqueueWireFrame(wireFrame: ByteArray, isDroppableAudio: Boolean): Boolean {
            if (!active.get() || socket.isClosed) return false
            if (isDroppableAudio && sendQueue.size >= 20) {
                // Buang frame suara lama jika Wi-Fi client ini melambat agar tidak menumpuk delay & tidak memblokir client lain
                sendQueue.poll()
            }
            if (sendQueue.offer(wireFrame)) {
                return true
            }
            // Jika antrean penuh penuh sekali, drop oldest dan coba masukkan frame terbaru untuk audio; biarkan kontrol tetap aman
            sendQueue.poll()
            return sendQueue.offer(wireFrame) || isDroppableAudio
        }

        fun close() {
            if (active.compareAndSet(true, false)) {
                sendQueue.clear()
                sendQueue.offer(ByteArray(0))
            }
            try {
                socket.close()
            } catch (_: Exception) {
            }
        }
    }

    // -------------------------------------------------------------------------
    // Wi-Fi Network Binding & Deteksi Interface Hotspot LAN (Non-Cellular)
    // -------------------------------------------------------------------------
    private fun findActiveWifiNetwork(): Network? {
        try {
            val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return null
            @Suppress("DEPRECATION")
            for (network in cm.allNetworks) {
                val caps = cm.getNetworkCapabilities(network) ?: continue
                if (caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) {
                    return network
                }
            }
        } catch (_: Exception) {
        }
        return null
    }

    private fun bindProcessToWifiNetwork(network: Network) {
        try {
            val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                cm.bindProcessToNetwork(network)
            }
        } catch (_: Exception) {
        }
    }

    private fun unbindProcessNetwork() {
        try {
            val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                cm.bindProcessToNetwork(null)
            }
        } catch (_: Exception) {
        }
    }

    private fun isCellularOrVirtualInterface(name: String): Boolean {
        val lower = name.lowercase()
        return lower.contains("rmnet") ||
            lower.contains("ccmni") ||
            lower.contains("pdp") ||
            lower.contains("wwan") ||
            lower.contains("clat") ||
            lower.startsWith("v4-") ||
            lower.startsWith("tun") ||
            lower.startsWith("tap") ||
            lower.startsWith("ppp") ||
            lower.startsWith("dummy") ||
            lower.contains("ipsec") ||
            lower == "lo"
    }

    private fun findWifiClientIpv4(): String? {
        try {
            val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
            if (cm != null) {
                @Suppress("DEPRECATION")
                for (network in cm.allNetworks) {
                    val caps = cm.getNetworkCapabilities(network) ?: continue
                    if (!caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) continue
                    val lp = cm.getLinkProperties(network) ?: continue
                    for (linkAddr in lp.linkAddresses) {
                        val addr = linkAddr.address
                        if (addr is Inet4Address && !addr.isLoopbackAddress) {
                            val ip = addr.hostAddress
                            if (isValidPrivateIpv4(ip)) return ip
                        }
                    }
                }
            }
        } catch (_: Exception) {
        }
        return null
    }

    private fun findBestLanIpv4(preferHotspotAp: Boolean): String? {
        // Untuk CLIENT, utamakan IP Wi-Fi langsung dari LinkProperties terlebih dahulu
        if (!preferHotspotAp) {
            findWifiClientIpv4()?.let { return it }
        }

        val candidates = ArrayList<Pair<Int, String>>()
        try {
            val interfaces = NetworkInterface.getNetworkInterfaces() ?: return null
            while (interfaces.hasMoreElements()) {
                val iface = interfaces.nextElement()
                if (!iface.isUp || iface.isLoopback) continue
                val name = iface.name.lowercase()
                // ABAIKAN interface data seluler (rmnet/ccmni) & VPN agar IP seperti 10.237.x.x tidak terpilih
                if (isCellularOrVirtualInterface(name)) continue

                val addrs = iface.inetAddresses
                while (addrs.hasMoreElements()) {
                    val addr = addrs.nextElement()
                    if (addr is Inet4Address && !addr.isLoopbackAddress) {
                        val ip = addr.hostAddress ?: continue
                        if (!isValidPrivateIpv4(ip)) continue
                        var score = 10
                        if (preferHotspotAp) {
                            if (name.startsWith("ap") || name.contains("softap") || name.startsWith("swlan") || name.contains("tether")) {
                                score += 70
                            } else if (name.startsWith("wlan1") || name.startsWith("wlan2") || name.contains("bridge")) {
                                score += 60
                            } else if (name.startsWith("wlan")) {
                                score += 45
                            } else if (name.startsWith("rndis") || name.startsWith("eth")) {
                                score += 25
                            }
                            if (ip.endsWith(".1")) {
                                score += 35
                            }
                        } else {
                            if (name.startsWith("wlan")) score += 60
                            else if (name.startsWith("eth")) score += 30
                        }

                        // Prioritaskan subnet LAN/Hotspot standar 192.168.x.x di atas 172.16.x.x / 10.x.x.x
                        if (ip.startsWith("192.168.")) {
                            score += 40
                        } else if (ip.startsWith("172.")) {
                            score += 15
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
        // 1. Android ConnectivityManager LinkProperties (akurat di Android 10–15, termasuk saat Wi-Fi tanpa internet)
        try {
            val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
            if (cm != null) {
                @Suppress("DEPRECATION")
                for (network in cm.allNetworks) {
                    val caps = cm.getNetworkCapabilities(network) ?: continue
                    if (!caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) continue
                    val lp: LinkProperties = cm.getLinkProperties(network) ?: continue

                    // Android 11+ (API 30) memberikan alamat DHCP Server (IP HP Master) secara langsung
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                        val dhcpServer = lp.dhcpServerAddress
                        if (dhcpServer is Inet4Address) {
                            val ip = dhcpServer.hostAddress
                            if (isValidPrivateIpv4(ip)) return ip
                        }
                    }

                    // Cek default route terlebih dahulu, lalu route IPv4 mana pun yang memiliki gateway
                    for (route in lp.routes) {
                        val gw = route.gateway
                        if (route.isDefaultRoute && gw is Inet4Address) {
                            val ip = gw.hostAddress
                            if (isValidPrivateIpv4(ip)) return ip
                        }
                    }
                    for (route in lp.routes) {
                        val gw = route.gateway
                        if (gw is Inet4Address) {
                            val ip = gw.hostAddress
                            if (isValidPrivateIpv4(ip)) return ip
                        }
                    }
                }
            }
        } catch (_: Exception) {
        }

        // 2. Fallback WifiManager DHCP Gateway / ServerAddress
        try {
            @Suppress("DEPRECATION")
            val wm = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
            @Suppress("DEPRECATION")
            val dhcp = wm?.dhcpInfo
            val candidates = intArrayOf(dhcp?.serverAddress ?: 0, dhcp?.gateway ?: 0)
            for (gwInt in candidates) {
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
