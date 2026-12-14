package id.tniau.subdisrudal.tacticalptt

import android.Manifest
import android.annotation.SuppressLint
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageManager
import android.net.ConnectivityManager
import android.net.wifi.WifiManager
import android.net.wifi.WpsInfo
import android.net.wifi.p2p.WifiP2pConfig
import android.net.wifi.p2p.WifiP2pDevice
import android.net.wifi.p2p.WifiP2pManager
import android.net.wifi.p2p.nsd.WifiP2pDnsSdServiceInfo
import android.net.wifi.p2p.nsd.WifiP2pDnsSdServiceRequest
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.util.Base64
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import com.getcapacitor.JSArray
import com.getcapacitor.JSObject
import com.getcapacitor.Plugin
import com.getcapacitor.PluginCall
import com.getcapacitor.PluginMethod
import com.getcapacitor.annotation.CapacitorPlugin
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Native Capacitor Plugin `DirectGroup` untuk DUAL-COMM DISKOMLEKAU.
 *
 * Fitur Utama:
 * - Zero-Hotspot Wi-Fi Direct (`WifiP2pManager`) dengan DNS-SD Local Service Matching (Channel + Passcode)
 * - Star-Relay Audio & Signaling Hub pada port `8765` (WebSocket RFC 6455 + UDP relay)
 * - Deteksi disconnect P2P untuk Zero-Touch Auto-Takeover & Split-Brain Guard
 */
@CapacitorPlugin(name = "DirectGroup")
class DirectGroupPlugin : Plugin() {

    companion object {
        const val DIRECT_GROUP_PORT = 8765
        const val DEFAULT_GROUP_OWNER_IP = "192.168.49.1"
        private const val SERVICE_TYPE = "_dualcomm._tcp"
        private const val WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        private const val MAX_WS_CLIENTS = 16
        private const val PERMISSION_REQ_CODE = 9022
    }

    private val mainHandler = Handler(Looper.getMainLooper())
    private val p2pLock = Any()
    private val serverLock = Any()

    private var wifiP2pManager: WifiP2pManager? = null
    private var wifiP2pChannel: WifiP2pManager.Channel? = null
    private var wifiP2pReceiver: BroadcastReceiver? = null
    private var localServiceInfo: WifiP2pDnsSdServiceInfo? = null
    private var serviceRequest: WifiP2pDnsSdServiceRequest? = null

    @Volatile private var p2pEnabled = false
    @Volatile private var isConnected = false
    @Volatile private var isGroupOwner = false
    @Volatile private var groupOwnerAddress: String = ""
    @Volatile private var isScanning = false
    @Volatile private var manualLeaveInProgress = false
    @Volatile private var currentRole = "IDLE" // IDLE | MASTER | CLIENT
    @Volatile private var targetChannelName = ""
    @Volatile private var targetPasscodeHash = ""
    @Volatile private var localDeviceId = ""
    @Volatile private var localCallsign = ""
    @Volatile private var localJoinedAt: Long = 0L
    @Volatile private var localBatteryLevel: Int = 100
    @Volatile private var currentEpoch: Int = 1
    @Volatile private var statusMessage = "Siap Wi-Fi Direct Zero-Hotspot"
    @Volatile private var connectAttemptedAddress: String = ""
    @Volatile private var lastConnectAttemptMs: Long = 0L

    private val discoveredPeers = CopyOnWriteArrayList<WifiP2pDevice>()
    private val discoveredServices = ConcurrentHashMap<String, ServiceRecord>()

    // Star-Relay Server on port 8765 (WebSocket + UDP)
    private val relayRunning = AtomicBoolean(false)
    private var relayExecutor: ExecutorService? = null
    private var wsServerSocket: ServerSocket? = null
    private var udpRelaySocket: DatagramSocket? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    private var wifiLock: WifiManager.WifiLock? = null
    private val wsClients = CopyOnWriteArrayList<RelayWsSession>()
    private val udpClientEndpoints = ConcurrentHashMap<String, InetSocketAddress>()

    private data class ServiceRecord(
        val deviceAddress: String,
        val deviceName: String,
        val channelName: String,
        val passcodeHash: String,
        val masterId: String,
        val callsign: String,
        val joinedAt: Long,
        val batteryLevel: Int,
        val epoch: Int,
        val seenAt: Long
    )

    override fun load() {
        super.load()
        ensureInitialized()
    }

    override fun handleOnDestroy() {
        stopStarRelayServer()
        cleanupP2pDiscoveryAndService()
        unregisterP2pReceiver()
        super.handleOnDestroy()
    }

    @PluginMethod
    fun checkPermissions(call: PluginCall) {
        val result = JSObject().apply {
            put("granted", hasAllRequiredPermissions())
            put("wifiDirectSupported", isWifiDirectSupported())
        }
        call.resolve(result)
    }

    @PluginMethod
    fun requestDirectPermissions(call: PluginCall) {
        val missing = getMissingPermissions()
        if (missing.isEmpty()) {
            call.resolve(JSObject().put("granted", true))
            return
        }
        activity?.let { act ->
            ActivityCompat.requestPermissions(act, missing.toTypedArray(), PERMISSION_REQ_CODE)
        }
        call.resolve(JSObject().put("granted", hasAllRequiredPermissions()))
    }

    @PluginMethod
    fun getGroupState(call: PluginCall) {
        call.resolve(buildStateObject())
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    fun createMasterGroup(call: PluginCall) {
        val channelName = normalizeChannelName(call.getString("channelName") ?: "12")
        val passcode = (call.getString("passcode") ?: "YES").trim().uppercase()
        localDeviceId = (call.getString("deviceId") ?: localDeviceId).trim()
        localCallsign = (call.getString("callsign") ?: localCallsign).trim().uppercase()
        localJoinedAt = call.getLong("joinedAt") ?: if (localJoinedAt > 0L) localJoinedAt else System.currentTimeMillis()
        localBatteryLevel = call.getInt("batteryLevel") ?: localBatteryLevel
        currentEpoch = call.getInt("epoch") ?: (currentEpoch + 1)

        if (!isWifiDirectSupported()) {
            call.reject("Perangkat tidak mendukung Wi-Fi Direct.")
            return
        }
        if (!hasWifiDirectPermissions()) {
            requestMissingRuntimePermissions()
            call.reject("Izin Lokasi / Perangkat Wi-Fi Terdekat belum diberikan.")
            return
        }
        if (!ensureInitialized()) {
            call.reject("Gagal menginisialisasi WifiP2pManager.")
            return
        }

        manualLeaveInProgress = false
        targetChannelName = channelName
        targetPasscodeHash = computeGroupHash(channelName, passcode)
        currentRole = "MASTER"
        isScanning = false
        connectAttemptedAddress = ""
        statusMessage = "Membentuk grup Wi-Fi Direct MASTER ($channelName)..."
        unbindProcessNetwork()

        val mgr = wifiP2pManager!!
        val ch = wifiP2pChannel!!

        // Bersihkan layanan/grup lama terlebih dahulu agar createGroup cepat & anti-BUSY
        cleanupP2pDiscoveryAndService()
        val startHubOk = startStarRelayServer(DIRECT_GROUP_PORT)

        val proceedCreate = Runnable {
            try {
                mgr.createGroup(ch, object : WifiP2pManager.ActionListener {
                    override fun onSuccess() {
                        isConnected = true
                        isGroupOwner = true
                        groupOwnerAddress = DEFAULT_GROUP_OWNER_IP
                        registerMasterDnsSdService(channelName, targetPasscodeHash)

                        mgr.requestConnectionInfo(ch) { info ->
                            val resolvedIp = info?.groupOwnerAddress?.hostAddress
                            if (!resolvedIp.isNullOrBlank() && resolvedIp != "0.0.0.0") {
                                groupOwnerAddress = resolvedIp
                            }
                            statusMessage = "MASTER P2P aktif ($groupOwnerAddress:$DIRECT_GROUP_PORT)"
                            emitStateChanged("GROUP_CREATED")
                            call.resolve(buildStateObject().apply {
                                put("ok", true)
                                put("port", DIRECT_GROUP_PORT)
                                put("relayStarted", startHubOk)
                                put("serviceTag", targetPasscodeHash)
                            })
                        }
                    }

                    override fun onFailure(reason: Int) {
                        // Jika grup sebelumnya masih melekat (ERROR / BUSY), coba requestConnectionInfo dulu
                        mgr.requestConnectionInfo(ch) { info ->
                            if (info != null && info.groupFormed && info.isGroupOwner) {
                                isConnected = true
                                isGroupOwner = true
                                groupOwnerAddress = info.groupOwnerAddress?.hostAddress ?: DEFAULT_GROUP_OWNER_IP
                                registerMasterDnsSdService(channelName, targetPasscodeHash)
                                statusMessage = "MASTER P2P aktif ($groupOwnerAddress:$DIRECT_GROUP_PORT)"
                                emitStateChanged("GROUP_REUSED")
                                call.resolve(buildStateObject().apply {
                                    put("ok", true)
                                    put("port", DIRECT_GROUP_PORT)
                                    put("relayStarted", startHubOk)
                                    put("serviceTag", targetPasscodeHash)
                                })
                            } else {
                                statusMessage = formatP2pError(reason, "Gagal membentuk grup Wi-Fi Direct.")
                                emitStateChanged("CREATE_FAILED")
                                call.reject(statusMessage)
                            }
                        }
                    }
                })
            } catch (e: Exception) {
                call.reject("Exception createMasterGroup: ${e.message}")
            }
        }

        try {
            mgr.removeGroup(ch, object : WifiP2pManager.ActionListener {
                override fun onSuccess() {
                    mainHandler.postDelayed(proceedCreate, 120L)
                }
                override fun onFailure(reason: Int) {
                    mainHandler.postDelayed(proceedCreate, 120L)
                }
            })
        } catch (_: Exception) {
            mainHandler.postDelayed(proceedCreate, 120L)
        }
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    fun joinMasterGroup(call: PluginCall) {
        val channelName = normalizeChannelName(call.getString("channelName") ?: "12")
        val passcode = (call.getString("passcode") ?: "YES").trim().uppercase()
        localDeviceId = (call.getString("deviceId") ?: localDeviceId).trim()
        localCallsign = (call.getString("callsign") ?: localCallsign).trim().uppercase()
        localJoinedAt = call.getLong("joinedAt") ?: if (localJoinedAt > 0L) localJoinedAt else System.currentTimeMillis()
        localBatteryLevel = call.getInt("batteryLevel") ?: localBatteryLevel

        if (!isWifiDirectSupported()) {
            call.reject("Perangkat tidak mendukung Wi-Fi Direct.")
            return
        }
        if (!hasWifiDirectPermissions()) {
            requestMissingRuntimePermissions()
            call.reject("Izin Lokasi / Perangkat Wi-Fi Terdekat belum diberikan.")
            return
        }
        if (!ensureInitialized()) {
            call.reject("Gagal menginisialisasi WifiP2pManager.")
            return
        }

        manualLeaveInProgress = false
        targetChannelName = channelName
        targetPasscodeHash = computeGroupHash(channelName, passcode)
        currentRole = "CLIENT"
        isScanning = true
        connectAttemptedAddress = ""
        lastConnectAttemptMs = 0L
        discoveredServices.clear()
        statusMessage = "Mencari grup DUAL-COMM ($channelName) secara otomatis..."
        unbindProcessNetwork()
        stopStarRelayServer()

        val mgr = wifiP2pManager!!
        val ch = wifiP2pChannel!!

        // Cek apakah sudah terhubung ke grup GO
        mgr.requestConnectionInfo(ch) { info ->
            if (info != null && info.groupFormed && !info.isGroupOwner) {
                isConnected = true
                isGroupOwner = false
                groupOwnerAddress = info.groupOwnerAddress?.hostAddress ?: DEFAULT_GROUP_OWNER_IP
                isScanning = false
                statusMessage = "Terhubung ke Master ($groupOwnerAddress:$DIRECT_GROUP_PORT)"
                emitStateChanged("CLIENT_CONNECTED")
                call.resolve(buildStateObject().apply {
                    put("ok", true)
                    put("port", DIRECT_GROUP_PORT)
                    put("serviceTag", targetPasscodeHash)
                })
                return@requestConnectionInfo
            }

            startDnsSdDiscoveryAndConnect(channelName, targetPasscodeHash)
            emitStateChanged("SCANNING_MASTER")
            call.resolve(buildStateObject().apply {
                put("ok", true)
                put("port", DIRECT_GROUP_PORT)
                put("serviceTag", targetPasscodeHash)
            })
        }
    }

    @SuppressLint("MissingPermission")
    @PluginMethod
    fun leaveGroup(call: PluginCall) {
        val isAutoTakeoverCleanup = call.getBoolean("forTakeover") ?: false
        manualLeaveInProgress = !isAutoTakeoverCleanup
        currentRole = "IDLE"
        isScanning = false
        isConnected = false
        isGroupOwner = false
        groupOwnerAddress = ""
        connectAttemptedAddress = ""
        discoveredServices.clear()
        stopStarRelayServer()
        cleanupP2pDiscoveryAndService()
        unbindProcessNetwork()

        val mgr = wifiP2pManager
        val ch = wifiP2pChannel
        if (mgr != null && ch != null) {
            try {
                mgr.cancelConnect(ch, null)
            } catch (_: Exception) {
            }
            try {
                mgr.removeGroup(ch, object : WifiP2pManager.ActionListener {
                    override fun onSuccess() {
                        statusMessage = if (isAutoTakeoverCleanup) {
                            "Membersihkan grup lama untuk Auto-Takeover..."
                        } else {
                            "Keluar dari grup Wi-Fi Direct."
                        }
                        emitStateChanged(if (isAutoTakeoverCleanup) "TAKEOVER_CLEANUP" else "LEFT_GROUP")
                        call.resolve(buildStateObject().put("ok", true))
                    }

                    override fun onFailure(reason: Int) {
                        statusMessage = if (isAutoTakeoverCleanup) {
                            "Membersihkan grup lama..."
                        } else {
                            "Grup Wi-Fi Direct ditutup."
                        }
                        emitStateChanged(if (isAutoTakeoverCleanup) "TAKEOVER_CLEANUP" else "LEFT_GROUP")
                        call.resolve(buildStateObject().put("ok", true))
                    }
                })
                return
            } catch (_: Exception) {
            }
        }

        statusMessage = "Grup Wi-Fi Direct ditutup."
        emitStateChanged(if (isAutoTakeoverCleanup) "TAKEOVER_CLEANUP" else "LEFT_GROUP")
        call.resolve(buildStateObject().put("ok", true))
    }

    // -------------------------------------------------------------------------
    // Wi-Fi Direct Initialization, DNS-SD Discovery & Auto-Connect
    // -------------------------------------------------------------------------
    private fun ensureInitialized(): Boolean {
        synchronized(p2pLock) {
            val appCtx = context.applicationContext
            if (wifiP2pManager == null) {
                wifiP2pManager = appCtx.getSystemService(Context.WIFI_P2P_SERVICE) as? WifiP2pManager
            }
            val mgr = wifiP2pManager ?: return false
            if (wifiP2pChannel == null) {
                wifiP2pChannel = mgr.initialize(appCtx, Looper.getMainLooper()) {
                    isConnected = false
                    isScanning = false
                    if (!manualLeaveInProgress && currentRole == "CLIENT") {
                        emitStateChanged("MASTER_LOST")
                    }
                }
            }
            if (wifiP2pReceiver == null) {
                val receiver = object : BroadcastReceiver() {
                    @SuppressLint("MissingPermission")
                    override fun onReceive(ctx: Context?, intent: Intent?) {
                        val action = intent?.action ?: return
                        val manager = wifiP2pManager ?: return
                        val channel = wifiP2pChannel ?: return

                        when (action) {
                            WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION -> {
                                val state = intent.getIntExtra(
                                    WifiP2pManager.EXTRA_WIFI_STATE,
                                    WifiP2pManager.WIFI_P2P_STATE_DISABLED
                                )
                                p2pEnabled = (state == WifiP2pManager.WIFI_P2P_STATE_ENABLED)
                                if (!p2pEnabled) {
                                    isConnected = false
                                    isGroupOwner = false
                                    groupOwnerAddress = ""
                                    statusMessage = "Wi-Fi HP mati — aktifkan Wi-Fi untuk Wi-Fi Direct."
                                    emitStateChanged("WIFI_DISABLED")
                                }
                            }

                            WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION -> {
                                if (!hasWifiDirectPermissions()) return
                                manager.requestPeers(channel) { peerList ->
                                    discoveredPeers.clear()
                                    peerList?.deviceList?.let { discoveredPeers.addAll(it) }
                                    if (currentRole == "CLIENT" && isScanning && !isConnected) {
                                        tryConnectBestDiscoveredPeer()
                                    }
                                    emitStateChanged("PEERS_UPDATED")
                                }
                            }

                            WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION -> {
                                val wasConnected = isConnected
                                val prevRole = currentRole
                                manager.requestConnectionInfo(channel) { info ->
                                    if (info != null && info.groupFormed) {
                                        isConnected = true
                                        isScanning = false
                                        isGroupOwner = info.isGroupOwner
                                        val ownerIp = info.groupOwnerAddress?.hostAddress
                                        groupOwnerAddress = if (!ownerIp.isNullOrBlank() && ownerIp != "0.0.0.0") {
                                            ownerIp
                                        } else {
                                            DEFAULT_GROUP_OWNER_IP
                                        }
                                        unbindProcessNetwork()
                                        if (info.isGroupOwner) {
                                            currentRole = "MASTER"
                                            startStarRelayServer(DIRECT_GROUP_PORT)
                                            statusMessage = "MASTER P2P aktif ($groupOwnerAddress:$DIRECT_GROUP_PORT)"
                                        } else {
                                            currentRole = "CLIENT"
                                            statusMessage = "Terhubung ke Master ($groupOwnerAddress:$DIRECT_GROUP_PORT)"
                                        }
                                        emitStateChanged("CONNECTED")
                                    } else {
                                        isConnected = false
                                        isGroupOwner = false
                                        groupOwnerAddress = ""
                                        if (wasConnected && !manualLeaveInProgress && prevRole == "CLIENT") {
                                            statusMessage = "MASTER KELUAR — MENGALIHKAN KENDALI JARING..."
                                            emitStateChanged("MASTER_LOST")
                                        } else {
                                            emitStateChanged("DISCONNECTED")
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                val filter = IntentFilter().apply {
                    addAction(WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION)
                    addAction(WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION)
                    addAction(WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION)
                    addAction(WifiP2pManager.WIFI_P2P_THIS_DEVICE_CHANGED_ACTION)
                }
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                    appCtx.registerReceiver(receiver, filter, Context.RECEIVER_EXPORTED)
                } else {
                    appCtx.registerReceiver(receiver, filter)
                }
                wifiP2pReceiver = receiver
            }
            return wifiP2pChannel != null
        }
    }

    @SuppressLint("MissingPermission")
    private fun registerMasterDnsSdService(channelName: String, passcodeHash: String) {
        val mgr = wifiP2pManager ?: return
        val ch = wifiP2pChannel ?: return
        try {
            val txtRecord = hashMapOf(
                "app" to "DUALCOMM",
                "ch" to channelName,
                "hash" to passcodeHash,
                "goIp" to (groupOwnerAddress.ifEmpty { DEFAULT_GROUP_OWNER_IP }),
                "port" to DIRECT_GROUP_PORT.toString(),
                "mid" to localDeviceId,
                "cs" to localCallsign,
                "jts" to localJoinedAt.toString(),
                "bat" to localBatteryLevel.toString(),
                "ep" to currentEpoch.toString()
            )
            val instanceName = "DC_${channelName}_$passcodeHash"
            val service = WifiP2pDnsSdServiceInfo.newInstance(instanceName, SERVICE_TYPE, txtRecord)
            localServiceInfo = service
            mgr.clearLocalServices(ch, object : WifiP2pManager.ActionListener {
                override fun onSuccess() {
                    mgr.addLocalService(ch, service, null)
                }
                override fun onFailure(reason: Int) {
                    mgr.addLocalService(ch, service, null)
                }
            })

            // Tetap dengarkan DNS-SD TXT untuk Split-Brain Guard jika 2 Master muncul bersamaan
            mgr.setDnsSdResponseListeners(
                ch,
                { _, _, _ -> },
                { _, txtMap, srcDevice ->
                    handleDiscoveredServiceRecord(txtMap, srcDevice)
                }
            )
            val req = WifiP2pDnsSdServiceRequest.newInstance()
            serviceRequest = req
            mgr.clearServiceRequests(ch, object : WifiP2pManager.ActionListener {
                override fun onSuccess() {
                    mgr.addServiceRequest(ch, req, object : WifiP2pManager.ActionListener {
                        override fun onSuccess() {
                            mgr.discoverServices(ch, null)
                        }
                        override fun onFailure(reason: Int) {}
                    })
                }
                override fun onFailure(reason: Int) {}
            })
        } catch (_: Exception) {
        }
    }

    @SuppressLint("MissingPermission")
    private fun startDnsSdDiscoveryAndConnect(channelName: String, passcodeHash: String) {
        val mgr = wifiP2pManager ?: return
        val ch = wifiP2pChannel ?: return

        try {
            mgr.setDnsSdResponseListeners(
                ch,
                { instanceName, _, srcDevice ->
                    val expectedPrefix = "DC_${channelName}_$passcodeHash"
                    if (instanceName == expectedPrefix && currentRole == "CLIENT" && !isConnected) {
                        connectSilentToDevice(srcDevice.deviceAddress)
                    }
                },
                { _, txtMap, srcDevice ->
                    handleDiscoveredServiceRecord(txtMap, srcDevice)
                }
            )

            val req = WifiP2pDnsSdServiceRequest.newInstance()
            serviceRequest = req
            mgr.clearServiceRequests(ch, object : WifiP2pManager.ActionListener {
                override fun onSuccess() {
                    mgr.addServiceRequest(ch, req, object : WifiP2pManager.ActionListener {
                        override fun onSuccess() {
                            mgr.discoverServices(ch, object : WifiP2pManager.ActionListener {
                                override fun onSuccess() {
                                    mgr.discoverPeers(ch, null)
                                }
                                override fun onFailure(reason: Int) {
                                    mgr.discoverPeers(ch, null)
                                }
                            })
                        }
                        override fun onFailure(reason: Int) {
                            mgr.discoverPeers(ch, null)
                        }
                    })
                }
                override fun onFailure(reason: Int) {
                    mgr.discoverPeers(ch, null)
                }
            })
        } catch (_: Exception) {
        }
    }

    private fun handleDiscoveredServiceRecord(
        txtMap: MutableMap<String, String>?,
        srcDevice: WifiP2pDevice?
    ) {
        if (txtMap == null || srcDevice == null) return
        if (txtMap["app"] != "DUALCOMM") return

        val chName = txtMap["ch"].orEmpty()
        val hash = txtMap["hash"].orEmpty()
        if (chName != targetChannelName || hash != targetPasscodeHash) return

        val remoteMid = txtMap["mid"].orEmpty()
        val remoteCs = txtMap["cs"].orEmpty()
        val remoteJoinedAt = txtMap["jts"]?.toLongOrNull() ?: Long.MAX_VALUE
        val remoteBat = txtMap["bat"]?.toIntOrNull() ?: 100
        val remoteEpoch = txtMap["ep"]?.toIntOrNull() ?: 1
        val addr = srcDevice.deviceAddress ?: return

        val rec = ServiceRecord(
            deviceAddress = addr,
            deviceName = srcDevice.deviceName ?: remoteCs,
            channelName = chName,
            passcodeHash = hash,
            masterId = remoteMid,
            callsign = remoteCs,
            joinedAt = remoteJoinedAt,
            batteryLevel = remoteBat,
            epoch = remoteEpoch,
            seenAt = System.currentTimeMillis()
        )
        discoveredServices[addr] = rec

        // Split-Brain Guard: jika perangkat ini juga sedang MASTER pada Channel+Passcode sama
        if (currentRole == "MASTER" && remoteMid.isNotEmpty() && remoteMid != localDeviceId) {
            val remoteWins = compareMasterRank(
                remoteJoinedAt, remoteBat, remoteMid,
                localJoinedAt, localBatteryLevel, localDeviceId
            ) < 0
            if (remoteWins) {
                val detail = JSObject().apply {
                    put("event", "SPLIT_BRAIN_DEMOTE")
                    put("winningMasterId", remoteMid)
                    put("winningCallsign", remoteCs)
                    put("winningDeviceAddress", addr)
                    put("channelName", chName)
                }
                notifyListeners("directGroupSplitBrain", detail)
                dispatchWindowEvent("tacticalDirectGroupEvent", detail)
            }
            return
        }

        if (currentRole == "CLIENT" && !isConnected) {
            connectSilentToDevice(addr)
        }
    }

    private fun tryConnectBestDiscoveredPeer() {
        if (currentRole != "CLIENT" || isConnected) return
        val now = System.currentTimeMillis()
        val matchingService = discoveredServices.values
            .filter { it.channelName == targetChannelName && it.passcodeHash == targetPasscodeHash }
            .minWithOrNull { a, b ->
                compareMasterRank(a.joinedAt, a.batteryLevel, a.masterId, b.joinedAt, b.batteryLevel, b.masterId)
            }
        if (matchingService != null) {
            connectSilentToDevice(matchingService.deviceAddress)
            return
        }

        // Fallback bila DNS-SD TXT belum masuk namun sudah ada Group Owner di peers
        val goPeer = discoveredPeers.firstOrNull {
            it.isGroupOwner && (it.status == WifiP2pDevice.AVAILABLE || it.status == WifiP2pDevice.INVITED)
        }
        if (goPeer != null && now - lastConnectAttemptMs > 2500L) {
            connectSilentToDevice(goPeer.deviceAddress)
        }
    }

    @SuppressLint("MissingPermission")
    private fun connectSilentToDevice(deviceAddress: String) {
        if (deviceAddress.isBlank() || !hasWifiDirectPermissions()) return
        val now = System.currentTimeMillis()
        if (connectAttemptedAddress == deviceAddress && now - lastConnectAttemptMs < 2500L) {
            return
        }
        connectAttemptedAddress = deviceAddress
        lastConnectAttemptMs = now

        val mgr = wifiP2pManager ?: return
        val ch = wifiP2pChannel ?: return

        val config = WifiP2pConfig().apply {
            this.deviceAddress = deviceAddress
            wps.setup = WpsInfo.PBC
            groupOwnerIntent = 0
        }

        mgr.connect(ch, config, object : WifiP2pManager.ActionListener {
            override fun onSuccess() {
                statusMessage = "Menyambung ke Master Wi-Fi Direct ($deviceAddress)..."
                emitStateChanged("CONNECTING_MASTER")
            }

            override fun onFailure(reason: Int) {
                connectAttemptedAddress = ""
                statusMessage = formatP2pError(reason, "Gagal menyambung ke grup Master.")
                emitStateChanged("CONNECT_RETRY")
            }
        })
    }

    @SuppressLint("MissingPermission")
    private fun cleanupP2pDiscoveryAndService() {
        val mgr = wifiP2pManager ?: return
        val ch = wifiP2pChannel ?: return
        try {
            mgr.stopPeerDiscovery(ch, null)
        } catch (_: Exception) {
        }
        try {
            mgr.clearLocalServices(ch, null)
        } catch (_: Exception) {
        }
        try {
            mgr.clearServiceRequests(ch, null)
        } catch (_: Exception) {
        }
        localServiceInfo = null
        serviceRequest = null
    }

    private fun unregisterP2pReceiver() {
        synchronized(p2pLock) {
            try {
                wifiP2pReceiver?.let { context.applicationContext.unregisterReceiver(it) }
            } catch (_: Exception) {
            }
            wifiP2pReceiver = null
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O_MR1) {
                try {
                    wifiP2pChannel?.close()
                } catch (_: Exception) {
                }
            }
            wifiP2pChannel = null
        }
    }

    // -------------------------------------------------------------------------
    // Star-Relay Audio & Signaling Server on Port 8765 (WebSocket + UDP)
    // -------------------------------------------------------------------------
    private fun startStarRelayServer(port: Int): Boolean {
        synchronized(serverLock) {
            stopStarRelayServerInternal()
            return try {
                val pool = Executors.newCachedThreadPool()
                val server = ServerSocket().apply {
                    reuseAddress = true
                    bind(InetSocketAddress("0.0.0.0", port))
                }
                val udp = DatagramSocket(null).apply {
                    reuseAddress = true
                    broadcast = true
                    receiveBufferSize = 131072
                    sendBufferSize = 131072
                    trafficClass = 0x10
                    bind(InetSocketAddress("0.0.0.0", port))
                }

                try {
                    val wm = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
                    multicastLock = wm?.createMulticastLock("DualComm::DirectGroupMulticast")?.apply {
                        setReferenceCounted(false)
                        acquire()
                    }
                    val lockMode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                        WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                    } else {
                        @Suppress("DEPRECATION")
                        WifiManager.WIFI_MODE_FULL_HIGH_PERF
                    }
                    wifiLock = wm?.createWifiLock(lockMode, "DualComm::DirectGroupWifiLock")?.apply {
                        setReferenceCounted(false)
                        acquire()
                    }
                } catch (_: Exception) {
                }

                relayExecutor = pool
                wsServerSocket = server
                udpRelaySocket = udp
                relayRunning.set(true)

                pool.execute { acceptWsLoop(server, pool) }
                pool.execute { udpStarRelayLoop(udp) }
                true
            } catch (_: Exception) {
                stopStarRelayServerInternal()
                false
            }
        }
    }

    private fun stopStarRelayServer() {
        synchronized(serverLock) {
            stopStarRelayServerInternal()
        }
    }

    private fun stopStarRelayServerInternal() {
        relayRunning.set(false)
        for (client in wsClients) {
            client.close()
        }
        wsClients.clear()
        udpClientEndpoints.clear()

        try {
            wsServerSocket?.close()
        } catch (_: Exception) {
        }
        wsServerSocket = null

        try {
            udpRelaySocket?.close()
        } catch (_: Exception) {
        }
        udpRelaySocket = null

        try {
            if (multicastLock?.isHeld == true) multicastLock?.release()
        } catch (_: Exception) {
        }
        multicastLock = null

        try {
            if (wifiLock?.isHeld == true) wifiLock?.release()
        } catch (_: Exception) {
        }
        wifiLock = null

        try {
            relayExecutor?.shutdownNow()
        } catch (_: Exception) {
        }
        relayExecutor = null
    }

    private fun udpStarRelayLoop(socket: DatagramSocket) {
        val buf = ByteArray(8192)
        while (relayRunning.get() && !socket.isClosed) {
            try {
                val packet = DatagramPacket(buf, buf.size)
                socket.receive(packet)
                val len = packet.length
                val addr = packet.address ?: continue
                val senderKey = "${addr.hostAddress}:${packet.port}"
                udpClientEndpoints[senderKey] = InetSocketAddress(addr, packet.port)

                if (len <= 0) continue
                val payload = ByteArray(len)
                System.arraycopy(packet.data, 0, payload, 0, len)

                // Star-Relay UDP: kirim ulang ke seluruh klien terdaftar lainnya
                for ((key, target) in udpClientEndpoints.entries) {
                    if (key != senderKey) {
                        try {
                            socket.send(DatagramPacket(payload, payload.size, target.address, target.port))
                        } catch (_: Exception) {
                        }
                    }
                }
            } catch (_: Exception) {
                if (!relayRunning.get()) break
            }
        }
    }

    private fun acceptWsLoop(server: ServerSocket, pool: ExecutorService) {
        while (relayRunning.get() && !server.isClosed) {
            try {
                val socket = server.accept()
                socket.tcpNoDelay = true
                try {
                    socket.trafficClass = 0x10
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
                pool.execute { handleWsClient(socket, pool) }
            } catch (_: Exception) {
                if (!relayRunning.get()) break
            }
        }
    }

    private fun handleWsClient(socket: Socket, pool: ExecutorService) {
        var session: RelayWsSession? = null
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

            session = RelayWsSession(socket, output).also { it.startWriter(pool) }
            wsClients.add(session)

            val fragmented = ByteArrayOutputStream()
            var opcode = 0x1
            while (relayRunning.get() && !socket.isClosed) {
                val frame = readWebSocketFrame(input) ?: break
                when (frame.opcode) {
                    0x8 -> {
                        session.sendControlFrame(0x8, ByteArray(0))
                        break
                    }
                    0x9 -> session.sendControlFrame(0xA, frame.payload)
                    0xA -> {}
                    0x1, 0x2, 0x0 -> {
                        if (frame.opcode != 0x0) opcode = frame.opcode
                        fragmented.write(frame.payload)
                        if (frame.fin) {
                            val bytes = fragmented.toByteArray()
                            fragmented.reset()
                            broadcastStarRelay(session, opcode, bytes)
                        }
                    }
                }
            }
        } catch (_: Exception) {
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

    private fun broadcastStarRelay(sender: RelayWsSession, opcode: Int, payload: ByteArray) {
        val wireFrame = buildWebSocketWireFrame(opcode, payload)
        val isAudio = opcode == 0x2 && payload.isNotEmpty() && (payload[0] == 0x01.toByte() || payload[0] == 0x05.toByte() || payload[0] == 0x06.toByte())
        for (client in wsClients) {
            if (client !== sender) {
                if (!client.enqueueWireFrame(wireFrame, isAudio)) {
                    wsClients.remove(client)
                    client.close()
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Helpers: Permissions, Hashing, Rank, Events, WebSocket Framing
    // -------------------------------------------------------------------------
    private fun getMissingPermissions(): List<String> {
        val required = mutableListOf(
            Manifest.permission.ACCESS_FINE_LOCATION,
            Manifest.permission.ACCESS_COARSE_LOCATION,
            Manifest.permission.RECORD_AUDIO
        )
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            required.add(Manifest.permission.NEARBY_WIFI_DEVICES)
        }
        return required.filter {
            ContextCompat.checkSelfPermission(context, it) != PackageManager.PERMISSION_GRANTED
        }
    }

    private fun hasWifiDirectPermissions(): Boolean {
        val hasFine = ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.ACCESS_FINE_LOCATION
        ) == PackageManager.PERMISSION_GRANTED
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            ContextCompat.checkSelfPermission(
                context,
                Manifest.permission.NEARBY_WIFI_DEVICES
            ) == PackageManager.PERMISSION_GRANTED || hasFine
        } else {
            hasFine
        }
    }

    private fun hasAllRequiredPermissions(): Boolean = getMissingPermissions().isEmpty()

    private fun requestMissingRuntimePermissions() {
        val missing = getMissingPermissions()
        if (missing.isNotEmpty()) {
            activity?.let { act ->
                ActivityCompat.requestPermissions(act, missing.toTypedArray(), PERMISSION_REQ_CODE)
            }
        }
    }

    private fun isWifiDirectSupported(): Boolean {
        val mgr = context.applicationContext.getSystemService(Context.WIFI_P2P_SERVICE) as? WifiP2pManager
        return mgr != null && context.packageManager.hasSystemFeature(PackageManager.FEATURE_WIFI_DIRECT)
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

    private fun normalizeChannelName(raw: String): String {
        val digits = raw.replace(Regex("[^0-9A-Za-z]"), "").uppercase()
        return if (digits.isEmpty()) "CH12" else if (digits.startsWith("CH")) digits else "CH$digits"
    }

    private fun computeGroupHash(channelName: String, passcode: String): String {
        val input = "${channelName.uppercase()}:${passcode.uppercase()}"
        val digest = MessageDigest.getInstance("SHA-256").digest(input.toByteArray(StandardCharsets.UTF_8))
        return digest.take(4).joinToString("") { "%02X".format(it) }
    }

    private fun compareMasterRank(
        joinedA: Long,
        batA: Int,
        idA: String,
        joinedB: Long,
        batB: Int,
        idB: String
    ): Int {
        if (joinedA != joinedB) return joinedA.compareTo(joinedB)
        if (batB != batA) return batB.compareTo(batA)
        return idA.compareTo(idB)
    }

    private fun buildStateObject(eventKind: String? = null): JSObject {
        val peersArr = JSArray()
        for (p in discoveredPeers) {
            peersArr.put(
                JSObject().apply {
                    put("deviceName", p.deviceName ?: p.deviceAddress ?: "HP Android")
                    put("deviceAddress", p.deviceAddress ?: "")
                    put("status", p.status)
                    put("isGroupOwner", p.isGroupOwner)
                }
            )
        }
        return JSObject().apply {
            if (eventKind != null) put("event", eventKind)
            put("supported", isWifiDirectSupported())
            put("p2pEnabled", p2pEnabled)
            put("hasPermission", hasWifiDirectPermissions())
            put("isScanning", isScanning)
            put("isConnected", isConnected)
            put("isGroupOwner", isGroupOwner)
            put("groupOwnerAddress", groupOwnerAddress)
            put("port", DIRECT_GROUP_PORT)
            put("relayRunning", relayRunning.get())
            put("role", currentRole)
            put("channelName", targetChannelName)
            put("serviceTag", targetPasscodeHash)
            put("manualLeaveInProgress", manualLeaveInProgress)
            put("statusMessage", statusMessage)
            put("peers", peersArr)
        }
    }

    private fun emitStateChanged(eventKind: String) {
        val obj = buildStateObject(eventKind)
        notifyListeners("directGroupStateChanged", obj)
        if (eventKind == "MASTER_LOST") {
            notifyListeners("directGroupMasterLost", obj)
        }
        dispatchWindowEvent("tacticalDirectGroupEvent", obj)
    }

    private fun dispatchWindowEvent(name: String, payload: JSObject) {
        mainHandler.post {
            try {
                bridge?.webView?.evaluateJavascript(
                    "window.dispatchEvent(new CustomEvent('$name', { detail: ${payload} }));",
                    null
                )
            } catch (_: Exception) {
            }
        }
    }

    private fun formatP2pError(reasonCode: Int, fallback: String): String {
        return when (reasonCode) {
            WifiP2pManager.P2P_UNSUPPORTED -> "Perangkat tidak mendukung Wi-Fi Direct."
            WifiP2pManager.BUSY -> "Wi-Fi Direct sedang sibuk, mencoba ulang..."
            WifiP2pManager.ERROR -> "$fallback Pastikan Wi-Fi HP ON."
            else -> "$fallback (Kode $reasonCode)"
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
                map[line.substring(0, idx).trim().lowercase()] = line.substring(idx + 1).trim()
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

        if (length < 0 || length > 2_097_152L) return null
        val maskKey = ByteArray(4)
        if (masked && !readFully(input, maskKey, 4)) return null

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
                    frame[2 + i] = ((longLen ushr (56 - i * 8)) and 0xFFL).toByte()
                }
            }
        }
        if (len > 0) System.arraycopy(payload, 0, frame, headerSize, len)
        return frame
    }

    private inner class RelayWsSession(
        private val socket: Socket,
        private val output: OutputStream
    ) {
        private val sendQueue = ArrayBlockingQueue<ByteArray>(36)
        private val active = AtomicBoolean(true)

        fun startWriter(pool: ExecutorService) {
            pool.execute {
                try {
                    while (active.get() && !socket.isClosed) {
                        val first = sendQueue.take()
                        if (first.isEmpty() || !active.get() || socket.isClosed) break
                        output.write(first)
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
            return enqueueWireFrame(buildWebSocketWireFrame(opcode, payload), false)
        }

        fun enqueueWireFrame(wireFrame: ByteArray, isDroppableAudio: Boolean): Boolean {
            if (!active.get() || socket.isClosed) return false
            if (isDroppableAudio && sendQueue.size >= 20) {
                sendQueue.poll()
            }
            if (sendQueue.offer(wireFrame)) return true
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
}
