package id.tniau.subdisrudal.tacticalptt

import android.Manifest
import android.content.pm.PackageManager
import android.graphics.Color
import android.os.Build
import android.os.Bundle
import android.view.WindowManager
import android.webkit.PermissionRequest
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import androidx.core.view.WindowCompat
import androidx.core.view.WindowInsetsControllerCompat
import com.getcapacitor.BridgeActivity
import com.getcapacitor.BridgeWebChromeClient

/**
 * MainActivity Capacitor untuk DUAL-COMM DISKOMLEKAU.
 * Mendaftarkan `window.AndroidBridge`, mengatur safe-area agar UI tidak bertabrakan dengan
 * status bar / navigation bar Android, serta memberi izin Audio/Kamera ke WebView.
 */
class MainActivity : BridgeActivity() {

    private lateinit var tacticalBridge: TacticalAndroidBridge
    private lateinit var androidUdpBridge: AndroidUdpBridge

    override fun onCreate(savedInstanceState: Bundle?) {
        registerPlugin(DirectGroupPlugin::class.java)
        super.onCreate(savedInstanceState)

        // Pastikan WebView tidak tumpang-tindih dengan Status Bar & 3-Button Navigation Bar
        WindowCompat.setDecorFitsSystemWindows(window, true)
        @Suppress("DEPRECATION")
        window.statusBarColor = Color.parseColor("#021024")
        @Suppress("DEPRECATION")
        window.navigationBarColor = Color.parseColor("#021024")
        WindowInsetsControllerCompat(window, window.decorView).apply {
            isAppearanceLightStatusBars = false
            isAppearanceLightNavigationBars = false
        }

        // Minta izin mikrofon, kamera (QR P2P), lokasi, Wi-Fi terdekat & notifikasi Foreground Service
        requestTacticalPermissions()

        // Jaga layar tetap aktif saat operasi taktis
        window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)

        tacticalBridge = TacticalAndroidBridge(applicationContext) {
            runOnUiThread {
                try {
                    bridge?.webView?.evaluateJavascript(
                        "window.dispatchEvent(new CustomEvent('tacticalWifiDirectUpdate'));",
                        null
                    )
                } catch (_: Exception) {
                }
            }
        }

        androidUdpBridge = AndroidUdpBridge(applicationContext) { b64, senderIp ->
            runOnUiThread {
                try {
                    bridge?.webView?.evaluateJavascript(
                        buildOnUdpPacketJsCall(b64, senderIp),
                        null
                    )
                } catch (_: Exception) {
                }
            }
        }
        androidUdpBridge.start()

        // Daftarkan JavascriptInterface `window.AndroidBridge` & `window.AndroidUDP` pada WebView Capacitor
        bridge?.let { capBridge ->
            capBridge.webView?.let { webView ->
                webView.addJavascriptInterface(tacticalBridge, "AndroidBridge")
                webView.addJavascriptInterface(androidUdpBridge, "AndroidUDP")
                webView.settings.mediaPlaybackRequiresUserGesture = false
                webView.webChromeClient = object : BridgeWebChromeClient(capBridge) {
                    override fun onPermissionRequest(request: PermissionRequest?) {
                        if (request == null) return
                        runOnUiThread {
                            val resources = request.resources ?: emptyArray()
                            val wantsAudio = resources.contains(PermissionRequest.RESOURCE_AUDIO_CAPTURE)
                            val wantsVideo = resources.contains(PermissionRequest.RESOURCE_VIDEO_CAPTURE)
                            val hasAudio = ContextCompat.checkSelfPermission(
                                this@MainActivity,
                                Manifest.permission.RECORD_AUDIO
                            ) == PackageManager.PERMISSION_GRANTED
                            val hasCamera = ContextCompat.checkSelfPermission(
                                this@MainActivity,
                                Manifest.permission.CAMERA
                            ) == PackageManager.PERMISSION_GRANTED

                            if ((!wantsAudio || hasAudio) && (!wantsVideo || hasCamera)) {
                                request.grant(resources)
                            } else {
                                requestTacticalPermissions()
                                super.onPermissionRequest(request)
                            }
                        }
                    }
                }
            }
        }
    }

    override fun onDestroy() {
        if (::androidUdpBridge.isInitialized) {
            androidUdpBridge.stop()
        }
        if (::tacticalBridge.isInitialized) {
            tacticalBridge.releaseWifiDirect()
            tacticalBridge.stopLocalMasterServer()
        }
        super.onDestroy()
    }

    private fun requestTacticalPermissions() {
        val needed = ArrayList<String>()
        val basePermissions = mutableListOf(
            Manifest.permission.RECORD_AUDIO,
            Manifest.permission.CAMERA,
            Manifest.permission.ACCESS_FINE_LOCATION,
            Manifest.permission.ACCESS_COARSE_LOCATION
        )
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            basePermissions.add(Manifest.permission.POST_NOTIFICATIONS)
            basePermissions.add(Manifest.permission.NEARBY_WIFI_DEVICES)
        }
        for (perm in basePermissions) {
            if (ContextCompat.checkSelfPermission(this, perm) != PackageManager.PERMISSION_GRANTED) {
                needed.add(perm)
            }
        }
        if (needed.isNotEmpty()) {
            ActivityCompat.requestPermissions(this, needed.toTypedArray(), 9001)
        }
    }
}
