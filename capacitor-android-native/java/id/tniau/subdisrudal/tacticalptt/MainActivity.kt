package id.tniau.subdisrudal.tacticalptt

import android.Manifest
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import android.view.WindowManager
import android.webkit.PermissionRequest
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import com.getcapacitor.BridgeActivity
import com.getcapacitor.BridgeWebChromeClient

/**
 * MainActivity Capacitor untuk TACTICAL NET-COMM SUBDISRUDAL.
 * Mendaftarkan `window.AndroidBridge` dan memberi izin Audio/Kamera ke WebView.
 */
class MainActivity : BridgeActivity() {

    private lateinit var tacticalBridge: TacticalAndroidBridge

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        // Minta izin mikrofon, kamera (QR P2P), & notifikasi Foreground Service
        requestTacticalPermissions()

        // Jaga layar tetap aktif saat operasi taktis
        window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)

        tacticalBridge = TacticalAndroidBridge(applicationContext)

        // Daftarkan JavascriptInterface `window.AndroidBridge` pada WebView Capacitor
        bridge?.let { capBridge ->
            val webView = capBridge.webView
            webView.addJavascriptInterface(tacticalBridge, "AndroidBridge")
            webView.settings.mediaPlaybackRequiresUserGesture = false
            webView.webChromeClient = object : BridgeWebChromeClient(capBridge) {
                override fun onPermissionRequest(request: PermissionRequest) {
                    runOnUiThread {
                        val resources = request.resources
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

    override fun onDestroy() {
        if (::tacticalBridge.isInitialized) {
            tacticalBridge.stopLocalMasterServer()
        }
        super.onDestroy()
    }

    private fun requestTacticalPermissions() {
        val needed = ArrayList<String>()
        val basePermissions = mutableListOf(
            Manifest.permission.RECORD_AUDIO,
            Manifest.permission.CAMERA,
            Manifest.permission.ACCESS_FINE_LOCATION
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
