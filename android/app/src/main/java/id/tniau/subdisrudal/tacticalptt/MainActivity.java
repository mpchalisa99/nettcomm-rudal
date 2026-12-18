package id.tniau.subdisrudal.tacticalptt;

import android.Manifest;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.os.Build;
import android.os.Bundle;
import android.view.WindowManager;
import android.webkit.PermissionRequest;
import android.webkit.WebView;
import androidx.core.app.ActivityCompat;
import androidx.core.content.ContextCompat;
import androidx.core.view.WindowCompat;
import androidx.core.view.WindowInsetsControllerCompat;
import com.getcapacitor.Bridge;
import com.getcapacitor.BridgeActivity;
import com.getcapacitor.BridgeWebChromeClient;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * MainActivity Capacitor (Java) untuk DUAL-COMM DISKOMLEKAU.
 * Mendaftarkan `DirectGroupPlugin`, `window.AndroidBridge`, dan `window.AndroidUDP`,
 * mengatur safe-area bar sistem, serta memberi izin Audio/Kamera ke WebView.
 */
public class MainActivity extends BridgeActivity {

    private static final int REQ_WEBVIEW_AUDIO = 9002;
    private TacticalAndroidBridge tacticalBridge;
    private AndroidUdpBridge androidUdpBridge;
    private PermissionRequest pendingAudioPermissionRequest;

    @Override
    public void onCreate(Bundle savedInstanceState) {
        registerPlugin(DirectGroupPlugin.class);
        super.onCreate(savedInstanceState);

        WindowCompat.setDecorFitsSystemWindows(getWindow(), true);
        getWindow().setStatusBarColor(Color.parseColor("#021024"));
        getWindow().setNavigationBarColor(Color.parseColor("#021024"));

        WindowInsetsControllerCompat insetsController =
            new WindowInsetsControllerCompat(getWindow(), getWindow().getDecorView());
        insetsController.setAppearanceLightStatusBars(false);
        insetsController.setAppearanceLightNavigationBars(false);

        requestTacticalPermissions();
        getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);

        tacticalBridge = new TacticalAndroidBridge(getApplicationContext(), new Runnable() {
            @Override
            public void run() {
                runOnUiThread(new Runnable() {
                    @Override
                    public void run() {
                        try {
                            Bridge capBridge = getBridge();
                            if (capBridge != null && capBridge.getWebView() != null) {
                                capBridge.getWebView().evaluateJavascript(
                                    "window.dispatchEvent(new CustomEvent('tacticalWifiDirectUpdate'));",
                                    null
                                );
                            }
                        } catch (Exception ignored) {
                        }
                    }
                });
            }
        });

        androidUdpBridge = new AndroidUdpBridge(getApplicationContext(), new AndroidUdpBridge.PacketListener() {
            @Override
            public void onPacketReceived(final String base64Data, final String senderIp) {
                runOnUiThread(new Runnable() {
                    @Override
                    public void run() {
                        try {
                            Bridge capBridge = getBridge();
                            if (capBridge != null && capBridge.getWebView() != null) {
                                capBridge.getWebView().evaluateJavascript(
                                    AndroidUdpBridge.buildOnUdpPacketJsCall(base64Data, senderIp),
                                    null
                                );
                            }
                        } catch (Exception ignored) {
                        }
                    }
                });
            }
        });
        androidUdpBridge.start();

        final Bridge capBridge = getBridge();
        if (capBridge != null) {
            final WebView webView = capBridge.getWebView();
            if (webView != null) {
                webView.addJavascriptInterface(tacticalBridge, "AndroidBridge");
                webView.addJavascriptInterface(androidUdpBridge, "AndroidUDP");
                webView.getSettings().setMediaPlaybackRequiresUserGesture(false);
                webView.setWebChromeClient(new BridgeWebChromeClient(capBridge) {
                    private void forwardPermissionRequestToBridge(PermissionRequest req) {
                        super.onPermissionRequest(req);
                    }

                    @Override
                    public void onPermissionRequest(final PermissionRequest request) {
                        if (request == null) return;
                        runOnUiThread(new Runnable() {
                            @Override
                            public void run() {
                                try {
                                    String[] resources = request.getResources();
                                    List<String> resList = resources != null
                                        ? Arrays.asList(resources)
                                        : new ArrayList<String>();
                                    boolean wantsAudio = resList.contains(PermissionRequest.RESOURCE_AUDIO_CAPTURE);
                                    boolean hasAudio = ContextCompat.checkSelfPermission(
                                        MainActivity.this,
                                        Manifest.permission.RECORD_AUDIO
                                    ) == PackageManager.PERMISSION_GRANTED;

                                    if (wantsAudio) {
                                        if (hasAudio) {
                                            // Grant RESOURCE_AUDIO_CAPTURE automatically when getUserMedia({ audio: true }) is called
                                            request.grant(resources);
                                        } else {
                                            pendingAudioPermissionRequest = request;
                                            ActivityCompat.requestPermissions(
                                                MainActivity.this,
                                                new String[] { Manifest.permission.RECORD_AUDIO },
                                                REQ_WEBVIEW_AUDIO
                                            );
                                        }
                                        return;
                                    }

                                    boolean wantsVideo = resList.contains(PermissionRequest.RESOURCE_VIDEO_CAPTURE);
                                    boolean hasCamera = ContextCompat.checkSelfPermission(
                                        MainActivity.this,
                                        Manifest.permission.CAMERA
                                    ) == PackageManager.PERMISSION_GRANTED;

                                    if (!wantsVideo || hasCamera) {
                                        request.grant(resources);
                                    } else {
                                        requestTacticalPermissions();
                                        forwardPermissionRequestToBridge(request);
                                    }
                                } catch (Exception ignored) {
                                    try {
                                        request.grant(request.getResources());
                                    } catch (Exception ignoredInner) {
                                    }
                                }
                            }
                        });
                    }
                });
            }
        }
    }

    @Override
    public void onStart() {
        super.onStart();
        ensureRecordAudioPermission();
    }

    @Override
    public void onRequestPermissionsResult(int requestCode, String[] permissions, int[] grantResults) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults);
        if (requestCode == REQ_WEBVIEW_AUDIO) {
            final PermissionRequest pending = pendingAudioPermissionRequest;
            pendingAudioPermissionRequest = null;
            if (pending != null) {
                boolean granted = grantResults != null
                    && grantResults.length > 0
                    && grantResults[0] == PackageManager.PERMISSION_GRANTED;
                runOnUiThread(new Runnable() {
                    @Override
                    public void run() {
                        try {
                            if (granted) {
                                pending.grant(pending.getResources());
                            } else {
                                pending.deny();
                            }
                        } catch (Exception ignored) {
                        }
                    }
                });
            }
        } else if (requestCode == 9001 && pendingAudioPermissionRequest != null) {
            boolean hasAudio = ContextCompat.checkSelfPermission(
                this,
                Manifest.permission.RECORD_AUDIO
            ) == PackageManager.PERMISSION_GRANTED;
            if (hasAudio) {
                final PermissionRequest pending = pendingAudioPermissionRequest;
                pendingAudioPermissionRequest = null;
                runOnUiThread(new Runnable() {
                    @Override
                    public void run() {
                        try {
                            pending.grant(pending.getResources());
                        } catch (Exception ignored) {
                        }
                    }
                });
            }
        }
    }

    private void ensureRecordAudioPermission() {
        if (ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO)
            != PackageManager.PERMISSION_GRANTED) {
            ActivityCompat.requestPermissions(
                this,
                new String[] { Manifest.permission.RECORD_AUDIO },
                REQ_WEBVIEW_AUDIO
            );
        }
    }

    @Override
    public void onDestroy() {
        if (androidUdpBridge != null) {
            androidUdpBridge.stop();
        }
        if (tacticalBridge != null) {
            tacticalBridge.releaseWifiDirect();
            tacticalBridge.stopLocalMasterServer();
        }
        super.onDestroy();
    }

    private void requestTacticalPermissions() {
        List<String> basePermissions = new ArrayList<>();
        basePermissions.add(Manifest.permission.RECORD_AUDIO);
        basePermissions.add(Manifest.permission.CAMERA);
        basePermissions.add(Manifest.permission.ACCESS_FINE_LOCATION);
        basePermissions.add(Manifest.permission.ACCESS_COARSE_LOCATION);
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            basePermissions.add(Manifest.permission.POST_NOTIFICATIONS);
            basePermissions.add(Manifest.permission.NEARBY_WIFI_DEVICES);
        }
        List<String> needed = new ArrayList<>();
        for (String perm : basePermissions) {
            if (ContextCompat.checkSelfPermission(this, perm) != PackageManager.PERMISSION_GRANTED) {
                needed.add(perm);
            }
        }
        if (!needed.isEmpty()) {
            ActivityCompat.requestPermissions(this, needed.toArray(new String[0]), 9001);
        }
    }
}
