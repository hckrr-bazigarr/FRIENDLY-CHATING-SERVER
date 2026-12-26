package com.bazigarr.friendlychat;

import android.Manifest;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.os.Build;
import android.os.Bundle;
import android.webkit.PermissionRequest;
import android.webkit.WebChromeClient;
import android.webkit.WebView;
import androidx.core.app.ActivityCompat;
import androidx.core.content.ContextCompat;
import com.getcapacitor.BridgeActivity;
import java.util.ArrayList;
import java.util.List;

public class MainActivity extends BridgeActivity {
    private static final int CALL_PERMISSIONS_REQUEST_CODE = 1001;
    private PermissionRequest pendingWebPermissionRequest;
    private String pendingOpenChatUser = null;

        @Override
    protected void onCreate(Bundle savedInstanceState) {
        registerPlugin(GallerySaverPlugin.class);
        super.onCreate(savedInstanceState);

        FriendlyMessagingService.ensureNotificationChannel(this);
        ensureCallPermissions();
        forwardOpenChatIntent(getIntent());

        WebView webView = getBridge() != null ? getBridge().getWebView() : null;
        if (webView != null) {
            webView.setWebChromeClient(new WebChromeClient() {
                @Override
                public void onPermissionRequest(final PermissionRequest request) {
                    runOnUiThread(() -> {
                        if (request == null) return;
                        if (hasAllCallPermissions()) {
                            request.grant(request.getResources());
                        } else {
                            pendingWebPermissionRequest = request;
                            ensureCallPermissions();
                        }
                    });
                }
            });
        }
    }

    private boolean hasAllCallPermissions() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.M) {
            return true;
        }
        boolean audioOk = ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO)
                == PackageManager.PERMISSION_GRANTED;
        boolean cameraOk = ContextCompat.checkSelfPermission(this, Manifest.permission.CAMERA)
                == PackageManager.PERMISSION_GRANTED;
        return audioOk && cameraOk;
    }

    private void ensureCallPermissions() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.M) {
            return;
        }
        List<String> needed = new ArrayList<>();
        if (ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO)
                != PackageManager.PERMISSION_GRANTED) {
            needed.add(Manifest.permission.RECORD_AUDIO);
        }
        if (ContextCompat.checkSelfPermission(this, Manifest.permission.CAMERA)
                != PackageManager.PERMISSION_GRANTED) {
            needed.add(Manifest.permission.CAMERA);
        }
        if (!needed.isEmpty()) {
            ActivityCompat.requestPermissions(
                    this,
                    needed.toArray(new String[0]),
                    CALL_PERMISSIONS_REQUEST_CODE
            );
        }
    }

    @Override
    public void onRequestPermissionsResult(int requestCode, String[] permissions, int[] grantResults) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults);
        if (requestCode == CALL_PERMISSIONS_REQUEST_CODE && pendingWebPermissionRequest != null) {
            PermissionRequest req = pendingWebPermissionRequest;
            pendingWebPermissionRequest = null;
            runOnUiThread(() -> {
                if (hasAllCallPermissions()) {
                    req.grant(req.getResources());
                } else {
                    req.deny();
                }
            });
        }
    }

    @Override
    public void onResume() {
        super.onResume();
        if (pendingOpenChatUser != null && !pendingOpenChatUser.isEmpty()) {
            dispatchUserToWebView(pendingOpenChatUser);
        }
    }

    @Override
    protected void onNewIntent(Intent intent) {
        super.onNewIntent(intent);
        setIntent(intent);
        forwardOpenChatIntent(intent);
    }

    private void forwardOpenChatIntent(Intent intent) {
        if (intent == null) return;
        String targetUser = intent.getStringExtra("open_chat_user");
        if (targetUser == null || targetUser.trim().isEmpty()) return;
        pendingOpenChatUser = targetUser.trim();
        FriendlyMessagingService.clearThreadForPartner(this, pendingOpenChatUser);
        dispatchUserToWebView(pendingOpenChatUser);
    }

    private void dispatchUserToWebView(String targetUser) {
        if (targetUser == null || targetUser.trim().isEmpty()) return;
        String safeUser = targetUser.trim()
                .replace("\\", "\\\\")
                .replace("'", "\\'")
                .replace("\n", " ")
                .replace("\r", " ");
        String js = "(function(){ window.__pendingOpenChatUser = '" + safeUser + "'; if (typeof window.openChatFromNative === 'function') { window.openChatFromNative('" + safeUser + "'); } })();";
        try {
            if (getBridge() != null && getBridge().getWebView() != null) {
                WebView wv = getBridge().getWebView();
                wv.post(() -> {
                    wv.evaluateJavascript(js, null);
                    wv.postDelayed(() -> wv.evaluateJavascript(js, null), 600);
                    wv.postDelayed(() -> wv.evaluateJavascript(js, null), 1500);
                    wv.postDelayed(() -> wv.evaluateJavascript(js, null), 2800);
                });
            }
        } catch (Exception ignored) {}
    }
}
