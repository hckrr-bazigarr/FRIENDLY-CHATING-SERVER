package com.bazigarr.friendlychat;

import android.content.ContentResolver;
import android.content.ContentValues;
import android.net.Uri;
import android.os.Build;
import android.os.Environment;
import android.provider.MediaStore;
import android.util.Base64;

import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;

import java.io.File;
import java.io.OutputStream;

// Saves a chat photo straight into the phone's gallery (Pictures/FriendlyChat).
// No share sheet and no runtime storage permission are needed on Android 10 and newer.
@CapacitorPlugin(name = "GallerySaver")
public class GallerySaverPlugin extends Plugin {

    @PluginMethod
    public void savePhoto(PluginCall call) {
        String data = call.getString("data", "");
        String mime = call.getString("mimeType", "image/jpeg");
        String baseName = call.getString("fileName", "friendly-chat-" + System.currentTimeMillis());

        if (data == null || data.isEmpty()) {
            call.reject("No photo data");
            return;
        }

        String ext = mime.contains("png") ? ".png" : (mime.contains("gif") ? ".gif" : ".jpg");
        String fileName = baseName + ext;

        try {
            byte[] bytes = Base64.decode(data, Base64.DEFAULT);
            ContentResolver resolver = getContext().getContentResolver();

            ContentValues values = new ContentValues();
            values.put(MediaStore.Images.Media.DISPLAY_NAME, fileName);
            values.put(MediaStore.Images.Media.MIME_TYPE, mime);

            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                values.put(MediaStore.Images.Media.RELATIVE_PATH, Environment.DIRECTORY_PICTURES + "/FriendlyChat");
                values.put(MediaStore.Images.Media.IS_PENDING, 1);
            } else {
                File dir = new File(Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_PICTURES), "FriendlyChat");
                if (!dir.exists()) dir.mkdirs();
                values.put(MediaStore.Images.Media.DATA, new File(dir, fileName).getAbsolutePath());
            }

            Uri uri = resolver.insert(MediaStore.Images.Media.EXTERNAL_CONTENT_URI, values);
            if (uri == null) {
                call.reject("Could not create the gallery entry");
                return;
            }

            try (OutputStream out = resolver.openOutputStream(uri)) {
                if (out == null) {
                    call.reject("Could not open the gallery file");
                    return;
                }
                out.write(bytes);
            }

            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                ContentValues done = new ContentValues();
                done.put(MediaStore.Images.Media.IS_PENDING, 0);
                resolver.update(uri, done, null, null);
            }

            JSObject ret = new JSObject();
            ret.put("uri", uri.toString());
            call.resolve(ret);
        } catch (Exception e) {
            call.reject("Save failed: " + e.getMessage());
        }
    }
}
