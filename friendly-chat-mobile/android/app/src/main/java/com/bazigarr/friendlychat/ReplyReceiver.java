package com.bazigarr.friendlychat;

import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.os.Bundle;
import android.os.Handler;
import android.os.Looper;
import android.util.Log;
import android.widget.Toast;
import androidx.core.app.NotificationCompat;
import androidx.core.app.Person;
import androidx.core.app.RemoteInput;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.json.JSONObject;

import android.content.SharedPreferences;
import org.json.JSONArray;
public class ReplyReceiver extends BroadcastReceiver {
    public static final String ACTION_INLINE_REPLY = "com.bazigarr.friendlychat.ACTION_INLINE_REPLY";
    public static final String KEY_TEXT_REPLY = "key_text_reply";
    public static final String EXTRA_SENDER = "extra_sender";
    public static final String EXTRA_RECEIVER = "extra_receiver";
    public static final String EXTRA_NOTIF_ID = "extra_notif_id";
    public static final String EXTRA_LAST_MSG = "extra_last_msg";

    private static final String REPLY_ENDPOINT = "https://friendly-chating-server.onrender.com/api/push/reply";
    private static final ExecutorService ioPool = Executors.newSingleThreadExecutor();

    @Override
    public void onReceive(Context context, Intent intent) {
        if (intent == null || !ACTION_INLINE_REPLY.equals(intent.getAction())) {
            return;
        }

        Bundle results = RemoteInput.getResultsFromIntent(intent);
        if (results == null) return;

        CharSequence replyCharSeq = results.getCharSequence(KEY_TEXT_REPLY);
        if (replyCharSeq == null) return;

        String replyText = replyCharSeq.toString().trim();
        if (replyText.isEmpty()) return;

        final Context appContext = context.getApplicationContext();
        final String originalSender = intent.getStringExtra(EXTRA_SENDER) != null ? intent.getStringExtra(EXTRA_SENDER).trim() : "";
        final String currentUser = intent.getStringExtra(EXTRA_RECEIVER) != null ? intent.getStringExtra(EXTRA_RECEIVER).trim() : "";
        final int notifId = intent.getIntExtra(EXTRA_NOTIF_ID, 1001);
        final String lastIncomingMsg = intent.getStringExtra(EXTRA_LAST_MSG);

        updateNotificationWithReply(appContext, notifId, originalSender, currentUser, lastIncomingMsg, replyText);

        ioPool.execute(() -> {
            try {
                URL url = new URL(REPLY_ENDPOINT);
                HttpURLConnection conn = (HttpURLConnection) url.openConnection();
                conn.setRequestMethod("POST");
                conn.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
                conn.setConnectTimeout(10000);
                conn.setReadTimeout(10000);
                conn.setDoOutput(true);

                JSONObject body = new JSONObject();
                body.put("from", currentUser);
                body.put("to", originalSender);
                body.put("text", replyText);

                byte[] raw = body.toString().getBytes(StandardCharsets.UTF_8);
                try (OutputStream os = conn.getOutputStream()) {
                    os.write(raw);
                    os.flush();
                }
                int code = conn.getResponseCode();
                Log.d("ReplyReceiver", "Reply API " + code + " (" + currentUser + "->" + originalSender + ")");
                conn.disconnect();
            } catch (Exception e) {
                Log.e("ReplyReceiver", "Failed to send push reply", e);
                final String errMsg = "Reply err: " + e.getMessage();
                new Handler(Looper.getMainLooper()).post(() ->
                    Toast.makeText(appContext, errMsg, Toast.LENGTH_SHORT).show()
                );
            }
        });
    }

    private void updateNotificationWithReply(
            Context context,
            int notifId,
            String senderName,
            String receiverName,
            String lastIncomingMsg,
            String replyText
    ) {
        FriendlyMessagingService.ensureNotificationChannel(context);

        Person me = new Person.Builder().setName("You").build();
        String displaySender = (senderName != null && !senderName.isEmpty()) ? senderName : "Friendly Chat";
        Person peer = new Person.Builder().setName(displaySender).build();

        long now = System.currentTimeMillis();
        try {
            SharedPreferences prefs = context.getSharedPreferences("friendly_notif_history", Context.MODE_PRIVATE);
            if (lastIncomingMsg != null && !lastIncomingMsg.isEmpty() && !prefs.contains("thread_" + notifId)) {
                FriendlyMessagingService.appendMessageHistory(context, notifId, displaySender, lastIncomingMsg, now - 1000);
            }
        } catch (Exception ignored) {}
        FriendlyMessagingService.appendMessageHistory(context, notifId, "You", replyText, now);

        NotificationCompat.MessagingStyle style = new NotificationCompat.MessagingStyle(me)
                .setConversationTitle(displaySender);

        boolean addedAny = false;
        try {
            SharedPreferences prefs = context.getSharedPreferences("friendly_notif_history", Context.MODE_PRIVATE);
            JSONArray arr = new JSONArray(prefs.getString("thread_" + notifId, "[]"));
            for (int i = 0; i < arr.length(); i++) {
                JSONObject obj = arr.optJSONObject(i);
                if (obj == null) continue;
                String mAuthor = obj.optString("author", "");
                String mText = obj.optString("text", "");
                long mTs = obj.optLong("ts", now);
                if (mText.isEmpty()) continue;
                Person msgPerson = "You".equals(mAuthor) ? null : new Person.Builder().setName(mAuthor.isEmpty() ? displaySender : mAuthor).build();
                style.addMessage(mText, mTs, msgPerson);
                addedAny = true;
            }
        } catch (Exception ignored) {}
        if (!addedAny) {
            if (lastIncomingMsg != null && !lastIncomingMsg.isEmpty()) {
                style.addMessage(lastIncomingMsg, now - 1000, peer);
            }
            style.addMessage(replyText, now, (Person) null);
        }

        // Keep contentIntent so tapping the notification ALWAYS auto-opens sender's chat room
        PendingIntent contentIntent = FriendlyMessagingService.createOpenChatPendingIntent(
                context,
                displaySender,
                notifId + 1
        );

        NotificationCompat.Builder builder = new NotificationCompat.Builder(context, FriendlyMessagingService.CHANNEL_ID)
                .setSmallIcon(R.mipmap.ic_launcher)
                .setStyle(style)
                .setContentIntent(contentIntent)
                .setAutoCancel(true)
                .setPriority(NotificationCompat.PRIORITY_HIGH);

        NotificationManager nm = (NotificationManager) context.getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm != null) {
            nm.notify(notifId, builder.build());
        }
    }
}
