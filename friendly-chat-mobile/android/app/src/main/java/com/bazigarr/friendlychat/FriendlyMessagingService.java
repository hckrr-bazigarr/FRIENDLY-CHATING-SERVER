package com.bazigarr.friendlychat;

import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.os.Build;
import androidx.core.app.NotificationCompat;
import androidx.core.app.Person;
import androidx.core.app.RemoteInput;
import com.google.firebase.messaging.FirebaseMessagingService;
import com.google.firebase.messaging.RemoteMessage;
import java.util.Map;

public class FriendlyMessagingService extends FirebaseMessagingService {
    public static final String CHANNEL_ID = "chat_alerts";

    @Override
    public void onMessageReceived(RemoteMessage remoteMessage) {
        super.onMessageReceived(remoteMessage);
        if (remoteMessage == null) return;

        Map<String, String> data = remoteMessage.getData();
        String sender = data.get("sender") != null ? data.get("sender").trim() : "Friendly Chat";
        String receiver = data.get("receiver") != null ? data.get("receiver").trim() : "";
        String body = data.get("body");

        if ((body == null || body.isEmpty()) && remoteMessage.getNotification() != null) {
            body = remoteMessage.getNotification().getBody();
        }
        if (body == null || body.isEmpty()) {
            body = "New message";
        }

        showInlineReplyNotification(this, sender, receiver, body);
    }

    public static void ensureNotificationChannel(Context context) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            NotificationManager nm = (NotificationManager) context.getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm != null && nm.getNotificationChannel(CHANNEL_ID) == null) {
                NotificationChannel channel = new NotificationChannel(
                        CHANNEL_ID,
                        "Chat Alerts",
                        NotificationManager.IMPORTANCE_HIGH
                );
                channel.setDescription("Incoming chat notifications with quick reply");
                nm.createNotificationChannel(channel);
            }
        }
    }

    public static PendingIntent createOpenChatPendingIntent(Context context, String sender, int requestCode) {
        Intent openAppIntent = new Intent(context, MainActivity.class);
        openAppIntent.setAction("com.bazigarr.friendlychat.OPEN_CHAT_" + (sender != null ? sender.trim().toLowerCase() : "default"));
        openAppIntent.addFlags(
                Intent.FLAG_ACTIVITY_CLEAR_TOP |
                Intent.FLAG_ACTIVITY_SINGLE_TOP |
                Intent.FLAG_ACTIVITY_NEW_TASK
        );
        if (sender != null && !sender.trim().isEmpty()) {
            openAppIntent.putExtra("open_chat_user", sender.trim());
        }
        int openFlags = PendingIntent.FLAG_UPDATE_CURRENT;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
            openFlags |= PendingIntent.FLAG_IMMUTABLE;
        }
        return PendingIntent.getActivity(context, requestCode, openAppIntent, openFlags);
    }

    public static void showInlineReplyNotification(Context context, String sender, String receiver, String body) {
        ensureNotificationChannel(context);

        int notifId = Math.abs((sender + "_" + receiver).hashCode());
        if (notifId == 0) notifId = 1001;

        Person me = new Person.Builder().setName("You").build();
        Person peer = new Person.Builder().setName(sender).build();

        NotificationCompat.MessagingStyle style = new NotificationCompat.MessagingStyle(me)
                .setConversationTitle(sender)
                .addMessage(body, System.currentTimeMillis(), peer);

        RemoteInput remoteInput = new RemoteInput.Builder(ReplyReceiver.KEY_TEXT_REPLY)
                .setLabel("Type a message...")
                .build();

        Intent replyIntent = new Intent(context, ReplyReceiver.class);
        replyIntent.setAction(ReplyReceiver.ACTION_INLINE_REPLY);
        replyIntent.putExtra(ReplyReceiver.EXTRA_SENDER, sender);
        replyIntent.putExtra(ReplyReceiver.EXTRA_RECEIVER, receiver);
        replyIntent.putExtra(ReplyReceiver.EXTRA_NOTIF_ID, notifId);
        replyIntent.putExtra(ReplyReceiver.EXTRA_LAST_MSG, body);

        int flags = PendingIntent.FLAG_UPDATE_CURRENT;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            flags |= PendingIntent.FLAG_MUTABLE;
        }

        PendingIntent replyPendingIntent = PendingIntent.getBroadcast(
                context,
                notifId,
                replyIntent,
                flags
        );

        NotificationCompat.Action replyAction = new NotificationCompat.Action.Builder(
                android.R.drawable.ic_menu_send,
                "Reply",
                replyPendingIntent
        )
                .addRemoteInput(remoteInput)
                .setAllowGeneratedReplies(false)
                .build();

        PendingIntent contentIntent = createOpenChatPendingIntent(context, sender, notifId + 1);

        NotificationCompat.Builder builder = new NotificationCompat.Builder(context, CHANNEL_ID)
                .setSmallIcon(R.mipmap.ic_launcher)
                .setStyle(style)
                .setContentIntent(contentIntent)
                .addAction(replyAction)
                .setAutoCancel(true)
                .setPriority(NotificationCompat.PRIORITY_HIGH);

        NotificationManager nm = (NotificationManager) context.getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm != null) {
            nm.notify(notifId, builder.build());
        }
    }
}
