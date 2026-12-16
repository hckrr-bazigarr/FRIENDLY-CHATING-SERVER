const CACHE_NAME = 'friendly-chat-sw-v1';

self.addEventListener('install', (event) => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(
        keys
          .filter((key) => key !== CACHE_NAME)
          .map((key) => caches.delete(key))
      )
    ).then(() => self.clients.claim())
  );
});

self.addEventListener('push', (event) => {
  let payload = {
    title: '💬 Friendly Chat',
    body: 'New message received',
    sender: '',
    url: '/'
  };

  try {
    if (event.data) {
      const parsed = event.data.json();
      if (parsed && typeof parsed === 'object') {
        payload = Object.assign(payload, parsed);
      }
    }
  } catch (_) {
    try {
      if (event.data) {
        const txt = event.data.text();
        if (txt) payload.body = txt;
      }
    } catch (__) {}
  }

  const rawSender = String(payload.sender || payload.username || '').trim();
  const senderKey = rawSender.toLowerCase();
  const displaySender = rawSender || 'User';
  const bodyText = String(payload.body || 'New message received');

  // Use custom payload.title if explicitly provided; otherwise format with sender
  const notificationTitle =
    payload.title && String(payload.title).trim() && String(payload.title).trim() !== '💬 Friendly Chat'
      ? String(payload.title).trim()
      : rawSender
        ? `Frendly - 1 New message ${displaySender}🗨️`
        : '💬 Friendly Chat';

  const options = {
    body: bodyText,
    icon: '/bg.jpg',
    badge: '/bg.jpg',
    tag: senderKey ? `chat-${senderKey}` : 'friendly-chat-notification',
    renotify: true,
    vibrate: [140, 70, 140],
    data: {
      sender: rawSender,
      url: payload.url || '/'
    }
  };

  event.waitUntil(
    self.registration.showNotification(notificationTitle, options)
  );
});

self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  const notifData = (event.notification && event.notification.data) || {};
  const senderName = notifData.sender || '';
  const targetUrl = notifData.url || '/';

  event.waitUntil(
    self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then((clientList) => {
      for (const client of clientList) {
        if ('focus' in client) {
          if (senderName) {
            client.postMessage({ type: 'OPEN_CHAT_SENDER', sender: senderName });
          }
          return client.focus();
        }
      }
      if (self.clients.openWindow) {
        return self.clients.openWindow(targetUrl);
      }
      return undefined;
    })
  );
});
