const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mongoose = require('mongoose');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 15 * 1024 * 1024,
  cors: { origin: '*', methods: ['GET', 'POST'] }
});

const PORT = process.env.PORT || 3000;
const MONGO_URI = process.env.MONGO_URI || process.env.MONGODB_URI || '';

// Admin login comes ONLY from environment variables. No password is stored in the code.
const DEFAULT_ADMIN_USER = process.env.AUTH_USERNAME || '';
const DEFAULT_ADMIN_PASS = process.env.AUTH_PASSWORD || '';
const ADMIN_TOKEN_SECRET = process.env.ADMIN_TOKEN_SECRET || crypto.randomBytes(24).toString('hex');

// GitHub configuration for pushing .mp3 recordings into recording/ folder
const GITHUB_TOKEN = (process.env.GITHUB_TOKEN || process.env.GH_TOKEN || '').trim();
const GITHUB_REPO = (process.env.GITHUB_REPO || process.env.GH_REPO || '').trim();
const GITHUB_BRANCH = (process.env.GITHUB_BRANCH || process.env.GH_BRANCH || 'main').trim();
const GITHUB_RECORDINGS_DIR = 'recording';

const LOCAL_RECORDINGS_DIR = path.join(__dirname, 'recording');

// ==================== FIREBASE ADMIN SDK (NATIVE FCM PUSH) ====================
let firebaseAdmin = null;
try {
  firebaseAdmin = require('firebase-admin');
} catch (err) {
  console.warn('firebase-admin package not installed; native FCM push unavailable:', err.message);
  firebaseAdmin = null;
}

let firebaseAdminInitialized = false;
let firebaseAdminInitAttempted = false;
let firebaseLastInitError = '';

function extractFirebaseServiceAccountFromEnv() {
  const candidateKeys = [
    'FIREBASE_SERVICE_ACCOUNT_JSON',
    'FIREBASE_CREDENTIALS_JSON',
    'GOOGLE_APPLICATION_CREDENTIALS_JSON',
    'FIREBASE_SERVICE_ACCOUNT',
    'FIREBASE_KEY_JSON'
  ];

  for (const key of candidateKeys) {
    const raw = process.env[key];
    if (raw && String(raw).trim()) {
      const parsed = JSON.parse(String(raw).trim());
      if (parsed && typeof parsed.private_key === 'string') {
        parsed.private_key = parsed.private_key.replace(/\\n/g, '\n');
      }
      return parsed;
    }
  }

  for (const [envName, envVal] of Object.entries(process.env)) {
    if (!envVal || typeof envVal !== 'string') continue;
    const trimmed = envVal.trim();
    if (!trimmed.startsWith('{') || !trimmed.endsWith('}')) continue;
    try {
      const obj = JSON.parse(trimmed);
      if (obj && obj.private_key && obj.client_email && obj.project_id) {
        obj.private_key = String(obj.private_key).replace(/\\n/g, '\n');
        console.log(`Detected Firebase service account JSON in env var: ${envName}`);
        return obj;
      }
    } catch (_) {}
  }

  if (
    process.env.FIREBASE_PROJECT_ID &&
    process.env.FIREBASE_CLIENT_EMAIL &&
    process.env.FIREBASE_PRIVATE_KEY
  ) {
    return {
      projectId: String(process.env.FIREBASE_PROJECT_ID).trim(),
      clientEmail: String(process.env.FIREBASE_CLIENT_EMAIL).trim(),
      privateKey: String(process.env.FIREBASE_PRIVATE_KEY).replace(/\\n/g, '\n')
    };
  }

  return null;
}

function getFirebaseMessagingInstance() {
  if (!firebaseAdmin) return null;
  if (firebaseAdminInitialized && firebaseAdmin.apps.length > 0) {
    return firebaseAdmin.messaging();
  }
  if (firebaseAdminInitAttempted && firebaseAdmin.apps.length === 0) {
    return null;
  }

  firebaseAdminInitAttempted = true;
  try {
    const serviceAccount = extractFirebaseServiceAccountFromEnv();
    if (!serviceAccount) {
      firebaseLastInitError = 'Firebase service account env var not found';
      console.warn(firebaseLastInitError);
      return null;
    }
    if (!firebaseAdmin.apps.length) {
      firebaseAdmin.initializeApp({
        credential: firebaseAdmin.credential.cert(serviceAccount)
      });
    }
    firebaseAdminInitialized = true;
    firebaseLastInitError = '';
    console.log('Firebase Admin SDK initialized successfully for native FCM push');
    return firebaseAdmin.messaging();
  } catch (err) {
    firebaseLastInitError = err.message;
    console.error('Firebase Admin SDK init failed:', err.message);
    return null;
  }
}

// ==================== REAL-TIME WEB PUSH NOTIFICATION ENGINE ====================
let webpush = null;
try {
  webpush = require('web-push');
} catch (_) {
  webpush = null;
}

const pushSubscriptionsByUser = new Map();
const memNativeFcmTokens = new Map();

let vapidKeysConfig = {
  publicKey: (process.env.VAPID_PUBLIC_KEY || '').trim(),
  privateKey: (process.env.VAPID_PRIVATE_KEY || '').trim()
};

function generateFallbackVapidKeys() {
  try {
    if (webpush && typeof webpush.generateVAPIDKeys === 'function') {
      return webpush.generateVAPIDKeys();
    }
    const ecdh = crypto.createECDH('prime256v1');
    ecdh.generateKeys();
    const pubB64 = ecdh.getPublicKey(null, 'uncompressed').toString('base64url');
    const privB64 = ecdh.getPrivateKey(null, 'uncompressed').toString('base64url');
    return { publicKey: pubB64, privateKey: privB64 };
  } catch (_) {
    return { publicKey: '', privateKey: '' };
  }
}

if (!vapidKeysConfig.publicKey || !vapidKeysConfig.privateKey) {
  const generated = generateFallbackVapidKeys();
  if (!vapidKeysConfig.publicKey) vapidKeysConfig.publicKey = generated.publicKey;
  if (!vapidKeysConfig.privateKey) vapidKeysConfig.privateKey = generated.privateKey;
}

if (webpush && vapidKeysConfig.publicKey && vapidKeysConfig.privateKey) {
  try {
    webpush.setVapidDetails(
      process.env.VAPID_SUBJECT || 'mailto:admin@friendlychat.local',
      vapidKeysConfig.publicKey,
      vapidKeysConfig.privateKey
    );
  } catch (err) {
    console.error('VAPID configuration error:', err.message);
  }
}

function savePushSubscription(username, subscription) {
  const uKey = normalizeUserKey(username);
  if (!uKey || !subscription || !subscription.endpoint) return false;
  if (!pushSubscriptionsByUser.has(uKey)) {
    pushSubscriptionsByUser.set(uKey, new Map());
  }
  pushSubscriptionsByUser.get(uKey).set(subscription.endpoint, subscription);
  return true;
}

async function sendWebPushToUser(targetUsername, payloadObj) {
  const tKey = normalizeUserKey(targetUsername);
  if (!tKey) return;
  const userSubs = pushSubscriptionsByUser.get(tKey);
  if (!userSubs || userSubs.size === 0) return;

  const payloadStr = JSON.stringify(payloadObj);
  for (const [endpoint, subObj] of Array.from(userSubs.entries())) {
    try {
      if (webpush) {
        await webpush.sendNotification(subObj, payloadStr, { TTL: 60 });
      }
    } catch (err) {
      if (err && (err.statusCode === 404 || err.statusCode === 410)) {
        userSubs.delete(endpoint);
      }
    }
  }
}

async function fetchCompat(url, options) {
  if (typeof globalThis.fetch === 'function') {
    return globalThis.fetch(url, options);
  }
  throw new Error('Global fetch is unavailable in this Node runtime; use Node 18+');
}

app.get('/api/push/public-key', (req, res) => {
  return res.json({
    ok: true,
    publicKey: vapidKeysConfig.publicKey || ''
  });
});

app.get('/api/push/status', (req, res) => {
  const messaging = getFirebaseMessagingInstance();
  return res.json({
    ok: true,
    firebaseAdminPackage: Boolean(firebaseAdmin),
    firebaseInitialized: Boolean(messaging),
    firebaseError: firebaseLastInitError || '',
    cachedTokensCount: memNativeFcmTokens.size
  });
});

app.post('/api/push/subscribe', (req, res) => {
  try {
    const username = ((req.body && req.body.username) || '').trim();
    const subscription = req.body && req.body.subscription;
    if (!username || !subscription || !subscription.endpoint) {
      return res.status(400).json({ ok: false, error: 'username and valid subscription required' });
    }
    savePushSubscription(username, subscription);
    return res.json({ ok: true, subscribed: true });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

if (!fs.existsSync(LOCAL_RECORDINGS_DIR)) {
  fs.mkdirSync(LOCAL_RECORDINGS_DIR, { recursive: true });
}

const INITIAL_MSG_LIMIT = 35;
const OLDER_MSG_LIMIT = 40;

app.use(express.json({ limit: '35mb' }));
app.get('/sw.js', (req, res) => {
  res.setHeader('Content-Type', 'application/javascript; charset=utf-8');
  res.setHeader('Service-Worker-Allowed', '/');
  res.setHeader('Cache-Control', 'no-cache');
  res.sendFile(path.join(__dirname, 'sw.js'));
});

app.use(express.static(__dirname));

function escapeRegex(str) {
  return String(str).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function makeRoomId(userA, userB) {
  return [String(userA || '').trim().toLowerCase(), String(userB || '').trim().toLowerCase()]
    .filter(Boolean)
    .sort()
    .join('__');
}

function sanitizePublicUser(u) {
  return {
    username: u.username,
    displayName: u.displayName || '',
    isDeveloper: String(u.googleEmail || '').toLowerCase() === DEVELOPER_EMAIL,
    dp: u.dp || '',
    gender: u.gender || '',
    bio: u.bio || '',
    socialLink: u.socialLink || '',
    hiddenFromChatList: Boolean(u.hiddenFromChatList),
    blockedUsers: Array.isArray(u.blockedUsers)
      ? u.blockedUsers.map(x => String(x).trim().toLowerCase()).filter(Boolean)
      : [],
    online: Boolean(u.online),
    lastSeen: u.lastSeen || u.updatedAt || new Date()
  };
}

let useMongo = false;
let NameReservation = null;
const memNameOwners = new Map(); // nameKey -> device token that owns the name

function normalizeUserKey(name) {
  return String(name || '').trim().toLowerCase();
}

function sanitizeFileToken(val, fallback = 'user') {
  const cleaned = String(val || '')
    .trim()
    .replace(/[^a-zA-Z0-9_-]+/g, '_')
    .replace(/^_+|_+$/g, '');
  return cleaned || fallback;
}

function formatDateTimeForFilename(dateObj = new Date()) {
  const ist = new Date(dateObj.toLocaleString('en-US', { timeZone: 'Asia/Kolkata' }));
  const pad = (n) => String(n).padStart(2, '0');
  const yyyy = ist.getFullYear();
  const mm = pad(ist.getMonth() + 1);
  const dd = pad(ist.getDate());
  const hh = pad(ist.getHours());
  const min = pad(ist.getMinutes());
  const ss = pad(ist.getSeconds());
  return `${yyyy}-${mm}-${dd}_${hh}-${min}-${ss}`;
}

async function pushMp3ToGitHubRecordingFolder(fileName, mp3Buffer) {
  const safeName = path.basename(fileName);
  const repoPath = `${GITHUB_RECORDINGS_DIR}/${safeName}`;

  if (!GITHUB_TOKEN || !GITHUB_REPO) {
    return {
      pushed: false,
      reason: 'GITHUB_TOKEN or GITHUB_REPO env variable not configured; saved locally in recording/'
    };
  }

  const [owner, repo] = GITHUB_REPO.split('/').map(s => s.trim());
  if (!owner || !repo) {
    return {
      pushed: false,
      reason: 'GITHUB_REPO must be in "owner/repo" format'
    };
  }

  const apiUrl = `https://api.github.com/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/contents/${encodeURIComponent(GITHUB_RECORDINGS_DIR)}/${encodeURIComponent(safeName)}`;
  const headers = {
    'Authorization': `Bearer ${GITHUB_TOKEN}`,
    'Accept': 'application/vnd.github+json',
    'Content-Type': 'application/json',
    'User-Agent': 'FriendlyChatServer-Recorder'
  };

  let existingSha = '';
  try {
    const checkResp = await fetchCompat(`${apiUrl}?ref=${encodeURIComponent(GITHUB_BRANCH)}`, { headers });
    if (checkResp.ok) {
      const existingData = await checkResp.json();
      if (existingData && existingData.sha) {
        existingSha = existingData.sha;
      }
    }
  } catch (_) {}

  const bodyPayload = {
    message: `Add call recording ${safeName}`,
    content: mp3Buffer.toString('base64'),
    branch: GITHUB_BRANCH
  };
  if (existingSha) {
    bodyPayload.sha = existingSha;
  }

  const putResp = await fetchCompat(apiUrl, {
    method: 'PUT',
    headers,
    body: JSON.stringify(bodyPayload)
  });

  if (!putResp.ok) {
    const errText = await putResp.text();
    throw new Error(`GitHub upload failed (${putResp.status}): ${errText}`);
  }

  const ghJson = await putResp.json();
  return {
    pushed: true,
    repoPath,
    htmlUrl: (ghJson && ghJson.content && ghJson.content.html_url) || '',
    downloadUrl: (ghJson && ghJson.content && ghJson.content.download_url) || ''
  };
}

async function fetchRecordingsFromGitHub() {
  if (!GITHUB_TOKEN || !GITHUB_REPO) return null;
  const [owner, repo] = GITHUB_REPO.split('/').map(s => s.trim());
  if (!owner || !repo) return null;

  const url = `https://api.github.com/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/contents/${encodeURIComponent(GITHUB_RECORDINGS_DIR)}?ref=${encodeURIComponent(GITHUB_BRANCH)}`;
  const resp = await fetchCompat(url, {
    headers: {
      'Authorization': `Bearer ${GITHUB_TOKEN}`,
      'Accept': 'application/vnd.github+json',
      'User-Agent': 'FriendlyChatServer-Recorder'
    }
  });

  if (resp.status === 404) {
    return [];
  }
  if (!resp.ok) {
    throw new Error(`GitHub list error (${resp.status})`);
  }

  const items = await resp.json();
  if (!Array.isArray(items)) return [];

  return items
    .filter(item => item && item.type === 'file' && item.name.toLowerCase().endsWith('.mp3'))
    .map(item => ({
      filename: item.name,
      size: item.size || 0,
      source: 'github',
      githubUrl: item.html_url || '',
      downloadUrl: item.download_url || '',
      streamPath: `/api/admin/recordings/file/${encodeURIComponent(item.name)}`
    }))
    .sort((a, b) => b.filename.localeCompare(a.filename));
}

async function listLocalRecordingsAsync() {
  try {
    await fs.promises.access(LOCAL_RECORDINGS_DIR);
  } catch (_) {
    return [];
  }
  const entries = await fs.promises.readdir(LOCAL_RECORDINGS_DIR, { withFileTypes: true });
  const mp3Entries = entries.filter(e => e.isFile() && e.name.toLowerCase().endsWith('.mp3'));
  const results = await Promise.all(mp3Entries.map(async (e) => {
    const fullPath = path.join(LOCAL_RECORDINGS_DIR, e.name);
    let stat = null;
    try { stat = await fs.promises.stat(fullPath); } catch (_) {}
    return {
      filename: e.name,
      size: stat ? stat.size : 0,
      createdAt: stat ? stat.mtime : null,
      source: 'local',
      githubUrl: '',
      downloadUrl: '',
      streamPath: `/api/admin/recordings/file/${encodeURIComponent(e.name)}`
    };
  }));
  return results.sort((a, b) => b.filename.localeCompare(a.filename));
}

async function getUserBlockedArrayUncached(username) {
  const key = normalizeUserKey(username);
  if (!key) return [];
  if (useMongo && User) {
    try {
      const doc = await User.findOne({ username: new RegExp(`^${escapeRegex(key)}$`, 'i') }).lean();
      if (doc && Array.isArray(doc.blockedUsers)) {
        return [...new Set(doc.blockedUsers.map(normalizeUserKey).filter(Boolean))];
      }
    } catch (_) {}
  }
  for (const [k, u] of memUsers.entries()) {
    if (k.toLowerCase() === key || normalizeUserKey(u.username) === key) {
      return [...new Set((u.blockedUsers || []).map(normalizeUserKey).filter(Boolean))];
    }
  }
  return [];
}

const blockCache = new Map(); // lowerUser -> Set(lowerBlockedTargets)

async function getUserBlockedArray(username) {
  const key = normalizeUserKey(username);
  if (!key) return [];
  if (blockCache.has(key)) return Array.from(blockCache.get(key));
  const list = await getUserBlockedArrayUncached(key);
  blockCache.set(key, new Set(list));
  return list;
}

async function getBlockedByList(targetUsername) {
  const targetLower = normalizeUserKey(targetUsername);
  if (!targetLower) return [];
  const allRaw = await getAllUsers({ includeHidden: true });
  const blockedByList = [];
  for (const candidateUser of allRaw) {
    const cKey = normalizeUserKey(candidateUser.username);
    if (!cKey || cKey === targetLower) continue;
    const cBlocked = await getUserBlockedArray(cKey);
    if (cBlocked.includes(targetLower)) blockedByList.push(cKey);
  }
  return blockedByList;
}

async function emitBlockSyncToUser(username) {
  const key = normalizeUserKey(username);
  if (!key) return;
  const blockedUsers = await getUserBlockedArray(key);
  const blockedByUsers = await getBlockedByList(key);
  for (const sid of getSocketsForUser(key)) {
    io.to(sid).emit('block_state_sync', { blockedUsers, blockedByUsers });
  }
}

async function setBlockedStateBetweenUsers(blockerName, targetName, shouldBlock) {
  const blockerKey = normalizeUserKey(blockerName);
  const targetKey = normalizeUserKey(targetName);
  if (!blockerKey || !targetKey || blockerKey === targetKey) {
    return { ok: false, error: 'Invalid blocker or target' };
  }

  const currentList = await getUserBlockedArray(blockerKey);
  const set = new Set(currentList);
  if (shouldBlock) set.add(targetKey);
  else set.delete(targetKey);
  const nextList = [...set];
  blockCache.set(blockerKey, new Set(nextList));

  for (const [k, u] of memUsers.entries()) {
    if (k.toLowerCase() === blockerKey || normalizeUserKey(u.username) === blockerKey) {
      u.blockedUsers = nextList;
      memUsers.set(k, u);
    }
  }

  if (useMongo && User) {
    try {
      const op = shouldBlock
        ? { $addToSet: { blockedUsers: targetKey } }
        : { $pull: { blockedUsers: targetKey } };
      await User.updateMany(
        { username: new RegExp(`^${escapeRegex(blockerKey)}$`, 'i') },
        op
      );
    } catch (_) {}
  }

  const payload = {
    blocker: blockerKey,
    target: targetKey,
    blocked: Boolean(shouldBlock)
  };

  for (const [uname, sockSet] of userSockets.entries()) {
    const uKey = normalizeUserKey(uname);
    if (uKey === blockerKey || uKey === targetKey) {
      for (const sid of sockSet) {
        io.to(sid).emit('user_block_updated', payload);
      }
    }
  }

  await emitBlockSyncToUser(blockerKey);
  await emitBlockSyncToUser(targetKey);
  await emitPersonalizedUsersLists();
  return { ok: true, blockedUsers: nextList };
}

async function isEitherBlocked(userA, userB) {
  const aKey = normalizeUserKey(userA);
  const bKey = normalizeUserKey(userB);
  if (!aKey || !bKey) return false;
  const aBlocked = await getUserBlockedArray(aKey);
  if (aBlocked.includes(bKey)) return true;
  const bBlocked = await getUserBlockedArray(bKey);
  if (bBlocked.includes(aKey)) return true;
  return false;
}

const memUsers = new Map();
const memMessages = [];
const memPermanentlyDeletedUsers = new Set();
const memHiddenUsers = new Set();
const socketToUser = new Map();
const userSockets = new Map();

let User = null;
let Message = null;
let DeletedAccount = null;
let FcmDeviceToken = null;

function createTokenForUser(username) {
  const exp = Date.now() + 24 * 60 * 60 * 1000;
  const payload = Buffer.from(JSON.stringify({ u: username, exp })).toString('base64url');
  const sig = crypto.createHmac('sha256', ADMIN_TOKEN_SECRET).update(payload).digest('base64url');
  return `${payload}.${sig}`;
}

function verifyAdminToken(token) {
  if (!token || typeof token !== 'string') return null;
  const parts = token.split('.');
  if (parts.length !== 2) return null;
  const [payload, sig] = parts;
  const expectedSig = crypto.createHmac('sha256', ADMIN_TOKEN_SECRET).update(payload).digest('base64url');
  if (sig.length !== expectedSig.length) return null;
  if (!crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expectedSig))) return null;
  try {
    const data = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    if (!data || !data.u || !data.exp || Date.now() > data.exp) return null;
    return data.u;
  } catch (_) {
    return null;
  }
}

function requireAdminAuth(req, res, next) {
  const authHeader = req.headers.authorization || '';
  const bearerToken = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';
  const queryToken = typeof req.query.token === 'string' ? req.query.token.trim() : '';
  const headerToken = typeof req.headers['x-admin-token'] === 'string' ? req.headers['x-admin-token'].trim() : '';
  const token = bearerToken || headerToken || queryToken;

  const user = verifyAdminToken(token);
  if (!user) {
    return res.status(401).json({ ok: false, error: 'Unauthorized' });
  }
  req.adminUser = user;
  next();
}

function addUserSocket(username, socketId) {
  const key = username.toLowerCase();
  socketToUser.set(socketId, username);
  if (!userSockets.has(key)) {
    userSockets.set(key, new Set());
  }
  userSockets.get(key).add(socketId);
}

function removeUserSocket(socketId) {
  const username = socketToUser.get(socketId);
  socketToUser.delete(socketId);
  if (!username) return null;
  const key = username.toLowerCase();
  const set = userSockets.get(key);
  if (set) {
    set.delete(socketId);
    if (set.size === 0) {
      userSockets.delete(key);
    }
  }
  return username;
}

function getSocketsForUser(username) {
  if (!username) return [];
  const key = String(username).trim().toLowerCase();
  const set = userSockets.get(key);
  return set ? Array.from(set) : [];
}

function emitToUsers(usernames, event, payload) {
  const sids = new Set();
  for (const u of usernames) {
    for (const sid of getSocketsForUser(u)) sids.add(sid);
  }
  for (const sid of sids) io.to(sid).emit(event, payload);
}

function isSocketRegisteredForUser(socket, username) {
  const key = normalizeUserKey(username);
  if (!key || !socket) return false;
  const bound = normalizeUserKey(socketToUser.get(socket.id) || '');
  return bound === key;
}

async function isUserPermanentlyDeleted(username) {
  const clean = (username || '').trim();
  if (!clean) return false;
  const lower = clean.toLowerCase();
  if (memPermanentlyDeletedUsers.has(lower)) return true;
  if (useMongo && DeletedAccount) {
    const doc = await DeletedAccount.findOne({ usernameLower: lower }).lean();
    if (doc) {
      memPermanentlyDeletedUsers.add(lower);
      return true;
    }
  }
  return false;
}

async function markUserPermanentlyDeleted(username) {
  const clean = (username || '').trim();
  if (!clean) return;
  const lower = clean.toLowerCase();
  memPermanentlyDeletedUsers.add(lower);
  memHiddenUsers.delete(lower);
  if (useMongo && DeletedAccount) {
    await DeletedAccount.updateOne(
      { usernameLower: lower },
      { $set: { username: clean, usernameLower: lower, deletedAt: new Date() } },
      { upsert: true }
    );
  }
}

async function getAllUsers({ includeHidden = true } = {}) {
  if (useMongo && User) {
    const docs = await User.find({}).sort({ online: -1, lastSeen: -1, username: 1 }).lean();
    const filtered = docs.filter(d => !memPermanentlyDeletedUsers.has((d.username || '').toLowerCase()));
    const mapped = filtered.map(d => ({
      ...d,
      hiddenFromChatList: Boolean(d.hiddenFromChatList) || memHiddenUsers.has((d.username || '').toLowerCase())
    }));
    if (includeHidden) return mapped;
    return mapped.filter(u => !u.hiddenFromChatList);
  }
  const list = Array.from(memUsers.values())
    .filter(u => !memPermanentlyDeletedUsers.has((u.username || '').toLowerCase()))
    .map(u => ({
      ...u,
      hiddenFromChatList: Boolean(u.hiddenFromChatList) || memHiddenUsers.has((u.username || '').toLowerCase())
    }));
  list.sort((a, b) => {
    if (Boolean(a.online) !== Boolean(b.online)) return a.online ? -1 : 1;
    const tA = new Date(a.lastSeen || 0).getTime();
    const tB = new Date(b.lastSeen || 0).getTime();
    if (tB !== tA) return tB - tA;
    return String(a.username).localeCompare(String(b.username));
  });
  if (includeHidden) return list;
  return list.filter(u => !u.hiddenFromChatList);
}

async function getUnreadCountForPair(senderName, receiverName) {
  const sLower = normalizeUserKey(senderName);
  const rLower = normalizeUserKey(receiverName);
  if (!sLower || !rLower) return 0;

  if (useMongo && Message) {
    try {
      const count = await Message.countDocuments({
        sender: new RegExp(`^${escapeRegex(senderName)}$`, 'i'),
        receiver: new RegExp(`^${escapeRegex(receiverName)}$`, 'i'),
        deletedForEveryone: { $ne: true },
        readBy: { $nin: [rLower, receiverName] }
      });
      return Number(count || 0);
    } catch (_) {}
  }

  return memMessages.filter(m => {
    if (!m || m.deletedForEveryone) return false;
    const mSender = normalizeUserKey(m.sender);
    const mReceiver = normalizeUserKey(m.receiver);
    if (mSender !== sLower || mReceiver !== rLower) return false;
    const readArr = Array.isArray(m.readBy) ? m.readBy.map(normalizeUserKey) : [];
    return !readArr.includes(rLower);
  }).length;
}

async function getUnreadCountsForViewer(viewerUsername) {
  const counts = new Map();
  const vKey = normalizeUserKey(viewerUsername);
  if (!vKey) return counts;

  if (useMongo && Message) {
    try {
      const rows = await Message.aggregate([
        {
          $match: {
            receiver: new RegExp(`^${escapeRegex(vKey)}$`, 'i'),
            deletedForEveryone: { $ne: true },
            readBy: { $ne: vKey }
          }
        },
        { $group: { _id: { $toLower: '$sender' }, c: { $sum: 1 } } }
      ]);
      for (const r of rows) counts.set(normalizeUserKey(r._id), Number(r.c || 0));
      return counts;
    } catch (_) {}
  }

  for (const m of memMessages) {
    if (!m || m.deletedForEveryone) continue;
    if (normalizeUserKey(m.receiver) !== vKey) continue;
    const readArr = Array.isArray(m.readBy) ? m.readBy.map(normalizeUserKey) : [];
    if (readArr.includes(vKey)) continue;
    const s = normalizeUserKey(m.sender);
    counts.set(s, (counts.get(s) || 0) + 1);
  }
  return counts;
}

async function buildUsersListForViewer(viewerUsername, precomputedAllUsers) {
  const allUsers = precomputedAllUsers || await getAllUsers({ includeHidden: true });
  const vKey = normalizeUserKey(viewerUsername);
  const viewerBlockedSet = new Set(vKey ? await getUserBlockedArray(vKey) : []);
  const unreadMap = vKey ? await getUnreadCountsForViewer(viewerUsername) : new Map();

  const results = [];
  for (const u of allUsers) {
    const base = sanitizePublicUser(u);
    const uKey = normalizeUserKey(base.username);
    if (vKey && uKey === vKey) continue; // never show my own account in my list
    const uBlockedArr = Array.isArray(base.blockedUsers) ? base.blockedUsers.map(normalizeUserKey) : [];
    const blockedByMe = vKey ? viewerBlockedSet.has(uKey) : false;
    const blockedByThem = vKey ? uBlockedArr.includes(vKey) : false;
    const unreadCount = (vKey && uKey && uKey !== vKey && !blockedByMe && !blockedByThem)
      ? (unreadMap.get(uKey) || 0)
      : 0;

    if (blockedByThem) {
      results.push({
        ...base,
        dp: '',
        bio: '',
        socialLink: '',
        online: false,
        lastSeen: '',
        blockedByMe,
        blockedByThem: true,
        unreadCount: 0
      });
    } else {
      results.push({
        ...base,
        blockedByMe,
        blockedByThem: false,
        unreadCount
      });
    }
  }
  return results;
}

// Builds the list once per unique viewer (not once per socket) and sends it.
async function emitPersonalizedUsersListsNow() {
  const allUsers = await getAllUsers({ includeHidden: true });
  const viewers = new Map();
  for (const [sockId, uname] of socketToUser.entries()) {
    if (!uname) continue;
    const k = normalizeUserKey(uname);
    if (!viewers.has(k)) viewers.set(k, { name: uname, sids: [] });
    viewers.get(k).sids.push(sockId);
  }
  for (const v of viewers.values()) {
    const list = await buildUsersListForViewer(v.name, allUsers);
    for (const sid of v.sids) io.to(sid).emit('users_list', list);
  }
}

// Debounced: many events in a burst cause one rebuild instead of one per event.
let usersBroadcastTimer = null;
let usersBroadcastRunning = false;
let usersBroadcastQueued = false;

function emitPersonalizedUsersLists() {
  if (usersBroadcastTimer) return;
  usersBroadcastTimer = setTimeout(runUsersBroadcast, 150);
}

async function runUsersBroadcast() {
  usersBroadcastTimer = null;
  if (usersBroadcastRunning) {
    usersBroadcastQueued = true;
    return;
  }
  usersBroadcastRunning = true;
  try {
    await emitPersonalizedUsersListsNow();
  } catch (err) {
    console.error('Users broadcast error:', err.message);
  } finally {
    usersBroadcastRunning = false;
    if (usersBroadcastQueued) {
      usersBroadcastQueued = false;
      emitPersonalizedUsersLists();
    }
  }
}

async function broadcastUsersList() {
  emitPersonalizedUsersLists();
}

const normName = (s) => String(s || '').trim().toLowerCase();

// who owns a name (reservation survives renames, so an old name cannot be taken by someone else)
async function getReservedOwner(nameKey) {
  if (useMongo && NameReservation) {
    const r = await NameReservation.findOne({ nameKey }).lean();
    if (r) return r.deviceToken || '';
  }
  return memNameOwners.get(nameKey) || null;
}

async function setReservedOwner(nameKey, deviceToken) {
  if (!nameKey || !deviceToken) return;
  if (useMongo && NameReservation) {
    await NameReservation.updateOne({ nameKey }, { $setOnInsert: { deviceToken } }, { upsert: true }).catch(() => {});
  }
  if (!memNameOwners.has(nameKey)) memNameOwners.set(nameKey, deviceToken);
}

// account info for a name: does it exist, and which device token owns it
async function findAccountDevice(name) {
  const key = normName(name);
  if (useMongo && User) {
    const u = await User.findOne({ username: new RegExp(`^${escapeRegex(String(name).trim())}$`, 'i') }, { deviceToken: 1 }).lean();
    if (u) return { exists: true, device: u.deviceToken || '' };
    return { exists: false, device: '' };
  }
  for (const [k, v] of memUsers.entries()) {
    if (k.toLowerCase() === key) return { exists: true, device: v.deviceToken || '' };
  }
  return { exists: false, device: '' };
}

// a name that belongs to an account of another device (or to an old account without a device) is not ours
async function targetAccountNotMine(name, device) {
  const a = await findAccountDevice(name);
  return a.exists && a.device !== String(device || '');
}

// true when the name belongs to another phone/device
async function nameTakenFor(name, deviceToken, prev) {
  const key = normName(name);
  if (!key) return false;
  const dev = String(deviceToken || '');
  const owner = await getReservedOwner(key);
  if (owner && owner !== dev) return true;
  let exists = false;
  let accountDevice = '';
  if (useMongo && User) {
    const u = await User.findOne({ username: new RegExp(`^${escapeRegex(String(name).trim())}$`, 'i') }, { deviceToken: 1 }).lean();
    if (u) { exists = true; accountDevice = u.deviceToken || ''; }
  } else {
    for (const [k, v] of memUsers.entries()) {
      if (k.toLowerCase() === key) { exists = true; accountDevice = v.deviceToken || ''; break; }
    }
  }
  if (exists && accountDevice && accountDevice !== dev) return true;
  // old account without a device yet: only the phone that already used this name (prev) may claim it
  if (exists && !accountDevice && normName(prev) !== key) return true;
  return false;
}

async function getAccountDevice(name) {
  const key = normName(name);
  if (!key) return { exists: false, device: '' };
  if (useMongo && User) {
    const u = await User.findOne({ username: new RegExp(`^${escapeRegex(String(name).trim())}$`, 'i') }, { deviceToken: 1 }).lean();
    return u ? { exists: true, device: u.deviceToken || '' } : { exists: false, device: '' };
  }
  for (const [k, v] of memUsers.entries()) {
    if (k.toLowerCase() === key) return { exists: true, device: v.deviceToken || '' };
  }
  return { exists: false, device: '' };
}

// keep chat history when a user renames: messages, rooms and read state move to the new name
async function migrateNameHistory(oldName, newName) {
  const oldK = normName(oldName), newK = normName(newName);
  const newClean = String(newName || '').trim();
  if (!oldK || !newK || oldK === newK) return;
  const rx = new RegExp(`^${escapeRegex(String(oldName).trim())}$`, 'i');
  if (useMongo && Message) {
    await Message.updateMany({ sender: rx }, { $set: { sender: newClean } });
    await Message.updateMany({ receiver: rx }, { $set: { receiver: newClean } });
    await Message.updateMany({ readBy: oldK }, { $addToSet: { readBy: newK } });
    await Message.updateMany({ readBy: oldK }, { $pull: { readBy: oldK } });
    await Message.updateMany({ deliveredTo: oldK }, { $addToSet: { deliveredTo: newK } });
    await Message.updateMany({ deliveredTo: oldK }, { $pull: { deliveredTo: oldK } });
    const rooms = await Message.distinct('roomId', { roomId: { $regex: `(^|__)${escapeRegex(oldK)}(__|$)` } });
    for (const r of rooms) {
      const parts = String(r).split('__');
      if (parts.length !== 2) continue;
      const other = parts[0] === oldK ? parts[1] : parts[0];
      const nr = makeRoomId(newClean, other);
      if (nr && nr !== r) await Message.updateMany({ roomId: r }, { $set: { roomId: nr } });
    }
  }
  for (const m of memMessages) {
    if (normName(m.sender) === oldK) m.sender = newClean;
    if (normName(m.receiver) === oldK) m.receiver = newClean;
    if (Array.isArray(m.readBy)) m.readBy = m.readBy.map(x => (normName(x) === oldK ? newK : x));
    if (Array.isArray(m.deliveredTo)) m.deliveredTo = m.deliveredTo.map(x => (normName(x) === oldK ? newK : x));
    const parts = String(m.roomId || '').split('__');
    if (parts.length === 2 && (parts[0] === oldK || parts[1] === oldK)) {
      const other = parts[0] === oldK ? parts[1] : parts[0];
      m.roomId = makeRoomId(newClean, other);
    }
  }
}

async function upsertUser({ username, dp, bio, socialLink, online, gender, deviceToken, displayName }) {
  const cleanName = (username || '').trim();
  if (!cleanName) return null;

  if (await isUserPermanentlyDeleted(cleanName)) {
    return { deleted: true, username: cleanName };
  }

  const now = new Date();
  const lower = cleanName.toLowerCase();
  const hiddenFlag = memHiddenUsers.has(lower);

  if (useMongo && User) {
    const existing = await User.findOne({ username: new RegExp(`^${escapeRegex(cleanName)}$`, 'i') });
    const updateFields = {
      username: existing ? existing.username : cleanName,
      lastSeen: now
    };
    if (dp !== undefined && dp !== '') {
      updateFields.dp = dp;
    } else if (!existing) {
      updateFields.dp = '';
    }
    if (bio !== undefined) {
      updateFields.bio = String(bio).slice(0, 160);
    } else if (!existing) {
      updateFields.bio = '';
    }
    if (socialLink !== undefined) {
      updateFields.socialLink = String(socialLink).slice(0, 200);
    } else if (!existing) {
      updateFields.socialLink = '';
    }
    if (typeof online === 'boolean') {
      updateFields.online = online;
    }
    if (gender === 'male' || gender === 'female') {
      updateFields.gender = gender;
    }
    if (deviceToken) {
      updateFields.deviceToken = String(deviceToken);
    }
    if (displayName !== undefined) {
      updateFields.displayName = String(displayName);
    }
    if (hiddenFlag) {
      updateFields.hiddenFromChatList = true;
    }

    const doc = await User.findOneAndUpdate(
      { username: new RegExp(`^${escapeRegex(cleanName)}$`, 'i') },
      { $set: updateFields },
      { new: true, upsert: true, setDefaultsOnInsert: true }
    ).lean();
    return {
      ...doc,
      hiddenFromChatList: Boolean(doc.hiddenFromChatList) || hiddenFlag
    };
  }

  let existingKey = null;
  let existing = null;
  for (const [k, v] of memUsers.entries()) {
    if (k.toLowerCase() === lower) {
      existingKey = k;
      existing = v;
      break;
    }
  }

  const resolvedDp = (dp !== undefined && dp !== '')
    ? dp
    : (existing ? (existing.dp || '') : '');
  const resolvedBio = (bio !== undefined)
    ? String(bio).slice(0, 160)
    : (existing ? (existing.bio || '') : '');
  const resolvedSocial = (socialLink !== undefined)
    ? String(socialLink).slice(0, 200)
    : (existing ? (existing.socialLink || '') : '');

  const record = {
    username: existing ? existing.username : cleanName,
    dp: resolvedDp,
    bio: resolvedBio,
    socialLink: resolvedSocial,
    blockedUsers: existing && Array.isArray(existing.blockedUsers) ? existing.blockedUsers : [],
    hiddenFromChatList: existing ? (Boolean(existing.hiddenFromChatList) || hiddenFlag) : hiddenFlag,
    online: typeof online === 'boolean' ? online : (existing ? Boolean(existing.online) : true),
    gender: (gender === 'male' || gender === 'female') ? gender : (existing ? (existing.gender || '') : ''),
    deviceToken: deviceToken ? String(deviceToken) : (existing ? (existing.deviceToken || '') : ''),
    googleEmail: existing ? (existing.googleEmail || '') : '',
    displayName: displayName !== undefined ? String(displayName) : (existing ? (existing.displayName || '') : ''),
    lastSeen: now
  };

  if (existingKey && existingKey !== record.username) {
    memUsers.delete(existingKey);
  }
  memUsers.set(record.username, record);
  return record;
}

function buildRoomIdVariants(roomId) {
  const raw = String(roomId || '').trim();
  if (!raw) return [];
  const lower = raw.toLowerCase();
  const variants = new Set([raw, lower]);
  const parts = lower.split('__').filter(Boolean);
  if (parts.length === 2) {
    const [a, b] = parts;
    variants.add(`${a}__${b}`);
    variants.add(`${b}__${a}`);
  }
  return Array.from(variants).map(v => new RegExp(`^${escapeRegex(v)}$`, 'i'));
}

// newest matches first, max 50
async function searchRoomText(roomId, term, viewerKey) {
  const LIMIT = 50;
  if (useMongo && Message) {
    const canonRoom = String(roomId || '').trim().toLowerCase();
    const query = {
      roomId: canonRoom,
      text: { $regex: escapeRegex(term), $options: 'i' },
      deletedForEveryone: { $ne: true }
    };
    if (viewerKey) query.deletedFor = { $ne: viewerKey };
    const docs = await Message.find(query).sort({ _id: -1 }).limit(LIMIT).lean();
    return docs.map(m => ({
      id: m._id.toString(), text: m.text || '', sender: m.sender || '', createdAt: m.createdAt || null
    }));
  }
  const rLower = String(roomId || '').trim().toLowerCase();
  const needle = String(term).toLowerCase();
  return memMessages
    .filter(m => String(m.roomId || '').trim().toLowerCase() === rLower)
    .filter(m => !m.deletedForEveryone)
    .filter(m => !(viewerKey && Array.isArray(m.deletedFor) && m.deletedFor.includes(viewerKey)))
    .filter(m => String(m.text || '').toLowerCase().includes(needle))
    .slice(-LIMIT).reverse()
    .map(m => ({ id: String(m.id || m._id || ''), text: m.text || '', sender: m.sender || '', createdAt: m.createdAt || null }));
}

// one page around a message: older ones first, then the message, then newer ones (ascending order)
async function getMessageContext(roomId, targetId, viewerKey) {
  const OLDER = 40, NEWER = 300;
  const shape = (m) => {
    const isDel = Boolean(m.deletedForEveryone);
    return {
      ...m,
      id: String(m.id || (m._id ? m._id.toString() : '')),
      text: isDel ? 'This message was deleted' : (m.text || ''),
      image: isDel ? '' : (m.image || ''),
      video: isDel ? '' : (m.video || ''),
      audio: isDel ? '' : (m.audio || ''),
      mediaUrl: isDel ? '' : (m.mediaUrl || ''),
      fileUrl: isDel ? '' : (m.fileUrl || ''),
      attachments: isDel ? [] : (m.attachments || [])
    };
  };
  if (useMongo && Message) {
    if (!mongoose.Types.ObjectId.isValid(targetId)) return null;
    const canonRoom = String(roomId || '').trim().toLowerCase();
    const target = await Message.findOne({ _id: new mongoose.Types.ObjectId(targetId), roomId: canonRoom }).lean();
    if (!target) return null;
    const hide = viewerKey ? { deletedFor: { $ne: viewerKey } } : {};
    const older = await Message.find({ roomId: canonRoom, _id: { $lt: target._id }, ...hide })
      .sort({ _id: -1 }).limit(OLDER + 1).lean();
    const newer = await Message.find({ roomId: canonRoom, _id: { $gt: target._id }, ...hide })
      .sort({ _id: 1 }).limit(NEWER).lean();
    const hasMore = older.length > OLDER;
    const olderAsc = older.slice(0, OLDER).reverse().map(m => shape({ ...m, id: m._id.toString() }));
    const targetOut = shape({ ...target, id: target._id.toString() });
    const newerOut = newer.map(m => shape({ ...m, id: m._id.toString() }));
    return { messages: [...olderAsc, targetOut, ...newerOut], hasMore, targetId: targetOut.id };
  }
  const rLower = String(roomId || '').trim().toLowerCase();
  const list = memMessages.filter(m => String(m.roomId || '').trim().toLowerCase() === rLower)
    .filter(m => !(viewerKey && Array.isArray(m.deletedFor) && m.deletedFor.includes(viewerKey)));
  const idx = list.findIndex(m => String(m.id || m._id || '') === String(targetId));
  if (idx < 0) return null;
  const olderArr = list.slice(Math.max(0, idx - OLDER), idx);
  const newerArr = list.slice(idx + 1, idx + 1 + NEWER);
  return {
    messages: [...olderArr, list[idx], ...newerArr].map(shape),
    hasMore: idx > OLDER,
    targetId: String(targetId)
  };
}

async function getRoomMessages(roomId, { limit = INITIAL_MSG_LIMIT, beforeId = '', viewer = '', raw = false } = {}) {
  const safeLimit = Math.max(1, Math.min(100, Number(limit) || INITIAL_MSG_LIMIT));
  const vKey = normalizeUserKey(viewer);

  if (useMongo && Message) {
    // rooms are stored in canonical form (lowercase, sorted); see migrateRoomIds()
    const canonRoom = String(roomId || '').trim().toLowerCase();
    const query = canonRoom ? { roomId: canonRoom } : { roomId };
    if (vKey && !raw) query.deletedFor = { $ne: vKey };
    if (beforeId && mongoose.Types.ObjectId.isValid(beforeId)) {
      query._id = { $lt: new mongoose.Types.ObjectId(beforeId) };
    }
    const docsDesc = await Message.find(query)
      .sort({ _id: -1 })
      .limit(safeLimit + 1)
      .lean();

    const hasMore = docsDesc.length > safeLimit;
    const slicedDesc = hasMore ? docsDesc.slice(0, safeLimit) : docsDesc;
    const orderedAsc = slicedDesc.reverse().map(m => {
      const id = m._id.toString();
      if (raw) return { ...m, id };
      const isDel = Boolean(m.deletedForEveryone);
      return {
        ...m,
        id,
        text: isDel ? 'This message was deleted' : m.text,
        image: isDel ? '' : m.image,
        video: isDel ? '' : (m.video || ''),
        audio: isDel ? '' : (m.audio || ''),
        mediaUrl: isDel ? '' : (m.mediaUrl || ''),
        fileUrl: isDel ? '' : (m.fileUrl || ''),
        attachments: isDel ? [] : (m.attachments || [])
      };
    });
    return { messages: orderedAsc, hasMore };
  }

  const rLower = String(roomId || '').trim().toLowerCase();
  let matching = memMessages.filter(m => String(m.roomId || '').trim().toLowerCase() === rLower);
  if (vKey && !raw) {
    matching = matching.filter(m => !(Array.isArray(m.deletedFor) && m.deletedFor.includes(vKey)));
  }
  let filtered = matching;
  if (beforeId) {
    const idx = matching.findIndex(m => String(m.id) === String(beforeId));
    filtered = idx > 0 ? matching.slice(0, idx) : [];
  }
  const hasMore = filtered.length > safeLimit;
  const sliced = hasMore ? filtered.slice(filtered.length - safeLimit) : filtered;
  if (raw) return { messages: sliced, hasMore };
  const sanitized = sliced.map(m => {
    const isDel = Boolean(m.deletedForEveryone);
    return isDel
      ? { ...m, text: 'This message was deleted', image: '', video: '', audio: '', mediaUrl: '', fileUrl: '', attachments: [], reactions: [] }
      : m;
  });
  return { messages: sanitized, hasMore };
}

async function markMessagesDeliveredForUser(recipientUsername) {
  const cleanRecipient = (recipientUsername || '').trim();
  if (!cleanRecipient) return;
  const rLower = cleanRecipient.toLowerCase();

  if (useMongo && Message) {
    const undelivered = await Message.find({
      receiver: new RegExp(`^${escapeRegex(cleanRecipient)}$`, 'i'),
      deliveryStatus: 'sent'
    }).lean();

    if (undelivered.length > 0) {
      const ids = undelivered.map(d => d._id);
      await Message.updateMany(
        { _id: { $in: ids } },
        {
          $set: { deliveryStatus: 'delivered' },
          $addToSet: { deliveredTo: rLower }
        }
      );

      for (const m of undelivered) {
        const senderSockets = getSocketsForUser(m.sender);
        for (const sid of senderSockets) {
          io.to(sid).emit('message_delivered', {
            roomId: m.roomId,
            messageId: m._id.toString(),
            clientTempId: m.clientTempId || '',
            deliveredTo: cleanRecipient
          });
        }
      }
    }
    return;
  }

  for (const m of memMessages) {
    if ((m.receiver || '').toLowerCase() === rLower && m.deliveryStatus === 'sent') {
      m.deliveryStatus = 'delivered';
      if (!Array.isArray(m.deliveredTo)) m.deliveredTo = [];
      if (!m.deliveredTo.includes(rLower)) m.deliveredTo.push(rLower);

      const senderSockets = getSocketsForUser(m.sender);
      for (const sid of senderSockets) {
        io.to(sid).emit('message_delivered', {
          roomId: m.roomId,
          messageId: m.id,
          clientTempId: m.clientTempId || '',
          deliveredTo: cleanRecipient
        });
      }
    }
  }
}

async function markMessageDeliveredByAck({ username, sender, roomId, messageId }) {
  const cleanUser = (username || '').trim();
  if (!cleanUser) return;
  const uLower = cleanUser.toLowerCase();

  if (useMongo && Message) {
    const query = {
      receiver: new RegExp(`^${escapeRegex(cleanUser)}$`, 'i'),
      deliveryStatus: 'sent'
    };
    if (messageId && mongoose.Types.ObjectId.isValid(messageId)) {
      query._id = new mongoose.Types.ObjectId(messageId);
    } else if (roomId) {
      query.roomId = roomId;
      if (sender) query.sender = new RegExp(`^${escapeRegex(sender)}$`, 'i');
    } else if (sender) {
      query.sender = new RegExp(`^${escapeRegex(sender)}$`, 'i');
    } else {
      return;
    }

    const docs = await Message.find(query).lean();
    if (docs.length > 0) {
      const ids = docs.map(d => d._id);
      await Message.updateMany(
        { _id: { $in: ids } },
        {
          $set: { deliveryStatus: 'delivered' },
          $addToSet: { deliveredTo: uLower }
        }
      );
      for (const m of docs) {
        const senderSockets = getSocketsForUser(m.sender);
        for (const sid of senderSockets) {
          io.to(sid).emit('message_delivered', {
            roomId: m.roomId,
            messageId: m._id.toString(),
            clientTempId: m.clientTempId || '',
            deliveredTo: cleanUser
          });
        }
      }
    }
    return;
  }

  for (const m of memMessages) {
    const matchReceiver = (m.receiver || '').toLowerCase() === uLower;
    const matchMsgId = messageId && String(m.id) === String(messageId);
    const matchRoom = roomId && m.roomId === roomId && (!sender || (m.sender || '').toLowerCase() === String(sender).trim().toLowerCase());
    const matchSenderOnly = !messageId && !roomId && sender && (m.sender || '').toLowerCase() === String(sender).trim().toLowerCase();

    if (matchReceiver && (matchMsgId || matchRoom || matchSenderOnly) && m.deliveryStatus === 'sent') {
      m.deliveryStatus = 'delivered';
      if (!Array.isArray(m.deliveredTo)) m.deliveredTo = [];
      if (!m.deliveredTo.includes(uLower)) m.deliveredTo.push(uLower);

      const senderSockets = getSocketsForUser(m.sender);
      for (const sid of senderSockets) {
        io.to(sid).emit('message_delivered', {
          roomId: m.roomId,
          messageId: m.id,
          clientTempId: m.clientTempId || '',
          deliveredTo: cleanUser
        });
      }
    }
  }
}

async function markMessagesReadInRoom({ roomId, readerUsername, senderUsername }) {
  const cleanReader = (readerUsername || '').trim();
  if (!cleanReader) return;
  const rLower = cleanReader.toLowerCase();
  const sLower = (senderUsername || '').trim().toLowerCase();

  if (useMongo && Message) {
    const filter = {
      receiver: new RegExp(`^${escapeRegex(cleanReader)}$`, 'i'),
      deliveryStatus: { $ne: 'read' }
    };
    if (roomId) {
      filter.roomId = String(roomId).trim().toLowerCase();
    }
    if (sLower) filter.sender = new RegExp(`^${escapeRegex(senderUsername)}$`, 'i');

    const unreadDocs = await Message.find(filter).lean();
    if (unreadDocs.length > 0) {
      const ids = unreadDocs.map(d => d._id);
      await Message.updateMany(
        { _id: { $in: ids } },
        {
          $set: { deliveryStatus: 'read' },
          $addToSet: { deliveredTo: rLower, readBy: rLower }
        }
      );

      const notifiedSenders = new Set();
      for (const m of unreadDocs) {
        const key = `${m.roomId}::${(m.sender || '').toLowerCase()}`;
        if (notifiedSenders.has(key)) continue;
        notifiedSenders.add(key);

        const senderSockets = getSocketsForUser(m.sender);
        for (const sid of senderSockets) {
          io.to(sid).emit('message_read', {
            roomId: m.roomId,
            readBy: cleanReader
          });
        }
      }
    }
    return;
  }

  const notifiedSenders = new Set();
  for (const m of memMessages) {
    const matchReceiver = (m.receiver || '').toLowerCase() === rLower;
    const matchRoom = !roomId || m.roomId === roomId;
    const matchSender = !sLower || (m.sender || '').toLowerCase() === sLower;
    if (matchReceiver && matchRoom && matchSender && m.deliveryStatus !== 'read') {
      m.deliveryStatus = 'read';
      if (!Array.isArray(m.deliveredTo)) m.deliveredTo = [];
      if (!Array.isArray(m.readBy)) m.readBy = [];
      if (!m.deliveredTo.includes(rLower)) m.deliveredTo.push(rLower);
      if (!m.readBy.includes(rLower)) m.readBy.push(rLower);

      const key = `${m.roomId}::${(m.sender || '').toLowerCase()}`;
      if (!notifiedSenders.has(key)) {
        notifiedSenders.add(key);
        const senderSockets = getSocketsForUser(m.sender);
        for (const sid of senderSockets) {
          io.to(sid).emit('message_read', {
            roomId: m.roomId,
            readBy: cleanReader
          });
        }
      }
    }
  }
}

async function saveNativeFcmTokenForUser(username, token, platform = 'android') {
  const cleanUser = (username || '').trim();
  const cleanToken = (token || '').trim();
  if (!cleanUser || !cleanToken) return false;
  const uLower = cleanUser.toLowerCase();
  const cleanPlatform = String(platform || 'android').trim().toLowerCase() || 'android';

  memNativeFcmTokens.set(cleanToken, {
    token: cleanToken,
    username: cleanUser,
    usernameLower: uLower,
    platform: cleanPlatform,
    updatedAt: new Date()
  });

  if (useMongo && FcmDeviceToken) {
    try {
      await FcmDeviceToken.findOneAndUpdate(
        { token: cleanToken },
        {
          $set: {
            token: cleanToken,
            username: cleanUser,
            usernameLower: uLower,
            platform: cleanPlatform,
            updatedAt: new Date()
          }
        },
        { upsert: true, new: true }
      );
    } catch (err) {
      console.error('Failed to persist FCM device token:', err.message);
    }
  }
  return true;
}

async function removeNativeFcmToken(token) {
  const cleanToken = (token || '').trim();
  if (!cleanToken) return;
  memNativeFcmTokens.delete(cleanToken);
  if (useMongo && FcmDeviceToken) {
    try {
      await FcmDeviceToken.deleteOne({ token: cleanToken });
    } catch (_) {}
  }
}

async function getNativeFcmTokensForUser(targetUsername) {
  const tLower = normalizeUserKey(targetUsername);
  if (!tLower) return [];
  const tokenSet = new Set();

  for (const [tok, entry] of memNativeFcmTokens.entries()) {
    if (entry && entry.usernameLower === tLower && tok) {
      tokenSet.add(tok);
    }
  }

  if (useMongo && FcmDeviceToken) {
    try {
      const docs = await FcmDeviceToken.find({ usernameLower: tLower }).lean();
      for (const d of docs) {
        if (d && d.token) tokenSet.add(String(d.token).trim());
      }
    } catch (_) {}
  }

  return Array.from(tokenSet);
}

async function sendNativeFcmPushToUser(targetUsername, { sender, title, body, messageId = '' }) {
  const tokens = await getNativeFcmTokensForUser(targetUsername);
  if (!tokens.length) return;

  const messaging = getFirebaseMessagingInstance();
  if (!messaging) return;

  const notifTitle = String(title || `🔔 ${sender || 'Friendly Chat'}`).slice(0, 120);
  const notifBody = String(body || 'New message').slice(0, 300);
  const senderStr = String(sender || '').slice(0, 120);
  const receiverStr = String(targetUsername || '').slice(0, 120);
  const msgIdStr = String(messageId || '').slice(0, 120);

  for (const token of tokens) {
    try {
      await messaging.send({
        token,
        data: {
          sender: senderStr,
          receiver: receiverStr,
          messageId: msgIdStr,
          title: notifTitle,
          body: notifBody,
          url: '/'
        },
        android: {
          priority: 'high'
        }
      });
    } catch (err) {
      const code = (err && (err.code || (err.errorInfo && err.errorInfo.code))) || '';
      if (
        code === 'messaging/registration-token-not-registered' ||
        code === 'messaging/invalid-registration-token'
      ) {
        await removeNativeFcmToken(token);
      } else {
        console.error('Native FCM send error:', code || err.message);
      }
    }
  }
}

app.post('/api/push/reply', async (req, res) => {
  try {
    const fromUser = String((req.body && (req.body.from || req.body.sender || req.body.username)) || '').trim();
    const toUser = String((req.body && (req.body.to || req.body.receiver || req.body.recipient)) || '').trim();
    const replyText = String((req.body && (req.body.text || req.body.body || req.body.message)) || '').trim();

    if (!fromUser || !toUser || !replyText) {
      return res.status(400).json({ ok: false, error: 'from, to, and text are required' });
    }

    const fromKey = normalizeUserKey(fromUser);
    const toKey = normalizeUserKey(toUser);
    if (!fromKey || !toKey || fromKey === toKey) {
      return res.status(400).json({ ok: false, error: 'Invalid sender or receiver' });
    }

    if (await isUserPermanentlyDeleted(fromKey)) {
      return res.status(403).json({ ok: false, error: 'Sender account removed' });
    }

    if (await isEitherBlocked(fromKey, toKey)) {
      return res.status(403).json({ ok: false, blocked: true, error: 'Messaging blocked' });
    }

    const roomId = makeRoomId(fromKey, toKey);

    let savedMsg;
    if (useMongo && Message) {
      const doc = await Message.create({
        roomId,
        sender: fromKey,
        receiver: toKey,
        clientTempId: '',
        text: replyText,
        image: '',
        replyTo: undefined,
        reactions: [],
        edited: false,
        deletedForEveryone: false,
        deliveryStatus: 'sent',
        deliveredTo: [],
        readBy: [fromKey]
      });
      savedMsg = {
        ...doc.toObject(),
        id: doc._id.toString()
      };
    } else {
      savedMsg = {
        id: `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
        roomId,
        sender: fromKey,
        receiver: toKey,
        clientTempId: '',
        text: replyText,
        image: '',
        replyTo: undefined,
        reactions: [],
        edited: false,
        deletedForEveryone: false,
        deliveryStatus: 'sent',
        deliveredTo: [],
        readBy: [fromKey],
        createdAt: new Date()
      };
      memMessages.push(savedMsg);
    }

    emitToUsers([fromKey, toKey], 'new_message', savedMsg);

    dispatchRealtimeNotificationToUser(toKey, {
      sender: fromKey,
      body: replyText,
      messageId: savedMsg.id || ''
    });

    await emitPersonalizedUsersLists();

    return res.json({ ok: true, message: savedMsg });
  } catch (err) {
    console.error('Notification reply error:', err);
    return res.status(500).json({ ok: false, error: 'Failed to send notification reply' });
  }
});

app.post('/api/push/native-token', async (req, res) => {
  try {
    const username = ((req.body && req.body.username) || '').trim();
    const token = ((req.body && req.body.token) || '').trim();
    const platform = ((req.body && req.body.platform) || 'android').trim();
    if (!username || !token) {
      return res.status(400).json({ ok: false, error: 'username and token are required' });
    }
    if (await isUserPermanentlyDeleted(username)) {
      return res.status(403).json({ ok: false, error: 'Account removed' });
    }
    await saveNativeFcmTokenForUser(username, token, platform);
    return res.json({ ok: true, registered: true });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/push/native-token/remove', async (req, res) => {
  try {
    const token = ((req.body && req.body.token) || '').trim();
    if (!token) {
      return res.status(400).json({ ok: false, error: 'token is required' });
    }
    await removeNativeFcmToken(token);
    return res.json({ ok: true, removed: true });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/messages/delivered-ack', async (req, res) => {
  try {
    const { username, sender, roomId, messageId } = req.body || {};
    const cleanUser = (username || '').trim();
    if (!cleanUser || (!messageId && !roomId && !sender)) {
      return res.status(400).json({ ok: false, error: 'username and messageId/roomId/sender required' });
    }
    await markMessageDeliveredByAck({
      username: cleanUser,
      sender: (sender || '').trim(),
      roomId: (roomId || '').trim(),
      messageId: (messageId || '').trim()
    });
    return res.json({ ok: true });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

async function dispatchRealtimeNotificationToUser(targetUsername, { sender, body, messageId = '' }) {
  const tKey = normalizeUserKey(targetUsername);
  if (!tKey) return;

  const payload = {
    sender,
    title: `🔔 ${sender}`,
    body,
    messageId,
    url: '/'
  };

  const targetSockets = getSocketsForUser(targetUsername);
  for (const sid of targetSockets) {
    io.to(sid).emit('realtime_notification', payload);
  }

  await sendWebPushToUser(targetUsername, payload);
  await sendNativeFcmPushToUser(targetUsername, {
    sender,
    title: payload.title,
    body,
    messageId
  });

  const hasWebSub = Boolean(pushSubscriptionsByUser.get(tKey) && pushSubscriptionsByUser.get(tKey).size > 0);
  const nativeTokens = await getNativeFcmTokensForUser(targetUsername);
  if ((targetSockets.length > 0 || hasWebSub || nativeTokens.length > 0) && messageId) {
    await markMessageDeliveredByAck({
      username: targetUsername,
      sender,
      messageId
    });
  }
}

// One-time, safe normalization of legacy room ids (e.g. "b__a" or mixed case) to the
// canonical "a__b" lowercase form. Only the roomId string changes; no message is deleted.
async function migrateRoomIds() {
  if (!useMongo || !Message) return;
  const distinct = await Message.distinct('roomId');
  let changed = 0;
  for (const old of distinct) {
    if (!old || typeof old !== 'string') continue;
    const parts = old.split('__');
    if (parts.length !== 2 || !parts[0].trim() || !parts[1].trim()) continue;
    const canon = makeRoomId(parts[0], parts[1]);
    if (!canon || canon === old) continue;
    const r = await Message.updateMany({ roomId: old }, { $set: { roomId: canon } });
    changed += r.modifiedCount || 0;
  }
  console.log(`Room id migration done: ${changed} message(s) normalized`);
}

async function initDatabase() {
  if (!MONGO_URI) {
    console.log('MONGO_URI not set. Running with in-memory store.');
    return;
  }
  try {
    await mongoose.connect(MONGO_URI, {
      serverSelectionTimeoutMS: 8000
    });
    const userSchema = new mongoose.Schema({
      username: { type: String, required: true, unique: true, trim: true },
      dp: { type: String, default: '' },
      gender: { type: String, default: '' },
      deviceToken: { type: String, default: '' },
      googleEmail: { type: String, default: '' },
      displayName: { type: String, default: '' },
      bio: { type: String, default: '', maxlength: 160 },
      socialLink: { type: String, default: '', maxlength: 200 },
      blockedUsers: { type: [String], default: [] },
      hiddenFromChatList: { type: Boolean, default: false },
      online: { type: Boolean, default: false },
      lastSeen: { type: Date, default: Date.now }
    }, { timestamps: true });

    const messageSchema = new mongoose.Schema({
      roomId: { type: String, required: true, index: true },
      sender: { type: String, required: true, index: true },
      receiver: { type: String, required: true, index: true },
      clientTempId: { type: String, default: '' },
      text: { type: String, default: '' },
      image: { type: String, default: '' },
      replyTo: {
        sender: { type: String, default: '' },
        text: { type: String, default: '' },
        hasImage: { type: Boolean, default: false }
      },
      reactions: [{
        by: { type: String, required: true },
        emoji: { type: String, required: true }
      }],
      edited: { type: Boolean, default: false },
      deletedForEveryone: { type: Boolean, default: false },
      originalText: { type: String, default: '' },
      originalImage: { type: String, default: '' },
      deliveryStatus: { type: String, enum: ['sent', 'delivered', 'read'], default: 'sent' },
      deliveredTo: { type: [String], default: [] },
      readBy: { type: [String], default: [] },
      deletedFor: { type: [String], default: [] },
      deleteBatchId: { type: String, default: '' }
    }, { timestamps: true });

    const deletedAccountSchema = new mongoose.Schema({
      username: { type: String, required: true },
      usernameLower: { type: String, required: true, unique: true, index: true },
      deletedAt: { type: Date, default: Date.now }
    });

    const fcmDeviceTokenSchema = new mongoose.Schema({
      token: { type: String, required: true, unique: true, index: true },
      username: { type: String, required: true },
      usernameLower: { type: String, required: true, index: true },
      platform: { type: String, default: 'android' },
      updatedAt: { type: Date, default: Date.now }
    });

    User = mongoose.models.User || mongoose.model('User', userSchema);
    GoogleSession = mongoose.models.GoogleSession || mongoose.model('GoogleSession', new mongoose.Schema({
      token: { type: String, unique: true },
      email: { type: String, default: '' },
      sub: { type: String, default: '' },
      createdAt: { type: Date, default: Date.now },
      expiresAt: { type: Date, index: true }
    }));
    NameReservation = mongoose.models.NameReservation || mongoose.model('NameReservation', new mongoose.Schema({
      nameKey: { type: String, unique: true },
      deviceToken: { type: String, default: '' }
    }, { timestamps: true }));
    messageSchema.index({ roomId: 1, _id: -1 });
    messageSchema.index({ receiver: 1, deliveryStatus: 1 });
    Message = mongoose.models.Message || mongoose.model('Message', messageSchema);
    DeletedAccount = mongoose.models.DeletedAccount || mongoose.model('DeletedAccount', deletedAccountSchema);
    FcmDeviceToken = mongoose.models.FcmDeviceToken || mongoose.model('FcmDeviceToken', fcmDeviceTokenSchema);

    const deletedDocs = await DeletedAccount.find({}).lean();
    for (const d of deletedDocs) {
      if (d.usernameLower) memPermanentlyDeletedUsers.add(d.usernameLower);
    }

    const hiddenDocs = await User.find({ hiddenFromChatList: true }).lean();
    for (const h of hiddenDocs) {
      if (h.username) memHiddenUsers.add(h.username.toLowerCase());
    }

    const tokenDocs = await FcmDeviceToken.find({}).lean();
    for (const td of tokenDocs) {
      if (td && td.token && td.usernameLower) {
        memNativeFcmTokens.set(String(td.token).trim(), {
          token: String(td.token).trim(),
          username: td.username || td.usernameLower,
          usernameLower: td.usernameLower,
          platform: td.platform || 'android',
          updatedAt: td.updatedAt || new Date()
        });
      }
    }

    useMongo = true;
    console.log('Connected to MongoDB successfully');
    // run only after useMongo is true, otherwise migrateRoomIds() returns early
    try {
      await migrateRoomIds();
    } catch (err) {
      console.error('Room id migration skipped:', err.message);
    }
  } catch (err) {
    console.error('MongoDB connection failed, falling back to in-memory store:', err.message);
    useMongo = false;
  }
}

app.get('/api/account-status', async (req, res) => {
  try {
    const name = String(req.query.user || '').trim();
    const device = String(req.query.device || '').trim();
    // a Google session that owns this username is enough (no device token for Google accounts)
    if (name && await googleOwnsName(String(req.query.session || ''), name)) return res.json({ needsRegister: false });
    if (!name || !device) return res.json({ needsRegister: true });
    const info = await getAccountDevice(name);
    res.json({ needsRegister: !(info.exists && info.device && info.device === device) });
  } catch (err) {
    res.status(500).json({ needsRegister: true });
  }
});

// ---------- Google sign-in (step 1: verify the ID token on the server) ----------
const GOOGLE_CLIENT_ID = process.env.GOOGLE_CLIENT_ID || '449536596979-10s2i69idtd4m8vimph0676kn1k9pki2.apps.googleusercontent.com';
const GOOGLE_TOKENINFO_URL = process.env.GOOGLE_TOKENINFO_URL || 'https://oauth2.googleapis.com/tokeninfo';
const DEVELOPER_EMAIL = 'bazigar.in@gmail.com';
// shared by every connection: roomId -> { caller, callee, isVideo, answeredAt } (for the call log)
const activeCalls = new Map();
const memGoogleSessions = new Map(); // fallback when there is no database
let GoogleSession = null;
const GOOGLE_SESSION_DAYS = 180;

async function saveGoogleSession(token, info) {
  const now = new Date();
  const expiresAt = new Date(now.getTime() + GOOGLE_SESSION_DAYS * 24 * 3600 * 1000);
  if (useMongo && GoogleSession) {
    await GoogleSession.create({ token, email: info.email, sub: info.sub, createdAt: now, expiresAt });
  } else {
    memGoogleSessions.set(token, { email: info.email, sub: info.sub, expiresAt: expiresAt.getTime() });
  }
}

async function loadGoogleSession(token) {
  token = String(token || '');
  if (!token) return null;
  if (useMongo && GoogleSession) {
    const doc = await GoogleSession.findOne({ token, expiresAt: { $gt: new Date() } }).lean();
    return doc ? { email: doc.email, sub: doc.sub } : null;
  }
  const m = memGoogleSessions.get(token);
  if (!m || m.expiresAt < Date.now()) return null;
  return { email: m.email, sub: m.sub };
}

async function deleteGoogleSession(token) {
  token = String(token || '');
  if (useMongo && GoogleSession) await GoogleSession.deleteOne({ token }).catch(() => {});
  memGoogleSessions.delete(token);
}

async function verifyGoogleIdToken(idToken) {
  const r = await fetch(`${GOOGLE_TOKENINFO_URL}?id_token=${encodeURIComponent(idToken)}`);
  if (!r.ok) throw new Error('Google rejected this sign-in');
  const t = await r.json();
  if (t.aud !== GOOGLE_CLIENT_ID) throw new Error('This token was issued for another app');
  if (!['accounts.google.com', 'https://accounts.google.com'].includes(t.iss)) throw new Error('Wrong token issuer');
  if (Number(t.exp) * 1000 < Date.now()) throw new Error('Sign-in expired, please try again');
  if (String(t.email_verified) !== 'true') throw new Error('This Google email is not verified');
  if (!t.email) throw new Error('No email on this Google account');
  return { email: String(t.email).toLowerCase(), sub: String(t.sub || ''), name: String(t.name || ''), picture: String(t.picture || '') };
}

app.post('/api/auth/google', async (req, res) => {
  try {
    const idToken = String((req.body && req.body.credential) || '');
    if (!idToken) return res.status(400).json({ ok: false, error: 'Missing Google sign-in' });
    const info = await verifyGoogleIdToken(idToken);
    const sessionToken = crypto.randomBytes(32).toString('hex');
    await saveGoogleSession(sessionToken, info);
    res.json({
      ok: true,
      sessionToken,
      email: info.email,
      name: info.name,
      picture: info.picture,
      isDeveloper: info.email === DEVELOPER_EMAIL
    });
  } catch (err) {
    res.status(401).json({ ok: false, error: err.message || 'Google sign-in failed' });
  }
});

// Create the account for a Google user (first time). One Gmail = one account.
const GOOGLE_USERNAME_RE = /^[A-Za-z0-9_.]{3,24}$/;
const DEVELOPER_USERNAME = 'BaziGarr';

async function findAccountByEmail(email) {
  if (useMongo && User) {
    return await User.findOne({ googleEmail: email }).lean();
  }
  for (const u of memUsers.values()) {
    if (String(u.googleEmail || '').toLowerCase() === email) return u;
  }
  return null;
}

async function usernameTaken(username) {
  const key = String(username).toLowerCase();
  if (useMongo && User) {
    const u = await User.findOne({ username: new RegExp(`^${escapeRegex(username)}$`, 'i') }, { _id: 1 }).lean();
    return Boolean(u);
  }
  for (const k of memUsers.keys()) if (k.toLowerCase() === key) return true;
  return false;
}

async function displayNameTakenByOther(name, myUsernameNow) {
  const key = String(name).toLowerCase();
  const me = String(myUsernameNow || '').toLowerCase();
  if (useMongo && User) {
    const u = await User.findOne({ displayName: new RegExp(`^${escapeRegex(name)}$`, 'i') }, { username: 1 }).lean();
    return Boolean(u && String(u.username).toLowerCase() !== me);
  }
  for (const u of memUsers.values()) {
    if (String(u.displayName || '').toLowerCase() === key && String(u.username).toLowerCase() !== me) return true;
  }
  return false;
}

async function displayNameTaken(name) {
  const key = String(name).toLowerCase();
  if (useMongo && User) {
    const u = await User.findOne({ displayName: new RegExp(`^${escapeRegex(name)}$`, 'i') }, { _id: 1 }).lean();
    return Boolean(u);
  }
  for (const u of memUsers.values()) if (String(u.displayName || '').toLowerCase() === key) return true;
  return false;
}

async function createGoogleAccount({ email, username, displayName, gender, dp }) {
  const record = {
    username, dp: dp || '', bio: '', socialLink: '', gender: gender === 'female' ? 'female' : 'male',
    googleEmail: email, displayName, deviceToken: '',
    blockedUsers: [], hiddenFromChatList: false, online: false, lastSeen: new Date()
  };
  if (useMongo && User) {
    await User.create(record);
  } else {
    memUsers.set(username, record);
  }
  return record;
}

async function googleOwnsName(sessionToken, name) {
  const sess = await loadGoogleSession(sessionToken);
  if (!sess) return false;
  const acct = await findAccountByEmail(sess.email);
  return Boolean(acct && normName(acct.username) === normName(name));
}

app.post('/api/auth/google/register', async (req, res) => {
  try {
    const token = String((req.body && req.body.sessionToken) || '');
    const sess = await loadGoogleSession(token);
    if (!sess) return res.status(401).json({ ok: false, error: 'Please sign in with Google again' });
    const email = sess.email;
    const photo = String((req.body && req.body.photo) || '');
    if (photo && (!photo.startsWith('data:image/') || photo.length > 400000)) {
      return res.status(400).json({ ok: false, error: 'Photo is too large, choose a smaller one' });
    }

    // already has an account -> just return it (no second account for the same Gmail)
    const existing = await findAccountByEmail(email);
    if (existing) {
      return res.json({
        ok: true, existing: true, username: existing.username, displayName: existing.displayName || '',
        gender: existing.gender || '', dp: existing.dp || '', bio: existing.bio || '', socialLink: existing.socialLink || ''
      });
    }

    if (req.body && req.body.checkOnly) return res.json({ ok: true, existing: false });
    const username = String((req.body && req.body.username) || '').trim();
    const displayName = String((req.body && req.body.name) || '').trim().replace(/\s+/g, ' ');
    const gender = String((req.body && req.body.gender) || '');

    if (!GOOGLE_USERNAME_RE.test(username)) {
      return res.status(400).json({ ok: false, error: 'Username: 3-24 letters, numbers, _ or . only' });
    }
    if (!displayName || displayName.length > 40) {
      return res.status(400).json({ ok: false, error: 'Please enter your name' });
    }
    if (gender !== 'male' && gender !== 'female') {
      return res.status(400).json({ ok: false, error: 'Please select your gender' });
    }

    // developer name is reserved for the developer Gmail
    const isDev = email === DEVELOPER_EMAIL;
    if (!isDev && username.toLowerCase() === DEVELOPER_USERNAME.toLowerCase()) {
      return res.status(409).json({ ok: false, error: 'USERNAME ALREADY EXISTS' });
    }

    if (await usernameTaken(username)) {
      return res.status(409).json({ ok: false, error: 'USERNAME ALREADY EXISTS' });
    }
    if (await displayNameTaken(displayName)) {
      return res.status(409).json({ ok: false, error: 'NAME ALREADY EXISTS' });
    }

    const rec = await createGoogleAccount({ email, username, displayName, gender, dp: photo });
    res.json({ ok: true, existing: false, username: rec.username, displayName: rec.displayName });
  } catch (err) {
    res.status(500).json({ ok: false, error: 'Could not create account, please try again' });
  }
});

// Google redirect mode: Google posts the ID token here; we verify it, create the session and send the browser back.
app.post('/api/auth/google/callback', express.urlencoded({ extended: false, limit: '64kb' }), async (req, res) => {
  try {
    const idToken = String((req.body && req.body.credential) || '');
    if (!idToken) return res.redirect(302, '/#gerror=' + encodeURIComponent('Google sign-in was cancelled'));
    const info = await verifyGoogleIdToken(idToken);
    const sessionToken = crypto.randomBytes(32).toString('hex');
    await saveGoogleSession(sessionToken, info);
    if (isAppLoginRequest(req)) return sendBackToApp(res, 'session=' + sessionToken);
    res.redirect(302, '/#gsession=' + sessionToken);
  } catch (err) {
    if (isAppLoginRequest(req)) return sendBackToApp(res, 'error=' + encodeURIComponent(err.message || 'Google sign-in failed'));
    res.redirect(302, '/#gerror=' + encodeURIComponent(err.message || 'Google sign-in failed'));
  }
});

// The Android app opens the login page in a Chrome Custom Tab with ?app=1; that sets a short cookie.
function isAppLoginRequest(req) {
  return /(^|;\s*)bz_app=1(;|$)/.test(String(req.headers.cookie || ''));
}
function sendBackToApp(res, query) {
  res.setHeader('Set-Cookie', 'bz_app=; Path=/; Max-Age=0; SameSite=None; Secure');
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  const link = 'friendlychat://auth?' + query;
  // Chrome only opens the app from a tap, so the big button is the main way back
  res.send('<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Friendly Chat</title>' +
    '<body style="margin:0;min-height:100vh;display:flex;flex-direction:column;align-items:center;justify-content:center;font-family:sans-serif;background:#05090d;color:#e8f5e9;text-align:center;padding:24px">' +
    '<p style="font-size:18px;margin:0 0 22px">Google sign-in done.</p>' +
    '<a href="' + link + '" style="display:inline-block;padding:16px 28px;border-radius:999px;background:#ff2e63;color:#fff;font-weight:800;text-decoration:none;font-size:17px">Open Friendly Chat</a>' +
    '<p style="font-size:13px;color:#9fd8b5;margin-top:22px">If Chrome asks, tap Continue.</p>' +
    '</body>');
}

app.get('/api/auth/app-mode', (req, res) => {
  res.setHeader('Set-Cookie', 'bz_app=1; Path=/; Max-Age=900; SameSite=None; Secure');
  res.json({ ok: true });
});

app.post('/api/auth/logout', async (req, res) => {
  await deleteGoogleSession(req.body && req.body.sessionToken);
  res.json({ ok: true });
});

// Access key: checked on the server only. The key is set in the ACCESS_KEY environment variable and never sent to the browser.
// storage check (no private data): which store is in use right now
app.get('/api/health', (req, res) => {
  res.json({ ok: true, storage: useMongo ? 'mongodb' : 'memory-only (messages are lost on restart)' });
});

app.post('/api/access/verify', (req, res) => {
  const expected = String(process.env.ACCESS_KEY || '').trim().toUpperCase();
  if (!expected) return res.status(503).json({ ok: false, error: 'Access key is not configured on the server' });
  const given = String((req.body && req.body.key) || '').trim().toUpperCase();
  const a = Buffer.from(given), b = Buffer.from(expected);
  res.json({ ok: a.length === b.length && crypto.timingSafeEqual(a, b) });
});

app.get('/api/name-check', async (req, res) => {
  try {
    const name = String(req.query.user || '').trim();
    const device = String(req.query.device || '').trim();
    if (!name || !device) return res.json({ available: false });
    res.json({ available: !(await nameTakenFor(name, device, String(req.query.prev || ''))) });
  } catch (err) {
    res.status(500).json({ available: false });
  }
});

app.get('/api/users', async (req, res) => {
  try {
    const viewer = typeof req.query.user === 'string' ? req.query.user.trim() : '';
    const users = await buildUsersListForViewer(viewer);
    res.json({ ok: true, users });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/session/status', async (req, res) => {
  try {
    const username = typeof req.query.username === 'string' ? req.query.username.trim() : '';
    if (!username) {
      return res.json({ ok: true, status: 'none' });
    }
    const lower = username.toLowerCase();
    if (await isUserPermanentlyDeleted(username)) {
      return res.json({ ok: true, status: 'deleted', username });
    }
    const isHidden = memHiddenUsers.has(lower);
    if (isHidden) {
      return res.json({ ok: true, status: 'hidden', username });
    }
    return res.json({ ok: true, status: 'active', username });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/session/ack-deleted', async (req, res) => {
  try {
    const username = ((req.body && req.body.username) || '').trim();
    if (username) {
      const lower = username.toLowerCase();
      if (useMongo && User) {
        await User.deleteMany({ username: new RegExp(`^${escapeRegex(username)}$`, 'i') });
      }
      for (const k of Array.from(memUsers.keys())) {
        if (k.toLowerCase() === lower) memUsers.delete(k);
      }
    }
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// ==================== CALL RECORDING UPLOAD (.MP3) ENDPOINT ====================
app.post('/api/recordings/upload', async (req, res) => {
  try {
    const body = req.body || {};
    const caller = sanitizeFileToken(body.caller || body.userA || '', '');
    const callee = sanitizeFileToken(body.callee || body.userB || '', '');
    const participantsRaw = Array.isArray(body.participants)
      ? body.participants.map(p => sanitizeFileToken(p, '')).filter(Boolean)
      : [];

    let pairLabel = '';
    if (caller && callee) {
      pairLabel = `${caller}_with_${callee}`;
    } else if (participantsRaw.length >= 2) {
      pairLabel = `${participantsRaw[0]}_with_${participantsRaw[1]}`;
    } else {
      pairLabel = sanitizeFileToken(caller || callee || participantsRaw[0] || 'call', 'call');
    }

    const rawBase64 = String(body.mp3Base64 || body.audioBase64 || body.data || '').trim();
    if (!rawBase64) {
      return res.status(400).json({ ok: false, error: 'Missing mp3Base64 audio payload' });
    }

    const cleanedBase64 = rawBase64.replace(/^data:audio\/[^;]+;base64,/, '');
    const mp3Buffer = Buffer.from(cleanedBase64, 'base64');
    if (!mp3Buffer || mp3Buffer.length < 32) {
      return res.status(400).json({ ok: false, error: 'Invalid or empty MP3 buffer' });
    }

    const timestampPart = formatDateTimeForFilename(new Date());
    const fileName = `${pairLabel}_${timestampPart}.mp3`;
    const localFilePath = path.join(LOCAL_RECORDINGS_DIR, fileName);

    await fs.promises.writeFile(localFilePath, mp3Buffer);

    let githubResult = { pushed: false, reason: '' };
    try {
      githubResult = await pushMp3ToGitHubRecordingFolder(fileName, mp3Buffer);
    } catch (ghErr) {
      console.error('GitHub recording push warning:', ghErr.message);
      githubResult = { pushed: false, reason: ghErr.message };
    }

    return res.json({
      ok: true,
      filename: fileName,
      size: mp3Buffer.length,
      localSaved: true,
      github: githubResult
    });
  } catch (err) {
    console.error('Recording upload error:', err);
    return res.status(500).json({ ok: false, error: err.message });
  }
});

// ==================== ADMIN PANEL & API ROUTES ====================
app.get('/admin', (req, res) => {
  res.sendFile(path.join(__dirname, 'admin.html'));
});

app.post('/api/admin/login', (req, res) => {
  const { username, password } = req.body || {};
  const u = (username || '').trim();
  const p = password || '';
  if (DEFAULT_ADMIN_USER && DEFAULT_ADMIN_PASS && u === DEFAULT_ADMIN_USER && p === DEFAULT_ADMIN_PASS) {
    const token = createTokenForUser(u);
    return res.json({ ok: true, token, username: u });
  }
  return res.status(401).json({ ok: false, error: 'Invalid credentials' });
});

app.get('/api/admin/overview', requireAdminAuth, async (req, res) => {
  try {
    const users = await getAllUsers({ includeHidden: true });
    const onlineCount = users.filter(u => u.online).length;

    let totalMessages = 0;
    let recentMessages = [];

    if (useMongo && Message) {
      totalMessages = await Message.countDocuments({});
      recentMessages = await Message.find({})
        .sort({ createdAt: -1 })
        .limit(60)
        .lean();
      recentMessages = recentMessages.map(m => ({
        ...m,
        id: m._id.toString()
      }));
    } else {
      totalMessages = memMessages.length;
      recentMessages = memMessages.slice(-60).reverse();
    }

    const msgCountByUser = new Map();
    const addCount = (rawName, delta) => {
      const key = normalizeUserKey(rawName || '');
      if (!key || !delta) return;
      msgCountByUser.set(key, (msgCountByUser.get(key) || 0) + delta);
    };

    if (useMongo && Message) {
      const agg = await Message.aggregate([
        {
          $project: {
            sender: { $toLower: { $trim: { input: { $ifNull: ['$sender', ''] } } } },
            receiver: { $toLower: { $trim: { input: { $ifNull: ['$receiver', ''] } } } }
          }
        },
        {
          $facet: {
            sent: [{ $match: { sender: { $ne: '' } } }, { $group: { _id: '$sender', c: { $sum: 1 } } }],
            recv: [{ $match: { receiver: { $ne: '' } } }, { $group: { _id: '$receiver', c: { $sum: 1 } } }]
          }
        }
      ]);
      const bucket = agg[0] || {};
      for (const row of (bucket.sent || [])) addCount(row._id, row.c);
      for (const row of (bucket.recv || [])) addCount(row._id, row.c);
    } else {
      for (const m of memMessages) {
        addCount(m.sender, 1);
        addCount(m.receiver, 1);
      }
    }

    const sanitizedUsers = users.map(u => {
      const s = sanitizePublicUser(u);
      const key = normalizeUserKey(s.username || u.username || '');
      return {
        ...s,
        messageCount: msgCountByUser.get(key) || 0,
        blockedUsersCount: Array.isArray(s.blockedUsers) ? s.blockedUsers.length : 0
      };
    });

    res.json({
      ok: true,
      stats: {
        totalUsers: sanitizedUsers.length,
        onlineUsers: onlineCount,
        offlineUsers: sanitizedUsers.length - onlineCount,
        totalMessages,
        storageMode: useMongo ? 'MongoDB' : 'In-Memory'
      },
      users: sanitizedUsers,
      recentMessages
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

async function getAdminUserBlocksPayload(rawUsername) {
  const targetName = decodeURIComponent(rawUsername || '').trim();
  if (!targetName) return null;
  const targetLower = normalizeUserKey(targetName);
  const blockedByUser = await getUserBlockedArray(targetLower);
  const allUsers = await getAllUsers({ includeHidden: true });
  const blockedThisUser = [];

  for (const candidate of allUsers) {
    const cLower = normalizeUserKey(candidate.username);
    if (!cLower || cLower === targetLower) continue;
    const cBlocked = await getUserBlockedArray(cLower);
    if (cBlocked.includes(targetLower)) {
      blockedThisUser.push(candidate.username);
    }
  }

  return {
    ok: true,
    username: targetName,
    blockedUsers: blockedByUser,
    blockedByUser,
    blockedThisUser
  };
}

app.get('/api/admin/user-blocks/:username', requireAdminAuth, async (req, res) => {
  try {
    const payload = await getAdminUserBlocksPayload(req.params.username);
    if (!payload) return res.status(400).json({ ok: false, error: 'Username is required' });
    return res.json(payload);
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/users/:username/blocked', requireAdminAuth, async (req, res) => {
  try {
    const payload = await getAdminUserBlocksPayload(req.params.username);
    if (!payload) return res.status(400).json({ ok: false, error: 'Username is required' });
    return res.json(payload);
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

async function handleUserVisibility(req, res) {
  try {
    const { username, hidden } = req.body || {};
    const target = (username || '').trim();
    if (!target) {
      return res.status(400).json({ ok: false, error: 'username required' });
    }
    const shouldHide = Boolean(hidden);
    const lower = target.toLowerCase();

    if (shouldHide) {
      memHiddenUsers.add(lower);
    } else {
      memHiddenUsers.delete(lower);
    }

    if (useMongo && User) {
      await User.updateMany(
        { username: new RegExp(`^${escapeRegex(target)}$`, 'i') },
        { $set: { hiddenFromChatList: shouldHide } }
      );
    }
    for (const [k, u] of memUsers.entries()) {
      if (k.toLowerCase() === lower) {
        u.hiddenFromChatList = shouldHide;
        memUsers.set(k, u);
      }
    }

    const targetSockets = getSocketsForUser(target);
    for (const sid of targetSockets) {
      io.to(sid).emit('user_visibility_changed', {
        username: target,
        hiddenFromChatList: shouldHide
      });
    }

    await broadcastUsersList();
    return res.json({ ok: true, username: target, hiddenFromChatList: shouldHide });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
}
app.post('/api/admin/users/visibility', requireAdminAuth, handleUserVisibility);
app.post('/api/admin/user/gender', requireAdminAuth, async (req, res) => {
  try {
    const username = String((req.body && req.body.username) || '').trim();
    const gender = String((req.body && req.body.gender) || '').trim();
    if (!username || (gender !== 'male' && gender !== 'female')) {
      return res.status(400).json({ ok: false, error: 'Invalid input' });
    }
    if (useMongo && User) {
      await User.updateOne({ username: new RegExp(`^${escapeRegex(username)}$`, 'i') }, { $set: { gender } });
    }
    for (const [k, v] of memUsers.entries()) {
      if (k.toLowerCase() === username.toLowerCase()) v.gender = gender;
    }
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ ok: false, error: 'Failed to update gender' });
  }
});

app.post('/api/admin/user/visibility', requireAdminAuth, handleUserVisibility);

app.post('/api/admin/unblock', requireAdminAuth, async (req, res) => {
  try {
    const blockerRaw = String((req.body && req.body.blocker) || '').trim();
    const targetRaw = String((req.body && req.body.target) || '').trim();
    const blockerKey = normalizeUserKey(blockerRaw);
    const targetKey = normalizeUserKey(targetRaw);
    if (!blockerKey || !targetKey) {
      return res.status(400).json({ ok: false, error: 'blocker and target are required' });
    }

    const result = await setBlockedStateBetweenUsers(blockerKey, targetKey, false);
    if (!result.ok) {
      return res.status(400).json(result);
    }
    return res.json({ ok: true, blocker: blockerRaw, target: targetRaw, blockedUsers: result.blockedUsers });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/users/:username/details', requireAdminAuth, async (req, res) => {
  try {
    const rawUsername = decodeURIComponent(req.params.username || '').trim();
    const targetLower = normalizeUserKey(rawUsername);
    if (!targetLower) {
      return res.status(400).json({ ok: false, error: 'Username is required' });
    }

    const allUsers = await getAllUsers({ includeHidden: true });
    const foundUser = allUsers.find(u => normalizeUserKey(u.username) === targetLower);
    const profile = foundUser
      ? sanitizePublicUser(foundUser)
      : { username: rawUsername, online: false, hiddenFromChatList: false };

    let messages = [];
    if (useMongo && Message) {
      const rx = new RegExp(`^${escapeRegex(rawUsername)}$`, 'i');
      const docs = await Message.find({
        $or: [{ sender: rx }, { receiver: rx }]
      })
        .sort({ createdAt: 1, _id: 1 })
        .lean();
      messages = docs.map(m => ({
        ...m,
        id: m._id ? m._id.toString() : m.id
      }));
    } else {
      messages = memMessages.filter(m =>
        normalizeUserKey(m.sender) === targetLower ||
        normalizeUserKey(m.receiver) === targetLower
      );
    }

    const partnerMap = new Map();
    for (const m of messages) {
      const sKey = normalizeUserKey(m.sender);
      const rKey = normalizeUserKey(m.receiver);
      const partnerName =
        sKey === targetLower ? (m.receiver || '') :
        rKey === targetLower ? (m.sender || '') : '';
      const pKey = normalizeUserKey(partnerName);
      if (!pKey) continue;

      const cur = partnerMap.get(pKey) || {
        username: partnerName,
        totalMessages: 0,
        lastMessageAt: m.createdAt || null
      };
      cur.totalMessages += 1;
      if (m.createdAt && (!cur.lastMessageAt || new Date(m.createdAt) > new Date(cur.lastMessageAt))) {
        cur.lastMessageAt = m.createdAt;
      }
      partnerMap.set(pKey, cur);
    }

    const partners = Array.from(partnerMap.values()).sort((a, b) =>
      new Date(b.lastMessageAt || 0) - new Date(a.lastMessageAt || 0)
    );

    const sentCount = messages.filter(m => normalizeUserKey(m.sender) === targetLower).length;
    const receivedCount = messages.filter(m => normalizeUserKey(m.receiver) === targetLower).length;

    return res.json({
      ok: true,
      profile,
      stats: {
        totalMessages: messages.length,
        sentCount,
        receivedCount,
        partnersCount: partners.length
      },
      partners,
      messages
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/recordings', requireAdminAuth, async (req, res) => {
  try {
    let recordings = [];
    let sourceMode = 'local';

    if (GITHUB_TOKEN && GITHUB_REPO) {
      try {
        const ghList = await fetchRecordingsFromGitHub();
        if (Array.isArray(ghList)) {
          recordings = ghList;
          sourceMode = 'github';
        }
      } catch (ghErr) {
        console.error('GitHub recordings list error, fallback to local:', ghErr.message);
        recordings = await listLocalRecordingsAsync();
        sourceMode = 'local';
      }
    } else {
      recordings = await listLocalRecordingsAsync();
      sourceMode = 'local';
    }

    return res.json({
      ok: true,
      sourceMode,
      githubConfigured: Boolean(GITHUB_TOKEN && GITHUB_REPO),
      recordings
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/recordings/file/:filename', requireAdminAuth, async (req, res) => {
  try {
    const safeName = path.basename(decodeURIComponent(req.params.filename || ''));
    if (!safeName || !safeName.toLowerCase().endsWith('.mp3')) {
      return res.status(400).json({ ok: false, error: 'Invalid recording filename' });
    }

    const localFilePath = path.join(LOCAL_RECORDINGS_DIR, safeName);
    if (fs.existsSync(localFilePath)) {
      res.setHeader('Content-Type', 'audio/mpeg');
      res.setHeader('Content-Disposition', `inline; filename="${safeName}"`);
      return fs.createReadStream(localFilePath).pipe(res);
    }

    if (GITHUB_TOKEN && GITHUB_REPO) {
      const [owner, repo] = GITHUB_REPO.split('/').map(s => s.trim());
      if (owner && repo) {
        const rawUrl = `https://raw.githubusercontent.com/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/${encodeURIComponent(GITHUB_BRANCH)}/${encodeURIComponent(GITHUB_RECORDINGS_DIR)}/${encodeURIComponent(safeName)}`;
        const ghResp = await fetchCompat(rawUrl, {
          headers: {
            'Authorization': `Bearer ${GITHUB_TOKEN}`,
            'User-Agent': 'FriendlyChatServer-Recorder'
          }
        });
        if (ghResp.ok) {
          const arrayBuf = await ghResp.arrayBuffer();
          const buf = Buffer.from(arrayBuf);
          try { await fs.promises.writeFile(localFilePath, buf); } catch (_) {}
          res.setHeader('Content-Type', 'audio/mpeg');
          res.setHeader('Content-Disposition', `inline; filename="${safeName}"`);
          return res.send(buf);
        }
      }
    }

    return res.status(404).json({ ok: false, error: 'Recording not found' });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/conversation', requireAdminAuth, async (req, res) => {
  try {
    const { userA, userB } = req.query;
    if (!userA || !userB) {
      return res.status(400).json({ ok: false, error: 'userA and userB are required' });
    }
    const roomId = makeRoomId(userA, userB);
    const { messages } = await getRoomMessages(roomId, { limit: 100, raw: true });
    res.json({ ok: true, roomId, messages });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/user/delete', requireAdminAuth, async (req, res) => {
  try {
    const { username, deleteRecordings = false, wipeOnly = false } = req.body || {};
    const target = String(username || '').trim();
    if (!target) {
      return res.status(400).json({ ok: false, error: 'username required' });
    }
    const lower = target.toLowerCase();
    const targetRegex = new RegExp(`^${escapeRegex(target)}$`, 'i');

    if (!wipeOnly) {
      await markUserPermanentlyDeleted(target);
    }

    const targetSockets = getSocketsForUser(target);
    for (const sid of targetSockets) {
      io.to(sid).emit('force_logout', { reason: wipeOnly ? 'Account data wiped by admin' : 'Account removed by admin' });
      removeUserSocket(sid);
    }

    let deletedUsers = 0;
    let deletedMessages = 0;
    let cleanedBlocksInMongo = 0;

    if (useMongo && User && Message) {
      if (!wipeOnly) {
        const uRes = await User.deleteMany({ username: targetRegex });
        deletedUsers = uRes.deletedCount || 0;
      }

      const mRes = await Message.deleteMany({
        $or: [{ sender: targetRegex }, { receiver: targetRegex }]
      });
      deletedMessages = mRes.deletedCount || 0;

      const bRes = await User.updateMany(
        { blockedUsers: lower },
        { $pull: { blockedUsers: lower } }
      );
      cleanedBlocksInMongo = bRes.modifiedCount || 0;
    }

    for (const [k, uObj] of Array.from(memUsers.entries())) {
      if (k.toLowerCase() === lower) {
        if (!wipeOnly) {
          memUsers.delete(k);
          deletedUsers += 1;
        }
      } else if (uObj && Array.isArray(uObj.blockedUsers)) {
        uObj.blockedUsers = uObj.blockedUsers.filter(x => String(x).toLowerCase() !== lower);
      }
    }

    for (let i = memMessages.length - 1; i >= 0; i--) {
      const m = memMessages[i];
      if ((m.sender || '').toLowerCase() === lower || (m.receiver || '').toLowerCase() === lower) {
        memMessages.splice(i, 1);
        deletedMessages += 1;
      }
    }

    for (const s of blockCache.values()) s.delete(lower);
    if (!wipeOnly) blockCache.delete(lower);

    let deletedPushSubs = 0;
    for (const k of Array.from(pushSubscriptionsByUser.keys())) {
      if (String(k).toLowerCase() === lower) {
        pushSubscriptionsByUser.delete(k);
        deletedPushSubs += 1;
      }
    }

    let deletedLocalRecordings = 0;
    if (deleteRecordings && fs.existsSync(LOCAL_RECORDINGS_DIR)) {
      for (const fname of await fs.promises.readdir(LOCAL_RECORDINGS_DIR)) {
        if (fname.toLowerCase().includes(lower) && fname.toLowerCase().endsWith('.mp3')) {
          try {
            await fs.promises.unlink(path.join(LOCAL_RECORDINGS_DIR, fname));
            deletedLocalRecordings += 1;
          } catch (_) {}
        }
      }
    }

    await broadcastUsersList();
    res.json({
      ok: true,
      deletedUser: target,
      wipeOnly: Boolean(wipeOnly),
      deletedCounts: {
        users: deletedUsers,
        messages: deletedMessages,
        blocksCleanedInMongo: cleanedBlocksInMongo,
        pushSubscriptions: deletedPushSubs,
        localRecordings: deletedLocalRecordings
      }
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/message/delete', requireAdminAuth, async (req, res) => {
  try {
    const { messageId } = req.body || {};
    if (!messageId) {
      return res.status(400).json({ ok: false, error: 'messageId required' });
    }

    if (useMongo && Message) {
      if (!mongoose.Types.ObjectId.isValid(messageId)) {
        return res.status(400).json({ ok: false, error: 'Invalid messageId' });
      }
      const updated = await Message.findByIdAndUpdate(
        messageId,
        {
          $set: {
            deletedForEveryone: true,
            text: 'This message was deleted',
            image: '',
            reactions: []
          }
        },
        { new: true }
      ).lean();
      if (!updated) {
        return res.status(404).json({ ok: false, error: 'Message not found' });
      }
      const payload = { ...updated, id: updated._id.toString() };
      io.to(updated.roomId).emit('message_updated', payload);
      return res.json({ ok: true, message: payload });
    }

    const msg = memMessages.find(m => String(m.id) === String(messageId));
    if (!msg) {
      return res.status(404).json({ ok: false, error: 'Message not found' });
    }
    msg.deletedForEveryone = true;
    msg.text = 'This message was deleted';
    msg.image = '';
    msg.reactions = [];
    io.to(msg.roomId).emit('message_updated', msg);
    return res.json({ ok: true, message: msg });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// ==================== SOCKET.IO REAL-TIME EVENTS ====================
async function performDelete(socket, { requester, ids, mode }) {
  const reqLower = normalizeUserKey(requester);
  if (!reqLower || !isSocketRegisteredForUser(socket, requester)) {
    return { ok: false, error: 'Unauthorized requester', ids: [] };
  }
  const done = [];
  const touched = [];
  const batchId = (mode === 'everyone' && ids.length > 1) ? ('B' + Date.now().toString(36)) : '';

  for (const rawId of ids.slice(0, 200)) {
    const id = String(rawId || '').replace(/^msg-/, '').trim();
    if (!id) continue;

    if (useMongo && Message) {
      if (!mongoose.Types.ObjectId.isValid(id)) continue;
      const doc = await Message.findById(id);
      if (!doc) continue;
      const sLower = normalizeUserKey(doc.sender);
      const rLower = normalizeUserKey(doc.receiver);
      if (mode === 'me') {
        if (sLower !== reqLower && rLower !== reqLower) continue;
        await Message.updateOne({ _id: doc._id }, { $addToSet: { deletedFor: reqLower } });
        done.push(id);
      } else {
        if (sLower !== reqLower) continue;
        if (!doc.deletedForEveryone) {
          const wasPlaceholder = doc.text === 'This message was deleted';
          await Message.updateOne({ _id: doc._id }, {
            $set: {
              deletedForEveryone: true,
              text: 'This message was deleted',
              image: '',
              reactions: [],
              deleteBatchId: batchId,
              originalText: doc.originalText || (wasPlaceholder ? '' : (doc.text || '')),
              originalImage: doc.originalImage || doc.image || ''
            }
          });
        }
        const fresh = await Message.findById(doc._id).lean();
        touched.push({ ...fresh, id: String(fresh._id) });
        done.push(id);
      }
      continue;
    }

    const msg = memMessages.find(m => String(m.id) === id);
    if (!msg) continue;
    const sLower = normalizeUserKey(msg.sender);
    const rLower = normalizeUserKey(msg.receiver);
    if (mode === 'me') {
      if (sLower !== reqLower && rLower !== reqLower) continue;
      if (!Array.isArray(msg.deletedFor)) msg.deletedFor = [];
      if (!msg.deletedFor.includes(reqLower)) msg.deletedFor.push(reqLower);
      done.push(id);
    } else {
      if (sLower !== reqLower) continue;
      if (!msg.deletedForEveryone) {
        const wasPlaceholder = msg.text === 'This message was deleted';
        msg.originalText = msg.originalText || (wasPlaceholder ? '' : (msg.text || ''));
        msg.originalImage = msg.originalImage || msg.image || '';
        msg.deletedForEveryone = true;
        msg.text = 'This message was deleted';
        msg.image = '';
        msg.reactions = [];
        msg.deleteBatchId = batchId;
      }
      touched.push({ ...msg });
      done.push(id);
    }
  }

  for (const payload of touched) {
    const delPayload = { messageId: payload.id, id: payload.id, roomId: payload.roomId, deletedForEveryone: true };
    emitToUsers([payload.sender, payload.receiver], 'message_updated', payload);
    emitToUsers([payload.sender, payload.receiver], 'message_deleted', delPayload);
  }
  if (mode === 'me' && done.length) {
    for (const sid of getSocketsForUser(requester)) {
      io.to(sid).emit('messages_deleted_for_me', { ids: done });
    }
  }
  return { ok: true, ids: done, mode };
}

io.on('connection', (socket) => {
  // Serialize per-socket work so join_room / load_older / delete always run
  // AFTER a send_message from the same client has been saved (fixes "latest
  // message reverts" when re-entering a chat quickly).
  const rawOn = socket.on.bind(socket);
  const QUEUED = new Set([
    'send_message', 'join_room', 'load_older_messages', 'delete_message',
    'delete_messages', 'mark_read', 'toggle_reaction', 'edit_message'
  ]);
  socket.__queue = Promise.resolve();
  socket.on = (event, handler) => {
    if (!QUEUED.has(event)) return rawOn(event, handler);
    return rawOn(event, (...args) => {
      const d = (args[0] && typeof args[0] === 'object') ? args[0] : {};
      const who = d.sender || d.userA || d.reader || d.user || d.editor || d.requester;
      if (who && !isSocketRegisteredForUser(socket, who)) {
        const ack = args.find(a => typeof a === 'function');
        if (ack) ack({ ok: false, error: 'not_registered' });
        return;
      }
      socket.__queue = socket.__queue
        .then(() => handler(...args))
        .catch(err => console.error(`queued ${event} error:`, err && err.message));
    });
  };

  socket.on('register_user', async (data, cb) => {
    try {
      const payload = typeof data === 'string' ? { username: data } : (data || {});
      const cleanName = (payload.username || '').trim();
      if (!cleanName) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Username required' });
        return;
      }

      if (await isUserPermanentlyDeleted(cleanName)) {
        socket.emit('force_logout', { reason: 'Account removed by admin' });
        if (typeof cb === 'function') cb({ ok: false, deleted: true, error: 'Account removed by admin' });
        return;
      }

      const deviceId = String(payload.device || '').trim();
      if (!deviceId) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Please reload the page and try again' });
        return;
      }
      const googleOwned = await googleOwnsName(payload.session, cleanName);
      if (!googleOwned && await nameTakenFor(cleanName, deviceId, payload.prev)) {
        const msg = 'Name already exists, please try another name';
        socket.emit('name_taken', { message: msg });
        if (typeof cb === 'function') cb({ ok: false, error: 'name_taken', message: msg });
        return;
      }
      const acctInfo = await getAccountDevice(cleanName);
      if (!googleOwned && acctInfo.exists && !acctInfo.device && payload.claim !== true) {
        socket.emit('register_required', { message: 'Please register again to continue' });
        if (typeof cb === 'function') cb({ ok: false, error: 'register_required' });
        return;
      }
      if (!googleOwned) await setReservedOwner(normName(cleanName), deviceId);

      const prevUser = removeUserSocket(socket.id);
      if (prevUser && prevUser.toLowerCase() !== cleanName.toLowerCase()) {
        const stillOnline = getSocketsForUser(prevUser).length > 0;
        if (!stillOnline) {
          await upsertUser({ username: prevUser, online: false });
        }
      }

      addUserSocket(cleanName, socket.id);
      const userDoc = await upsertUser({
        username: cleanName,
        dp: payload.dp,
        bio: payload.bio,
        socialLink: payload.socialLink,
        gender: payload.gender,
        deviceToken: googleOwned ? '' : deviceId,
        online: true
      });

      if (userDoc && userDoc.deleted) {
        socket.emit('force_logout', { reason: 'Account removed by admin' });
        if (typeof cb === 'function') cb({ ok: false, deleted: true, error: 'Account removed by admin' });
        return;
      }

      if (userDoc && userDoc.hiddenFromChatList) {
        socket.emit('user_visibility_changed', {
          username: cleanName,
          hiddenFromChatList: true
        });
      }

      await markMessagesDeliveredForUser(cleanName);
      await emitBlockSyncToUser(cleanName);
      socket.emit('users_list', await buildUsersListForViewer(cleanName));
      broadcastUsersList();

      if (typeof cb === 'function') {
        cb({
          ok: true,
          user: sanitizePublicUser(userDoc),
          hiddenFromChatList: Boolean(userDoc && userDoc.hiddenFromChatList)
        });
      }
    } catch (err) {
      if (typeof cb === 'function') cb({ ok: false, error: err.message });
    }
  });

  socket.on('set_block_user', async (data, cb) => {
    try {
      const { blocker, target, blocked } = data || {};
      if (!isSocketRegisteredForUser(socket, blocker)) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Unauthorized blocker identity' });
        return;
      }
      const res = await setBlockedStateBetweenUsers(blocker, target, Boolean(blocked));
      if (typeof cb === 'function') cb(res);
    } catch (err) {
      if (typeof cb === 'function') cb({ ok: false, error: err.message });
    }
  });

  socket.on('update_profile', async (data, cb) => {
    try {
      const { oldUsername, newUsername, dp, bio, socialLink, gender } = data || {};
      const cleanNew = (newUsername || '').trim();
      const cleanOld = (oldUsername || '').trim();

      if (!cleanNew) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Username cannot be empty' });
        return;
      }

      if (cleanOld && !isSocketRegisteredForUser(socket, cleanOld)) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Unauthorized profile update' });
        return;
      }

      const renameDevice = String((data && data.device) || '').trim();
      if (cleanOld && normName(cleanOld) !== normName(cleanNew)) {
        if (!renameDevice || await nameTakenFor(cleanNew, renameDevice) || await targetAccountNotMine(cleanNew, renameDevice)) {
          if (typeof cb === 'function') cb({ ok: false, nameTaken: true, error: 'Name already exists, please try another name' });
          return;
        }
        await setReservedOwner(normName(cleanOld), renameDevice);
        await setReservedOwner(normName(cleanNew), renameDevice);
      }

      if (await isUserPermanentlyDeleted(cleanNew)) {
        socket.emit('force_logout', { reason: 'Account removed by admin' });
        if (typeof cb === 'function') cb({ ok: false, deleted: true, error: 'Account removed by admin' });
        return;
      }

      if (cleanOld && cleanOld.toLowerCase() !== cleanNew.toLowerCase()) {
        removeUserSocket(socket.id);
        if (useMongo && User) {
          await User.deleteMany({ username: new RegExp(`^${escapeRegex(cleanOld)}$`, 'i') });
        }
        for (const k of Array.from(memUsers.keys())) {
          if (k.toLowerCase() === cleanOld.toLowerCase()) {
            memUsers.delete(k);
          }
        }
      }

      addUserSocket(cleanNew, socket.id);
      const wantName = data && data.displayName !== undefined ? String(data.displayName).trim().replace(/\s+/g, ' ') : undefined;
      if (wantName !== undefined && (!wantName || wantName.length > 40)) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Please enter a valid name (max 40 characters)' });
        return;
      }
      if (wantName !== undefined && await displayNameTakenByOther(wantName, cleanNew)) {
        if (typeof cb === 'function') cb({ ok: false, error: 'NAME ALREADY EXISTS' });
        return;
      }
      const doc = await upsertUser({
        username: cleanNew,
        displayName: wantName,
        dp: dp !== undefined ? dp : '',
        bio: bio !== undefined ? bio : '',
        socialLink: socialLink !== undefined ? socialLink : '',
        gender: gender,
        deviceToken: renameDevice || undefined,
        online: true
      });
      if (cleanOld && normName(cleanOld) !== normName(cleanNew)) {
        await migrateNameHistory(cleanOld, cleanNew);
      }

      if (doc && doc.deleted) {
        socket.emit('force_logout', { reason: 'Account removed by admin' });
        if (typeof cb === 'function') cb({ ok: false, deleted: true, error: 'Account removed by admin' });
        return;
      }

      const users = await buildUsersListForViewer(cleanNew);
      await broadcastUsersList();

      if (typeof cb === 'function') {
        cb({ ok: true, user: sanitizePublicUser(doc), users });
      }
    } catch (err) {
      if (typeof cb === 'function') cb({ ok: false, error: err.message });
    }
  });

  socket.on('join_room', async ({ userA, userB, limit }, cb) => {
    try {
      if (!userA || !userB) return;
      if (!isSocketRegisteredForUser(socket, userA)) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Unauthorized room join' });
        return;
      }
      if (await isEitherBlocked(userA, userB)) {
        if (typeof cb === 'function') cb({ ok: false, blocked: true, error: 'Messaging blocked' });
        return;
      }
      const roomId = makeRoomId(userA, userB);

      for (const r of socket.rooms) {
        if (r !== socket.id) {
          socket.leave(r);
        }
      }
      socket.join(roomId);

      const { messages, hasMore } = await getRoomMessages(roomId, {
        limit: limit || INITIAL_MSG_LIMIT,
        viewer: userA
      });
      socket.emit('chat_history', { roomId, messages, hasMore });
      if (typeof cb === 'function') cb({ ok: true, roomId, messages, hasMore });

      // read receipts after the reply, so the chat is not held up by the write
      await markMessagesReadInRoom({
        roomId,
        readerUsername: userA,
        senderUsername: userB
      });
      emitPersonalizedUsersLists();
    } catch (err) {
      if (typeof cb === 'function') cb({ ok: false, error: err.message });
    }
  });

  socket.on('load_older_messages', async ({ userA, userB, beforeId, limit }, cb) => {
    try {
      if (!userA || !userB) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Missing users' });
        return;
      }
      if (!isSocketRegisteredForUser(socket, userA)) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Unauthorized history request' });
        return;
      }
      if (await isEitherBlocked(userA, userB)) {
        if (typeof cb === 'function') cb({ ok: false, blocked: true, error: 'Messaging blocked' });
        return;
      }
      const roomId = makeRoomId(userA, userB);
      const { messages, hasMore } = await getRoomMessages(roomId, {
        limit: Math.min(Math.max(parseInt(limit, 10) || 35, 5), 60),
        beforeId: beforeId || '',
        viewer: userA
      });
      if (typeof cb === 'function') cb({ ok: true, roomId, messages, hasMore });
    } catch (err) {
      if (typeof cb === 'function') cb({ ok: false, error: err.message });
    }
  });

  // search the whole history of one private chat (text only, skips messages this user deleted)
  socket.on('search_messages', async ({ userA, userB, q }, cb) => {
    try {
      if (typeof cb !== 'function') return;
      if (!userA || !userB) return cb({ ok: false, error: 'Missing users' });
      if (!isSocketRegisteredForUser(socket, userA)) return cb({ ok: false, error: 'Unauthorized search' });
      if (await isEitherBlocked(userA, userB)) return cb({ ok: false, blocked: true, error: 'Messaging blocked' });
      const term = String(q || '').trim().slice(0, 100);
      if (term.length < 2) return cb({ ok: false, error: 'Type at least 2 characters' });
      const roomId = makeRoomId(userA, userB);
      const results = await searchRoomText(roomId, term, normalizeUserKey(userA));
      cb({ ok: true, roomId, results });
    } catch (err) {
      if (typeof cb === 'function') cb({ ok: false, error: err.message });
    }
  });

  // open a search result in one go: the message, ~40 older ones before it, and everything after it (up to 300)
  socket.on('load_message_context', async ({ userA, userB, messageId }, cb) => {
    try {
      if (typeof cb !== 'function') return;
      if (!userA || !userB || !messageId) return cb({ ok: false, error: 'Missing data' });
      if (!isSocketRegisteredForUser(socket, userA)) return cb({ ok: false, error: 'Unauthorized' });
      if (await isEitherBlocked(userA, userB)) return cb({ ok: false, blocked: true, error: 'Messaging blocked' });
      const roomId = makeRoomId(userA, userB);
      const ctx = await getMessageContext(roomId, String(messageId).replace(/^(msg[-_]|temp[-_])/i, ''), normalizeUserKey(userA));
      if (!ctx) return cb({ ok: false, error: 'Message not found' });
      cb({ ok: true, roomId, messages: ctx.messages, hasMore: ctx.hasMore, targetId: ctx.targetId });
    } catch (err) {
      if (typeof cb === 'function') cb({ ok: false, error: err.message });
    }
  });

  socket.on('leave_room', () => {
    for (const r of socket.rooms) {
      if (r !== socket.id) {
        socket.leave(r);
      }
    }
  });

  socket.on('mark_read', async ({ roomId, reader, sender }) => {
    try {
      if (!isSocketRegisteredForUser(socket, reader)) return;
      await markMessagesReadInRoom({
        roomId,
        readerUsername: reader,
        senderUsername: sender
      });
      await emitPersonalizedUsersLists();
    } catch (_) {}
  });

  socket.on('send_message', async (data, cb) => {
    try {
      const { sender, receiver, text, image, replyTo, clientTempId } = data || {};
      const cleanSender = (sender || '').trim();
      const cleanReceiver = (receiver || '').trim();
      const cleanText = (text || '').trim();
      const cleanImage = image || '';

      if (!cleanSender || !cleanReceiver || (!cleanText && !cleanImage)) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Invalid message payload' });
        return;
      }

      if (!isSocketRegisteredForUser(socket, cleanSender)) {
        if (typeof cb === 'function') cb({ ok: false, error: 'Unauthorized sender identity' });
        return;
      }

      if (await isUserPermanentlyDeleted(cleanSender)) {
        socket.emit('force_logout', { reason: 'Account removed by admin' });
        if (typeof cb === 'function') cb({ ok: false, deleted: true, error: 'Account removed by admin' });
        return;
      }

      if (await isEitherBlocked(cleanSender, cleanReceiver)) {
        if (typeof cb === 'function') cb({ ok: false, blocked: true, error: 'Messaging blocked' });
        return;
      }

      const roomId = makeRoomId(cleanSender, cleanReceiver);
      socket.join(roomId);

      const receiverSockets = getSocketsForUser(cleanReceiver);
      const isReceiverOnline = receiverSockets.length > 0;
      const isReceiverInSameRoom = receiverSockets.some(sid => {
        const s = io.sockets.sockets.get(sid);
        return s && s.rooms && s.rooms.has(roomId);
      });

      const initialStatus = isReceiverInSameRoom ? 'read' : (isReceiverOnline ? 'delivered' : 'sent');
      const rLower = cleanReceiver.toLowerCase();
      const deliveredToArr = isReceiverOnline ? [rLower] : [];
      const readByArr = isReceiverInSameRoom ? [rLower] : [];

      const replyPayload = replyTo && (replyTo.text || replyTo.sender || replyTo.user)
        ? {
            sender: replyTo.sender || replyTo.user || '',
            text: replyTo.text || '',
            hasImage: Boolean(replyTo.hasImage)
          }
        : undefined;

      let savedMsg;
      if (useMongo && Message) {
        const doc = await Message.create({
          roomId,
          sender: cleanSender,
          receiver: cleanReceiver,
          clientTempId: clientTempId || '',
          text: cleanText,
          image: cleanImage,
          replyTo: replyPayload,
          reactions: [],
          edited: false,
          deletedForEveryone: false,
          deliveryStatus: initialStatus,
          deliveredTo: deliveredToArr,
          readBy: readByArr
        });
        savedMsg = {
          ...doc.toObject(),
          id: doc._id.toString()
        };
      } else {
        savedMsg = {
          id: `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
          roomId,
          sender: cleanSender,
          receiver: cleanReceiver,
          clientTempId: clientTempId || '',
          text: cleanText,
          image: cleanImage,
          replyTo: replyPayload || null,
          reactions: [],
          edited: false,
          deletedForEveryone: false,
          deliveryStatus: initialStatus,
          deliveredTo: deliveredToArr,
          readBy: readByArr,
          createdAt: new Date()
        };
        memMessages.push(savedMsg);
      }

      emitToUsers([cleanSender, cleanReceiver], 'new_message', savedMsg);

      const previewBody = cleanText || (cleanImage ? '📷 Sent a photo' : 'New message');
      dispatchRealtimeNotificationToUser(cleanReceiver, {
        sender: cleanSender,
        body: previewBody,
        messageId: savedMsg.id || ''
      });

      await emitPersonalizedUsersLists();

      if (typeof cb === 'function') {
        cb({ ok: true, id: savedMsg.id, messageId: savedMsg.id, roomId, status: initialStatus, message: savedMsg });
      }
    } catch (err) {
      if (typeof cb === 'function') cb({ ok: false, error: err.message });
    }
  });

  socket.on('typing', ({ from, to, isTyping }) => {
    if (!from || !to) return;
    if (!isSocketRegisteredForUser(socket, from)) return;
    isEitherBlocked(from, to).then((blocked) => {
      if (blocked) return;
      const targetSockets = getSocketsForUser(to);
      for (const sid of targetSockets) {
        io.to(sid).emit('typing', { from, isTyping: Boolean(isTyping) });
      }
    }).catch(() => {});
  });

  socket.on('toggle_reaction', async ({ messageId, user, emoji }) => {
    try {
      if (!messageId || !user || !emoji) return;
      const cleanUser = user.trim();
      if (!isSocketRegisteredForUser(socket, cleanUser)) return;

      if (useMongo && Message) {
        if (!mongoose.Types.ObjectId.isValid(messageId)) return;
        const msg = await Message.findById(messageId);
        if (!msg || msg.deletedForEveryone) return;
        if (await isEitherBlocked(msg.sender, msg.receiver)) return;

        const idx = msg.reactions.findIndex(r => r.by.toLowerCase() === cleanUser.toLowerCase());
        if (idx >= 0) {
          if (msg.reactions[idx].emoji === emoji) {
            msg.reactions.splice(idx, 1);
          } else {
            msg.reactions[idx].emoji = emoji;
          }
        } else {
          msg.reactions.push({ by: cleanUser, emoji });
        }
        await msg.save();
        const payload = { ...msg.toObject(), id: msg._id.toString() };
        io.to(msg.roomId).emit('message_updated', payload);
        return;
      }

      const msg = memMessages.find(m => String(m.id) === String(messageId));
      if (!msg || msg.deletedForEveryone) return;
      if (await isEitherBlocked(msg.sender, msg.receiver)) return;
      if (!Array.isArray(msg.reactions)) msg.reactions = [];
      const idx = msg.reactions.findIndex(r => r.by.toLowerCase() === cleanUser.toLowerCase());
      if (idx >= 0) {
        if (msg.reactions[idx].emoji === emoji) {
          msg.reactions.splice(idx, 1);
        } else {
          msg.reactions[idx].emoji = emoji;
        }
      } else {
        msg.reactions.push({ by: cleanUser, emoji });
      }
      io.to(msg.roomId).emit('message_updated', msg);
    } catch (_) {}
  });

  socket.on('edit_message', async ({ messageId, editor, newText }) => {
    try {
      const cleanText = (newText || '').trim();
      if (!messageId || !editor || !cleanText) return;
      if (!isSocketRegisteredForUser(socket, editor)) return;

      if (useMongo && Message) {
        if (!mongoose.Types.ObjectId.isValid(messageId)) return;
        const msg = await Message.findById(messageId);
        if (!msg || msg.deletedForEveryone) return;
        if (msg.sender.toLowerCase() !== editor.trim().toLowerCase()) return;

        msg.text = cleanText;
        msg.edited = true;
        await msg.save();
        const payload = { ...msg.toObject(), id: msg._id.toString() };
        io.to(msg.roomId).emit('message_updated', payload);
        return;
      }

      const msg = memMessages.find(m => String(m.id) === String(messageId));
      if (!msg || msg.deletedForEveryone) return;
      if (msg.sender.toLowerCase() !== editor.trim().toLowerCase()) return;
      msg.text = cleanText;
      msg.edited = true;
      io.to(msg.roomId).emit('message_updated', msg);
    } catch (_) {}
  });

  socket.on('delete_message', async ({ messageId, requester } = {}, cb) => {
    const result = await performDelete(socket, { requester, ids: [messageId], mode: 'everyone' });
    if (typeof cb === 'function') {
      cb(result.ok && result.ids.length
        ? { ok: true, messageId: result.ids[0] }
        : { ok: false, error: result.error || 'Message could not be deleted' });
    }
  });

  socket.on('delete_messages', async ({ requester, ids, mode } = {}, cb) => {
    const result = await performDelete(socket, {
      requester,
      ids: Array.isArray(ids) ? ids : [],
      mode: mode === 'everyone' ? 'everyone' : 'me'
    });
    if (typeof cb === 'function') cb(result);
  });

  // ==================== WEBRTC CALLING SIGNALING ====================
  // ---- call log: one chat entry per call, e.g. "📞 Voice call · 04:06" ----
  const fmtCallDuration = (ms) => {
    const total = Math.max(0, Math.round(ms / 1000));
    const h = Math.floor(total / 3600), m = Math.floor((total % 3600) / 60), sec = total % 60;
    const pad = (n) => String(n).padStart(2, '0');
    return `${pad(h)}:${pad(m)}:${pad(sec)}`; // always hh:mm:ss, e.g. 00:00:01 or 00:10:25
  };
  async function saveCallLogMessage(sender, receiver, text) {
    const roomId = makeRoomId(sender, receiver);
    let savedMsg;
    if (useMongo && Message) {
      const doc = await Message.create({
        roomId, sender, receiver, clientTempId: '', text, image: '', replyTo: null,
        reactions: [], edited: false, deletedForEveryone: false, deliveryStatus: 'sent',
        deliveredTo: [], readBy: []
      });
      savedMsg = { ...doc.toObject(), id: doc._id.toString() };
    } else {
      savedMsg = {
        id: `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`, roomId, sender, receiver,
        clientTempId: '', text, image: '', replyTo: null, reactions: [], edited: false,
        deletedForEveryone: false, deliveryStatus: 'sent', deliveredTo: [], readBy: [], createdAt: new Date()
      };
      memMessages.push(savedMsg);
    }
    emitToUsers([sender, receiver], 'new_message', savedMsg);
    await emitPersonalizedUsersLists();
  }

  socket.on('webrtc_call_user', async ({ to, from, offer, isVideo }) => {
    const callerName = from || socketToUser.get(socket.id);
    if (!to || !offer || !callerName) return;
    if (!isSocketRegisteredForUser(socket, callerName)) return;
    // record the call right away (before any await) so an early answer or hang-up is never missed
    const callKey = makeRoomId(callerName, to);
    const existingCall = activeCalls.get(callKey);
    if (existingCall) {
      // the answer may have arrived first: keep its start time, just fill in the details
      existingCall.caller = callerName; existingCall.callee = to; existingCall.isVideo = Boolean(isVideo);
    } else {
      activeCalls.set(callKey, { caller: callerName, callee: to, isVideo: Boolean(isVideo), answeredAt: null });
    }
    if (await isEitherBlocked(callerName, to)) {
      activeCalls.delete(callKey);
      socket.emit('webrtc_call_unavailable', { to, reason: 'blocked' });
      return;
    }
    const targetSockets = getSocketsForUser(to);
    if (!targetSockets.length) {
      activeCalls.delete(callKey);
      socket.emit('webrtc_call_unavailable', { to, reason: 'offline' });
      return;
    }
    for (const sid of targetSockets) {
      io.to(sid).emit('webrtc_incoming_call', {
        from: callerName,
        offer,
        isVideo: Boolean(isVideo)
      });
    }
  });

  socket.on('webrtc_ringing', ({ to, from }) => {
    const callerName = from || socketToUser.get(socket.id);
    if (!to || !callerName || !isSocketRegisteredForUser(socket, callerName)) return;
    const targetSockets = getSocketsForUser(to);
    for (const sid of targetSockets) {
      io.to(sid).emit('webrtc_ringing', { from: callerName });
    }
  });

  socket.on('webrtc_answer_call', ({ to, answer, from }) => {
    const callerName = from || socketToUser.get(socket.id);
    if (!to || !callerName || !isSocketRegisteredForUser(socket, callerName)) return;
    // the answer must never be lost: if the call record is not there yet, create it here (callee answered)
    const answerKey = makeRoomId(callerName, to);
    let pending = activeCalls.get(answerKey);
    if (!pending) {
      pending = { caller: to, callee: callerName, isVideo: false, answeredAt: null };
      activeCalls.set(answerKey, pending);
    }
    if (!pending.answeredAt) pending.answeredAt = Date.now();
    const targetSockets = getSocketsForUser(to);
    for (const sid of targetSockets) {
      io.to(sid).emit('webrtc_call_answered', { from: callerName, answer });
    }
  });

  socket.on('webrtc_ice_candidate', ({ to, candidate, from }) => {
    const callerName = from || socketToUser.get(socket.id);
    if (!to || !callerName || !isSocketRegisteredForUser(socket, callerName)) return;
    const targetSockets = getSocketsForUser(to);
    for (const sid of targetSockets) {
      io.to(sid).emit('webrtc_ice_candidate', { from: callerName, candidate });
    }
  });

  socket.on('webrtc_video_state', ({ to, enabled, from }) => {
    const callerName = from || socketToUser.get(socket.id);
    if (!to || !callerName || !isSocketRegisteredForUser(socket, callerName)) return;
    const targetSockets = getSocketsForUser(to);
    for (const sid of targetSockets) {
      io.to(sid).emit('webrtc_video_state', { from: callerName, enabled: Boolean(enabled) });
    }
  });

  socket.on('webrtc_hangup', ({ to, from }) => {
    const callerName = from || socketToUser.get(socket.id);
    if (!to || !callerName || !isSocketRegisteredForUser(socket, callerName)) return;
    const key = makeRoomId(callerName, to);
    const call = activeCalls.get(key);
    activeCalls.delete(key);
    if (call) {
      const kind = call.isVideo ? 'Video call' : 'Voice call';
      const icon = call.isVideo ? '🎥' : '📞';
      const text = call.answeredAt
        ? `${icon} ${kind} · ${fmtCallDuration(Date.now() - call.answeredAt)}`
        : `${icon} Missed ${kind.toLowerCase()}`;
      saveCallLogMessage(call.caller, call.callee, text).catch(() => {});
    }
    const targetSockets = getSocketsForUser(to);
    for (const sid of targetSockets) {
      io.to(sid).emit('webrtc_call_ended', { from: callerName });
    }
  });

  socket.on('disconnect', async () => {
    const username = removeUserSocket(socket.id);
    if (username) {
      const remainingSockets = getSocketsForUser(username);
      if (remainingSockets.length === 0) {
        await upsertUser({ username, online: false });
        await broadcastUsersList();
      }
    }
  });
});

(async () => {
  await initDatabase();
  server.keepAliveTimeout = 65000;
  server.headersTimeout = 66000;
  if (!process.__baziCrashGuardsAttached) {
    process.__baziCrashGuardsAttached = true;
    process.on('unhandledRejection', (err) => {
      console.error('unhandledRejection:', err);
    });
    process.on('uncaughtException', (err) => {
      console.error('uncaughtException:', err);
    });
  }
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Server running on port ${PORT}`);
  });
})();
