const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mongoose = require('mongoose');
const path = require('path');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 8 * 1024 * 1024,
  cors: { origin: '*', methods: ['GET', 'POST'] }
});

const PORT = process.env.PORT || 3000;
const MONGO_URI = process.env.MONGO_URI || process.env.MONGODB_URI || '';

const DEFAULT_ADMIN_USER = process.env.AUTH_USERNAME || 'BaziGarr';
const DEFAULT_ADMIN_PASS = process.env.AUTH_PASSWORD || 'Root@hckrr@';
const ADMIN_TOKEN_SECRET = process.env.ADMIN_TOKEN_SECRET || crypto.randomBytes(24).toString('hex');

const INITIAL_MSG_LIMIT = 40;
const OLDER_MSG_LIMIT = 40;

app.use(express.json({ limit: '10mb' }));
app.use(express.static(__dirname));

function escapeRegex(str) {
  return String(str).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function makeRoomId(userA, userB) {
  return [String(userA).trim(), String(userB).trim()]
    .sort((a, b) => a.localeCompare(b, undefined, { sensitivity: 'base' }))
    .join('__');
}

function sanitizePublicUser(u) {
  return {
    username: u.username,
    dp: u.dp || '',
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

function normalizeUserKey(name) {
  return String(name || '').trim().toLowerCase();
}

async function getUserBlockedArray(username) {
  const key = normalizeUserKey(username);
  if (!key) return [];
  if (useMongo) {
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

  for (const [k, u] of memUsers.entries()) {
    if (k.toLowerCase() === blockerKey || normalizeUserKey(u.username) === blockerKey) {
      u.blockedUsers = nextList;
      memUsers.set(k, u);
    }
  }

  if (useMongo) {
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

  await emitPersonalizedUsersLists();
  return { ok: true, blocker: blockerKey, target: targetKey, blocked: Boolean(shouldBlock), blockedUsers: nextList };
}

async function isPairBlocked(userA, userB) {
  const aKey = normalizeUserKey(userA);
  const bKey = normalizeUserKey(userB);
  if (!aKey || !bKey) return false;
  const aBlocked = await getUserBlockedArray(aKey);
  if (aBlocked.includes(bKey)) return true;
  const bBlocked = await getUserBlockedArray(bKey);
  if (bBlocked.includes(aKey)) return true;
  return false;
}

const userSchema = new mongoose.Schema(
  {
    username: { type: String, required: true, unique: true, trim: true },
    password: { type: String, default: '' },
    dp: { type: String, default: '' },
    bio: { type: String, default: '' },
    socialLink: { type: String, default: '' },
    hiddenFromChatList: { type: Boolean, default: false },
    blockedUsers: { type: [String], default: [] },
    online: { type: Boolean, default: false },
    lastSeen: { type: Date, default: Date.now }
  },
  { timestamps: true }
);

const deletedUserSchema = new mongoose.Schema(
  {
    usernameLower: { type: String, required: true, unique: true, lowercase: true, trim: true },
    username: { type: String, required: true, trim: true },
    removedBy: { type: String, default: 'BaziGarr 🚀' },
    deletedAt: { type: Date, default: Date.now }
  },
  { timestamps: true }
);

const messageSchema = new mongoose.Schema(
  {
    roomId: { type: String, required: true, index: true },
    sender: { type: String, required: true, trim: true },
    receiver: { type: String, required: true, trim: true },
    text: { type: String, default: '' },
    image: { type: String, default: '' },
    replyTo: {
      sender: { type: String, default: '' },
      text: { type: String, default: '' },
      hasImage: { type: Boolean, default: false }
    },
    edited: { type: Boolean, default: false },
    deletedForEveryone: { type: Boolean, default: false },
    originalText: { type: String, default: '' },
    originalImage: { type: String, default: '' },
    originalReactions: [
      {
        by: { type: String, required: true },
        emoji: { type: String, required: true }
      }
    ],
    deliveredTo: { type: [String], default: [] },
    readBy: { type: [String], default: [] },
    reactions: [
      {
        by: { type: String, required: true },
        emoji: { type: String, required: true }
      }
    ]
  },
  { timestamps: true }
);

messageSchema.index({ roomId: 1, createdAt: -1 });

const aliasSchema = new mongoose.Schema(
  {
    oldNameLower: { type: String, required: true, unique: true, lowercase: true, trim: true },
    currentUsername: { type: String, required: true, trim: true }
  },
  { timestamps: true }
);

const User = mongoose.model('User', userSchema);
const DeletedUserNotice = mongoose.model('DeletedUserNotice', deletedUserSchema);
const Message = mongoose.model('Message', messageSchema);
const UserAlias = mongoose.model('UserAlias', aliasSchema);

const memUsers = new Map();
const memDeletedUsers = new Map();
const memMessages = [];
let memIdCounter = 1;

const userSockets = new Map();
const socketToUser = new Map();
const recentRenames = new Map();
const memAliases = new Map();
const userActiveRoom = new Map();

function createAdminToken(username) {
  const payload = Buffer.from(
    JSON.stringify({ u: username, exp: Date.now() + 24 * 60 * 60 * 1000 })
  ).toString('base64url');
  const sig = crypto.createHmac('sha256', ADMIN_TOKEN_SECRET).update(payload).digest('base64url');
  return `${payload}.${sig}`;
}

function verifyAdminToken(token) {
  if (!token || typeof token !== 'string') return false;
  const parts = token.split('.');
  if (parts.length !== 2) return false;
  const [payload, sig] = parts;
  const expectedSig = crypto.createHmac('sha256', ADMIN_TOKEN_SECRET).update(payload).digest('base64url');
  if (sig.length !== expectedSig.length || !crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expectedSig))) {
    return false;
  }
  try {
    const data = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    return Boolean(data && data.u && data.exp && Date.now() < data.exp);
  } catch (_) {
    return false;
  }
}

function requireAdminAuth(req, res, next) {
  const authHeader = req.headers.authorization || '';
  const bearerToken = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';
  const bodyToken = (req.body && req.body.adminToken) || '';
  const queryToken = (req.query && req.query.adminToken) || '';
  const token = bearerToken || bodyToken || queryToken;

  if (!verifyAdminToken(token)) {
    return res.status(401).json({ ok: false, error: 'Unauthorized admin session' });
  }
  return next();
}

async function ensureDefaultCredentials() {
  const targetName = DEFAULT_ADMIN_USER;
  const targetPass = DEFAULT_ADMIN_PASS;

  const existingMem = Array.from(memUsers.values()).find(
    u => (u.username || '').toLowerCase() === targetName.toLowerCase()
  );
  if (existingMem) {
    existingMem.username = targetName;
    existingMem.password = targetPass;
    memUsers.set(targetName, existingMem);
  } else {
    memUsers.set(targetName, {
      username: targetName,
      password: targetPass,
      dp: '',
      bio: '',
      socialLink: '',
      hiddenFromChatList: false,
      blockedUsers: [],
      online: false,
      lastSeen: new Date()
    });
  }

  if (useMongo) {
    try {
      await User.findOneAndUpdate(
        { username: new RegExp(`^${escapeRegex(targetName)}$`, 'i') },
        {
          $set: { username: targetName, password: targetPass },
          $setOnInsert: {
            dp: '',
            bio: '',
            socialLink: '',
            hiddenFromChatList: false,
            blockedUsers: [],
            online: false,
            lastSeen: new Date()
          }
        },
        { upsert: true, new: true }
      );
    } catch (err) {
      console.error('ensureDefaultCredentials error:', err.message);
    }
  }
}

async function verifyCredentials(username, password) {
  const clean = (username || '').trim();
  const pass = typeof password === 'string' ? password : '';
  if (!clean) return { ok: false, error: 'Username required' };

  if (clean.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase()) {
    if (pass && pass !== DEFAULT_ADMIN_PASS) {
      return { ok: false, error: 'Invalid password for BaziGarr' };
    }
    return { ok: true, username: DEFAULT_ADMIN_USER };
  }

  if (useMongo) {
    const found = await User.findOne({
      username: { $regex: `^${escapeRegex(clean)}$`, $options: 'i' }
    }).lean();
    if (found && found.password && found.password !== pass) {
      return { ok: false, error: 'Invalid password' };
    }
    return { ok: true, username: found ? found.username : clean };
  }

  for (const u of memUsers.values()) {
    if (u.username.toLowerCase() === clean.toLowerCase()) {
      if (u.password && u.password !== pass) {
        return { ok: false, error: 'Invalid password' };
      }
      return { ok: true, username: u.username };
    }
  }

  return { ok: true, username: clean };
}

async function checkDeletedNotice(username) {
  const clean = (username || '').trim();
  if (!clean) return null;
  const lower = clean.toLowerCase();

  if (useMongo) {
    try {
      const doc = await DeletedUserNotice.findOne({ usernameLower: lower }).lean();
      if (doc) {
        return {
          username: doc.username || clean,
          removedBy: doc.removedBy || 'BaziGarr 🚀',
          deletedAt: doc.deletedAt
        };
      }
    } catch (_) {}
  }

  if (memDeletedUsers.has(lower)) {
    return memDeletedUsers.get(lower);
  }
  return null;
}

async function markUserAsDeletedNotice(username) {
  const clean = (username || '').trim();
  if (!clean) return;
  const lower = clean.toLowerCase();
  const record = {
    usernameLower: lower,
    username: clean,
    removedBy: 'BaziGarr 🚀',
    deletedAt: new Date()
  };
  memDeletedUsers.set(lower, record);

  if (useMongo) {
    try {
      await DeletedUserNotice.findOneAndUpdate(
        { usernameLower: lower },
        { $set: record },
        { upsert: true, new: true }
      );
    } catch (_) {}
  }
}

async function clearDeletedNotice(username) {
  const clean = (username || '').trim();
  if (!clean) return;
  const lower = clean.toLowerCase();
  memDeletedUsers.delete(lower);

  if (useMongo) {
    try {
      await DeletedUserNotice.deleteOne({ usernameLower: lower });
    } catch (_) {}
  }
}

async function recordRenameAlias(oldUsername, newUsername) {
  const oldClean = (oldUsername || '').trim();
  const newClean = (newUsername || '').trim();
  if (!oldClean || !newClean) return;
  const oldLower = oldClean.toLowerCase();
  const newLower = newClean.toLowerCase();
  if (oldLower === newLower) return;

  memAliases.set(oldLower, newClean);
  for (const [k, v] of Array.from(memAliases.entries())) {
    if (String(v).toLowerCase() === oldLower || k === newLower) {
      if (k === newLower) {
        memAliases.delete(k);
      } else {
        memAliases.set(k, newClean);
      }
    }
  }

  if (useMongo) {
    await UserAlias.deleteMany({ oldNameLower: newLower });
    await UserAlias.findOneAndUpdate(
      { oldNameLower: oldLower },
      { $set: { oldNameLower: oldLower, currentUsername: newClean } },
      { upsert: true, new: true }
    );
    await UserAlias.updateMany(
      { currentUsername: { $regex: `^${escapeRegex(oldClean)}$`, $options: 'i' } },
      { $set: { currentUsername: newClean } }
    );
  }
}

async function getRetiredAliasSet() {
  const retired = new Set();
  const activeCurrents = new Set();

  for (const [k, v] of memAliases.entries()) {
    retired.add(k);
    if (v) activeCurrents.add(String(v).trim().toLowerCase());
  }

  if (useMongo) {
    try {
      const docs = await UserAlias.find({}).lean();
      for (const d of docs) {
        if (d.oldNameLower) retired.add(String(d.oldNameLower).trim().toLowerCase());
        if (d.currentUsername) activeCurrents.add(String(d.currentUsername).trim().toLowerCase());
      }
    } catch (_) {}
  }

  for (const cur of activeCurrents) {
    retired.delete(cur);
  }
  return retired;
}

function setUserActiveRoom(username, roomId) {
  const key = (username || '').trim().toLowerCase();
  if (!key) return;
  if (roomId) {
    userActiveRoom.set(key, String(roomId));
  } else {
    userActiveRoom.delete(key);
  }
}

function getUserActiveRoom(username) {
  const key = (username || '').trim().toLowerCase();
  if (!key) return '';
  return userActiveRoom.get(key) || '';
}

async function getUnreadCountsMap(forUsername) {
  const me = (forUsername || '').trim();
  const counts = {};
  if (!me) return counts;
  const meRegex = new RegExp(`^${escapeRegex(me)}$`, 'i');

  if (useMongo) {
    try {
      const unreadDocs = await Message.find({
        receiver: meRegex,
        deletedForEveryone: { $ne: true },
        readBy: { $nin: [me] }
      })
        .select('sender')
        .lean();

      for (const d of unreadDocs) {
        const sKey = (d.sender || '').trim().toLowerCase();
        if (!sKey) continue;
        counts[sKey] = (counts[sKey] || 0) + 1;
      }
    } catch (_) {}
  } else {
    for (const m of memMessages) {
      if (m.deletedForEveryone) continue;
      if ((m.receiver || '').toLowerCase() === me.toLowerCase()) {
        const rb = Array.isArray(m.readBy) ? m.readBy : [];
        if (!rb.some(x => String(x).toLowerCase() === me.toLowerCase())) {
          const sKey = (m.sender || '').trim().toLowerCase();
          if (sKey) counts[sKey] = (counts[sKey] || 0) + 1;
        }
      }
    }
  }

  return counts;
}

async function getAllUsers({ includeHidden = false } = {}) {
  const rawList = useMongo
    ? (await User.find({}).select('-password').sort({ online: -1, lastSeen: -1 }).lean()).map(sanitizePublicUser)
    : Array.from(memUsers.values())
        .map(sanitizePublicUser)
        .sort((a, b) => Number(b.online) - Number(a.online));

  const deduped = new Map();
  for (const u of rawList) {
    const key = (u.username || '').trim().toLowerCase();
    if (!key) continue;
    const existing = deduped.get(key);
    if (!existing) {
      deduped.set(key, u);
    } else {
      const uTime = new Date(u.lastSeen || 0).getTime();
      const exTime = new Date(existing.lastSeen || 0).getTime();
      if ((u.online && !existing.online) || uTime > exTime) {
        deduped.set(key, u);
      }
    }
  }

  const retiredSet = await getRetiredAliasSet();
  return Array.from(deduped.values()).filter(u => {
    const key = (u.username || '').trim().toLowerCase();
    if (retiredSet.has(key)) return false;
    if (!includeHidden && u.hiddenFromChatList) return false;
    return true;
  });
}

async function getUsersListForViewer(viewerUsername) {
  const baseList = await getAllUsers({ includeHidden: false });
  const vClean = (viewerUsername || '').trim();
  if (!vClean) return baseList;
  const unreadMap = await getUnreadCountsMap(vClean);
  return baseList.map(u => {
    const uKey = (u.username || '').trim().toLowerCase();
    return {
      ...u,
      unreadCount: unreadMap[uKey] || 0
    };
  });
}

async function emitPersonalizedUsersLists() {
  try {
    const baseList = await getAllUsers({ includeHidden: false });
    const emittedSocketIds = new Set();

    for (const [uname, sockSet] of userSockets.entries()) {
      const unreadMap = await getUnreadCountsMap(uname);
      const personalList = baseList.map(u => ({
        ...u,
        unreadCount: unreadMap[(u.username || '').trim().toLowerCase()] || 0
      }));
      for (const sid of sockSet) {
        emittedSocketIds.add(sid);
        io.to(sid).emit('users_list', personalList);
      }
    }

    for (const [sid, sockObj] of io.sockets.sockets.entries()) {
      if (!emittedSocketIds.has(sid)) {
        sockObj.emit('users_list', baseList);
      }
    }
  } catch (err) {
    console.error('emitPersonalizedUsersLists error:', err.message);
  }
}

async function setUserOnline(username, dpVal, bioVal, socialLinkVal, passwordVal) {
  const clean = (username || '').trim();
  if (!clean) return;
  memAliases.delete(clean.toLowerCase());
  await clearDeletedNotice(clean);

  const isAdmin = clean.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase();
  const effectivePass = isAdmin
    ? DEFAULT_ADMIN_PASS
    : typeof passwordVal === 'string' && passwordVal
    ? passwordVal
    : undefined;

  if (useMongo) {
    await UserAlias.deleteMany({ oldNameLower: clean.toLowerCase() });
    await User.deleteMany({
      username: { $regex: `^${escapeRegex(clean)}$`, $options: 'i', $ne: clean }
    });
    const setFields = { online: true, lastSeen: new Date() };
    const setOnInsertFields = { username: clean, hiddenFromChatList: false };

    if (effectivePass !== undefined) {
      setFields.password = effectivePass;
    } else {
      setOnInsertFields.password = '';
    }

    if (typeof dpVal === 'string' && dpVal.length > 0) {
      setFields.dp = dpVal;
    } else {
      setOnInsertFields.dp = '';
    }
    if (typeof bioVal === 'string') {
      setFields.bio = bioVal.trim();
    } else {
      setOnInsertFields.bio = '';
    }
    if (typeof socialLinkVal === 'string') {
      setFields.socialLink = socialLinkVal.trim();
    } else {
      setOnInsertFields.socialLink = '';
    }
    await User.findOneAndUpdate(
      { username: clean },
      { $set: setFields, $setOnInsert: setOnInsertFields },
      { upsert: true, new: true }
    );
  } else {
    const prev = memUsers.get(clean) || {
      username: clean,
      password: '',
      dp: '',
      bio: '',
      socialLink: '',
      hiddenFromChatList: false,
      blockedUsers: []
    };
    memUsers.set(clean, {
      username: clean,
      password: effectivePass !== undefined ? effectivePass : prev.password || '',
      dp: typeof dpVal === 'string' && dpVal.length > 0 ? dpVal : prev.dp || '',
      bio: typeof bioVal === 'string' ? bioVal.trim() : prev.bio || '',
      socialLink: typeof socialLinkVal === 'string' ? socialLinkVal.trim() : prev.socialLink || '',
      hiddenFromChatList: Boolean(prev.hiddenFromChatList),
      blockedUsers: prev.blockedUsers || [],
      online: true,
      lastSeen: new Date()
    });
  }
}

async function setUserOffline(username) {
  const clean = (username || '').trim();
  if (!clean) return;
  if (useMongo) {
    await User.findOneAndUpdate(
      { username: clean },
      { $set: { online: false, lastSeen: new Date() } }
    );
  } else {
    const prev = memUsers.get(clean);
    if (prev) {
      prev.online = false;
      prev.lastSeen = new Date();
      memUsers.set(clean, prev);
    }
  }
}

async function setUserVisibility(targetUsername, hidden) {
  const clean = (targetUsername || '').trim();
  if (!clean) return { ok: false, error: 'Username required' };
  const isHidden = Boolean(hidden);

  if (useMongo) {
    await User.updateMany(
      { username: { $regex: `^${escapeRegex(clean)}$`, $options: 'i' } },
      { $set: { hiddenFromChatList: isHidden } }
    );
  }

  for (const [k, u] of memUsers.entries()) {
    if (k.toLowerCase() === clean.toLowerCase()) {
      u.hiddenFromChatList = isHidden;
      memUsers.set(k, u);
    }
  }

  for (const sid of getSocketsForUser(clean)) {
    const sockObj = io.sockets.sockets.get(sid);
    if (sockObj) {
      sockObj.emit('user_visibility_changed', {
        username: clean,
        hiddenFromChatList: isHidden
      });
    }
  }

  return { ok: true, username: clean, hiddenFromChatList: isHidden };
}

async function isNameTaken(candidate, excludeName = '') {
  const candClean = (candidate || '').trim();
  const exclClean = (excludeName || '').trim().toLowerCase();
  if (!candClean) return false;

  if (useMongo) {
    const found = await User.findOne({
      username: { $regex: `^${escapeRegex(candClean)}$`, $options: 'i' }
    }).lean();
    if (!found) return false;
    return found.username.toLowerCase() !== exclClean;
  }

  for (const u of memUsers.values()) {
    if (u.username.toLowerCase() === candClean.toLowerCase() && u.username.toLowerCase() !== exclClean) {
      return true;
    }
  }
  return false;
}

function addUserSocket(username, socketId) {
  if (!userSockets.has(username)) userSockets.set(username, new Set());
  userSockets.get(username).add(socketId);
  socketToUser.set(socketId, username);
}

function removeUserSocket(socketId) {
  const uname = socketToUser.get(socketId);
  socketToUser.delete(socketId);
  if (!uname) return null;
  const set = userSockets.get(uname);
  if (set) {
    set.delete(socketId);
    if (set.size === 0) {
      userSockets.delete(uname);
      return uname;
    }
  }
  return null;
}

function getSocketsForUser(username) {
  const targetKey = normalizeUserKey(username);
  if (!targetKey) return [];
  const ids = new Set();
  for (const [uname, sockSet] of userSockets.entries()) {
    if (normalizeUserKey(uname) === targetKey) {
      for (const sid of sockSet) {
        if (io.sockets.sockets.has(sid)) {
          ids.add(sid);
        }
      }
    }
  }
  return Array.from(ids);
}

async function deleteUserCompletely(targetUsername, { deleteMessages = false, recordNotice = false } = {}) {
  const clean = (targetUsername || '').trim();
  if (!clean) return;
  if (clean.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase()) return;

  if (recordNotice) {
    await markUserAsDeletedNotice(clean);
  }

  const targetRegex = new RegExp(`^${escapeRegex(clean)}$`, 'i');

  if (useMongo) {
    await User.deleteMany({ username: targetRegex });
    if (deleteMessages) {
      await Message.deleteMany({ $or: [{ sender: targetRegex }, { receiver: targetRegex }] });
    }
  }

  for (const key of Array.from(memUsers.keys())) {
    if (key.toLowerCase() === clean.toLowerCase()) {
      memUsers.delete(key);
    }
  }

  if (deleteMessages) {
    for (let i = memMessages.length - 1; i >= 0; i--) {
      const m = memMessages[i];
      if (targetRegex.test(m.sender || '') || targetRegex.test(m.receiver || '')) {
        memMessages.splice(i, 1);
      }
    }
  }

  for (const [k, s] of Array.from(userSockets.entries())) {
    if (k.toLowerCase() === clean.toLowerCase()) {
      for (const sid of s) {
        socketToUser.delete(sid);
        const sockObj = io.sockets.sockets.get(sid);
        if (sockObj) {
          sockObj.emit('force_logout', {
            username: clean,
            warningTitle: 'WARNING ⚠️',
            mainNotice: 'YOU ACCOUNT DELETE PERMANENT !!',
            removedBy: 'Removed by BaziGarr 🚀 !!'
          });
        }
      }
      userSockets.delete(k);
    }
  }
}

function buildRoomQueryFilter(a, b, roomId) {
  const legacyRoomA = a.toLowerCase() === 'bazigarrr' ? makeRoomId(DEFAULT_ADMIN_USER, b) : roomId;
  const legacyRoomB = b.toLowerCase() === 'bazigarrr' ? makeRoomId(a, DEFAULT_ADMIN_USER) : roomId;
  return {
    $or: [
      { roomId },
      { roomId: legacyRoomA },
      { roomId: legacyRoomB },
      {
        sender: { $regex: `^${escapeRegex(a)}$`, $options: 'i' },
        receiver: { $regex: `^${escapeRegex(b)}$`, $options: 'i' }
      },
      {
        sender: { $regex: `^${escapeRegex(b)}$`, $options: 'i' },
        receiver: { $regex: `^${escapeRegex(a)}$`, $options: 'i' }
      },
      { sender: DEFAULT_ADMIN_USER, receiver: { $regex: `^${escapeRegex(b)}$`, $options: 'i' } },
      { sender: { $regex: `^${escapeRegex(b)}$`, $options: 'i' }, receiver: DEFAULT_ADMIN_USER }
    ]
  };
}

async function fetchRoomMessagesPaginated(userA, userB, { beforeId = '', limit = INITIAL_MSG_LIMIT } = {}) {
  const a = (userA || '').trim();
  const b = (userB || '').trim();
  const roomId = makeRoomId(a, b);
  const safeLimit = Math.max(1, Math.min(100, Number(limit) || INITIAL_MSG_LIMIT));

  if (useMongo) {
    const baseFilter = buildRoomQueryFilter(a, b, roomId);
    const queryFilter = { ...baseFilter };

    if (beforeId) {
      let beforeDoc = null;
      try {
        beforeDoc = await Message.findById(beforeId).select('createdAt _id').lean();
      } catch (_) {}
      if (beforeDoc && beforeDoc.createdAt) {
        queryFilter.$and = [
          baseFilter,
          {
            $or: [
              { createdAt: { $lt: beforeDoc.createdAt } },
              { createdAt: beforeDoc.createdAt, _id: { $lt: beforeDoc._id } }
            ]
          }
        ];
      }
    }

    const descDocs = await Message.find(queryFilter)
      .sort({ createdAt: -1, _id: -1 })
      .limit(safeLimit + 1)
      .lean();

    const hasMore = descDocs.length > safeLimit;
    const sliced = hasMore ? descDocs.slice(0, safeLimit) : descDocs;
    const messages = sliced.reverse();
    return { roomId, messages, hasMore };
  }

  let matched = memMessages
    .filter(
      m =>
        m.roomId === roomId ||
        ((m.sender || '').toLowerCase() === a.toLowerCase() && (m.receiver || '').toLowerCase() === b.toLowerCase()) ||
        ((m.sender || '').toLowerCase() === b.toLowerCase() && (m.receiver || '').toLowerCase() === a.toLowerCase())
    )
    .sort((x, y) => new Date(x.createdAt) - new Date(y.createdAt));

  if (beforeId) {
    const idx = matched.findIndex(m => String(m.id || m._id) === String(beforeId));
    if (idx > 0) {
      matched = matched.slice(0, idx);
    } else if (idx === 0) {
      matched = [];
    }
  }

  const hasMore = matched.length > safeLimit;
  const messages = hasMore ? matched.slice(matched.length - safeLimit) : matched;
  return { roomId, messages, hasMore };
}

async function getAllMessagesStore() {
  if (useMongo) {
    return await Message.find({}).sort({ createdAt: 1 }).lean();
  }
  return [...memMessages].sort((a, b) => new Date(a.createdAt) - new Date(b.createdAt));
}

async function buildUserInspectorData(targetUsername) {
  const clean = (targetUsername || '').trim();
  if (!clean) return null;

  const allUsers = await getAllUsers({ includeHidden: true });
  const profile =
    allUsers.find(u => u.username.toLowerCase() === clean.toLowerCase()) || {
      username: clean,
      dp: '',
      bio: '',
      socialLink: '',
      hiddenFromChatList: false,
      online: false,
      lastSeen: null
    };

  const allMsgs = await getAllMessagesStore();
  const targetLower = clean.toLowerCase();

  const userMsgs = allMsgs.filter(
    m =>
      (m.sender || '').trim().toLowerCase() === targetLower ||
      (m.receiver || '').trim().toLowerCase() === targetLower
  );

  const partnerMap = new Map();
  for (const m of userMsgs) {
    const s = (m.sender || '').trim();
    const r = (m.receiver || '').trim();
    const isSender = s.toLowerCase() === targetLower;
    const partnerName = isSender ? r : s;
    if (!partnerName) continue;
    const pKey = partnerName.toLowerCase();

    if (!partnerMap.has(pKey)) {
      const pUser = allUsers.find(u => u.username.toLowerCase() === pKey);
      partnerMap.set(pKey, {
        username: pUser ? pUser.username : partnerName,
        dp: pUser ? pUser.dp : '',
        online: pUser ? pUser.online : false,
        hiddenFromChatList: pUser ? pUser.hiddenFromChatList : false,
        totalMessages: 0,
        sentByUser: 0,
        receivedByUser: 0,
        lastMessageText: '',
        lastMessageAt: null
      });
    }

    const entry = partnerMap.get(pKey);
    entry.totalMessages += 1;
    if (isSender) entry.sentByUser += 1;
    else entry.receivedByUser += 1;

    const msgTime = new Date(m.createdAt || 0);
    if (!entry.lastMessageAt || msgTime >= new Date(entry.lastMessageAt)) {
      entry.lastMessageAt = m.createdAt;
      const isDelPreview = Boolean(m.deletedForEveryone) || m.text === '🚫 This message was deleted';
      const effectiveText = isDelPreview
        ? (m.originalText || (!isDelPreview ? m.text : '') || '')
        : (m.text || '');
      const effectiveImage = m.originalImage || m.image || '';
      entry.lastMessageText = effectiveText || (effectiveImage ? '📷 Photo' : '🚫 Message deleted');
    }
  }

  const partners = Array.from(partnerMap.values()).sort(
    (a, b) => new Date(b.lastMessageAt || 0) - new Date(a.lastMessageAt || 0)
  );

  const sentCount = userMsgs.filter(m => (m.sender || '').trim().toLowerCase() === targetLower).length;
  const receivedCount = userMsgs.filter(m => (m.receiver || '').trim().toLowerCase() === targetLower).length;

  return {
    profile,
    stats: {
      totalMessages: userMsgs.length,
      sentCount,
      receivedCount,
      partnersCount: partners.length
    },
    partners,
    messages: userMsgs
  };
}

app.get('/api/session/status', async (req, res) => {
  try {
    const username = ((req.query && req.query.username) || '').trim();
    if (!username) {
      return res.json({ ok: true, status: 'none' });
    }

    const deletedInfo = await checkDeletedNotice(username);
    if (deletedInfo) {
      return res.json({
        ok: true,
        status: 'deleted',
        username: deletedInfo.username,
        warningTitle: 'WARNING ⚠️',
        mainNotice: 'YOU ACCOUNT DELETE PERMANENT !!',
        removedBy: 'Removed by BaziGarr 🚀 !!'
      });
    }

    const allUsers = await getAllUsers({ includeHidden: true });
    const foundUser = allUsers.find(u => u.username.toLowerCase() === username.toLowerCase());
    if (foundUser && foundUser.hiddenFromChatList) {
      return res.json({
        ok: true,
        status: 'hidden',
        username: foundUser.username,
        hiddenFromChatList: true
      });
    }

    return res.json({
      ok: true,
      status: 'active',
      username,
      hiddenFromChatList: false
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/session/ack-deleted', async (req, res) => {
  try {
    const username = ((req.body && req.body.username) || '').trim();
    if (username) {
      await clearDeletedNotice(username);
    }
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/auth/login', async (req, res) => {
  try {
    const username = ((req.body && req.body.username) || '').trim();
    const password = (req.body && req.body.password) || '';
    const check = await verifyCredentials(username, password);
    if (!check.ok) {
      return res.status(401).json({ ok: false, error: check.error });
    }
    return res.json({ ok: true, username: check.username });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/users', async (req, res) => {
  try {
    const viewer = ((req.query && req.query.user) || '').trim();
    const users = viewer ? await getUsersListForViewer(viewer) : await getAllUsers({ includeHidden: false });
    res.json({ ok: true, users });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/messages', async (req, res) => {
  try {
    const userA = ((req.query && req.query.userA) || '').trim();
    const userB = ((req.query && req.query.userB) || '').trim();
    const beforeId = ((req.query && req.query.beforeId) || '').trim();
    const limit = Number((req.query && req.query.limit) || OLDER_MSG_LIMIT);
    if (!userA || !userB) {
      return res.status(400).json({ ok: false, error: 'userA and userB required' });
    }
    const result = await fetchRoomMessagesPaginated(userA, userB, { beforeId, limit });
    res.json({ ok: true, ...result });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/users/purge', async (req, res) => {
  try {
    const target = ((req.body && req.body.username) || '').trim();
    if (!target) return res.status(400).json({ ok: false, error: 'username required' });

    await deleteUserCompletely(target, { deleteMessages: false, recordNotice: true });
    await emitPersonalizedUsersLists();
    res.json({ ok: true, purged: target });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/admin', (req, res) => {
  res.sendFile(path.join(__dirname, 'admin.html'));
});

app.post('/api/admin/login', async (req, res) => {
  try {
    const username = ((req.body && req.body.username) || '').trim();
    const password = (req.body && req.body.password) || '';
    if (
      username.toLowerCase() !== DEFAULT_ADMIN_USER.toLowerCase() ||
      password !== DEFAULT_ADMIN_PASS
    ) {
      return res.status(401).json({ ok: false, error: 'Invalid Admin Username or Password' });
    }
    const token = createAdminToken(DEFAULT_ADMIN_USER);
    return res.json({ ok: true, username: DEFAULT_ADMIN_USER, token });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/overview', requireAdminAuth, async (req, res) => {
  try {
    const users = await getAllUsers({ includeHidden: true });
    const allMsgs = await getAllMessagesStore();
    const hiddenCount = users.filter(u => u.hiddenFromChatList).length;
    const onlineCount = users.filter(u => u.online).length;

    const usersWithCounts = users.map(u => {
      const uLower = (u.username || '').toLowerCase();
      const msgCount = allMsgs.filter(
        m =>
          (m.sender || '').toLowerCase() === uLower ||
          (m.receiver || '').toLowerCase() === uLower
      ).length;
      return { ...u, messageCount: msgCount };
    });

    res.json({
      ok: true,
      stats: {
        totalUsers: users.length,
        onlineUsers: onlineCount,
        hiddenUsers: hiddenCount,
        totalMessages: allMsgs.length
      },
      users: usersWithCounts
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/users/:username/details', requireAdminAuth, async (req, res) => {
  try {
    const target = decodeURIComponent(req.params.username || '').trim();
    if (!target) return res.status(400).json({ ok: false, error: 'Username required' });
    const data = await buildUserInspectorData(target);
    res.json({ ok: true, ...data });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/users/visibility', requireAdminAuth, async (req, res) => {
  try {
    const username = ((req.body && req.body.username) || '').trim();
    const hidden = Boolean(req.body && req.body.hidden);
    if (!username) return res.status(400).json({ ok: false, error: 'Username required' });
    if (username.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase()) {
      return res.status(400).json({ ok: false, error: 'Admin account cannot be hidden' });
    }

    await setUserVisibility(username, hidden);
    await emitPersonalizedUsersLists();
    res.json({ ok: true, username, hiddenFromChatList: hidden });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/users/delete', requireAdminAuth, async (req, res) => {
  try {
    const username = ((req.body && req.body.username) || '').trim();
    const deleteMessages = Boolean(req.body && req.body.deleteMessages);
    if (!username) return res.status(400).json({ ok: false, error: 'Username required' });
    if (username.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase()) {
      return res.status(400).json({ ok: false, error: 'Admin account cannot be deleted' });
    }

    await deleteUserCompletely(username, { deleteMessages, recordNotice: true });
    await emitPersonalizedUsersLists();
    res.json({ ok: true, deleted: username, deleteMessages });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/users/:username/blocked', requireAdminAuth, async (req, res) => {
  try {
    const target = decodeURIComponent(req.params.username || '').trim();
    if (!target) return res.status(400).json({ ok: false, error: 'Username required' });
    const blockedUsers = await getUserBlockedArray(target);
    res.json({ ok: true, username: target, blockedUsers });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/blocked-list', requireAdminAuth, async (req, res) => {
  try {
    const target = ((req.query && (req.query.user || req.query.username)) || '').trim();
    if (!target) return res.status(400).json({ ok: false, error: 'Username required' });
    const blockedUsers = await getUserBlockedArray(target);
    res.json({ ok: true, username: target, blockedUsers });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/unblock', requireAdminAuth, async (req, res) => {
  try {
    const blocker = ((req.body && (req.body.user || req.body.blocker || req.body.username)) || '').trim();
    const target = ((req.body && (req.body.target || req.body.blockedUser)) || '').trim();
    if (!blocker || !target) return res.status(400).json({ ok: false, error: 'user and target required' });
    const result = await setBlockedStateBetweenUsers(blocker, target, false);
    if (!result.ok) return res.status(400).json(result);
    res.json(result);
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/unblock-user', requireAdminAuth, async (req, res) => {
  try {
    const blocker = ((req.body && (req.body.user || req.body.blocker || req.body.username)) || '').trim();
    const target = ((req.body && (req.body.target || req.body.blockedUser)) || '').trim();
    if (!blocker || !target) return res.status(400).json({ ok: false, error: 'user and target required' });
    const result = await setBlockedStateBetweenUsers(blocker, target, false);
    if (!result.ok) return res.status(400).json(result);
    res.json(result);
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

io.on('connection', (socket) => {
  socket.on('register_user', async ({ username, password, dp, bio, socialLink, checkOnly } = {}, ack) => {
    try {
      const cleanName = (username || '').trim();
      if (!cleanName) {
        if (typeof ack === 'function') ack({ ok: false, error: 'Username required' });
        return;
      }

      const deletedInfo = await checkDeletedNotice(cleanName);
      if (deletedInfo && !checkOnly) {
        socket.emit('force_logout', {
          username: cleanName,
          warningTitle: 'WARNING ⚠️',
          mainNotice: 'YOU ACCOUNT DELETE PERMANENT !!',
          removedBy: 'Removed by BaziGarr 🚀 !!'
        });
        if (typeof ack === 'function') {
          ack({ ok: false, deleted: true, error: 'YOU ACCOUNT DELETE PERMANENT !!' });
        }
        return;
      }

      const auth = await verifyCredentials(cleanName, password);
      if (!auth.ok) {
        if (typeof ack === 'function') ack({ ok: false, error: auth.error });
        return;
      }
      const resolvedName = auth.username;

      const currentMapped = socketToUser.get(socket.id);
      if (
        currentMapped &&
        currentMapped.toLowerCase() !== resolvedName.toLowerCase() &&
        recentRenames.get(resolvedName.toLowerCase()) === currentMapped
      ) {
        await setUserOnline(currentMapped, dp || '', bio, socialLink, password);
        await emitBlockSyncToUser(currentMapped);
        await emitPersonalizedUsersLists();
        if (typeof ack === 'function') ack({ ok: true, username: currentMapped });
        return;
      }

      const taken = await isNameTaken(resolvedName, socketToUser.get(socket.id) || '');
      if (checkOnly) {
        if (typeof ack === 'function') ack({ ok: !taken, taken });
        return;
      }

      const prevUser = socketToUser.get(socket.id);
      if (prevUser && prevUser !== resolvedName) {
        const lastRemaining = removeUserSocket(socket.id);
        if (lastRemaining) await setUserOffline(lastRemaining);
      }

      addUserSocket(resolvedName, socket.id);
      await setUserOnline(resolvedName, dp || '', bio, socialLink, password);

      const allUsers = await getAllUsers({ includeHidden: true });
      const meObj = allUsers.find(u => u.username.toLowerCase() === resolvedName.toLowerCase());
      const isHidden = Boolean(meObj && meObj.hiddenFromChatList);

      await emitBlockSyncToUser(resolvedName);
      await emitPersonalizedUsersLists();

      if (typeof ack === 'function') {
        ack({ ok: true, username: resolvedName, hiddenFromChatList: isHidden });
      }
    } catch (err) {
      console.error('register_user error:', err.message);
      if (typeof ack === 'function') ack({ ok: false, error: err.message });
    }
  });

  socket.on('update_profile', async ({ oldUsername, newUsername, password, dp, bio, socialLink } = {}, ack) => {
    try {
      const oldClean = (oldUsername || '').trim();
      const newClean = (newUsername || '').trim();
      if (!oldClean || !newClean) {
        if (typeof ack === 'function') ack({ ok: false, error: 'Invalid username' });
        return;
      }

      if (
        oldClean.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase() &&
        newClean.toLowerCase() !== DEFAULT_ADMIN_USER.toLowerCase()
      ) {
        if (typeof ack === 'function') ack({ ok: false, error: 'Cannot rename BaziGarr' });
        return;
      }

      if (newClean.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase()) {
        const auth = await verifyCredentials(newClean, password);
        if (!auth.ok) {
          if (typeof ack === 'function') ack({ ok: false, error: auth.error });
          return;
        }
      }

      if (oldClean.toLowerCase() !== newClean.toLowerCase()) {
        const taken = await isNameTaken(newClean, oldClean);
        if (taken) {
          if (typeof ack === 'function') ack({ ok: false, taken: true, error: 'name already taken' });
          return;
        }
      }

      if (oldClean.toLowerCase() !== newClean.toLowerCase() || oldClean !== newClean) {
        await deleteUserCompletely(oldClean, { deleteMessages: false, recordNotice: false });
        const oldRegex = new RegExp(`^${escapeRegex(oldClean)}$`, 'i');

        if (useMongo) {
          const affectedDocs = await Message.find({
            $or: [{ sender: oldRegex }, { receiver: oldRegex }]
          });
          for (const doc of affectedDocs) {
            const isSenderOld = oldRegex.test(doc.sender);
            const isReceiverOld = oldRegex.test(doc.receiver);
            const nextSender = isSenderOld ? newClean : doc.sender;
            const nextReceiver = isReceiverOld ? newClean : doc.receiver;
            doc.sender = nextSender;
            doc.receiver = nextReceiver;
            doc.roomId = makeRoomId(nextSender, nextReceiver);
            if (doc.replyTo && doc.replyTo.sender && oldRegex.test(doc.replyTo.sender)) {
              doc.replyTo.sender = newClean;
            }
            await doc.save();
          }
        }

        for (const m of memMessages) {
          const isSenderOld = oldRegex.test(m.sender || '');
          const isReceiverOld = oldRegex.test(m.receiver || '');
          if (isSenderOld || isReceiverOld) {
            const nextSender = isSenderOld ? newClean : m.sender;
            const nextReceiver = isReceiverOld ? newClean : m.receiver;
            m.sender = nextSender;
            m.receiver = nextReceiver;
            m.roomId = makeRoomId(nextSender, nextReceiver);
            if (m.replyTo && m.replyTo.sender && oldRegex.test(m.replyTo.sender)) {
              m.replyTo.sender = newClean;
            }
          }
        }
      }

      for (const [mapKey, sockSet] of Array.from(userSockets.entries())) {
        if (oldClean !== newClean && mapKey.toLowerCase() === oldClean.toLowerCase()) {
          userSockets.delete(mapKey);
          if (!userSockets.has(newClean)) userSockets.set(newClean, new Set());
          for (const sid of sockSet) {
            userSockets.get(newClean).add(sid);
            socketToUser.set(sid, newClean);
          }
        }
      }
      addUserSocket(newClean, socket.id);

      if (oldClean.toLowerCase() !== newClean.toLowerCase()) {
        recentRenames.set(oldClean.toLowerCase(), newClean);
        await recordRenameAlias(oldClean, newClean);
        await deleteUserCompletely(oldClean, { deleteMessages: false, recordNotice: false });
      }

      const cleanBio = typeof bio === 'string' ? bio.trim() : '';
      const cleanSocial = typeof socialLink === 'string' ? socialLink.trim() : '';
      await setUserOnline(newClean, dp || '', cleanBio, cleanSocial, password);
      const updatedUser = {
        username: newClean,
        dp: dp || '',
        bio: cleanBio,
        socialLink: cleanSocial,
        online: true,
        lastSeen: new Date()
      };

      await emitPersonalizedUsersLists();
      if (typeof ack === 'function') ack({ ok: true, user: updatedUser });
    } catch (err) {
      console.error('update_profile error:', err.message);
      if (typeof ack === 'function') ack({ ok: false, error: err.message });
    }
  });

  socket.on('join_room', async ({ userA, userB, limit } = {}, ack) => {
    try {
      const a = (userA || '').trim();
      const b = (userB || '').trim();
      if (!a || !b) return;

      const { roomId, messages, hasMore } = await fetchRoomMessagesPaginated(a, b, {
        beforeId: '',
        limit: limit || INITIAL_MSG_LIMIT
      });
      socket.join(roomId);

      if (useMongo) {
        await Message.updateMany(
          { sender: b, receiver: a, readBy: { $ne: a } },
          { $addToSet: { deliveredTo: a, readBy: a } }
        );
      } else {
        for (const m of memMessages) {
          if (m.roomId === roomId && m.sender === b && m.receiver === a) {
            if (!m.deliveredTo.includes(a)) m.deliveredTo.push(a);
            if (!m.readBy.includes(a)) m.readBy.push(a);
          }
        }
      }

      setUserActiveRoom(a, roomId);
      const updatedViewerUsers = await getUsersListForViewer(a);
      for (const sid of getSocketsForUser(a)) {
        io.to(sid).emit('users_list', updatedViewerUsers);
      }

      for (const sid of getSocketsForUser(b)) {
        io.to(sid).emit('message_read', { roomId, readBy: a });
      }

      if (typeof ack === 'function') {
        ack({ ok: true, roomId, messages, hasMore });
      } else {
        socket.emit('chat_history', { roomId, messages, hasMore });
      }
    } catch (err) {
      console.error('join_room error:', err.message);
    }
  });

  socket.on('load_older_messages', async ({ userA, userB, beforeId, limit } = {}, ack) => {
    try {
      const a = (userA || '').trim();
      const b = (userB || '').trim();
      if (!a || !b) {
        if (typeof ack === 'function') ack({ ok: false, messages: [], hasMore: false });
        return;
      }
      const result = await fetchRoomMessagesPaginated(a, b, {
        beforeId,
        limit: limit || OLDER_MSG_LIMIT
      });
      if (typeof ack === 'function') {
        ack({ ok: true, ...result });
      }
    } catch (err) {
      console.error('load_older_messages error:', err.message);
      if (typeof ack === 'function') ack({ ok: false, messages: [], hasMore: false });
    }
  });

  socket.on('leave_room', async ({ username } = {}) => {
    try {
      const u = (username || socketToUser.get(socket.id) || '').trim();
      if (u) {
        setUserActiveRoom(u, '');
        const updatedViewerUsers = await getUsersListForViewer(u);
        for (const sid of getSocketsForUser(u)) {
          io.to(sid).emit('users_list', updatedViewerUsers);
        }
      }
    } catch (_) {}
  });

  socket.on('set_block_user', async ({ blocker, target, blocked } = {}, ack) => {
    try {
      const result = await setBlockedStateBetweenUsers(blocker, target, Boolean(blocked));
      if (typeof ack === 'function') ack(result);
    } catch (err) {
      if (typeof ack === 'function') ack({ ok: false, error: err.message });
    }
  });

  socket.on('send_message', async ({ sender, receiver, text, image, replyTo } = {}) => {
    try {
      const s = (sender || '').trim();
      const r = (receiver || '').trim();
      const cleanText = (text || '').trim();
      const cleanImage = image || '';
      if (!s || !r || (!cleanText && !cleanImage)) return;

      if (await isPairBlocked(s, r)) {
        return;
      }

      const roomId = makeRoomId(s, r);
      const receiverSockets = getSocketsForUser(r);
      const receiverActiveRoom = getUserActiveRoom(r);
      const isReceiverViewingThisRoom = receiverActiveRoom === roomId;
      const deliveredTo = receiverSockets.length > 0 ? [r] : [];
      const readBy = isReceiverViewingThisRoom ? [r] : [];

      const replyObj =
        replyTo && (replyTo.text || replyTo.sender || replyTo.user)
          ? {
              sender: replyTo.sender || replyTo.user || '',
              text: replyTo.text || '',
              hasImage: Boolean(replyTo.hasImage)
            }
          : null;

      let savedMsg;
      if (useMongo) {
        const doc = await Message.create({
          roomId,
          sender: s,
          receiver: r,
          text: cleanText,
          image: cleanImage,
          replyTo: replyObj,
          deliveredTo,
          readBy,
          reactions: []
        });
        savedMsg = doc.toObject();
      } else {
        savedMsg = {
          id: String(memIdCounter++),
          roomId,
          sender: s,
          receiver: r,
          text: cleanText,
          image: cleanImage,
          replyTo: replyObj,
          edited: false,
          deletedForEveryone: false,
          originalText: '',
          originalImage: '',
          originalReactions: [],
          deliveredTo,
          readBy,
          reactions: [],
          createdAt: new Date()
        };
        memMessages.push(savedMsg);
      }

      socket.join(roomId);
      for (const sid of getSocketsForUser(s)) {
        io.to(sid).emit('new_message', savedMsg);
      }
      for (const sid of receiverSockets) {
        io.to(sid).emit('new_message', savedMsg);
      }

      if (receiverSockets.length > 0) {
        for (const sid of getSocketsForUser(s)) {
          io.to(sid).emit('message_delivered', { roomId });
        }
      }
      if (isReceiverViewingThisRoom) {
        for (const sid of getSocketsForUser(s)) {
          io.to(sid).emit('message_read', { roomId, readBy: r });
        }
      } else if (receiverSockets.length > 0) {
        const updatedReceiverUsers = await getUsersListForViewer(r);
        for (const sid of receiverSockets) {
          io.to(sid).emit('users_list', updatedReceiverUsers);
        }
      }
    } catch (err) {
      console.error('send_message error:', err.message);
    }
  });

  socket.on('mark_read', async ({ roomId, reader, sender } = {}) => {
    try {
      const rd = (reader || '').trim();
      const sd = (sender || '').trim();
      if (!rd || !sd) return;
      const targetRoom = roomId || makeRoomId(rd, sd);

      if (useMongo) {
        await Message.updateMany(
          { roomId: targetRoom, sender: sd, receiver: rd, readBy: { $ne: rd } },
          { $addToSet: { deliveredTo: rd, readBy: rd } }
        );
      } else {
        for (const m of memMessages) {
          if (m.roomId === targetRoom && m.sender === sd && m.receiver === rd) {
            if (!m.deliveredTo.includes(rd)) m.deliveredTo.push(rd);
            if (!m.readBy.includes(rd)) m.readBy.push(rd);
          }
        }
      }

      const updatedReaderUsers = await getUsersListForViewer(rd);
      for (const sid of getSocketsForUser(rd)) {
        io.to(sid).emit('users_list', updatedReaderUsers);
      }

      for (const sid of getSocketsForUser(sd)) {
        io.to(sid).emit('message_read', { roomId: targetRoom, readBy: rd });
      }
    } catch (err) {
      console.error('mark_read error:', err.message);
    }
  });

  socket.on('typing', async ({ from, to, isTyping } = {}) => {
    const f = (from || '').trim();
    const t = (to || '').trim();
    if (!f || !t) return;
    if (await isPairBlocked(f, t)) return;
    for (const sid of getSocketsForUser(t)) {
      io.to(sid).emit('typing', { from: f, isTyping: Boolean(isTyping) });
    }
  });

  socket.on('edit_message', async ({ messageId, editor, newText } = {}) => {
    try {
      const cleanText = (newText || '').trim();
      if (!messageId || !cleanText) return;

      if (useMongo) {
        const doc = await Message.findById(messageId);
        if (!doc || doc.deletedForEveryone) return;
        if (editor && doc.sender.toLowerCase() !== editor.trim().toLowerCase()) return;
        doc.text = cleanText;
        doc.edited = true;
        await doc.save();
        const obj = doc.toObject();
        for (const sid of getSocketsForUser(obj.sender)) io.to(sid).emit('message_updated', obj);
        for (const sid of getSocketsForUser(obj.receiver)) io.to(sid).emit('message_updated', obj);
      } else {
        const msg = memMessages.find(m => m.id === String(messageId));
        if (!msg || msg.deletedForEveryone) return;
        msg.text = cleanText;
        msg.edited = true;
        for (const sid of getSocketsForUser(msg.sender)) io.to(sid).emit('message_updated', msg);
        for (const sid of getSocketsForUser(msg.receiver)) io.to(sid).emit('message_updated', msg);
      }
    } catch (err) {
      console.error('edit_message error:', err.message);
    }
  });

  socket.on('delete_message', async ({ messageId, requester } = {}) => {
    try {
      if (!messageId) return;

      if (useMongo) {
        const doc = await Message.findById(messageId);
        if (!doc) return;
        if (requester && doc.sender.toLowerCase() !== requester.trim().toLowerCase()) return;
        const isAlreadyPlaceholder = !doc.text || doc.text === '🚫 This message was deleted' || doc.text === 'This message was deleted';
        if (!doc.originalText && !isAlreadyPlaceholder) {
          doc.originalText = doc.text;
        }
        if (!doc.originalImage && doc.image) {
          doc.originalImage = doc.image;
        }
        if ((!doc.originalReactions || doc.originalReactions.length === 0) && Array.isArray(doc.reactions) && doc.reactions.length > 0) {
          doc.originalReactions = doc.reactions.map(r => ({ by: r.by, emoji: r.emoji }));
        }
        doc.deletedForEveryone = true;
        doc.text = '🚫 This message was deleted';
        doc.image = '';
        doc.reactions = [];
        await doc.save();
        const obj = doc.toObject();
        const roomTarget = obj.roomId || makeRoomId(obj.sender, obj.receiver);
        if (roomTarget) io.to(roomTarget).emit('message_updated', obj);
        for (const sid of getSocketsForUser(obj.sender)) io.to(sid).emit('message_updated', obj);
        for (const sid of getSocketsForUser(obj.receiver)) io.to(sid).emit('message_updated', obj);
      } else {
        const msg = memMessages.find(m => m.id === String(messageId));
        if (!msg) return;
        const isMemPlaceholder = !msg.text || msg.text === '🚫 This message was deleted' || msg.text === 'This message was deleted';
        if (!msg.originalText && !isMemPlaceholder) {
          msg.originalText = msg.text;
        }
        if (!msg.originalImage && msg.image) {
          msg.originalImage = msg.image;
        }
        if ((!msg.originalReactions || msg.originalReactions.length === 0) && Array.isArray(msg.reactions) && msg.reactions.length > 0) {
          msg.originalReactions = msg.reactions.map(r => ({ by: r.by, emoji: r.emoji }));
        }
        msg.deletedForEveryone = true;
        msg.text = '🚫 This message was deleted';
        msg.image = '';
        msg.reactions = [];
        const memRoomTarget = msg.roomId || makeRoomId(msg.sender, msg.receiver);
        if (memRoomTarget) io.to(memRoomTarget).emit('message_updated', msg);
        for (const sid of getSocketsForUser(msg.sender)) io.to(sid).emit('message_updated', msg);
        for (const sid of getSocketsForUser(msg.receiver)) io.to(sid).emit('message_updated', msg);
      }
    } catch (err) {
      console.error('delete_message error:', err.message);
    }
  });

  socket.on('toggle_reaction', async ({ messageId, user, emoji } = {}) => {
    try {
      const reactor = (user || socketToUser.get(socket.id) || '').trim();
      if (!messageId || !reactor || !emoji) return;

      if (useMongo) {
        const doc = await Message.findById(messageId);
        if (!doc || doc.deletedForEveryone) return;
        const existingIdx = doc.reactions.findIndex(r => r.by === reactor);
        if (existingIdx > -1) {
          if (doc.reactions[existingIdx].emoji === emoji) {
            doc.reactions.splice(existingIdx, 1);
          } else {
            doc.reactions[existingIdx].emoji = emoji;
          }
        } else {
          doc.reactions.push({ by: reactor, emoji });
        }
        await doc.save();
        const obj = doc.toObject();
        for (const sid of getSocketsForUser(obj.sender)) io.to(sid).emit('message_updated', obj);
        for (const sid of getSocketsForUser(obj.receiver)) io.to(sid).emit('message_updated', obj);
      } else {
        const msg = memMessages.find(m => m.id === String(messageId));
        if (!msg || msg.deletedForEveryone) return;
        const existingIdx = msg.reactions.findIndex(r => r.by === reactor);
        if (existingIdx > -1) {
          if (msg.reactions[existingIdx].emoji === emoji) {
            msg.reactions.splice(existingIdx, 1);
          } else {
            msg.reactions[existingIdx].emoji = emoji;
          }
        } else {
          msg.reactions.push({ by: reactor, emoji });
        }
        for (const sid of getSocketsForUser(msg.sender)) io.to(sid).emit('message_updated', msg);
        for (const sid of getSocketsForUser(msg.receiver)) io.to(sid).emit('message_updated', msg);
      }
    } catch (err) {
      console.error('toggle_reaction error:', err.message);
    }
  });

  socket.on('webrtc_call_user', async ({ to, from, offer, isVideo } = {}) => {
    const senderName = (from || socketToUser.get(socket.id) || '').trim();
    const targetName = (to || '').trim();
    if (!targetName || !offer) return;
    if (await isPairBlocked(senderName, targetName)) {
      socket.emit('webrtc_call_unavailable', { to: targetName, reason: 'blocked' });
      return;
    }
    const targetSockets = getSocketsForUser(targetName);
    if (!targetSockets.length) {
      socket.emit('webrtc_call_unavailable', { to: targetName, reason: 'offline' });
      return;
    }
    for (const sid of targetSockets) {
      io.to(sid).emit('webrtc_incoming_call', { offer, from: senderName, isVideo: Boolean(isVideo) });
    }
  });

  socket.on('webrtc_ringing', ({ to, from } = {}) => {
    const senderName = (from || socketToUser.get(socket.id) || '').trim();
    const targetName = (to || '').trim();
    if (!targetName) return;
    for (const sid of getSocketsForUser(targetName)) {
      io.to(sid).emit('webrtc_ringing', { from: senderName });
    }
  });

  socket.on('webrtc_answer_call', ({ to, from, answer } = {}) => {
    const senderName = (from || socketToUser.get(socket.id) || '').trim();
    const targetName = (to || '').trim();
    if (!targetName || !answer) return;
    for (const sid of getSocketsForUser(targetName)) {
      io.to(sid).emit('webrtc_call_answered', { answer, from: senderName });
    }
  });

  socket.on('webrtc_ice_candidate', ({ to, from, candidate } = {}) => {
    const senderName = (from || socketToUser.get(socket.id) || '').trim();
    const targetName = (to || '').trim();
    if (!targetName || !candidate) return;
    for (const sid of getSocketsForUser(targetName)) {
      io.to(sid).emit('webrtc_ice_candidate', { candidate, from: senderName });
    }
  });

  socket.on('webrtc_video_state', ({ to, from, enabled } = {}) => {
    const senderName = (from || socketToUser.get(socket.id) || '').trim();
    const targetName = (to || '').trim();
    if (!targetName) return;
    for (const sid of getSocketsForUser(targetName)) {
      io.to(sid).emit('webrtc_video_state', { from: senderName, enabled: Boolean(enabled) });
    }
  });

  socket.on('webrtc_hangup', ({ to, from } = {}) => {
    const senderName = (from || socketToUser.get(socket.id) || '').trim();
    const targetName = (to || '').trim();
    if (!targetName) return;
    for (const sid of getSocketsForUser(targetName)) {
      io.to(sid).emit('webrtc_call_ended', { from: senderName });
    }
  });

  socket.on('disconnect', async () => {
    const disconnectedUser = removeUserSocket(socket.id);
    if (disconnectedUser) {
      setUserActiveRoom(disconnectedUser, '');
      await setUserOffline(disconnectedUser);
      await emitPersonalizedUsersLists();
    }
  });
});

async function startServer() {
  if (MONGO_URI) {
    try {
      await mongoose.connect(MONGO_URI);
      useMongo = true;
      console.log('Connected to MongoDB');
    } catch (err) {
      console.error('MongoDB connection failed, using in-memory store:', err.message);
      useMongo = false;
    }
  } else {
    console.log('MONGO_URI not set, running with in-memory store');
  }

  await ensureDefaultCredentials();

  server.listen(PORT, () => {
    console.log(`Server running on http://localhost:${PORT}`);
  });
}

startServer();
