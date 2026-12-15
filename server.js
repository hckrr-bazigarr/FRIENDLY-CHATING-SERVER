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
    lockPasscode: { type: String, default: '' },
    securityAnswers: { type: [String], default: ['', '', ''] },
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
      lockPasscode: '',
      securityAnswers: ['', '', ''],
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
            lockPasscode: '',
            securityAnswers: ['', '', ''],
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
    ? (await User.find({}).select('-password -lockPasscode -securityAnswers').sort({ online: -1, lastSeen: -1 }).lean()).map(sanitizePublicUser)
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

async function saveUserLockSecurity(username, lockPasscode, securityAnswers) {
  const clean = (username || '').trim();
  if (!clean) return;
  const nextPass = typeof lockPasscode === 'string' ? lockPasscode.trim() : undefined;
  const nextAns = Array.isArray(securityAnswers)
    ? [
        String(securityAnswers[0] || '').trim().toLowerCase(),
        String(securityAnswers[1] || '').trim().toLowerCase(),
        String(securityAnswers[2] || '').trim().toLowerCase()
      ]
    : undefined;

  for (const [k, u] of memUsers.entries()) {
    if (k.toLowerCase() === clean.toLowerCase() || (u.username || '').toLowerCase() === clean.toLowerCase()) {
      if (nextPass !== undefined && nextPass !== '') u.lockPasscode = nextPass;
      if (nextAns !== undefined && nextAns.some(Boolean)) u.securityAnswers = nextAns;
      memUsers.set(k, u);
    }
  }

  if (useMongo) {
    try {
      const $set = {};
      if (nextPass !== undefined && nextPass !== '') $set.lockPasscode = nextPass;
      if (nextAns !== undefined && nextAns.some(Boolean)) $set.securityAnswers = nextAns;
      if (Object.keys($set).length > 0) {
        await User.updateMany(
          { username: new RegExp(`^${escapeRegex(clean)}$`, 'i') },
          { $set }
        );
      }
    } catch (_) {}
  }
}

async function setUserOnline(username, dpVal, bioVal, socialLinkVal, passwordVal, lockPasscodeVal, securityAnswersVal) {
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

  const cleanLockPass = typeof lockPasscodeVal === 'string' ? lockPasscodeVal.trim() : '';
  const cleanSecAns = Array.isArray(securityAnswersVal)
    ? [
        String(securityAnswersVal[0] || '').trim().toLowerCase(),
        String(securityAnswersVal[1] || '').trim().toLowerCase(),
        String(securityAnswersVal[2] || '').trim().toLowerCase()
      ]
    : null;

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

    if (cleanLockPass) {
      setFields.lockPasscode = cleanLockPass;
    } else {
      setOnInsertFields.lockPasscode = '';
    }

    if (cleanSecAns && cleanSecAns.some(Boolean)) {
      setFields.securityAnswers = cleanSecAns;
    } else {
      setOnInsertFields.securityAnswers = ['', '', ''];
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
      lockPasscode: '',
      securityAnswers: ['', '', ''],
      dp: '',
      bio: '',
      socialLink: '',
      hiddenFromChatList: false,
      blockedUsers: []
    };
    memUsers.set(clean, {
      username: clean,
      password: effectivePass !== undefined ? effectivePass : prev.password || '',
      lockPasscode: cleanLockPass || prev.lockPasscode || '',
      securityAnswers: (cleanSecAns && cleanSecAns.some(Boolean)) ? cleanSecAns : (prev.securityAnswers || ['', '', '']),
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
      entry.lastMessageText = m.deletedForEveryone
        ? '🚫 Message deleted'
        : m.text || (m.image ? '📷 Photo' : '');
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
    partners
  };
}

app.get('/health', (req, res) => {
  res.json({ ok: true, db: useMongo ? 'mongodb' : 'memory' });
});

app.get('/api/session/status', async (req, res) => {
  const uname = String(req.query.username || '').trim();
  if (!uname) {
    return res.json({ ok: true, status: 'active' });
  }

  if (uname.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase()) {
    return res.json({ ok: true, status: 'active' });
  }

  const deletedNotice = await checkDeletedNotice(uname);
  if (deletedNotice) {
    return res.json({
      ok: true,
      status: 'deleted',
      username: deletedNotice.username || uname,
      removedBy: deletedNotice.removedBy || 'BaziGarr 🚀'
    });
  }

  const allUsers = await getAllUsers({ includeHidden: true });
  const found = allUsers.find(u => (u.username || '').trim().toLowerCase() === uname.toLowerCase());
  if (!found) {
    return res.json({ ok: true, status: 'deleted', username: uname, removedBy: 'BaziGarr 🚀' });
  }

  if (found.hiddenFromChatList) {
    return res.json({ ok: true, status: 'hidden', username: found.username });
  }

  return res.json({ ok: true, status: 'active', username: found.username });
});

app.post('/api/session/ack-deleted', async (req, res) => {
  const uname = String((req.body && req.body.username) || '').trim();
  if (uname) {
    await clearDeletedNotice(uname);
  }
  res.json({ ok: true });
});

app.get('/api/users', async (req, res) => {
  try {
    const viewer = String(req.query.user || '').trim();
    const users = viewer ? await getUsersListForViewer(viewer) : await getAllUsers({ includeHidden: false });
    res.json({ ok: true, users });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/login', async (req, res) => {
  try {
    const { username, password } = req.body || {};
    const auth = await verifyCredentials(username, password);
    if (!auth.ok) {
      return res.status(401).json({ ok: false, error: auth.error || 'Invalid credentials' });
    }
    const token = createAdminToken(auth.username);
    return res.json({ ok: true, token, adminUser: auth.username });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/overview', requireAdminAuth, async (req, res) => {
  try {
    const users = await getAllUsers({ includeHidden: true });
    const allMsgs = await getAllMessagesStore();
    return res.json({
      ok: true,
      users,
      totalMessages: allMsgs.length,
      onlineCount: users.filter(u => u.online).length
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/user-inspector', requireAdminAuth, async (req, res) => {
  try {
    const targetUsername = String(req.query.username || '').trim();
    if (!targetUsername) {
      return res.status(400).json({ ok: false, error: 'username query required' });
    }
    const data = await buildUserInspectorData(targetUsername);
    return res.json({ ok: true, ...data });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/delete-user', requireAdminAuth, async (req, res) => {
  try {
    const targetUsername = String((req.body && req.body.username) || '').trim();
    const deleteMessages = Boolean(req.body && req.body.deleteMessages);
    if (!targetUsername) {
      return res.status(400).json({ ok: false, error: 'username required' });
    }
    if (targetUsername.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase()) {
      return res.status(400).json({ ok: false, error: 'Cannot delete primary admin account' });
    }

    await deleteUserCompletely(targetUsername, { deleteMessages, recordNotice: true });
    await emitPersonalizedUsersLists();
    const users = await getAllUsers({ includeHidden: true });
    return res.json({ ok: true, deletedUsername: targetUsername, users });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/toggle-hide-user', requireAdminAuth, async (req, res) => {
  try {
    const targetUsername = String((req.body && req.body.username) || '').trim();
    const hidden = Boolean(req.body && req.body.hidden);
    if (!targetUsername) {
      return res.status(400).json({ ok: false, error: 'username required' });
    }
    const result = await setUserVisibility(targetUsername, hidden);
    await emitPersonalizedUsersLists();
    const users = await getAllUsers({ includeHidden: true });
    return res.json({ ...result, users });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/admin/conversation', requireAdminAuth, async (req, res) => {
  try {
    const userA = String(req.query.userA || '').trim();
    const userB = String(req.query.userB || '').trim();
    if (!userA || !userB) {
      return res.status(400).json({ ok: false, error: 'userA and userB required' });
    }
    const { roomId, messages } = await fetchRoomMessagesPaginated(userA, userB, { limit: 100 });
    return res.json({ ok: true, roomId, messages });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/admin/delete-message', requireAdminAuth, async (req, res) => {
  try {
    const messageId = String((req.body && req.body.messageId) || '').trim();
    if (!messageId) {
      return res.status(400).json({ ok: false, error: 'messageId required' });
    }

    let updatedMsg = null;
    if (useMongo) {
      updatedMsg = await Message.findByIdAndUpdate(
        messageId,
        { $set: { deletedForEveryone: true, text: '', image: '' } },
        { new: true }
      ).lean();
    } else {
      const found = memMessages.find(m => String(m.id) === messageId);
      if (found) {
        found.deletedForEveryone = true;
        found.text = '';
        found.image = '';
        updatedMsg = { ...found };
      }
    }

    if (updatedMsg) {
      io.emit('message_updated', updatedMsg);
    }

    return res.json({ ok: true, deletedMessageId: messageId });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/admin', (req, res) => {
  res.sendFile(path.join(__dirname, 'admin.html'));
});

io.on('connection', (socket) => {
  socket.on('register_user', async (payload, ack) => {
    try {
      const username = typeof payload === 'string' ? payload.trim() : (payload && payload.username ? String(payload.username).trim() : '');
      const dp = payload && typeof payload.dp === 'string' ? payload.dp : '';
      const bio = payload && typeof payload.bio === 'string' ? payload.bio.trim() : '';
      const socialLink = payload && typeof payload.socialLink === 'string' ? payload.socialLink.trim() : '';
      const password = payload && typeof payload.password === 'string' ? payload.password : '';
      const lockPasscode = payload && typeof payload.lockPasscode === 'string' ? payload.lockPasscode.trim() : '';
      const securityAnswers = payload && Array.isArray(payload.securityAnswers) ? payload.securityAnswers : null;
      if (!username) return;

      const deletedNotice = await checkDeletedNotice(username);
      if (deletedNotice && username.toLowerCase() !== DEFAULT_ADMIN_USER.toLowerCase()) {
        socket.emit('force_logout', {
          username,
          warningTitle: 'WARNING ⚠️',
          mainNotice: 'YOU ACCOUNT DELETE PERMANENT !!',
          removedBy: 'Removed by BaziGarr 🚀 !!'
        });
        if (typeof ack === 'function') ack({ ok: false, deleted: true });
        return;
      }

      if (username.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase() && password && password !== DEFAULT_ADMIN_PASS) {
        if (typeof ack === 'function') ack({ ok: false, error: 'Invalid password' });
        return;
      }

      const prevSockUser = socketToUser.get(socket.id);
      if (prevSockUser && prevSockUser !== username) {
        removeUserSocket(socket.id);
      }

      addUserSocket(username, socket.id);
      await setUserOnline(username, dp, bio, socialLink, password, lockPasscode, securityAnswers);

      let undelivered = [];
      const uRegex = new RegExp(`^${escapeRegex(username)}$`, 'i');
      if (useMongo) {
        undelivered = await Message.find({
          receiver: uRegex,
          deliveredTo: { $nin: [username] }
        }).lean();

        if (undelivered.length > 0) {
          await Message.updateMany(
            { _id: { $in: undelivered.map(m => m._id) } },
            { $addToSet: { deliveredTo: username } }
          );
        }
      } else {
        undelivered = memMessages.filter(
          m => (m.receiver || '').toLowerCase() === username.toLowerCase() && !(m.deliveredTo || []).includes(username)
        );
        undelivered.forEach(m => {
          m.deliveredTo = m.deliveredTo || [];
          if (!m.deliveredTo.includes(username)) m.deliveredTo.push(username);
        });
      }

      const notifiedRooms = new Set();
      for (const m of undelivered) {
        if (!notifiedRooms.has(m.roomId)) {
          notifiedRooms.add(m.roomId);
          for (const sid of getSocketsForUser(m.sender)) {
            io.to(sid).emit('message_delivered', { roomId: m.roomId, deliveredTo: username });
          }
        }
      }

      await emitPersonalizedUsersLists();
      await emitBlockSyncToUser(username);
      if (typeof ack === 'function') {
        const users = await getUsersListForViewer(username);
        ack({ ok: true, users });
      }
    } catch (err) {
      console.error('register_user error:', err.message);
    }
  });

  socket.on('update_lock_security', async ({ username, lockPasscode, securityAnswers } = {}, ack) => {
    try {
      const clean = (username || '').trim();
      if (!clean) {
        if (typeof ack === 'function') ack({ ok: false, error: 'Username required' });
        return;
      }
      await saveUserLockSecurity(clean, lockPasscode, securityAnswers);
      if (typeof ack === 'function') ack({ ok: true });
    } catch (err) {
      if (typeof ack === 'function') ack({ ok: false, error: err.message });
    }
  });

  socket.on('set_block_user', async ({ blocker, target, blocked } = {}, ack) => {
    try {
      const result = await setBlockedStateBetweenUsers(blocker, target, Boolean(blocked));
      if (typeof ack === 'function') ack(result);
    } catch (err) {
      if (typeof ack === 'function') ack({ ok: false, error: err.message });
    }
  });

  socket.on('update_profile', async ({ oldUsername, newUsername, dp, bio, socialLink, lockPasscode, securityAnswers }, ack) => {
    try {
      const oldClean = (oldUsername || '').trim();
      const newClean = (newUsername || '').trim();
      if (!newClean) {
        if (ack) ack({ ok: false, error: 'Username cannot be empty' });
        return;
      }

      if (oldClean && oldClean.toLowerCase() !== newClean.toLowerCase()) {
        const taken = await isNameTaken(newClean, oldClean);
        if (taken) {
          if (ack) ack({ ok: false, error: 'Yeh username pehle se kisi aur user ne le liya hai!' });
          return;
        }
      }

      const oldRegex = oldClean ? new RegExp(`^${escapeRegex(oldClean)}$`, 'i') : null;
      const newRegex = new RegExp(`^${escapeRegex(newClean)}$`, 'i');

      let existingDp = typeof dp === 'string' ? dp : '';
      let existingBio = typeof bio === 'string' ? bio.trim() : '';
      let existingSocial = typeof socialLink === 'string' ? socialLink.trim() : '';
      let existingBlocked = [];
      let existingLockPass = typeof lockPasscode === 'string' ? lockPasscode.trim() : '';
      let existingSecAns = Array.isArray(securityAnswers) ? securityAnswers : ['', '', ''];

      if (useMongo) {
        const prevDoc =
          (oldRegex && (await User.findOne({ username: oldRegex }).lean())) ||
          (await User.findOne({ username: newRegex }).lean());
        if (prevDoc) {
          if (!existingDp) existingDp = prevDoc.dp || '';
          if (typeof bio !== 'string') existingBio = prevDoc.bio || '';
          if (typeof socialLink !== 'string') existingSocial = prevDoc.socialLink || '';
          existingBlocked = Array.isArray(prevDoc.blockedUsers) ? prevDoc.blockedUsers : [];
          if (!existingLockPass) existingLockPass = prevDoc.lockPasscode || '';
          if (!Array.isArray(securityAnswers)) existingSecAns = prevDoc.securityAnswers || ['', '', ''];
        }
      } else {
        const prevMem =
          Array.from(memUsers.values()).find(
            u => (oldClean && u.username.toLowerCase() === oldClean.toLowerCase()) || u.username.toLowerCase() === newClean.toLowerCase()
          );
        if (prevMem) {
          if (!existingDp) existingDp = prevMem.dp || '';
          if (typeof bio !== 'string') existingBio = prevMem.bio || '';
          if (typeof socialLink !== 'string') existingSocial = prevMem.socialLink || '';
          existingBlocked = Array.isArray(prevMem.blockedUsers) ? prevMem.blockedUsers : [];
          if (!existingLockPass) existingLockPass = prevMem.lockPasscode || '';
          if (!Array.isArray(securityAnswers)) existingSecAns = prevMem.securityAnswers || ['', '', ''];
        }
      }

      if (oldClean && oldClean.toLowerCase() !== newClean.toLowerCase()) {
        recentRenames.set(oldClean.toLowerCase(), {
          newUsername: newClean,
          dp: existingDp,
          bio: existingBio,
          socialLink: existingSocial,
          updatedAt: Date.now()
        });
        await recordRenameAlias(oldClean, newClean);

        if (useMongo) {
          await User.deleteMany({ username: oldRegex });
          await User.deleteMany({ username: newRegex, _id: { $exists: true } });
          await Message.updateMany({ sender: oldRegex }, { $set: { sender: newClean } });
          await Message.updateMany({ receiver: oldRegex }, { $set: { receiver: newClean } });

          const roomMsgs = await Message.find({
            $or: [{ sender: newClean }, { receiver: newClean }]
          }).lean();
          for (const rm of roomMsgs) {
            const updatedRoomId = makeRoomId(rm.sender, rm.receiver);
            if (rm.roomId !== updatedRoomId) {
              await Message.updateOne({ _id: rm._id }, { $set: { roomId: updatedRoomId } });
            }
          }
        } else {
          for (const [k, v] of Array.from(memUsers.entries())) {
            if (k.toLowerCase() === oldClean.toLowerCase() || v.username.toLowerCase() === newClean.toLowerCase()) {
              memUsers.delete(k);
            }
          }
          for (const m of memMessages) {
            if ((m.sender || '').toLowerCase() === oldClean.toLowerCase()) m.sender = newClean;
            if ((m.receiver || '').toLowerCase() === oldClean.toLowerCase()) m.receiver = newClean;
            if (m.sender && m.receiver) m.roomId = makeRoomId(m.sender, m.receiver);
          }
        }

        const oldSockets = userSockets.get(oldClean);
        if (oldSockets) {
          for (const sid of oldSockets) {
            socketToUser.set(sid, newClean);
            if (!userSockets.has(newClean)) userSockets.set(newClean, new Set());
            userSockets.get(newClean).add(sid);
          }
          userSockets.delete(oldClean);
        }
      }

      addUserSocket(newClean, socket.id);
      if (useMongo) {
        await User.deleteMany({ username: newRegex });
        await User.create({
          username: newClean,
          password: newClean.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase() ? DEFAULT_ADMIN_PASS : '',
          lockPasscode: existingLockPass,
          securityAnswers: existingSecAns,
          dp: existingDp,
          bio: existingBio,
          socialLink: existingSocial,
          blockedUsers: existingBlocked,
          online: true,
          lastSeen: new Date()
        });
      } else {
        for (const k of Array.from(memUsers.keys())) {
          if (k.toLowerCase() === newClean.toLowerCase()) memUsers.delete(k);
        }
        memUsers.set(newClean, {
          username: newClean,
          password: newClean.toLowerCase() === DEFAULT_ADMIN_USER.toLowerCase() ? DEFAULT_ADMIN_PASS : '',
          lockPasscode: existingLockPass,
          securityAnswers: existingSecAns,
          dp: existingDp,
          bio: existingBio,
          socialLink: existingSocial,
          blockedUsers: existingBlocked,
          online: true,
          lastSeen: new Date()
        });
      }

      await emitPersonalizedUsersLists();
      const users = await getUsersListForViewer(newClean);
      if (ack) {
        ack({
          ok: true,
          user: { username: newClean, dp: existingDp, bio: existingBio, socialLink: existingSocial },
          users
        });
      }
    } catch (err) {
      console.error('update_profile error:', err.message);
      if (ack) ack({ ok: false, error: 'Failed to update profile' });
    }
  });

  socket.on('join_room', async ({ userA, userB, limit }, ack) => {
    try {
      const a = (userA || '').trim();
      const b = (userB || '').trim();
      if (!a || !b) return;

      setUserActiveRoom(a, makeRoomId(a, b));

      const pageLimit = Number(limit) > 0 ? Number(limit) : INITIAL_MSG_LIMIT;
      const { roomId, messages, hasMore } = await fetchRoomMessagesPaginated(a, b, { limit: pageLimit });
      socket.join(roomId);

      const bRegex = new RegExp(`^${escapeRegex(b)}$`, 'i');
      const aRegex = new RegExp(`^${escapeRegex(a)}$`, 'i');

      if (useMongo) {
        await Message.updateMany(
          {
            roomId,
            sender: bRegex,
            receiver: aRegex,
            readBy: { $nin: [a] }
          },
          { $addToSet: { readBy: a, deliveredTo: a } }
        );
      } else {
        memMessages.forEach(m => {
          if (m.roomId === roomId && (m.sender || '').toLowerCase() === b.toLowerCase() && (m.receiver || '').toLowerCase() === a.toLowerCase()) {
            m.deliveredTo = m.deliveredTo || [];
            m.readBy = m.readBy || [];
            if (!m.deliveredTo.includes(a)) m.deliveredTo.push(a);
            if (!m.readBy.includes(a)) m.readBy.push(a);
          }
        });
      }

      for (const sid of getSocketsForUser(b)) {
        io.to(sid).emit('message_read', { roomId, readBy: a });
      }

      await emitPersonalizedUsersLists();

      socket.emit('chat_history', { roomId, messages, hasMore });
      if (typeof ack === 'function') {
        ack({ ok: true, roomId, messages, hasMore });
      }
    } catch (err) {
      console.error('join_room error:', err.message);
    }
  });

  socket.on('load_older_messages', async ({ userA, userB, beforeId, limit }, ack) => {
    try {
      const a = (userA || '').trim();
      const b = (userB || '').trim();
      if (!a || !b) {
        if (typeof ack === 'function') ack({ ok: false, messages: [], hasMore: false });
        return;
      }
      const pageLimit = Number(limit) > 0 ? Number(limit) : OLDER_MSG_LIMIT;
      const result = await fetchRoomMessagesPaginated(a, b, { beforeId, limit: pageLimit });
      if (typeof ack === 'function') {
        ack({ ok: true, ...result });
      }
    } catch (err) {
      if (typeof ack === 'function') ack({ ok: false, error: err.message, messages: [], hasMore: false });
    }
  });

  socket.on('leave_room', ({ username } = {}) => {
    const u = (username || '').trim() || socketToUser.get(socket.id) || '';
    if (u) setUserActiveRoom(u, '');
  });

  socket.on('send_message', async ({ sender, receiver, text, image, replyTo }) => {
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
      const receiverIsOnline = receiverSockets.length > 0;
      const receiverViewingThisRoom = getUserActiveRoom(r) === roomId;
      const deliveredTo = receiverIsOnline ? [r] : [];
      const readBy = receiverViewingThisRoom ? [r] : [];

      const replyPayload =
        replyTo && (replyTo.sender || replyTo.text || replyTo.hasImage)
          ? {
              sender: replyTo.sender || '',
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
          replyTo: replyPayload,
          deliveredTo,
          readBy,
          reactions: []
        });
        savedMsg = doc.toObject();
      } else {
        savedMsg = {
          id: `msg_${memIdCounter++}_${Date.now()}`,
          roomId,
          sender: s,
          receiver: r,
          text: cleanText,
          image: cleanImage,
          replyTo: replyPayload,
          edited: false,
          deletedForEveryone: false,
          deliveredTo,
          readBy,
          reactions: [],
          createdAt: new Date().toISOString()
        };
        memMessages.push(savedMsg);
      }

      const targetSocketIds = new Set([...getSocketsForUser(s), ...receiverSockets]);
      for (const sid of targetSocketIds) {
        io.to(sid).emit('new_message', savedMsg);
      }

      if (receiverIsOnline) {
        for (const sid of getSocketsForUser(s)) {
          io.to(sid).emit('message_delivered', { roomId, deliveredTo: r });
        }
      }
      if (receiverViewingThisRoom) {
        for (const sid of getSocketsForUser(s)) {
          io.to(sid).emit('message_read', { roomId, readBy: r });
        }
      }

      await emitPersonalizedUsersLists();
    } catch (err) {
      console.error('send_message error:', err.message);
    }
  });

  socket.on('mark_read', async ({ roomId, reader, sender }) => {
    try {
      if (!roomId || !reader) return;
      const readerRegex = new RegExp(`^${escapeRegex(reader)}$`, 'i');
      if (useMongo) {
        await Message.updateMany(
          { roomId, receiver: readerRegex, readBy: { $nin: [reader] } },
          { $addToSet: { readBy: reader, deliveredTo: reader } }
        );
      } else {
        memMessages.forEach(m => {
          if (m.roomId === roomId && (m.receiver || '').toLowerCase() === reader.toLowerCase()) {
            m.deliveredTo = m.deliveredTo || [];
            m.readBy = m.readBy || [];
            if (!m.deliveredTo.includes(reader)) m.deliveredTo.push(reader);
            if (!m.readBy.includes(reader)) m.readBy.push(reader);
          }
        });
      }

      if (sender) {
        for (const sid of getSocketsForUser(sender)) {
          io.to(sid).emit('message_read', { roomId, readBy: reader });
        }
      }
      await emitPersonalizedUsersLists();
    } catch (err) {
      console.error('mark_read error:', err.message);
    }
  });

  socket.on('typing', async ({ from, to, isTyping }) => {
    if (!from || !to) return;
    if (await isPairBlocked(from, to)) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('typing', { from, isTyping: Boolean(isTyping) });
    }
  });

  socket.on('toggle_reaction', async ({ messageId, user, emoji }) => {
    try {
      if (!messageId || !user || !emoji) return;
      let updated = null;

      if (useMongo) {
        const msg = await Message.findById(messageId);
        if (!msg || msg.deletedForEveryone) return;
        const idx = msg.reactions.findIndex(r => r.by === user);
        if (idx >= 0) {
          if (msg.reactions[idx].emoji === emoji) msg.reactions.splice(idx, 1);
          else msg.reactions[idx].emoji = emoji;
        } else {
          msg.reactions.push({ by: user, emoji });
        }
        await msg.save();
        updated = msg.toObject();
      } else {
        const msg = memMessages.find(m => String(m.id) === String(messageId));
        if (!msg || msg.deletedForEveryone) return;
        msg.reactions = msg.reactions || [];
        const idx = msg.reactions.findIndex(r => r.by === user);
        if (idx >= 0) {
          if (msg.reactions[idx].emoji === emoji) msg.reactions.splice(idx, 1);
          else msg.reactions[idx].emoji = emoji;
        } else {
          msg.reactions.push({ by: user, emoji });
        }
        updated = { ...msg };
      }

      if (updated) {
        const targets = new Set([...getSocketsForUser(updated.sender), ...getSocketsForUser(updated.receiver)]);
        for (const sid of targets) {
          io.to(sid).emit('message_updated', updated);
        }
      }
    } catch (err) {
      console.error('toggle_reaction error:', err.message);
    }
  });

  socket.on('edit_message', async ({ messageId, editor, newText }) => {
    try {
      const cleanText = (newText || '').trim();
      if (!messageId || !cleanText) return;
      let updated = null;

      if (useMongo) {
        const msg = await Message.findById(messageId);
        if (!msg || msg.deletedForEveryone) return;
        if (editor && msg.sender.toLowerCase() !== editor.toLowerCase()) return;
        msg.text = cleanText;
        msg.edited = true;
        await msg.save();
        updated = msg.toObject();
      } else {
        const msg = memMessages.find(m => String(m.id) === String(messageId));
        if (!msg || msg.deletedForEveryone) return;
        if (editor && (msg.sender || '').toLowerCase() !== editor.toLowerCase()) return;
        msg.text = cleanText;
        msg.edited = true;
        updated = { ...msg };
      }

      if (updated) {
        const targets = new Set([...getSocketsForUser(updated.sender), ...getSocketsForUser(updated.receiver)]);
        for (const sid of targets) {
          io.to(sid).emit('message_updated', updated);
        }
      }
    } catch (err) {
      console.error('edit_message error:', err.message);
    }
  });

  socket.on('delete_message', async ({ messageId, requester }) => {
    try {
      if (!messageId) return;
      let updated = null;

      if (useMongo) {
        const msg = await Message.findById(messageId);
        if (!msg) return;
        if (requester && msg.sender.toLowerCase() !== requester.toLowerCase()) return;
        msg.deletedForEveryone = true;
        msg.text = '';
        msg.image = '';
        await msg.save();
        updated = msg.toObject();
      } else {
        const msg = memMessages.find(m => String(m.id) === String(messageId));
        if (!msg) return;
        if (requester && (msg.sender || '').toLowerCase() !== requester.toLowerCase()) return;
        msg.deletedForEveryone = true;
        msg.text = '';
        msg.image = '';
        updated = { ...msg };
      }

      if (updated) {
        const targets = new Set([...getSocketsForUser(updated.sender), ...getSocketsForUser(updated.receiver)]);
        for (const sid of targets) {
          io.to(sid).emit('message_updated', updated);
        }
      }
    } catch (err) {
      console.error('delete_message error:', err.message);
    }
  });

  socket.on('webrtc_call_user', async ({ to, from, offer, isVideo } = {}) => {
    if (!to || !offer) return;
    if (await isPairBlocked(from, to)) {
      socket.emit('webrtc_call_unavailable', { to, reason: 'blocked' });
      return;
    }
    const targetSids = getSocketsForUser(to);
    if (targetSids.length === 0) {
      socket.emit('webrtc_call_unavailable', { to, reason: 'offline' });
      return;
    }
    for (const sid of targetSids) {
      io.to(sid).emit('webrtc_incoming_call', { from, offer, isVideo: Boolean(isVideo) });
    }
  });

  socket.on('webrtc_ringing', ({ to, from }) => {
    if (!to) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_ringing', { from });
    }
  });

  socket.on('webrtc_answer_call', ({ to, answer, from }) => {
    if (!to || !answer) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_call_answered', { answer, from });
    }
  });

  socket.on('webrtc_ice_candidate', ({ to, candidate, from }) => {
    if (!to || !candidate) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_ice_candidate', { candidate, from });
    }
  });

  socket.on('webrtc_video_state', ({ to, from, enabled }) => {
    if (!to) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_video_state', { from, enabled: Boolean(enabled) });
    }
  });

  socket.on('webrtc_hangup', ({ to, from }) => {
    if (!to) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_call_ended', { from });
    }
  });

  socket.on('disconnect', async () => {
    const wentOfflineUser = removeUserSocket(socket.id);
    if (wentOfflineUser) {
      setUserActiveRoom(wentOfflineUser, '');
      await setUserOffline(wentOfflineUser);
      await emitPersonalizedUsersLists();
    }
  });
});

async function startServer() {
  if (MONGO_URI) {
    try {
      await mongoose.connect(MONGO_URI, { serverSelectionTimeoutMS: 8000 });
      useMongo = true;
      console.log('Connected to MongoDB Atlas');
    } catch (err) {
      useMongo = false;
      console.log('MongoDB connection failed, using in-memory fallback:', err.message);
    }
  } else {
    console.log('No MONGO_URI set, using in-memory fallback');
  }

  await ensureDefaultCredentials();

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Server running on http://0.0.0.0:${PORT}`);
  });
}

startServer();
