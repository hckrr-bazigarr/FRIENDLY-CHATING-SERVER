const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mongoose = require('mongoose');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 8 * 1024 * 1024,
  cors: { origin: '*', methods: ['GET', 'POST'] }
});

const PORT = process.env.PORT || 3000;
const MONGO_URI = process.env.MONGO_URI || process.env.MONGODB_URI || '';

app.use(express.json({ limit: '8mb' }));
app.use(express.static(__dirname));

function escapeRegex(str) {
  return String(str).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function makeRoomId(userA, userB) {
  return [String(userA).trim(), String(userB).trim()]
    .sort((a, b) => a.localeCompare(b, undefined, { sensitivity: 'base' }))
    .join('__');
}

let useMongo = false;

const userSchema = new mongoose.Schema(
  {
    username: { type: String, required: true, unique: true, trim: true },
    dp: { type: String, default: '' },
    bio: { type: String, default: '' },
    socialLink: { type: String, default: '' },
    online: { type: Boolean, default: false },
    lastSeen: { type: Date, default: Date.now }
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

const aliasSchema = new mongoose.Schema(
  {
    oldNameLower: { type: String, required: true, unique: true, lowercase: true, trim: true },
    currentUsername: { type: String, required: true, trim: true }
  },
  { timestamps: true }
);

const User = mongoose.model('User', userSchema);
const Message = mongoose.model('Message', messageSchema);
const UserAlias = mongoose.model('UserAlias', aliasSchema);

// Fallback in-memory store if MONGO_URI is not configured
const memUsers = new Map();
const memMessages = [];
let memIdCounter = 1;

// Active socket & rename tracking
const userSockets = new Map();
const socketToUser = new Map();
const recentRenames = new Map();
const memAliases = new Map();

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


const userActiveRoom = new Map(); // userLower -> roomId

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
  const counts = {}; // senderLower -> count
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

async function getAllUsers() {
  const rawList = useMongo
    ? (await User.find({}).sort({ online: -1, lastSeen: -1 }).lean()).map(u => ({
        username: u.username,
        dp: u.dp || '',
        bio: u.bio || '',
        socialLink: u.socialLink || '',
        online: Boolean(u.online),
        lastSeen: u.lastSeen || u.updatedAt || new Date()
      }))
    : Array.from(memUsers.values())
        .map(u => ({
          username: u.username,
          dp: u.dp || '',
          bio: u.bio || '',
          socialLink: u.socialLink || '',
          online: Boolean(u.online),
          lastSeen: u.lastSeen || new Date()
        }))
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
    return !retiredSet.has(key);
  });
}

async function getUsersListForViewer(viewerUsername) {
  const baseList = await getAllUsers();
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
    const baseList = await getAllUsers();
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

    // Any connected sockets not yet mapped get base list
    for (const [sid, sockObj] of io.sockets.sockets.entries()) {
      if (!emittedSocketIds.has(sid)) {
        sockObj.emit('users_list', baseList);
      }
    }
  } catch (err) {
    console.error('emitPersonalizedUsersLists error:', err.message);
  }
}

async function broadcastUsersList() {
  try {
    const list = await getAllUsers();
    io.emit('users_list', list);
  } catch (err) {
    console.error('broadcastUsersList error:', err.message);
  }
}

async function setUserOnline(username, dpVal, bioVal, socialLinkVal) {
  const clean = (username || '').trim();
  if (!clean) return;
  memAliases.delete(clean.toLowerCase());
  if (useMongo) {
    await UserAlias.deleteMany({ oldNameLower: clean.toLowerCase() });
    await User.deleteMany({
      username: { $regex: `^${escapeRegex(clean)}$`, $options: 'i', $ne: clean }
    });
    const setFields = { online: true, lastSeen: new Date() };
    const setOnInsertFields = { username: clean };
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
    const prev = memUsers.get(clean) || { username: clean, dp: '', bio: '', socialLink: '' };
    memUsers.set(clean, {
      username: clean,
      dp: typeof dpVal === 'string' && dpVal.length > 0 ? dpVal : (prev.dp || ''),
      bio: typeof bioVal === 'string' ? bioVal.trim() : (prev.bio || ''),
      socialLink: typeof socialLinkVal === 'string' ? socialLinkVal.trim() : (prev.socialLink || ''),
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
  const set = userSockets.get(username);
  return set ? Array.from(set) : [];
}

async function deleteUserCompletely(targetUsername) {
  const clean = (targetUsername || '').trim();
  if (!clean) return;
  if (useMongo) {
    await User.deleteMany({
      username: { $regex: `^${escapeRegex(clean)}$`, $options: 'i' }
    });
  }
  for (const key of Array.from(memUsers.keys())) {
    if (key.toLowerCase() === clean.toLowerCase()) {
      memUsers.delete(key);
    }
  }
  for (const [k, s] of Array.from(userSockets.entries())) {
    if (k.toLowerCase() === clean.toLowerCase()) {
      for (const sid of s) socketToUser.delete(sid);
      userSockets.delete(k);
    }
  }
}

app.get('/api/users', async (req, res) => {
  try {
    const viewer = ((req.query && req.query.user) || '').trim();
    const users = viewer ? await getUsersListForViewer(viewer) : await getAllUsers();
    res.json({ ok: true, users });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/users/purge', async (req, res) => {
  try {
    const target = ((req.body && req.body.username) || '').trim();
    if (!target) return res.status(400).json({ ok: false, error: 'username required' });

    await deleteUserCompletely(target);
    await emitPersonalizedUsersLists();
    res.json({ ok: true, purged: target });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

io.on('connection', (socket) => {
  socket.on('register_user', async ({ username, dp, checkOnly } = {}, ack) => {
    try {
      const cleanName = (username || '').trim();
      if (!cleanName) {
        if (typeof ack === 'function') ack({ ok: false, error: 'Username required' });
        return;
      }

      const currentMapped = socketToUser.get(socket.id);
      if (
        currentMapped &&
        currentMapped.toLowerCase() !== cleanName.toLowerCase() &&
        recentRenames.get(cleanName.toLowerCase()) === currentMapped
      ) {
        await setUserOnline(currentMapped, dp || '');
        await emitPersonalizedUsersLists();
        if (typeof ack === 'function') ack({ ok: true, username: currentMapped });
        return;
      }

      const taken = await isNameTaken(cleanName, socketToUser.get(socket.id) || '');
      if (checkOnly) {
        if (typeof ack === 'function') ack({ ok: !taken, taken });
        return;
      }

      const prevUser = socketToUser.get(socket.id);
      if (prevUser && prevUser !== cleanName) {
        const lastRemaining = removeUserSocket(socket.id);
        if (lastRemaining) await setUserOffline(lastRemaining);
      }

      addUserSocket(cleanName, socket.id);
      await setUserOnline(cleanName, dp || '');
      await emitPersonalizedUsersLists();

      if (typeof ack === 'function') ack({ ok: true, username: cleanName });
    } catch (err) {
      console.error('register_user error:', err.message);
      if (typeof ack === 'function') ack({ ok: false, error: err.message });
    }
  });

  socket.on('update_profile', async ({ oldUsername, newUsername, dp, bio, socialLink } = {}, ack) => {
    try {
      const oldClean = (oldUsername || '').trim();
      const newClean = (newUsername || '').trim();
      if (!oldClean || !newClean) {
        if (typeof ack === 'function') ack({ ok: false, error: 'Invalid username' });
        return;
      }

      if (oldClean.toLowerCase() !== newClean.toLowerCase()) {
        const taken = await isNameTaken(newClean, oldClean);
        if (taken) {
          if (typeof ack === 'function') ack({ ok: false, taken: true, error: 'name already taken' });
          return;
        }
      }

      if (oldClean.toLowerCase() !== newClean.toLowerCase() || oldClean !== newClean) {
        await deleteUserCompletely(oldClean);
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
        await deleteUserCompletely(oldClean);
      }

      const cleanBio = typeof bio === 'string' ? bio.trim() : '';
      const cleanSocial = typeof socialLink === 'string' ? socialLink.trim() : '';
      await setUserOnline(newClean, dp || '', cleanBio, cleanSocial);
      const updatedUser = {
        username: newClean,
        dp: dp || '',
        bio: cleanBio,
        socialLink: cleanSocial,
        online: true,
        lastSeen: new Date()
      };

      const freshList = await getAllUsers();
      io.emit('users_list', freshList);
      if (typeof ack === 'function') ack({ ok: true, user: updatedUser, users: freshList });
    } catch (err) {
      console.error('update_profile error:', err.message);
      if (typeof ack === 'function') ack({ ok: false, error: err.message });
    }
  });

  socket.on('join_room', async ({ userA, userB } = {}, ack) => {
    try {
      const a = (userA || '').trim();
      const b = (userB || '').trim();
      if (!a || !b) return;

      const roomId = makeRoomId(a, b);
      socket.join(roomId);

      let messages = [];
      if (useMongo) {
        const legacyRoomA = a.toLowerCase() === 'bazigarrr' ? makeRoomId('BaziGarr', b) : roomId;
        const legacyRoomB = b.toLowerCase() === 'bazigarrr' ? makeRoomId(a, 'BaziGarr') : roomId;
        messages = await Message.find({
          $or: [
            { roomId },
            { roomId: legacyRoomA },
            { roomId: legacyRoomB },
            { sender: { $regex: `^${escapeRegex(a)}$`, $options: 'i' }, receiver: { $regex: `^${escapeRegex(b)}$`, $options: 'i' } },
            { sender: { $regex: `^${escapeRegex(b)}$`, $options: 'i' }, receiver: { $regex: `^${escapeRegex(a)}$`, $options: 'i' } },
            { sender: 'BaziGarr', receiver: { $regex: `^${escapeRegex(b)}$`, $options: 'i' } },
            { sender: { $regex: `^${escapeRegex(b)}$`, $options: 'i' }, receiver: 'BaziGarr' }
          ]
        })
          .sort({ createdAt: 1 })
          .lean();

        await Message.updateMany(
          { sender: b, receiver: a, readBy: { $ne: a } },
          { $addToSet: { deliveredTo: a, readBy: a } }
        );
      } else {
        messages = memMessages
          .filter(
            m =>
              m.roomId === roomId ||
              (m.sender === a && m.receiver === b) ||
              (m.sender === b && m.receiver === a)
          )
          .sort((x, y) => new Date(x.createdAt) - new Date(y.createdAt));

        for (const m of messages) {
          if (m.sender === b && m.receiver === a) {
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
        ack({ ok: true, roomId, messages });
      } else {
        socket.emit('chat_history', { roomId, messages });
      }
    } catch (err) {
      console.error('join_room error:', err.message);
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

  socket.on('send_message', async ({ sender, receiver, text, image, replyTo } = {}) => {
    try {
      const s = (sender || '').trim();
      const r = (receiver || '').trim();
      const cleanText = typeof text === 'string' ? text.trim() : '';
      const cleanImage = typeof image === 'string' ? image : '';
      if (!s || !r || (!cleanText && !cleanImage)) return;

      const roomId = makeRoomId(s, r);
      socket.join(roomId);

      const receiverSockets = getSocketsForUser(r);
      const isReceiverOnline = receiverSockets.length > 0;
      const deliveredTo = isReceiverOnline ? [r] : [];

      const replyPayload =
        replyTo && (replyTo.sender || replyTo.user || replyTo.text)
          ? {
              sender: replyTo.sender || replyTo.user || '',
              text: replyTo.text || '',
              hasImage: Boolean(replyTo.hasImage)
            }
          : undefined;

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
          readBy: [],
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
          replyTo: replyPayload || null,
          edited: false,
          deletedForEveryone: false,
          deliveredTo,
          readBy: [],
          reactions: [],
          createdAt: new Date().toISOString()
        };
        memMessages.push(savedMsg);
      }

      io.to(roomId).emit('new_message', savedMsg);

      const receiverActiveRoom = getUserActiveRoom(r);
      const isReceiverInThisRoom = isReceiverOnline && receiverActiveRoom === roomId;

      if (isReceiverInThisRoom) {
        if (useMongo && (savedMsg._id || savedMsg.id)) {
          try {
            await Message.findByIdAndUpdate(savedMsg._id || savedMsg.id, {
              $addToSet: { deliveredTo: r, readBy: r }
            });
          } catch (_) {}
        } else {
          if (!savedMsg.deliveredTo.includes(r)) savedMsg.deliveredTo.push(r);
          if (!savedMsg.readBy.includes(r)) savedMsg.readBy.push(r);
        }
        for (const sid of getSocketsForUser(s)) {
          io.to(sid).emit('message_read', { roomId, readBy: r });
        }
      } else if (isReceiverOnline) {
        for (const sid of getSocketsForUser(s)) {
          io.to(sid).emit('message_delivered', { roomId, messageId: savedMsg._id || savedMsg.id });
        }
        const receiverUsers = await getUsersListForViewer(r);
        for (const sid of getSocketsForUser(r)) {
          io.to(sid).emit('users_list', receiverUsers);
        }
      }
    } catch (err) {
      console.error('send_message error:', err.message);
    }
  });

  socket.on('mark_read', async ({ roomId, reader, sender } = {}) => {
    try {
      const rd = (reader || '').trim();
      const snd = (sender || '').trim();
      const rid = roomId || (rd && snd ? makeRoomId(rd, snd) : '');
      if (!rid || !rd) return;

      if (useMongo) {
        await Message.updateMany(
          { roomId: rid, receiver: rd, readBy: { $ne: rd } },
          { $addToSet: { deliveredTo: rd, readBy: rd } }
        );
      } else {
        for (const m of memMessages) {
          if (m.roomId === rid && m.receiver === rd) {
            if (!m.deliveredTo.includes(rd)) m.deliveredTo.push(rd);
            if (!m.readBy.includes(rd)) m.readBy.push(rd);
          }
        }
      }

      const readerUsers = await getUsersListForViewer(rd);
      for (const sid of getSocketsForUser(rd)) {
        io.to(sid).emit('users_list', readerUsers);
      }

      if (snd) {
        for (const sid of getSocketsForUser(snd)) {
          io.to(sid).emit('message_read', { roomId: rid, readBy: rd });
        }
      } else {
        io.to(rid).emit('message_read', { roomId: rid, readBy: rd });
      }
    } catch (err) {
      console.error('mark_read error:', err.message);
    }
  });

  socket.on('typing', ({ from, to, isTyping } = {}) => {
    if (!from || !to) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('typing', { from, isTyping: Boolean(isTyping) });
    }
  });

  socket.on('edit_message', async ({ messageId, editor, newText } = {}) => {
    try {
      const cleanText = (newText || '').trim();
      if (!messageId || !cleanText) return;

      if (useMongo) {
        const doc = await Message.findById(messageId);
        if (!doc || doc.deletedForEveryone) return;
        if (editor && doc.sender !== editor) return;
        doc.text = cleanText;
        doc.edited = true;
        await doc.save();
        io.to(doc.roomId).emit('message_updated', doc.toObject());
      } else {
        const msg = memMessages.find(m => String(m.id) === String(messageId));
        if (!msg || msg.deletedForEveryone) return;
        if (editor && msg.sender !== editor) return;
        msg.text = cleanText;
        msg.edited = true;
        io.to(msg.roomId).emit('message_updated', msg);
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
        if (requester && doc.sender !== requester) return;
        doc.text = '🚫 This message was deleted';
        doc.image = '';
        doc.deletedForEveryone = true;
        await doc.save();
        io.to(doc.roomId).emit('message_updated', doc.toObject());
      } else {
        const msg = memMessages.find(m => String(m.id) === String(messageId));
        if (!msg) return;
        if (requester && msg.sender !== requester) return;
        msg.text = '🚫 This message was deleted';
        msg.image = '';
        msg.deletedForEveryone = true;
        io.to(msg.roomId).emit('message_updated', msg);
      }
    } catch (err) {
      console.error('delete_message error:', err.message);
    }
  });

  socket.on('toggle_reaction', async ({ messageId, user, emoji } = {}) => {
    try {
      if (!messageId || !user || !emoji) return;

      if (useMongo) {
        const doc = await Message.findById(messageId);
        if (!doc || doc.deletedForEveryone) return;
        const idx = doc.reactions.findIndex(r => r.by === user);
        if (idx >= 0) {
          if (doc.reactions[idx].emoji === emoji) {
            doc.reactions.splice(idx, 1);
          } else {
            doc.reactions[idx].emoji = emoji;
          }
        } else {
          doc.reactions.push({ by: user, emoji });
        }
        await doc.save();
        io.to(doc.roomId).emit('message_updated', doc.toObject());
      } else {
        const msg = memMessages.find(m => String(m.id) === String(messageId));
        if (!msg || msg.deletedForEveryone) return;
        const idx = msg.reactions.findIndex(r => r.by === user);
        if (idx >= 0) {
          if (msg.reactions[idx].emoji === emoji) {
            msg.reactions.splice(idx, 1);
          } else {
            msg.reactions[idx].emoji = emoji;
          }
        } else {
          msg.reactions.push({ by: user, emoji });
        }
        io.to(msg.roomId).emit('message_updated', msg);
      }
    } catch (err) {
      console.error('toggle_reaction error:', err.message);
    }
  });

  socket.on('webrtc_call_user', ({ to, from, offer } = {}) => {
    if (!to || !offer) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_incoming_call', { from, offer });
    }
  });

  socket.on('webrtc_answer_call', ({ to, from, answer } = {}) => {
    if (!to || !answer) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_call_answered', { from, answer });
    }
  });

  socket.on('webrtc_ice_candidate', ({ to, from, candidate } = {}) => {
    if (!to || !candidate) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_ice_candidate', { from, candidate });
    }
  });

  socket.on('webrtc_hangup', ({ to, from } = {}) => {
    if (!to) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_call_ended', { from });
    }
  });

  socket.on('disconnect', async () => {
    const offlineUsername = removeUserSocket(socket.id);
    if (offlineUsername) {
      setUserActiveRoom(offlineUsername, '');
      await setUserOffline(offlineUsername);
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
      console.error('MongoDB connection failed, using memory fallback:', err.message);
      useMongo = false;
    }
  } else {
    console.log('MONGO_URI not set, running with in-memory store');
  }

  if (useMongo) {
    try {
      await User.deleteMany({ username: /^bazigarrr$/i });
      const hasImBaziGarr = await User.findOne({ username: /^i'm bazigarr$/i }).lean();
      if (hasImBaziGarr) {
        await User.deleteMany({ username: /^bazigarr$/i });
        await UserAlias.findOneAndUpdate(
          { oldNameLower: 'bazigarr' },
          { $set: { oldNameLower: 'bazigarr', currentUsername: hasImBaziGarr.username } },
          { upsert: true, new: true }
        );
      }
    } catch (_) {}
  }

  server.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
  });
}

startServer();
