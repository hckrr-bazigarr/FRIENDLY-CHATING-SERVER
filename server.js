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
const memUsers = new Map(); // username -> { username, dp, online, lastSeen }
const memMessages = []; // array of message objects
let memIdCounter = 1;

// Active socket tracking
const userSockets = new Map(); // username -> Set<socketId>
const socketToUser = new Map(); // socketId -> username
const recentRenames = new Map(); // oldLower -> newUsername
const memAliases = new Map(); // oldLower -> currentUsername

async function recordRenameAlias(oldUsername, newUsername) {
  const oldClean = (oldUsername || '').trim();
  const newClean = (newUsername || '').trim();
  if (!oldClean || !newClean) return;
  const oldLower = oldClean.toLowerCase();
  const newLower = newClean.toLowerCase();
  if (oldLower === newLower) return;

  // Point oldLower -> newClean
  memAliases.set(oldLower, newClean);
  // Also if any older alias pointed to oldLower, update it to point to newClean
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

  // Never retire a name that is currently active as the latest username
  for (const cur of activeCurrents) {
    retired.delete(cur);
  }
  return retired;
}

async function getAllUsers() {
  const rawList = useMongo
    ? (await User.find({}).sort({ online: -1, lastSeen: -1 }).lean()).map(u => ({
        username: u.username,
        dp: u.dp || '',
        online: Boolean(u.online),
        lastSeen: u.lastSeen || u.updatedAt || new Date()
      }))
    : Array.from(memUsers.values())
        .map(u => ({
          username: u.username,
          dp: u.dp || '',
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

async function broadcastUsersList() {
  try {
    const list = await getAllUsers();
    io.emit('users_list', list);
  } catch (err) {
    console.error('broadcastUsersList error:', err.message);
  }
}

async function setUserOnline(username, dpVal) {
  const clean = (username || '').trim();
  if (!clean) return;
  memAliases.delete(clean.toLowerCase());
  if (useMongo) {
    await UserAlias.deleteMany({ oldNameLower: clean.toLowerCase() });
    // Remove any exact-case mismatch variants with same lowercase spelling so duplicate casing never appears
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
    await User.findOneAndUpdate(
      { username: clean },
      { $set: setFields, $setOnInsert: setOnInsertFields },
      { upsert: true, new: true }
    );
  } else {
    const prev = memUsers.get(clean) || { username: clean, dp: '' };
    memUsers.set(clean, {
      username: clean,
      dp: typeof dpVal === 'string' && dpVal.length > 0 ? dpVal : (prev.dp || ''),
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

// REST endpoint for users sync
app.get('/api/users', async (req, res) => {
  try {
    const users = await getAllUsers();
    res.json({ ok: true, users });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});


// Optional endpoint to purge an old/stale username completely
app.post('/api/users/purge', async (req, res) => {
  try {
    const target = (req.body && req.body.username || '').trim();
    if (!target) return res.status(400).json({ ok: false, error: 'username required' });

    if (useMongo) {
      await User.deleteMany({ username: { $regex: `^${escapeRegex(target)}$`, $options: 'i' } });
    }
    for (const key of Array.from(memUsers.keys())) {
      if (key.toLowerCase() === target.toLowerCase()) memUsers.delete(key);
    }
    for (const [k, s] of Array.from(userSockets.entries())) {
      if (k.toLowerCase() === target.toLowerCase()) {
        for (const sid of s) socketToUser.delete(sid);
        userSockets.delete(k);
      }
    }
    await broadcastUsersList();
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

      // If this exact socket just renamed away from `cleanName` to a new name, keep the new name
      const currentMapped = socketToUser.get(socket.id);
      if (currentMapped && currentMapped.toLowerCase() !== cleanName.toLowerCase() && recentRenames.get(cleanName.toLowerCase()) === currentMapped) {
        await setUserOnline(currentMapped, dp || '');
        await broadcastUsersList();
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
      await broadcastUsersList();

      if (typeof ack === 'function') ack({ ok: true, username: cleanName });
    } catch (err) {
      console.error('register_user error:', err.message);
      if (typeof ack === 'function') ack({ ok: false, error: err.message });
    }
  });

  socket.on('update_profile', async ({ oldUsername, newUsername, dp } = {}, ack) => {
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

      // Delete ONLY old user profile from users list so old name never shows online/offline,
      // while keeping ALL chat messages 100% intact and updating sender/receiver/roomId to newClean.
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

      // Move active sockets from oldClean to newClean and clean stale keys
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

      await setUserOnline(newClean, dp || '');
      const updatedUser = {
        username: newClean,
        dp: dp || '',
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

      // Notify sender that messages were read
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

          if (!to) return;
    for (const sid of getSocketsForUser(to)) {
      io.to(sid).emit('webrtc_call_ended', { from });
    }
  });

  socket.on('disconnect', async () => {
    const offlineUsername = removeUserSocket(socket.id);
    if (offlineUsername) {
      await setUserOffline(offlineUsername);
      await broadcastUsersList();
    }
  });
});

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

async function startServer() {
  if (MONGO_URI) {
    try {
      await mongoose.connect(MONGO_URI);
      useMongo = true;
      console.log('MongoDB Conmected Successfully 🚀🚀');
    } catch (err) {
      console.error('MongoDB connection failed, using memory fallback:', err.message);
      useMongo = false;
    }
  } else {
    console.log('MONGO_URI not set, running with in-memory store');
  }

  // Clean leftover 'BaziGarrr' record automatically on server start if 'BaziGarr' exists
  if (useMongo) {
    try {
      const hasCurrent = await User.findOne({ username: /^bazigarr$/i }).lean();
      if (hasCurrent) {
        await User.deleteMany({ username: /^bazigarrr$/i });
      }
    } catch (_) {}
  }

  server.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
  });
}

startServer();
