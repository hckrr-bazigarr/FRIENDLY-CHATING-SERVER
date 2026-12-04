const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const mongoose = require("mongoose");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 15 * 1024 * 1024 // Up to ~15MB for shared images / DP payloads
});

const PORT = process.env.PORT || 3000;

// Isolated database on Cluster0 so previous project databases stay untouched
const rawUri =
  process.env.MONGO_URI ||
  "mongodb+srv://blackbolttin_db_user:mNJ6H5ZrEXx3PDwX@cluster0.nudw9ta.mongodb.net/?retryWrites=true&w=majority";

function buildIsolatedUri(uri, dbName = "friendly_chats_db") {
  const trimmed = uri.trim();
  const srvMatch = trimmed.match(/^(mongodb(?:\+srv)?:\/\/[^/?]+)(\/[^?]*)?(\?.*)?$/i);
  if (!srvMatch) return trimmed;
  const hostPart = srvMatch[1];
  const queryPart = srvMatch[3] || "?retryWrites=true&w=majority";
  return `${hostPart}/${dbName}${queryPart}`;
}

const MONGO_URI = buildIsolatedUri(rawUri, "friendly_chats_db");

app.use(express.json({ limit: "20mb" }));
app.use(express.urlencoded({ extended: true, limit: "20mb" }));
app.use(express.static(path.join(__dirname, "public")));

// Serve index.html from root or public folder seamlessly
app.get("/", (req, res) => {
  const rootIndex = path.join(__dirname, "index.html");
  const publicIndex = path.join(__dirname, "public", "index.html");
  res.sendFile(rootIndex, (err) => {
    if (err) {
      res.sendFile(publicIndex, (err2) => {
        if (err2) {
          res.status(200).send("FRIENDLY CHATING WEB SERVER is running. Add index.html to launch UI.");
        }
      });
    }
  });
});

// ==================== MONGOOSE SCHEMAS ====================
const userSchema = new mongoose.Schema(
  {
    username: { type: String, required: true, unique: true, trim: true, maxlength: 32 },
    dp: { type: String, default: "" },
    online: { type: Boolean, default: false },
    lastSeen: { type: Date, default: Date.now },
    lastActivityAt: { type: Date, default: Date.now }
  },
  { timestamps: true }
);

const reactionSchema = new mongoose.Schema(
  {
    emoji: { type: String, required: true },
    by: { type: String, required: true }
  },
  { _id: false }
);

const replySchema = new mongoose.Schema(
  {
    messageId: { type: String, default: "" },
    sender: { type: String, default: "" },
    text: { type: String, default: "" },
    hasImage: { type: Boolean, default: false }
  },
  { _id: false }
);

const messageSchema = new mongoose.Schema(
  {
    roomId: { type: String, required: true, index: true },
    sender: { type: String, required: true, index: true },
    receiver: { type: String, required: true, index: true },
    text: { type: String, default: "" },
    image: { type: String, default: "" },
    replyTo: { type: replySchema, default: null },
    reactions: { type: [reactionSchema], default: [] },
    edited: { type: Boolean, default: false },
    editedAt: { type: Date, default: null },
    deletedForEveryone: { type: Boolean, default: false },
    readBy: { type: [String], default: [] },
    deliveredTo: { type: [String], default: [] }
  },
  { timestamps: true }
);

const User = mongoose.model("User", userSchema);
const Message = mongoose.model("Message", messageSchema);

// Track active socket mappings
const socketToUser = new Map(); // socket.id -> username
const userToSockets = new Map(); // username -> Set<socket.id>

function makeRoomId(userA, userB) {
  return [String(userA).trim(), String(userB).trim()].sort((a, b) => a.localeCompare(b)).join("__");
}

function addUserSocket(username, socketId) {
  if (!userToSockets.has(username)) {
    userToSockets.set(username, new Set());
  }
  userToSockets.get(username).add(socketId);
}

function removeUserSocket(username, socketId) {
  const set = userToSockets.get(username);
  if (!set) return false;
  set.delete(socketId);
  if (set.size === 0) {
    userToSockets.delete(username);
    return true; // user has no active sockets left
  }
  return false;
}

function emitToUser(username, eventName, payload) {
  const set = userToSockets.get(username);
  if (!set) return;
  for (const sid of set) {
    io.to(sid).emit(eventName, payload);
  }
}

// Build users list sorted by most recent message activity so latest sender stays on top
async function getSortedUsersList(forUsername = "") {
  const users = await User.find({}).lean();
  const latestByPair = new Map();

  if (forUsername) {
    const msgs = await Message.find({
      $or: [{ sender: forUsername }, { receiver: forUsername }]
    })
      .sort({ createdAt: -1 })
      .lean();

    for (const m of msgs) {
      const other = m.sender === forUsername ? m.receiver : m.sender;
      if (!latestByPair.has(other)) {
        latestByPair.set(other, new Date(m.createdAt).getTime());
      }
    }
  } else {
    const msgs = await Message.find({}).sort({ createdAt: -1 }).lean();
    for (const m of msgs) {
      if (!latestByPair.has(m.sender)) {
        latestByPair.set(m.sender, new Date(m.createdAt).getTime());
      }
    }
  }

  return users
    .map((u) => ({
      username: u.username,
      dp: u.dp || "",
      online: Boolean(u.online || userToSockets.has(u.username)),
      lastSeen: u.lastSeen,
      lastMessageAt: latestByPair.get(u.username) || 0
    }))
    .sort((a, b) => {
      if (b.lastMessageAt !== a.lastMessageAt) return b.lastMessageAt - a.lastMessageAt;
      if (a.online !== b.online) return a.online ? -1 : 1;
      return a.username.localeCompare(b.username);
    });
}

async function broadcastUsersRefresh() {
  const allUsers = await User.find({}).lean();
  for (const u of allUsers) {
    const list = await getSortedUsersList(u.username);
    emitToUser(u.username, "users_list", list);
  }
}

// ==================== REST API ENDPOINTS ====================
app.get("/api/health", (req, res) => {
  res.json({
    ok: true,
    dbState: mongoose.connection.readyState,
    database: mongoose.connection.name || "friendly_chats_db"
  });
});

app.get("/api/users", async (req, res) => {
  try {
    const currentUser = (req.query.user || "").toString().trim();
    const list = await getSortedUsersList(currentUser);
    res.json({ users: list });
  } catch (err) {
    res.status(500).json({ error: "Failed to load users" });
  }
});

app.get("/api/messages", async (req, res) => {
  try {
    const userA = (req.query.userA || "").toString().trim();
    const userB = (req.query.userB || "").toString().trim();
    if (!userA || !userB) {
      return res.status(400).json({ error: "userA and userB are required" });
    }
    const roomId = makeRoomId(userA, userB);
    const messages = await Message.find({ roomId }).sort({ createdAt: 1 }).lean();
    res.json({ roomId, messages });
  } catch (err) {
    res.status(500).json({ error: "Failed to load messages" });
  }
});

// ==================== SOCKET.IO REAL-TIME EVENTS ====================
io.on("connection", (socket) => {
  // Register / update profile (username + optional cropped DP)
  socket.on("register_user", async ({ username, dp } = {}, ack) => {
    try {
      const cleanName = (username || "").toString().trim();
      if (!cleanName) {
        if (typeof ack === "function") ack({ ok: false, error: "Username required" });
        return;
      }

      const updateDoc = {
        online: true,
        lastSeen: new Date()
      };
      if (typeof dp === "string") {
        updateDoc.dp = dp;
      }

      const userDoc = await User.findOneAndUpdate(
        { username: cleanName },
        { $set: updateDoc, $setOnInsert: { username: cleanName } },
        { upsert: true, new: true }
      ).lean();

      const prevUser = socketToUser.get(socket.id);
      if (prevUser && prevUser !== cleanName) {
        removeUserSocket(prevUser, socket.id);
      }

      socketToUser.set(socket.id, cleanName);
      addUserSocket(cleanName, socket.id);

      // Mark undelivered messages to this user as delivered
      const pending = await Message.find({
        receiver: cleanName,
        deliveredTo: { $ne: cleanName }
      }).lean();

      if (pending.length > 0) {
        await Message.updateMany(
          { _id: { $in: pending.map((m) => m._id) } },
          { $addToSet: { deliveredTo: cleanName } }
        );
        for (const m of pending) {
          emitToUser(m.sender, "message_delivered", {
            messageId: m._id.toString(),
            roomId: m.roomId,
            deliveredTo: cleanName
          });
        }
      }

      const list = await getSortedUsersList(cleanName);
      socket.emit("users_list", list);
      await broadcastUsersRefresh();

      if (typeof ack === "function") {
        ack({ ok: true, user: userDoc });
      }
    } catch (err) {
      if (typeof ack === "function") ack({ ok: false, error: err.message });
    }
  });

  // Update username or DP later from 3-dot profile menu
  socket.on("update_profile", async ({ oldUsername, newUsername, dp } = {}, ack) => {
    try {
      const currentName = (oldUsername || socketToUser.get(socket.id) || "").toString().trim();
      const targetName = (newUsername || currentName).toString().trim();
      if (!currentName || !targetName) {
        if (typeof ack === "function") ack({ ok: false, error: "Invalid username" });
        return;
      }

      if (currentName !== targetName) {
        const existing = await User.findOne({ username: targetName }).lean();
        if (existing) {
          if (typeof ack === "function") ack({ ok: false, error: "Username already taken" });
          return;
        }
        await User.findOneAndUpdate(
          { username: currentName },
          {
            $set: {
              username: targetName,
              ...(typeof dp === "string" ? { dp } : {}),
              online: true,
              lastSeen: new Date()
            }
          }
        );
        await Message.updateMany({ sender: currentName }, { $set: { sender: targetName } });
        await Message.updateMany({ receiver: currentName }, { $set: { receiver: targetName } });

        // Rebuild roomIds for affected messages
        const affected = await Message.find({
          $or: [{ sender: targetName }, { receiver: targetName }]
        }).lean();
        for (const msg of affected) {
          const updatedRoomId = makeRoomId(msg.sender, msg.receiver);
          if (updatedRoomId !== msg.roomId) {
            await Message.updateOne({ _id: msg._id }, { $set: { roomId: updatedRoomId } });
          }
        }

        // Update socket mappings
        const sids = userToSockets.get(currentName);
        if (sids) {
          userToSockets.delete(currentName);
          for (const sid of sids) {
            socketToUser.set(sid, targetName);
            addUserSocket(targetName, sid);
          }
        }
      } else if (typeof dp === "string") {
        await User.findOneAndUpdate({ username: currentName }, { $set: { dp } });
      }

      const updatedUser = await User.findOne({ username: targetName }).lean();
      await broadcastUsersRefresh();

      if (typeof ack === "function") ack({ ok: true, user: updatedUser });
    } catch (err) {
      if (typeof ack === "function") ack({ ok: false, error: err.message });
    }
  });

  // Join 1-on-1 private room & load history
  socket.on("join_room", async ({ userA, userB } = {}, ack) => {
    try {
      const a = (userA || "").toString().trim();
      const b = (userB || "").toString().trim();
      if (!a || !b) return;

      const roomId = makeRoomId(a, b);
      socket.join(roomId);

      // Mark messages from b -> a as read
      const unread = await Message.find({
        roomId,
        sender: b,
        receiver: a,
        readBy: { $ne: a }
      }).lean();

      if (unread.length > 0) {
        await Message.updateMany(
          { _id: { $in: unread.map((m) => m._id) } },
          { $addToSet: { readBy: a, deliveredTo: a } }
        );
        for (const m of unread) {
          emitToUser(b, "message_read", {
            messageId: m._id.toString(),
            roomId,
            readBy: a
          });
        }
      }

      const history = await Message.find({ roomId }).sort({ createdAt: 1 }).lean();
      socket.emit("chat_history", { roomId, messages: history });
      if (typeof ack === "function") ack({ ok: true, roomId, messages: history });
    } catch (err) {
      if (typeof ack === "function") ack({ ok: false, error: err.message });
    }
  });

  // Mark specific messages read when chat is open
  socket.on("mark_read", async ({ roomId, reader, sender }) => {
    try {
      if (!roomId || !reader) return;
      const filter = {
        roomId,
        readBy: { $ne: reader },
        ...(sender ? { sender } : { sender: { $ne: reader } })
      };
      const targets = await Message.find(filter).lean();
      if (targets.length === 0) return;

      await Message.updateMany(
        { _id: { $in: targets.map((m) => m._id) } },
        { $addToSet: { readBy: reader, deliveredTo: reader } }
      );

      for (const m of targets) {
        emitToUser(m.sender, "message_read", {
          messageId: m._id.toString(),
          roomId,
          readBy: reader
        });
      }
    } catch (err) {
      console.error("mark_read error:", err.message);
    }
  });

  // Typing indicator
  socket.on("typing", ({ to, from, isTyping }) => {
    if (!to || !from) return;
    emitToUser(to, "typing", { from, isTyping: Boolean(isTyping) });
  });

  // Send message (text / image / reply)
  socket.on("send_message", async ({ sender, receiver, text, image, replyTo } = {}, ack) => {
    try {
      const cleanSender = (sender || socketToUser.get(socket.id) || "").toString().trim();
      const cleanReceiver = (receiver || "").toString().trim();
      const cleanText = (text || "").toString();
      const cleanImage = typeof image === "string" ? image : "";

      if (!cleanSender || !cleanReceiver || (!cleanText.trim() && !cleanImage)) {
        if (typeof ack === "function") ack({ ok: false, error: "Empty message" });
        return;
      }

      const roomId = makeRoomId(cleanSender, cleanReceiver);
      const receiverOnline = userToSockets.has(cleanReceiver);

      const created = await Message.create({
        roomId,
        sender: cleanSender,
        receiver: cleanReceiver,
        text: cleanText,
        image: cleanImage,
        replyTo: replyTo || null,
        readBy: [cleanSender],
        deliveredTo: receiverOnline ? [cleanSender, cleanReceiver] : [cleanSender]
      });

      await User.updateOne(
        { username: cleanSender },
        { $set: { lastActivityAt: new Date(), online: true, lastSeen: new Date() } }
      );

      const msgObj = created.toObject();
      io.to(roomId).emit("new_message", msgObj);
      emitToUser(cleanSender, "new_message", msgObj);
      emitToUser(cleanReceiver, "new_message", msgObj);

      await broadcastUsersRefresh();

      if (typeof ack === "function") ack({ ok: true, message: msgObj });
    } catch (err) {
      if (typeof ack === "function") ack({ ok: false, error: err.message });
    }
  });

  // Edit message
  socket.on("edit_message", async ({ messageId, editor, newText } = {}, ack) => {
    try {
      const cleanEditor = (editor || socketToUser.get(socket.id) || "").toString().trim();
      const msg = await Message.findById(messageId);
      if (!msg || msg.sender !== cleanEditor || msg.deletedForEveryone) {
        if (typeof ack === "function") ack({ ok: false, error: "Cannot edit message" });
        return;
      }
      msg.text = (newText || "").toString();
      msg.edited = true;
      msg.editedAt = new Date();
      await msg.save();

      const updatedObj = msg.toObject();
      io.to(msg.roomId).emit("message_updated", updatedObj);
      emitToUser(msg.sender, "message_updated", updatedObj);
      emitToUser(msg.receiver, "message_updated", updatedObj);

      if (typeof ack === "function") ack({ ok: true, message: updatedObj });
    } catch (err) {
      if (typeof ack === "function") ack({ ok: false, error: err.message });
    }
  });

  // Delete message for everyone
  socket.on("delete_message", async ({ messageId, requester } = {}, ack) => {
    try {
      const cleanUser = (requester || socketToUser.get(socket.id) || "").toString().trim();
      const msg = await Message.findById(messageId);
      if (!msg || msg.sender !== cleanUser) {
        if (typeof ack === "function") ack({ ok: false, error: "Cannot delete message" });
        return;
      }
      msg.deletedForEveryone = true;
      msg.text = "";
      msg.image = "";
      await msg.save();

      const updatedObj = msg.toObject();
      io.to(msg.roomId).emit("message_updated", updatedObj);
      emitToUser(msg.sender, "message_updated", updatedObj);
      emitToUser(msg.receiver, "message_updated", updatedObj);

      if (typeof ack === "function") ack({ ok: true, message: updatedObj });
    } catch (err) {
      if (typeof ack === "function") ack({ ok: false, error: err.message });
    }
  });

  // Toggle emoji reaction on message
  socket.on("toggle_reaction", async ({ messageId, user, emoji } = {}, ack) => {
    try {
      const cleanUser = (user || socketToUser.get(socket.id) || "").toString().trim();
      const cleanEmoji = (emoji || "").toString().trim();
      if (!messageId || !cleanUser || !cleanEmoji) return;

      const msg = await Message.findById(messageId);
      if (!msg || msg.deletedForEveryone) return;

      const idx = msg.reactions.findIndex((r) => r.by === cleanUser && r.emoji === cleanEmoji);
      if (idx > -1) {
        msg.reactions.splice(idx, 1);
      } else {
        msg.reactions = msg.reactions.filter((r) => r.by !== cleanUser);
        msg.reactions.push({ emoji: cleanEmoji, by: cleanUser });
      }
      await msg.save();

      const updatedObj = msg.toObject();
      io.to(msg.roomId).emit("message_updated", updatedObj);
      emitToUser(msg.sender, "message_updated", updatedObj);
      emitToUser(msg.receiver, "message_updated", updatedObj);

      if (typeof ack === "function") ack({ ok: true, message: updatedObj });
    } catch (err) {
      if (typeof ack === "function") ack({ ok: false, error: err.message });
    }
  });

  // ==================== WEBRTC P2P VOICE CALL SIGNALING ====================
  socket.on("webrtc_call_user", ({ to, from, offer }) => {
    if (!to || !from) return;
    emitToUser(to, "webrtc_incoming_call", { from, offer });
  });

  socket.on("webrtc_answer_call", ({ to, from, answer }) => {
    if (!to || !from) return;
    emitToUser(to, "webrtc_call_answered", { from, answer });
  });

  socket.on("webrtc_ice_candidate", ({ to, from, candidate }) => {
    if (!to || !from || !candidate) return;
    emitToUser(to, "webrtc_ice_candidate", { from, candidate });
  });

  socket.on("webrtc_hangup", ({ to, from }) => {
    if (!to || !from) return;
    emitToUser(to, "webrtc_call_ended", { from });
  });

  // Handle disconnect & update lastSeen if no sockets remain
  socket.on("disconnect", async () => {
    const username = socketToUser.get(socket.id);
    socketToUser.delete(socket.id);
    if (!username) return;

    const wentOffline = removeUserSocket(username, socket.id);
    if (wentOffline) {
      try {
        await User.findOneAndUpdate(
          { username },
          { $set: { online: false, lastSeen: new Date() } }
        );
        await broadcastUsersRefresh();
      } catch (err) {
        console.error("disconnect update error:", err.message);
      }
    }
  });
});

// ==================== DATABASE & SERVER START ====================
mongoose
  .connect(MONGO_URI)
  .then(() => {
    console.log("Connected to MongoDB database:", mongoose.connection.name);
    server.listen(PORT, () => {
      console.log(`Server running on http://localhost:${PORT}`);
    });
  })
  .catch((err) => {
    console.error("MongoDB connection error:", err.message);
    process.exit(1);
  });
