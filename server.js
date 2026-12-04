const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mongoose = require('mongoose');

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
    maxHttpBufferSize: 10 * 1024 * 1024
});

app.use(express.static(__dirname));

const MONGO_URI = process.env.MONGO_URI || "mongodb+srv://blackbolttin_db_user:Roothckr02@cluster0.nudw9ta.mongodb.net/friendlyChatDB?retryWrites=true&w=majority";

mongoose.connect(MONGO_URI)
    .then(() => console.log('MongoDB successfully connected! 🚀'))
    .catch(err => console.log('MongoDB connection error:', err));

const userSchema = new mongoose.Schema({
    username: { type: String, unique: true, required: true, trim: true },
    dp: { type: String, default: '' },
    createdAt: { type: Date, default: Date.now },
    lastSeen: { type: Date, default: Date.now }
});
const User = mongoose.model('User', userSchema);

const messageSchema = new mongoose.Schema({
    id: { type: String, unique: true, required: true },
    roomId: { type: String, required: true, index: true },
    sender: { type: String, required: true },
    receiver: { type: String, required: true },
    text: { type: String, default: '' },
    image: { type: String, default: '' },
    replyTo: { type: Object, default: null },
    edited: { type: Boolean, default: false },
    status: { type: String, default: 'sent' }, // 'sent' | 'delivered' | 'read'
    reactions: { type: Object, default: {} },
    timestamp: { type: Date, default: Date.now }
});
const Message = mongoose.model('Message', messageSchema);

function getRoomId(userA, userB) {
    return [userA, userB].sort().join('__');
}

const socketToUser = {};
const userSockets = {}; // username -> Set of socket.ids

function getOnlineUsernames() {
    return Object.keys(userSockets).filter(u => userSockets[u] && userSockets[u].size > 0);
}

async function emitUsersListToSocket(socket, viewerUsername) {
    try {
        const allUsers = await User.find({}, { username: 1, dp: 1, lastSeen: 1, createdAt: 1 }).sort({ createdAt: 1 });
        const onlineSet = new Set(getOnlineUsernames());

        // Find latest message timestamp with each partner for viewerUsername
        const lastMsgMap = {};
        if (viewerUsername) {
            const msgs = await Message.find({
                $or: [{ sender: viewerUsername }, { receiver: viewerUsername }]
            }, { sender: 1, receiver: 1, timestamp: 1 }).sort({ timestamp: -1 });

            for (const m of msgs) {
                const partner = m.sender === viewerUsername ? m.receiver : m.sender;
                if (!lastMsgMap[partner] || new Date(m.timestamp) > new Date(lastMsgMap[partner])) {
                    lastMsgMap[partner] = m.timestamp;
                }
            }
        }

        const formatted = allUsers.map(u => ({
            username: u.username,
            dp: u.dp || '',
            online: onlineSet.has(u.username),
            lastSeen: u.lastSeen,
            lastMessageAt: lastMsgMap[u.username] || null
        }));

        // WhatsApp-style sorting: latest message chat on top, then earlier ones, then users without chats
        formatted.sort((a, b) => {
            if (a.lastMessageAt && b.lastMessageAt) {
                return new Date(b.lastMessageAt) - new Date(a.lastMessageAt);
            }
            if (a.lastMessageAt) return -1;
            if (b.lastMessageAt) return 1;
            return a.username.localeCompare(b.username);
        });

        socket.emit('usersList', formatted);
    } catch (err) {
        console.log('Emit users list error:', err);
    }
}

async function broadcastAllUsersLists() {
    const sockets = await io.fetchSockets();
    for (const s of sockets) {
        const viewer = socketToUser[s.id] || '';
        await emitUsersListToSocket(s, viewer);
    }
}

io.on('connection', (socket) => {

    socket.on('registerUser', async ({ username, dp }) => {
        try {
            const cleanName = (username || '').trim();
            if (!cleanName) return;

            socketToUser[socket.id] = cleanName;
            if (!userSockets[cleanName]) userSockets[cleanName] = new Set();
            userSockets[cleanName].add(socket.id);

            const updateFields = { lastSeen: new Date() };
            if (typeof dp === 'string' && dp.trim() !== '') {
                updateFields.dp = dp.trim();
            }

            await User.findOneAndUpdate(
                { username: cleanName },
                {
                    $setOnInsert: { username: cleanName, createdAt: new Date(), dp: dp || '' },
                    $set: updateFields
                },
                { upsert: true, new: true }
            );

            const deliveredRes = await Message.updateMany(
                { receiver: cleanName, status: 'sent' },
                { $set: { status: 'delivered' } }
            );

            if (deliveredRes.modifiedCount > 0) {
                io.emit('messagesStatusUpdate', { receiver: cleanName, status: 'delivered' });
            }

            await broadcastAllUsersLists();
        } catch (err) {
            console.log('Register user error:', err);
        }
    });

    socket.on('updateProfile', async ({ oldUsername, newUsername, dp }) => {
        try {
            const cleanNew = (newUsername || '').trim();
            const cleanOld = (oldUsername || '').trim();
            if (!cleanNew || !cleanOld) return;

            if (cleanOld !== cleanNew) {
                const existing = await User.findOne({ username: cleanNew });
                if (existing) {
                    socket.emit('profileError', 'Yeh username already taken hai, koi aur try karo!');
                    return;
                }

                await User.findOneAndUpdate(
                    { username: cleanOld },
                    { $set: { username: cleanNew, dp: dp || '', lastSeen: new Date() } }
                );

                await Message.updateMany({ sender: cleanOld }, { $set: { sender: cleanNew } });
                await Message.updateMany({ receiver: cleanOld }, { $set: { receiver: cleanNew } });

                // Update roomIds containing old username
                const affectedMsgs = await Message.find({
                    $or: [{ sender: cleanNew }, { receiver: cleanNew }]
                });
                for (const m of affectedMsgs) {
                    const updatedRoomId = getRoomId(m.sender, m.receiver);
                    if (m.roomId !== updatedRoomId) {
                        await Message.updateOne({ _id: m._id }, { $set: { roomId: updatedRoomId } });
                    }
                }

                if (userSockets[cleanOld]) {
                    userSockets[cleanNew] = userSockets[cleanOld];
                    delete userSockets[cleanOld];
                }
                for (const sId of Object.keys(socketToUser)) {
                    if (socketToUser[sId] === cleanOld) {
                        socketToUser[sId] = cleanNew;
                    }
                }
            } else {
                await User.findOneAndUpdate(
                    { username: cleanOld },
                    { $set: { dp: dp || '', lastSeen: new Date() } }
                );
            }

            socket.emit('profileUpdated', { username: cleanNew, dp: dp || '' });
            await broadcastAllUsersLists();
        } catch (err) {
            console.log('Update profile error:', err);
            socket.emit('profileError', 'Profile update karne mein error aaya.');
        }
    });

    socket.on('requestUsersList', async (viewerUsername) => {
        await emitUsersListToSocket(socket, viewerUsername || socketToUser[socket.id] || '');
    });

    socket.on('openChat', async ({ me, partner }) => {
        try {
            if (!me || !partner) return;
            const roomId = getRoomId(me, partner);

            for (const r of socket.rooms) {
                if (r !== socket.id && r.includes('__')) {
                    socket.leave(r);
                }
            }
            socket.join(roomId);

            const readRes = await Message.updateMany(
                { roomId, sender: partner, receiver: me, status: { $ne: 'read' } },
                { $set: { status: 'read' } }
            );

            if (readRes.modifiedCount > 0 && userSockets[partner]) {
                for (const sId of userSockets[partner]) {
                    io.to(sId).emit('messagesReadUpdate', { roomId, reader: me });
                }
            }

            const history = await Message.find({ roomId }).sort({ timestamp: 1, _id: 1 });
            socket.emit('loadRoomHistory', { roomId, partner, messages: history });
        } catch (err) {
            console.log('Open chat error:', err);
        }
    });

    socket.on('leaveChat', () => {
        for (const r of socket.rooms) {
            if (r !== socket.id && r.includes('__')) {
                socket.leave(r);
            }
        }
    });

    socket.on('privateMessage', async (data) => {
        try {
            const { sender, receiver, text, image, replyTo } = data;
            if (!sender || !receiver) return;
            if ((!text || !text.trim()) && !image) return;

            const roomId = getRoomId(sender, receiver);
            const receiverOnline = userSockets[receiver] && userSockets[receiver].size > 0;
            const initialStatus = receiverOnline ? 'delivered' : 'sent';
            const uniqueId = 'msg_' + Date.now() + '_' + Math.random().toString(36).substring(2, 10);

            const newMsg = new Message({
                id: uniqueId,
                roomId,
                sender,
                receiver,
                text: (text || '').trim(),
                image: image || '',
                replyTo: replyTo || null,
                edited: false,
                status: initialStatus,
                reactions: {},
                timestamp: new Date()
            });

            await newMsg.save();

            io.to(roomId).emit('privateMessage', newMsg);

            if (userSockets[receiver]) {
                for (const sId of userSockets[receiver]) {
                    io.to(sId).emit('newMessageNotification', newMsg);
                }
            }

            await broadcastAllUsersLists();
        } catch (err) {
            console.log('❌ PRIVATE MESSAGE SAVE ERROR:', err);
        }
    });

    socket.on('markRoomRead', async ({ roomId, reader, sender }) => {
        try {
            if (!roomId || !reader || !sender) return;
            const res = await Message.updateMany(
                { roomId, sender, receiver: reader, status: { $ne: 'read' } },
                { $set: { status: 'read' } }
            );
            if (res.modifiedCount > 0 && userSockets[sender]) {
                for (const sId of userSockets[sender]) {
                    io.to(sId).emit('messagesReadUpdate', { roomId, reader });
                }
            }
        } catch (err) {
            console.log('Mark room read error:', err);
        }
    });

    socket.on('reactMessage', async ({ id, user, emoji }) => {
        try {
            const msg = await Message.findOne({ id });
            if (!msg) return;
            if (!msg.reactions) msg.reactions = {};
            if (msg.reactions[user] === emoji) {
                delete msg.reactions[user];
            } else {
                msg.reactions[user] = emoji;
            }
            msg.markModified('reactions');
            await msg.save();
            io.to(msg.roomId).emit('messageReacted', { id, roomId: msg.roomId, reactions: msg.reactions });
        } catch (err) {
            console.log('Reaction error:', err);
        }
    });

    socket.on('editMessage', async ({ id, text }) => {
        try {
            const clean = (text || '').trim();
            if (!clean) return;
            const msg = await Message.findOneAndUpdate({ id }, { text: clean, edited: true }, { new: true });
            if (msg) {
                io.to(msg.roomId).emit('messageUpdated', { id, roomId: msg.roomId, text: clean });
            }
        } catch (err) {
            console.log('Edit error:', err);
        }
    });

    socket.on('deleteEveryone', async (id) => {
        try {
            const msg = await Message.findOneAndUpdate(
                { id },
                { text: '🚫 This message was deleted', image: '', reactions: {} },
                { new: true }
            );
            if (msg) {
                io.to(msg.roomId).emit('messageDeletedEveryone', { id, roomId: msg.roomId });
            }
        } catch (err) {
            console.log('Delete error:', err);
        }
    });

    socket.on('typing', ({ from, to }) => {
        if (!from || !to) return;
        const roomId = getRoomId(from, to);
        socket.to(roomId).emit('displayTyping', { from, roomId });
    });

    socket.on('stopTyping', ({ from, to }) => {
        if (!from || !to) return;
        const roomId = getRoomId(from, to);
        socket.to(roomId).emit('hideTyping', { from, roomId });
    });

    socket.on('callUser', ({ to, from, signalData }) => {
        if (userSockets[to]) {
            for (const sId of userSockets[to]) {
                io.to(sId).emit('incomingCall', { signal: signalData, from, to });
            }
        }
    });

    socket.on('answerCall', ({ to, signal }) => {
        if (userSockets[to]) {
            for (const sId of userSockets[to]) {
                io.to(sId).emit('callAccepted', { signal });
            }
        }
    });

    socket.on('iceCandidate', ({ to, candidate }) => {
        if (userSockets[to]) {
            for (const sId of userSockets[to]) {
                io.to(sId).emit('iceCandidate', { candidate });
            }
        }
    });

    socket.on('endCall', ({ to }) => {
        if (userSockets[to]) {
            for (const sId of userSockets[to]) {
                io.to(sId).emit('callEnded');
            }
        }
    });

    socket.on('disconnect', async () => {
        const username = socketToUser[socket.id];
        delete socketToUser[socket.id];

        if (username && userSockets[username]) {
            userSockets[username].delete(socket.id);
            if (userSockets[username].size === 0) {
                delete userSockets[username];
                try {
                    await User.findOneAndUpdate({ username }, { $set: { lastSeen: new Date() } });
                } catch (err) {
                    console.log('LastSeen update error:', err);
                }
            }
            await broadcastAllUsersLists();
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
    console.log(`Friendly Chatting Web Server running on port ${PORT}`);
});
      
