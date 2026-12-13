<h1 align="center">BaziGarr — Friendly Chatting Server 💬</h1>

<p align="center">
  <img src="bg.jpg" width="100%" alt="Friendly Chatting Server">
</p>

<p align="center">
  <b>A Real-Time 1-on-1 Private Chat & Voice Calling Platform with Admin Moderation.</b>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/HTML5-FRONTEND-E34F26?style=for-the-badge&logo=html5&logoColor=white">
  <img src="https://img.shields.io/badge/CSS3-STYLING-1572B6?style=for-the-badge&logo=css3&logoColor=white">
  <img src="https://img.shields.io/badge/JAVASCRIPT-FRONTEND-F7DF1E?style=for-the-badge&logo=javascript&logoColor=black">
  <img src="https://img.shields.io/badge/NODE.JS-18%2B-green?style=for-the-badge&logo=node.js&logoColor=white">
  <img src="https://img.shields.io/badge/EXPRESS.JS-BACKEND-black?style=for-the-badge&logo=express">
  <img src="https://img.shields.io/badge/SOCKET.IO-REALTIME-white?style=for-the-badge&logo=socket.io&logoColor=black">
  <img src="https://img.shields.io/badge/MONGODB-DATABASE-green?style=for-the-badge&logo=mongodb&logoColor=white">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/STATUS-ACTIVE-00C853?style=for-the-badge">
</p>

---

## 📌 About

*This is a real-time 1-on-1 private chat web application designed to deliver a fast, smooth, and interactive messaging experience.*

***Built using HTML5, CSS3, JavaScript, Node.js, Express.js, Socket.IO, and MongoDB (with automatic in-memory fallback), the application combines private room messaging, WebRTC voice calls, custom profiles, user blocking, and an admin moderation panel in one modern web interface.***

***From real-time private chats to full user & privacy controls, Friendly Chatting Server brings speed and reliability together in one place.***

***Connect. Communicate. Stay Connected. ❤️***

---

## ✨ Features

- 💬 **1-on-1 Private Chat Rooms** — Deterministic private rooms between users with instant Socket.IO delivery.
- 👤 **Custom Profiles & Circular DP Cropper** — Set username, bio, social link, and crop/zoom profile photos directly in the browser.
- 🔍 **User Directory & Live Search** — Browse active and offline users with unread message badges and real-time search.
- 📞 **Peer-to-Peer Voice Calling** — Real-time 1-on-1 audio calls using WebRTC with mute, speaker toggle, call timer, and call logs.
- ✓✓ **Message Delivery & Read Receipts** — Sent, delivered, and read status indicators along with WhatsApp-style `last seen` timestamps.
- ❤️ **Emoji Reactions & Full Picker Sheet** — Quick reaction bar plus an expandable emoji sheet with frequently used emojis.
- ↩️ **Swipe-to-Reply** — Smooth touch/pointer swipe gesture to reply directly to any message.
- ✏️ **Edit & Delete Messages** — Edit sent messages (`edited` tag), delete for me, or delete for everyone.
- 🖼️ **Compressed Image Sharing** — Client-side image resizing and compression before sending photos in chat.
- ⌨️ **Live Typing Indicator** — Shows typing status both in the user list and inside the active chat screen.
- 🚫 **Block / Unblock & Privacy Masking** — Block users to stop messages/calls and automatically hide DP, online status, last seen, bio, and social links.
- 🛡️ **Admin Moderation Panel (`/admin`)** — Token-protected dashboard to inspect users/chats, hide/unhide profiles, unblock users, and permanently remove accounts with live enforcement notices.
- 💾 **MongoDB + In-Memory Fallback** — Persists users, messages, aliases, and moderation state in MongoDB, or runs seamlessly in-memory if `MONGO_URI` is not set.
- 📱 **Responsive Mobile-First UI** — Visual viewport handling so the chat layout adapts cleanly when the mobile keyboard opens.

---

## 🛠️ Technology Stack

### Frontend

- **HTML5** — Application structure, modals, and layout.
- **CSS3** — Responsive styling, animations, and mobile viewport support.
- **JavaScript** — Real-time Socket.IO client, canvas DP cropper, gesture handling, and WebRTC signaling.

### Backend

- **Node.js** — Server-side JavaScript runtime.
- **Express.js** — Static file serving, REST APIs, and admin routes.
- **Socket.IO** — Real-time messaging, presence sync, read receipts, and WebRTC signaling.
- **Crypto (HMAC-SHA256)** — Signed admin authentication tokens.

### Database & Communication

- **MongoDB** — Persistent storage for users, messages, aliases, and deleted-account notices.
- **Mongoose** — MongoDB schema modeling and queries.
- **WebRTC** — Peer-to-peer voice calling.

---

## ⚙️ Requirements

Before installation, make sure you have:

- **Node.js** 18 or newer
- **npm**
- **Git**
- **MongoDB** database URI *(optional — falls back to in-memory storage if omitted)*
- Modern web browser

---

## 🚀 Installation

### Step 1 — Clone Repository
```bash
git clone [https://github.com/hckrr-bazigarr/FRIENDLY-CHATING-SERVER.git](https://github.com/hckrr-bazigarr/FRIENDLY-CHATING-SERVER.git)
