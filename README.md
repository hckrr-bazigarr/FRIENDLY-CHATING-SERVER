<h1 align="center">Friendly Chats</h1>

<p align="center">
  A real-time private messaging platform with Google sign-in, voice calling, and an admin moderation panel.<br>
  Available on the web and as an Android app.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Node.js-18%2B-339933?style=for-the-badge&logo=node.js&logoColor=white" alt="Node.js">
  <img src="https://img.shields.io/badge/Express.js-4.x-000000?style=for-the-badge&logo=express&logoColor=white" alt="Express">
  <img src="https://img.shields.io/badge/Socket.IO-4.x-010101?style=for-the-badge&logo=socket.io&logoColor=white" alt="Socket.IO">
  <img src="https://img.shields.io/badge/MongoDB-Mongoose-47A248?style=for-the-badge&logo=mongodb&logoColor=white" alt="MongoDB">
  <img src="https://img.shields.io/badge/Capacitor-6-119EFF?style=for-the-badge&logo=capacitor&logoColor=white" alt="Capacitor">
  <img src="https://img.shields.io/badge/Status-Active-00C853?style=for-the-badge" alt="Status">
</p>

---

## Overview

Friendly Chats is a one-to-one messaging application built around privacy and real-time delivery. Users sign in with a Google account, choose a unique username and display name, and communicate through private rooms with delivery and read receipts, reactions, message editing, and peer-to-peer voice calls. An administrator panel provides moderation tools for profiles, conversations, and accounts.

The web client is served by the same Node.js server that handles real-time traffic. The Android application is a Capacitor wrapper around the hosted web client, with native Google sign-in.

---

## Features

**Authentication and identity**
- Google sign-in with verified Gmail accounts (ID token verification on the server)
- One Gmail address maps to one account; one account per Gmail
- Unique username and unique display name, enforced case-insensitively
- Guided first-time setup: username, name, gender, and optional profile photo
- Persistent sessions stored in the database, with explicit sign-out
- Developer account with a verified DEVELOPER badge visible to all users

**Messaging**
- Private one-to-one rooms with instant delivery over Socket.IO
- Sent, delivered, and read indicators, plus last-seen and online status
- Typing indicator in the user list and inside the chat
- Emoji reactions, edit (with an *edited* tag), and reply by swipe
- Delete for me, or delete for everyone (sender only)
- Multi-select message actions and a scrollable history with paged loading
- Client-side image compression before sending

**Calling**
- Peer-to-peer voice calls over WebRTC, with mute, speaker toggle, call timer, and call logs

**Profiles and privacy**
- Editable name, username, bio, social link, gender, and profile photo with a circular cropper
- Block and unblock users; blocked users cannot message or call, and their profile details are hidden
- User directory with live search and unread counters

**Administration**
- Token-protected admin panel at `/admin`
- Inspect users and conversations, hide or unhide profiles, manage blocks, and remove accounts
- Enforcement notices when an account is removed

**Platform**
- Responsive mobile-first interface with proper handling of the on-screen keyboard
- Web push notifications and native push support
- MongoDB persistence, with an in-memory fallback when no database is configured

---

## Architecture

```
┌──────────────────────────┐        HTTPS / WebSocket        ┌──────────────────────────┐
│  Web client (index.html) │ ◄─────────────────────────────► │  Node.js server          │
│  Android app (Capacitor) │                                 │  Express + Socket.IO     │
└──────────────────────────┘                                 └────────────┬─────────────┘
                                                                          │
                                                   ┌──────────────────────┴───────────┐
                                                   │  MongoDB (Mongoose)              │
                                                   │  or in-memory fallback           │
                                                   └──────────────────────────────────┘
```

| Layer | Technology |
|---|---|
| Frontend | HTML5, CSS3, vanilla JavaScript |
| Backend | Node.js, Express 4, Socket.IO 4 |
| Database | MongoDB with Mongoose 8 |
| Authentication | Google Identity Services, Google ID token verification |
| Mobile | Capacitor 6 (Android), `@codetrix-studio/capacitor-google-auth` |
| Hosting | Render (web service) |
| CI | GitHub Actions (Android APK build) |

---

## Project Structure

```
.
├── server.js                    # Express + Socket.IO server, REST API, admin routes
├── index.html                   # Single-page web client
├── admin.html                   # Admin panel
├── package.json                 # Server dependencies
├── friendly-chat-mobile/        # Capacitor project (Android)
│   ├── capacitor.config.json
│   ├── package.json
│   ├── www/index.html           # Copy of the web client bundled into the app
│   └── android/                 # Native Android project
└── .github/workflows/main.yml   # Builds the Android APK
```

---

## Getting Started

### Prerequisites

- Node.js 18 or newer
- A MongoDB connection string (optional; without it, data is kept in memory and lost on restart)
- A Google Cloud project with an OAuth 2.0 **Web** client (required for Google sign-in)

### Installation

```bash
git clone https://github.com/hckrr-bazigarr/FRIENDLY-CHATING-SERVER.git
cd FRIENDLY-CHATING-SERVER
npm install
npm start
```

The server listens on `http://localhost:3000` by default. Open that address in a browser.

### Environment variables

| Variable | Required | Description |
|---|---|---|
| `PORT` | No | HTTP port. Defaults to `3000`. |
| `MONGO_URI` | No | MongoDB connection string. Enables persistent storage. |
| `GOOGLE_CLIENT_ID` | No | Google OAuth Web client ID. A default is used if not set. |
| `GOOGLE_TOKENINFO_URL` | No | Override for Google's token verification endpoint (used for testing). |
| `ACCESS_KEY` | Yes | Access key required to enter the app. Stored only on the server. |
| `ADMIN_TOKEN_SECRET` | Recommended | Secret used to sign admin session tokens. |
| `AUTH_USERNAME` / `AUTH_PASSWORD` | Recommended | Credentials for the admin panel. |
| `VAPID_PUBLIC_KEY` / `VAPID_PRIVATE_KEY` / `VAPID_SUBJECT` | No | Keys for web push notifications. |

Keep secrets out of the repository. Set them as environment variables on the hosting platform.

---

## Google Sign-In Configuration

Google sign-in needs two OAuth clients in the same Google Cloud project.

**1. Web client (used by the website and as `serverClientId` in the app)**
- Application type: *Web application*
- Authorized JavaScript origins: `https://<your-domain>`
- Authorized redirect URIs: `https://<your-domain>/api/auth/google/callback`

**2. Android client (used by the app)**
- Application type: *Android*
- Package name: `com.bazigarr.friendlychat`
- SHA-1 certificate fingerprint of the signing key used to build the APK

The OAuth consent screen should be set to **In production** so that any Google account can sign in.

---

## Android App

The Android application loads the hosted web client inside a Capacitor shell and uses native Google sign-in through the Android account picker.

**Build (via GitHub Actions)**

The workflow in `.github/workflows/main.yml` builds the debug APK on every push to `main` that changes application files. It signs the APK with a keystore stored in repository secrets:

| Secret | Purpose |
|---|---|
| `ANDROID_KEYSTORE_B64` | Base64-encoded keystore file |
| `ANDROID_KEYSTORE_PASSWORD` | Keystore password |
| `ANDROID_KEY_ALIAS` | Key alias |
| `ANDROID_KEY_PASSWORD` | Key password |

The APK is attached to a GitHub Release. Keep the keystore safe: its SHA-1 fingerprint is registered with the Android OAuth client, and losing the key requires creating a new client.

**Local build**

```bash
cd friendly-chat-mobile
npm install
npx cap sync android
cd android && ./gradlew assembleDebug
```

---

## Deployment

The server is deployed as a Node.js web service on Render.

1. Create a new Web Service and connect this repository.
2. Build command: `npm install`
3. Start command: `npm start`
4. Add the environment variables listed above.
5. Enable auto-deploy from the `main` branch.

---

## Data and Privacy

- Google is used only to verify the account owner. The stored record contains the Gmail address, username, display name, gender, and optional profile photo.
- Passwords are not stored. Sessions are random tokens that can be revoked at sign-out.
- Blocked users cannot see a profile's photo, bio, social link, online status, or last-seen time.
- Administrators can remove accounts, and affected users receive an enforcement notice.

---

## Roadmap

- Group chats
- Message search within a conversation
- Improved call quality reporting
- Automated test suite in CI

---

## Developer

**Contact**

- *WhatsApp*: [BaziGarr](https://wa.me/919332331910)

---

<p align="center">
  <i>Connect. Communicate. Stay connected.</i>
</p>
