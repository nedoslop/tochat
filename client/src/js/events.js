import { refreshLanDiscovery } from "./lan.js";
import { invoke, listen } from "./api.js";
import { state, NOTES_PEER, INITIAL_LIMIT, persistMyStatus, preserveDeliveryRoute } from "./state.js";
import { toast, avatarColor, initial } from "./utils.js";
import { showAlert } from "./dialog.js";
import {
  renderSidebar,
  renderMessages,
  renderPendingList,
  renderBlockedList,
  renderMyStatus,
  showChatView,
  updateReadIndicators,
  updateChatHeader,
} from "./ui.js";
import {
  autoPull,
  clearSync,
  markReadIfViewing,
  resetToLogin,
  requestReconnect,
  sendReadReceipt,
  refreshReadState,
  openPeer,
  updateBadge,
} from "./actions.js";
import { refreshEncryptionStatus } from "./encryption.js";
import { setupAudioEvents, stopAllAudio } from "./audio.js";

function applyMyAvatar() {
  const av = document.getElementById("me-avatar");
  const mine = state.profiles[state.meId];
  if (mine && mine.avatar) {
    av.innerHTML = "";
    const img = document.createElement("img");
    img.src = mine.avatar;
    img.alt = "";
    img.draggable = false;
    img.className = "avatar-img";
    av.appendChild(img);
    av.style.background = "var(--surface-3)";
  } else {
    av.textContent = initial(state.meName);
    av.style.background = avatarColor(state.meName);
  }
}

export function applyMyProfile() {
  const meNameEl = document.getElementById("me-name");
  const mine = state.profiles[state.meId];
  if (meNameEl) {
    const shown =
      mine && mine.display_name && mine.display_name.trim()
        ? mine.display_name.trim()
        : state.meName || "—";
    meNameEl.textContent = shown;
    meNameEl.title = state.meName ? `@${state.meName}` : "";
  }
  applyMyAvatar();
}

function mergeIntoCache(peerId, incoming) {
  const existing = state.msgCache[peerId] || [];
  const byId = new Map();
  for (const m of existing) byId.set(m.id, m);
  for (const m of incoming) byId.set(m.id, preserveDeliveryRoute(byId.get(m.id), m));
  const merged = [...byId.values()].sort(
    (a, b) => a.ts - b.ts || a.edit_ts - b.edit_ts,
  );
  state.msgCache[peerId] = merged;
}

// ONE incremental sync per presence event. autoPull dedupes overlapping
// triggers.
function syncWithPeer(peerId) {
  if (!peerId || peerId === state.meId || peerId === NOTES_PEER) return;
  autoPull(peerId);
}

async function windowIsFocused() {
  try {
    return await invoke("is_window_focused");
  } catch (_) {
    return false;
  }
}

let directPeerRefresh = 0;

async function refreshDirectPeers() {
  const sessionId = state.sessionId;
  if (sessionId === null) return;
  const request = ++directPeerRefresh;
  try {
    const peers = await invoke("direct_chat_peers");
    if (state.sessionId !== sessionId || request !== directPeerRefresh) {
      return;
    }
    const previousRoute = state.directPeers.get(state.currentPeer);
    state.directPeers = new Map(peers);
    if (previousRoute !== state.directPeers.get(state.currentPeer)) refreshLanDiscovery();
    renderSidebar();
    updateChatHeader();
  } catch (_) {}
}

export async function setupEvents() {
  const transfer = document.getElementById("file-transfer");
  const transferLabel = document.getElementById("file-transfer-label");
  const transferProgress = document.getElementById("file-transfer-progress");
  const cancelTransfer = document.getElementById("cancel-file-transfer-btn");
  cancelTransfer.addEventListener("click", async () => {
    const id = transfer.dataset.id;
    cancelTransfer.disabled = true;
    try {
      await invoke("cancel_file_transfer", { id });
    } catch (e) {
      if (transfer.dataset.id === id) cancelTransfer.disabled = false;
      toast("Cancel error: " + e);
    }
  });
  await listen("file-transfer-progress", ({ payload }) => {
    if (state.sessionId !== payload.session_id) return;
    const route = {
      lan: "LAN",
      internet: "Internet P2P",
      turn: "TURN",
      server_stream: "Server relay",
      preparing: "Preparing file",
    }[payload.route]
      || payload.route;
    const attempt = String(payload.attempt);
    if (transfer.dataset.id !== payload.id ||
        transfer.dataset.attempt !== attempt ||
        transfer.dataset.route !== (route || "")) {
      transfer.dataset.id = payload.id;
      transfer.dataset.attempt = attempt;
      transfer.dataset.route = route || "";
      cancelTransfer.disabled = false;
    }
    const awaitingReceipt = route && payload.route !== "preparing" && payload.sent === payload.total;
    if (awaitingReceipt) cancelTransfer.disabled = true;
    let status = route || "Waiting for a connection";
    if (awaitingReceipt) status += " · Waiting for delivery confirmation";
    transferLabel.textContent = `${payload.name} · ${status}`;
    transferProgress.max = Math.max(1, payload.total);
    if (route) {
      transferProgress.value = awaitingReceipt ? transferProgress.max : payload.sent;
    } else {
      transferProgress.removeAttribute("value");
    }
    transfer.hidden = false;
  });
  await listen("file-transfer-ended", ({ payload }) => {
    if (state.sessionId !== payload.session_id || transfer.dataset.id !== payload.id) return;
    transfer.hidden = true;
    delete transfer.dataset.id;
  });
  await listen("direct-test-text", ({ payload }) => {
    if (state.currentPeer === payload.peer && !state.blocked.has(payload.peer)) {
      toast("Direct test text: " + payload.text, 10000);
    }
  });
  await setupAudioEvents();

  await listen("auth-ok", async (e) => {
    state.meId = e.payload.user_id;
    state.meName = e.payload.username;
    state.sessionId = e.payload.session_id;
    state.connectionId = e.payload.connection_id;
    state.serverConnected = true;
    state.directPeers.clear();
    applyMyProfile();

    try {
      const ok = await invoke("check_notifications_enabled");
      state.notificationsEnabled = !!ok;
      const warn = document.getElementById("notif-warning");
      if (warn) warn.hidden = !!ok;
    } catch (_) {}

    document.getElementById("login-view").hidden = true;
    document.getElementById("app-view").hidden = false;

    try {
      const counts = await invoke("get_unread_counts");
      for (const [peerId, n] of counts) state.unread[peerId] = n;
    } catch (_) {}

    try {
      const locals = await invoke("list_local_peers");
      for (const p of locals) {
        const id = Number(p.id);
        if (Number.isInteger(id) && id > 0 && id !== state.meId) {
          state.peers.add(id);
          if (p.username) state.nameToId.set(p.username, id);
          if (!state.profiles[id]) {
            state.profiles[id] = {
              username: p.username,
              display_name: p.display_name,
              avatar: p.avatar,
            };
          }
        }
      }
    } catch (_) {}

    renderMyStatus();
    showChatView();
    renderSidebar();
    renderMessages();
    void updateBadge();
  });

  await listen("peers", async (e) => {
    for (const info of e.payload) {
      const id = Number(info.id);
      if (!Number.isInteger(id) || id <= 0 || id === state.meId) continue;
      state.peers.add(id);
      state.nameToId.set(info.username, id);
      if (!state.profiles[id]) {
        state.profiles[id] = {
          username: info.username,
          display_name: null,
          avatar: null,
        };
      }
    }
    renderSidebar();
    if (state.currentPeer && state.peers.has(state.currentPeer))
      updateChatHeader();

    for (const info of e.payload) {
      const id = Number(info.id);
      if (!Number.isInteger(id) || id <= 0) continue;
      try {
        const msgs = await invoke("get_messages", {
          peer: id,
          beforeTs: null,
          limit: INITIAL_LIMIT,
        });
        mergeIntoCache(id, msgs);
      } catch (_) {}
      syncWithPeer(id);
    }
    renderSidebar();
  });

  await listen("pending-chats", ({ payload }) => {
    if (!state.serverConnected || state.sessionId !== payload.session_id ||
        state.connectionId !== payload.connection_id) return;
    const incoming = payload.users.filter(({ id }) => !state.peers.has(id));
    if (incoming.length === state.pending.size && incoming.every(({ id, username }) =>
      state.pending.has(id) && state.nameToId.get(username) === id
    )) return;
    state.pending.clear();
    for (const info of incoming) {
      state.pending.add(info.id);
      state.nameToId.set(info.username, info.id);
      if (!state.profiles[info.id]) {
        state.profiles[info.id] = {
          username: info.username,
          display_name: null,
          avatar: null,
        };
      }
    }
    renderSidebar();
    renderPendingList();
  });

  await listen("blocked", (e) => {
    const wasBlocked = state.blocked.has(state.currentPeer);
    state.blocked.clear();
    for (const info of e.payload) {
      state.blocked.add(info.id);
      if (!state.profiles[info.id]) {
        state.profiles[info.id] = {
          username: info.username,
          display_name: null,
          avatar: null,
        };
      }
    }
    renderSidebar();
    renderBlockedList();
    if (state.blocked.has(state.currentPeer) !== wasBlocked) refreshLanDiscovery();
  });

  await listen("profile", (e) => {
    const user_id = Number(e.payload.user_id);
    if (!Number.isInteger(user_id) || user_id <= 0) return;
    const { username, display_name, avatar } = e.payload;
    state.profiles[user_id] = { username, display_name, avatar };
    if (username) state.nameToId.set(username, user_id);
    if (user_id === state.meId) applyMyProfile();
    renderSidebar();
    if (state.currentPeer === user_id) updateChatHeader();
  });

  await listen("peer-online", (e) => {
    const id = Number(e.payload.user_id);
    if (!Number.isInteger(id) || id <= 0) return;
    const status = e.payload.status || "online";
    state.peerStatus[id] = status;
    if (status === "invisible") state.online.delete(id);
    else state.online.add(id);
    renderSidebar();
    if (state.currentPeer === id) updateChatHeader();

    syncWithPeer(id);

    if (state.currentPeer === id) {
      refreshReadState(id).then(() => {
        if (state.currentPeer === id) void markReadIfViewing(id);
      });
    }
  });

  await listen("peer-offline", (e) => {
    const id = Number(e.payload.user_id);
    if (!Number.isInteger(id) || id <= 0) return;
    state.online.delete(id);
    delete state.peerStatus[id];
    const wasSyncing = state.syncingPeers.has(id);
    clearSync(id);
    renderSidebar();
    if (state.currentPeer === id) {
      updateChatHeader();
      if (wasSyncing) renderMessages();
    }
  });

  await listen("status-update", (e) => {
    const { user_id, status } = e.payload;
    const id = Number(user_id);
    if (!Number.isInteger(id) || id <= 0) return;
    if (id === state.meId) {
      state.myStatus = status;
      persistMyStatus(status);
      renderMyStatus();
      return;
    }
    state.peerStatus[id] = status;
    if (status === "invisible") state.online.delete(id);
    else state.online.add(id);
    renderSidebar();
    if (state.currentPeer === id) updateChatHeader();
  });

  await listen("chat-left", (e) => {
    const peer = Number(e.payload.peer);
    if (!Number.isInteger(peer) || peer <= 0) return;
    state.peers.delete(peer);
    state.pending.delete(peer);
    clearSync(peer);
    state.loadingOlder.delete(peer);
    delete state.msgCache[peer];
    delete state.seenIds[peer];
    delete state.mightHaveMore[peer];
    delete state.lastPullLimit[peer];
    state.unread[peer] = 0;
    if (state.currentPeer === peer) {
      void stopAllAudio();
      state.currentPeer = null;
      refreshLanDiscovery();
      renderMessages();
      updateChatHeader();
    }
    renderSidebar();
    void updateBadge();
  });

  await listen("message", async (e) => {
    const m = e.payload;
    const peerId = Number(m.from ?? m.peer);
    if (!Number.isInteger(peerId) || peerId <= 0) return;

    state.pending.delete(peerId);
    state.peers.add(peerId);
    if (!state.msgCache[peerId]) state.msgCache[peerId] = [];

    const idx = state.msgCache[peerId].findIndex((x) => x.id === m.id);
    const windowFocused = !!(m.window_focused ?? m.windowFocused);
    const entry = {
      id: m.id,
      direction: "in",
      ts: m.ts,
      edit_ts: m.edit_ts,
      kind: m.kind,
      payload: m.payload,
      delivery_route: m.delivery_route,
      read: !!m.read || (windowFocused && state.currentPeer === peerId),
    };
    if (idx >= 0) state.msgCache[peerId][idx] = preserveDeliveryRoute(state.msgCache[peerId][idx], entry);
    else state.msgCache[peerId].push(entry);

    const isOpen = state.currentPeer === peerId;
    if (idx < 0 && (!isOpen || !windowFocused)) {
      state.unread[peerId] = (state.unread[peerId] || 0) + 1;
      void updateBadge();
    }

    if (!state.profiles[peerId]) {
      try {
        const lp = await invoke("get_peer", { id: peerId });
        if (lp) {
          state.profiles[peerId] = {
            username: lp.username,
            display_name: lp.display_name,
            avatar: lp.avatar,
          };
          if (lp.username) state.nameToId.set(lp.username, peerId);
        }
      } catch (_) {}
    }

    renderSidebar();
    renderPendingList();
    if (isOpen) {
      renderMessages();
      updateChatHeader();
      // Re-check LIVE focus rather than trusting the delivery-time snapshot
      // (which can be stale/false and leave both sides stuck "unread").
      void markReadIfViewing(peerId);
    }
  });

  await listen("note-message", async () => {
    state.peers.add(NOTES_PEER);
    try {
      state.msgCache[NOTES_PEER] = await invoke("get_messages", {
        peer: NOTES_PEER,
        beforeTs: null,
        limit: null,
      });
    } catch (_) {}
    renderSidebar();
    if (state.currentPeer === NOTES_PEER) {
      renderMessages();
      updateChatHeader();
    }
  });

  await listen("read-receipt", (e) => {
    const peer = Number(e.payload.peer ?? e.payload.from);
    if (!Number.isInteger(peer) || peer <= 0) return;
    const { up_to_ts } = e.payload;
    const msgs = state.msgCache[peer] || [];
    let changed = false;
    for (const m of msgs) {
      if (m.direction === "out" && !m.read && m.ts <= up_to_ts) {
        m.read = true;
        changed = true;
      }
    }
    if (changed) updateReadIndicators(peer);
  });

  await listen("history-received", async (e) => {
    const peer = Number(e.payload.from ?? e.payload.peer);
    if (!Number.isInteger(peer) || peer <= 0) return;
    clearSync(peer);

    try {
      const latest = await invoke("get_messages", {
        peer,
        beforeTs: null,
        limit: INITIAL_LIMIT,
      });
      mergeIntoCache(peer, latest);
    } catch (_) {}

    const wasLoadingOlder = state.loadingOlder.has(peer);
    delete state.lastPullLimit[peer];
    state.loadingOlder.delete(peer);

    if (wasLoadingOlder && (state.msgCache[peer] || []).length > 0) {
      const oldest = state.msgCache[peer][0].ts;
      try {
        const hasMore = await invoke("has_messages_before", {
          peer,
          beforeTs: oldest,
        });
        state.mightHaveMore[peer] = hasMore;
      } catch (_) {}
    }

    if (state.pending.has(peer)) {
      state.pending.delete(peer);
      state.peers.add(peer);
      renderPendingList();
    }

    if (!state.profiles[peer]) {
      try {
        const lp = await invoke("get_peer", { id: peer });
        if (lp) {
          state.profiles[peer] = {
            username: lp.username,
            display_name: lp.display_name,
            avatar: lp.avatar,
          };
          if (lp.username) state.nameToId.set(lp.username, peer);
        }
      } catch (_) {}
    }

    try {
      const counts = await invoke("get_unread_counts");
      const map = Object.fromEntries(counts.map(([id, n]) => [String(id), n]));
      state.unread[peer] = map[String(peer)] || 0;
      void updateBadge();
    } catch (_) {}

    renderSidebar();
    if (state.currentPeer === peer) {
      renderMessages(wasLoadingOlder);
      updateChatHeader();
      if (wasLoadingOlder) {
        requestAnimationFrame(() => {
          state.suppressScrollLoad = false;
        });
      }
      // Always attempt to mark read once history lands while viewing.
      // (latestInboundTs is the newest visible message, so this is correct
      // and idempotent even for a load-older reply.)
      void markReadIfViewing(peer);
    } else {
      state.suppressScrollLoad = false;
    }
  });

  await listen("error", (e) => {
    const msg = String(e.payload);
    const m = msg.match(/^peer (\d+) is offline/);
    if (m) {
      const id = Number(m[1]);
      const wasSyncing = state.syncingPeers.has(id);
      clearSync(id);
      state.loadingOlder.delete(id);
      state.suppressScrollLoad = false;
      if (wasSyncing) {
        renderSidebar();
        if (state.currentPeer === id) {
          updateChatHeader();
          renderMessages();
        }
      }
      return;
    }
    const noChat = msg.match(/^no chat with user (\d+)/);
    if (noChat) {
      const id = Number(noChat[1]);
      state.loadingOlder.delete(id);
      clearSync(id);
      state.suppressScrollLoad = false;
      return;
    }
    toast(msg);
  });

  await listen("delivery-failed", ({ payload }) => {
    const peer = Number(payload.peer);
    const message = state.msgCache[peer]?.find((item) => item.id === payload.id);
    if (message) {
      message.delivery_route = null;
      message.direct_pending = true;
    }
    if (state.currentPeer === peer) renderMessages();
    const reason = {
      encryption_required: "Offline delivery requires chat encryption. Set the same key on both devices and retry.",
      queue_unavailable: "Offline message queue is full or the message is too large. Retry later.",
      storage_error: "The server could not save this offline message. Retry later.",
    }[payload.reason] || "The server did not queue this message. Retry it.";
    toast(reason);
  });

  await listen("in-app-notification", (e) => {
    if (state.currentPeer === e.payload.peer) return;
    showInAppBanner(e.payload.title, e.payload.body, e.payload.peer);
  });

  await listen("session-closed", async (e) => {
    const { session_id: sessionId, connection_id: connectionId, reason } = e.payload;
    if (state.sessionId !== sessionId || (connectionId != null && state.connectionId !== connectionId)) return;
    if (reason === "account_deleted") {
      await showAlert("Your account has been deleted.", {
        title: "Account deleted",
      });
      if (state.sessionId !== sessionId) return;
      try {
        await invoke("wipe_local_data");
      } catch (_) {}
      await refreshEncryptionStatus();
    } else if (reason === "session_taken_over") {
      await showAlert(
        "You were signed in from another window or device. This session has been closed.",
        { title: "Session closed" },
      );
    } else if (reason === "sign_in_required") {
      await showAlert("The server no longer recognizes this login. Sign in again.", {
        title: "Sign-in required",
      });
    } else {
      await showAlert("The server closed this session.", {
        title: "Session closed",
      });
    }
    if (state.sessionId !== sessionId) return;
    try {
      await invoke("disconnect");
    } catch (_) {}
    if (state.sessionId === sessionId) resetToLogin();
  });

  await listen("server-disconnected", ({ payload }) => {
    if (state.sessionId !== payload.session_id || state.connectionId !== payload.connection_id) return;
    state.serverConnected = false;
    state.online.clear();
    for (const peer of state.syncingPeers) clearSync(peer);
    renderSidebar();
    updateChatHeader();
    toast("Server disconnected. Reconnecting…");
    void refreshDirectPeers();
  });

  await listen("server-reconnected", ({ payload }) => {
    if (state.sessionId !== payload.session_id || payload.connection_id <= state.connectionId) return;
    state.connectionId = payload.connection_id;
    state.serverConnected = true;
    refreshLanDiscovery();
    void refreshDirectPeers();
    renderSidebar();
    updateChatHeader();
    toast("Server reconnected.");
  });

  await listen("direct-peers-changed", () => void refreshDirectPeers());

  await listen("direct-delivery-confirmed", ({ payload }) => {
    if (state.sessionId !== payload.session_id) return;
    const message = state.msgCache[payload.peer]?.find((item) => item.id === payload.id);
    if (message) {
      message.delivery_route = payload.delivery_route;
      message.direct_pending = false;
      if (state.currentPeer === payload.peer) renderMessages();
    }
  });

  window.addEventListener("online", () => {
    void requestReconnect();
    refreshLanDiscovery();
  });

  window.setInterval(() => {
    if (state.serverConnected) void invoke("list_pending").catch(() => {});
  }, 15_000);

  // Recover read-marking whenever the user returns to the window/tab.
  // These are the safety net for the one-shot focus check at sync time.
  const recheckRead = () => {
    void markReadIfViewing(state.currentPeer);
  };
  window.addEventListener("focus", recheckRead);
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") recheckRead();
  });
}

// ---------- In-app notification banner ----------

let bannerTimer = null;

function showInAppBanner(title, body, peer) {
  const el = document.getElementById("in-app-banner");
  document.getElementById("in-app-banner-title").textContent =
    title || "Notification";
  document.getElementById("in-app-banner-text").textContent = body || "";
  el.hidden = false;
  el.onclick = (ev) => {
    if (ev.target.id === "in-app-banner-close") {
      el.hidden = true;
      clearTimeout(bannerTimer);
      return;
    }
    if (peer) {
      el.hidden = true;
      clearTimeout(bannerTimer);
      openPeer(peer);
    }
  };
  clearTimeout(bannerTimer);
  bannerTimer = setTimeout(() => {
    el.hidden = true;
  }, 6000);
}

export { NOTES_PEER };
