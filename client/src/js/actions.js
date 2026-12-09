import { refreshLanDiscovery } from "./lan.js";
import { invoke } from "./api.js";
import {
  state,
  resetState,
  NOTES_PEER,
  INITIAL_LIMIT,
  totalUnread,
  displayName,
  deliveryRouteLabel,
  preserveDeliveryRoute,
} from "./state.js";
import { toast, extFromDataUrl } from "./utils.js";
import { showConfirm, showPrompt } from "./dialog.js";
import {
  renderSidebar,
  renderMessages,
  renderPendingList,
  renderBlockedList,
  showChatView,
  latestInboundTs,
  updateChatHeader,
} from "./ui.js";
import { refreshEncryptionStatus, closeEncPanel } from "./encryption.js";
import { stopAllAudio, stopAudio } from "./audio.js";

// ---------- auth ----------

export async function register() {
  const baseUrl = document.getElementById("base-url").value.trim();
  const username = document.getElementById("user").value.trim();
  const password = document.getElementById("pass").value;
  if (!baseUrl || !username || !password)
    return toast("Please fill in all fields.");
  try {
    await invoke("register", { baseUrl, username, password });
    toast("Registered. You can sign in now.");
  } catch (e) {
    toast("Register error: " + e);
  }
}

export async function login() {
  const baseUrl = document.getElementById("base-url").value.trim();
  const username = document.getElementById("user").value.trim();
  const password = document.getElementById("pass").value;
  if (!baseUrl || !username || !password)
    return toast("Please fill in all fields.");
  try {
    await invoke("connect", {
      baseUrl,
      username,
      password,
      status: state.myStatus,
    });
  } catch (e) {
    toast("Login error: " + e);
  }
}

export async function logout() {
  try {
    await invoke("disconnect");
  } catch (_) {}
  resetToLogin();
}

export async function requestReconnect() {
  if (state.sessionId === null) return;
  try {
    await invoke("request_reconnect", {
      sessionId: state.sessionId,
      connectionId: state.connectionId,
    });
  } catch (error) {
    toast("Reconnect error: " + error);
  }
}

export async function deleteAccount() {
  const pw = await showPrompt(
    "Enter your password to delete your account. This cannot be undone.",
    {
      title: "Delete account",
      placeholder: "password",
      okText: "Delete",
      danger: true,
    },
  );
  if (pw === null) return;
  if (!pw) return toast("Password required.");
  try {
    await invoke("delete_account", { password: pw });
  } catch (e) {
    toast("Delete error: " + e);
  }
}

// ---------- chats ----------

export async function openNotes() {
  void stopAllAudio();
  state.currentPeer = NOTES_PEER;
  refreshLanDiscovery();
  state.peers.add(NOTES_PEER);
  state.unread[NOTES_PEER] = 0;
  showChatView();
  closeEncPanel();
  void refreshEncryptionStatus(NOTES_PEER);
  try {
    state.msgCache[NOTES_PEER] = await invoke("get_messages", {
      peer: NOTES_PEER,
      beforeTs: null,
      limit: null,
    });
  } catch (_) {
    state.msgCache[NOTES_PEER] = state.msgCache[NOTES_PEER] || [];
  }
  renderSidebar();
  updateChatHeader();
  renderMessages();
  void updateBadge();
}

export async function openPeer(peerId) {
  peerId = Number(peerId);
  if (!Number.isInteger(peerId) || peerId < 0) return;
  if (peerId === state.meId) return toast("You can't chat with yourself.");
  if (peerId === NOTES_PEER) return openNotes();

  void stopAllAudio();
  state.pending.delete(peerId);
  state.currentPeer = peerId;
  refreshLanDiscovery();
  state.peers.add(peerId);
  state.unread[peerId] = 0;
  showChatView();
  closeEncPanel();
  void refreshEncryptionStatus(peerId);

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

  try {
    state.msgCache[peerId] = await invoke("get_messages", {
      peer: peerId,
      beforeTs: null,
      limit: INITIAL_LIMIT,
    });
  } catch (_) {
    state.msgCache[peerId] = state.msgCache[peerId] || [];
  }

  renderSidebar();
  updateChatHeader();
  renderMessages();

  // Opening/accepting a chat is an explicit user action: ALWAYS attempt a
  // sync, even if we have no cached presence for the peer. The initiator
  // of a pending chat never sent us a PeerOnline (by design), so gating on
  // state.online here meant the acceptor's first pull was silently skipped
  // and the first message never arrived until they replied. If the peer is
  // truly offline the server replies "peer offline" (handled silently) and
  // we recover on the next peer-online event.
  autoPull(peerId, { force: true });

  void sendReadReceipt(peerId);
  void updateBadge();
  closeSidebar();
}

export async function openPeerByName(username) {
  if (!username) return;
  username = username.trim();
  if (username === state.meName) return toast("You can't chat with yourself.");

  const cached = state.nameToId.get(username);
  if (cached !== undefined && Number.isInteger(cached) && cached > 0)
    return openPeer(cached);

  try {
    const id = await invoke("resolve_user", { username });
    const numId = Number(id);
    if (!Number.isInteger(numId) || numId <= 0) return toast("Invalid user ID");
    if (!state.profiles[numId]) {
      state.profiles[numId] = { username, display_name: null, avatar: null };
    }
    state.nameToId.set(username, numId);
    await openPeer(numId);
    if (!state.peers.has(numId) && !state.pending.has(numId)) {
      toast(`Started chat with @${username}. Send a message to initiate.`);
    }
  } catch (e) {
    toast(String(e));
  }
}

export async function acceptPending(peerId) {
  peerId = Number(peerId);
  if (!Number.isInteger(peerId) || peerId <= 0) return;
  state.pending.delete(peerId);
  state.peers.add(peerId);
  renderSidebar();
  renderPendingList();
  await openPeer(peerId);
}

export async function refreshPending() {
  try {
    await invoke("list_pending");
  } catch (e) {
    toast("Refresh pending error: " + e);
  }
}

export async function refreshBlocked() {
  try {
    await invoke("list_blocked");
  } catch (e) {
    toast("Refresh blocked error: " + e);
  }
}

export async function unblockUser(userId) {
  if (!state.blocked.has(userId)) return;
  const ok = await showConfirm(
    `Unblock ${displayName(userId)}? They will be able to message you again.`,
    { title: "Unblock user", okText: "Unblock" },
  );
  if (!ok) return;
  try {
    await invoke("unblock_user", { userId });
    state.blocked.delete(userId);
    if (state.currentPeer === userId) refreshLanDiscovery();
    renderSidebar();
    renderBlockedList();
    toast("User unblocked.");
  } catch (e) {
    toast("Unblock error: " + e);
  }
}

function mergeSent(peerId, msg) {
  const cache = state.msgCache[peerId] || (state.msgCache[peerId] = []);
  const idx = cache.findIndex((x) => x.id === msg.id);
  if (idx >= 0) cache[idx] = preserveDeliveryRoute(cache[idx], msg);
  else cache.push(msg);
}

let sendingText = false;

function showDirectDelivery(msg) {
  if (msg.direct_delivery === "confirmed") {
    const route = deliveryRouteLabel(msg.delivery_route);
    toast(route ? `Delivered via ${route}.` : "Delivered directly.");
  } else if (msg.direct_delivery === "unconfirmed") {
    toast("Direct delivery could not be confirmed.");
  } else if (msg.direct_delivery === "relayed") {
    toast("Queued for server relay. Delivery is unconfirmed.");
  }
}

export async function send() {
  if (state.currentPeer === null || sendingText) return;
  if (state.blocked.has(state.currentPeer)) {
    return toast(
      "You cannot send messages to a blocked user. Unblock them first.",
    );
  }
  const input = document.getElementById("msg");
  const text = input.value;
  if (!text.trim()) return;
  const peer = state.currentPeer;
  if (peer === null || !Number.isInteger(peer) || peer < 0) return;

  const sessionId = state.sessionId;
  const sendButton = document.getElementById("send-btn");
  sendingText = true;
  sendButton.disabled = true;
  try {
    const msg = await invoke("send_message", { to: peer, text });
    if (state.sessionId !== sessionId) return;
    if (state.currentPeer === peer && input.value === text) {
      input.value = "";
      input.style.height = "auto";
    }
    if (peer !== NOTES_PEER) {
      state.pending.delete(peer);
      state.peers.add(peer);
    }
    mergeSent(peer, msg);
    renderSidebar();
    if (state.currentPeer === peer) {
      renderMessages();
      showDirectDelivery(msg);
    }
  } catch (e) {
    if (state.sessionId === sessionId) toast("Send error: " + e);
  } finally {
    sendingText = false;
    sendButton.disabled = false;
  }
}

export async function retryTextMessage(id) {
  const peer = state.currentPeer;
  if (!Number.isInteger(peer) || peer <= 0 || state.blocked.has(peer)) return;
  const isText = state.msgCache[peer]?.find((message) => message.id === id)?.kind === "text";
  if (isText && sendingText) return;
  const sessionId = state.sessionId;
  const sendButton = document.getElementById("send-btn");
  if (isText) {
    sendingText = true;
    sendButton.disabled = true;
  }
  try {
    const msg = await invoke("retry_text_message", { peer, id });
    if (state.sessionId !== sessionId) return;
    mergeSent(peer, msg);
    if (state.currentPeer === peer) {
      renderMessages();
      showDirectDelivery(msg);
    }
  } catch (e) {
    if (state.sessionId === sessionId) toast("Retry error: " + e);
  } finally {
    if (isText) {
      sendingText = false;
      sendButton.disabled = false;
    }
  }
}

export async function sendMedia(kind, payload) {
  const peer = state.currentPeer;
  const sessionId = state.sessionId;
  if (peer === null || !Number.isInteger(peer) || peer < 0) return;
  if (state.blocked.has(peer)) {
    return toast(
      "You cannot send messages to a blocked user. Unblock them first.",
    );
  }
  try {
    const msg = await invoke("send_media", { to: peer, kind, payload });
    if (state.sessionId !== sessionId) return;
    if (peer !== NOTES_PEER) {
      state.pending.delete(peer);
      state.peers.add(peer);
    }
    mergeSent(peer, msg);
    renderSidebar();
    if (state.currentPeer === peer) renderMessages();
  } catch (e) {
    if (state.sessionId === sessionId) toast(`Send ${kind} error: ` + e);
  }
}

async function compressImage(dataUrl, maxDim = 1280, quality = 0.85) {
  try {
    const img = await new Promise((resolve, reject) => {
      const i = new Image();
      i.onload = () => resolve(i);
      i.onerror = () => reject(new Error("invalid image"));
      i.src = dataUrl;
    });
    const needResize = img.width > maxDim || img.height > maxDim;
    const needReencode = dataUrl.length > 400_000;
    if (!needResize && !needReencode) return dataUrl;

    const scale = Math.min(maxDim / img.width, maxDim / img.height, 1);
    const w = Math.max(1, Math.round(img.width * scale));
    const h = Math.max(1, Math.round(img.height * scale));
    const canvas = document.createElement("canvas");
    canvas.width = w;
    canvas.height = h;
    const ctx = canvas.getContext("2d");
    ctx.drawImage(img, 0, 0, w, h);
    const out = canvas.toDataURL("image/jpeg", quality);
    return out.length < dataUrl.length ? out : dataUrl;
  } catch (_) {
    return dataUrl;
  }
}

/** Swaps the file extension of `name` to match what's inside `dataUrl`. */
function alignExtension(name, dataUrl, fallbackExt) {
  const ext = extFromDataUrl(dataUrl) || fallbackExt;
  if (!name) return "file." + ext;
  const dot = name.lastIndexOf(".");
  const base = dot > 0 ? name.slice(0, dot) : name;
  return `${base}.${ext}`;
}

export async function sendImage(dataUrl, originalName) {
  const compressed = await compressImage(dataUrl);
  const name = alignExtension(originalName, compressed, "jpg");
  const payload = JSON.stringify({ name, data: compressed });
  await sendMedia("image", payload);
}

export async function sendAudio(dataUrl, originalName) {
  const name = alignExtension(originalName, dataUrl, "mp3");
  const payload = JSON.stringify({ name, data: dataUrl });
  await sendMedia("audio", payload);
}

const UPLOAD_BLOCK = 256 * 1024;
const LEGACY_NOTES_LIMIT = 16 * 1024 * 1024;

function fileDataUrl(blob) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result || ""));
    reader.onerror = () => reject(reader.error || new Error("read error"));
    reader.readAsDataURL(blob);
  });
}

export async function sendFile(file) {
  const peer = state.currentPeer;
  const sessionId = state.sessionId;
  if (peer === null || sessionId === null || state.blocked.has(peer)) return;
  if (peer === NOTES_PEER && file.size <= LEGACY_NOTES_LIMIT) {
    const data = await fileDataUrl(file);
    if (state.sessionId === sessionId && state.currentPeer === peer) {
      await sendMedia("file", JSON.stringify({ name: file.name || "file", size: file.size, data }));
    }
    return;
  }

  const id = await invoke("begin_file_upload", {
    peer, sessionId, name: file.name || "file", size: file.size,
  });
  try {
    for (let offset = 0; offset < file.size; offset += UPLOAD_BLOCK) {
      const url = await fileDataUrl(file.slice(offset, offset + UPLOAD_BLOCK));
      await invoke("append_file_upload", { id, offset, data: url.slice(url.indexOf(",") + 1) });
    }
    const message = await invoke("finish_file_upload", { id });
    if (state.sessionId !== sessionId) return;
    if (peer > 0) state.peers.add(peer);
    mergeSent(peer, message);
    renderSidebar();
    if (state.currentPeer === peer) renderMessages();
    if (message.direct_pending) toast("File saved. Retry delivery when the other client is reachable.");
  } finally {
    await invoke("discard_file_upload", { id }).catch(() => {});
  }
}

export async function editMessage(id) {
  const peer = state.currentPeer;
  if (peer === null) return;
  const msg = (state.msgCache[peer] || []).find((m) => m.id === id);
  const currentText = msg ? msg.payload : "";
  const next = await showPrompt("Leave empty to delete the message.", {
    title: "Edit message",
    defaultValue: currentText,
    okText: "Save",
  });
  if (next === null) return;
  try {
    const updated =
      next === ""
        ? await invoke("delete_message", { peer, id })
        : await invoke("edit_message", { peer, id, text: next });
    if (next === "") void stopAudio(peer, id);
    mergeSent(peer, updated);
    if (state.currentPeer === peer) renderMessages();
  } catch (e) {
    toast("Edit error: " + e);
  }
}

export async function deleteMessage(id) {
  const peer = state.currentPeer;
  if (peer === null) return;
  const ok = await showConfirm("Delete this message?", {
    title: "Delete message",
    okText: "Delete",
    danger: true,
  });
  if (!ok) return;
  try {
    const updated = await invoke("delete_message", { peer, id });
    void stopAudio(peer, id);
    mergeSent(peer, updated);
    if (state.currentPeer === peer) renderMessages();
  } catch (e) {
    toast("Delete error: " + e);
  }
}

// ---------- chat management ----------

export async function clearChat() {
  const peer = state.currentPeer;
  if (peer === null) return;

  if (peer === NOTES_PEER) {
    const ok = await showConfirm("Clear all notes on this device?", {
      title: "Clear notes",
      okText: "Clear",
      danger: true,
    });
    if (!ok) return;
    void stopAllAudio();
    try {
      await invoke("clear_chat", { peer: NOTES_PEER });
      state.msgCache[NOTES_PEER] = [];
      state.seenIds[NOTES_PEER] = new Set();
      renderMessages();
    } catch (e) {
      toast("Clear error: " + e);
    }
    return;
  }

  const ok = await showConfirm(
    `Delete all local messages with ${displayName(peer)}? The other side keeps their copy.`,
    { title: "Clear chat", okText: "Clear", danger: true },
  );
  if (!ok) return;
  void stopAllAudio();
  try {
    await invoke("clear_chat", { peer });
    state.msgCache[peer] = [];
    state.seenIds[peer] = new Set();
    state.mightHaveMore[peer] = undefined;
    renderMessages();
  } catch (e) {
    toast("Clear error: " + e);
  }
}

export async function leaveChat() {
  const peer = state.currentPeer;
  if (peer === null || peer === NOTES_PEER) return;
  const ok = await showConfirm(
    `Leave the chat with ${displayName(peer)}? Both sides will lose the relationship and local history will be deleted on your side.`,
    { title: "Leave chat", okText: "Leave", danger: true },
  );
  if (!ok) return;
  try {
    await invoke("leave_chat", { peer });
  } catch (e) {
    toast("Leave error: " + e);
  }
}

export async function blockUser() {
  const peer = state.currentPeer;
  if (peer === null || peer === NOTES_PEER) return;
  const ok = await showConfirm(
    `Block ${displayName(peer)}? They won't be able to send you messages and message sending will be disabled.`,
    { title: "Block user", okText: "Block", danger: true },
  );
  if (!ok) return;
  try {
    await invoke("block_user", { userId: peer });
    state.blocked.add(peer);
    if (state.currentPeer === peer) refreshLanDiscovery();
    renderSidebar();
    renderMessages();
    renderBlockedList();
    toast("User blocked.");
  } catch (e) {
    toast("Block error: " + e);
  }
}

// ---------- read receipts ----------

export async function sendReadReceipt(peer) {
  if (peer === null || peer === NOTES_PEER) return;
  if (!state.meId) return;
  const upTo = latestInboundTs(peer);
  if (upTo <= 0) return;
  try {
    await invoke("mark_read", { peer, upToTs: upTo });
    for (const m of state.msgCache[peer] || []) {
      if (m.direction === "in") m.read = true;
    }
    state.unread[peer] = 0;
    renderSidebar();
    void updateBadge();
  } catch (_) {}
}

/**
 * Mark the open chat read IF the user is actually looking at it.
 *
 * Read-marking used to depend on a single native-focus snapshot taken at
 * sync completion. With sync now deduped to one pull, a stale/false focus
 * result meant the receipt was never sent and both sides stayed "unread"
 * until relogin. This re-checks live focus (with a DOM fallback for
 * WebView2 focus-flag lag) and is safe to call from many triggers; it is
 * idempotent and never loops (mark_read emits nothing back to us).
 */
export async function markReadIfViewing(peer) {
  if (peer === null || peer === undefined || peer === NOTES_PEER) return;
  if (state.currentPeer !== peer) return;
  if (!state.meId) return;
  let focused = false;
  try {
    focused = await invoke("is_window_focused");
  } catch (_) {}
  if (!focused && typeof document !== "undefined") {
    focused = document.visibilityState === "visible" && document.hasFocus();
  }
  if (focused) await sendReadReceipt(peer);
}

export async function refreshReadState(peer) {
  if (peer === null || peer === NOTES_PEER) return;
  try {
    const latest = await invoke("get_messages", {
      peer,
      beforeTs: null,
      limit: INITIAL_LIMIT,
    });
    const existing = state.msgCache[peer] || [];
    const byId = new Map();
    for (const m of existing) byId.set(m.id, m);
    for (const m of latest) byId.set(m.id, m);
    state.msgCache[peer] = [...byId.values()].sort(
      (a, b) => a.ts - b.ts || a.edit_ts - b.edit_ts,
    );
    if (state.currentPeer === peer) renderMessages();
  } catch (_) {}
}

// ---------- history sync ----------

/** Clears the in-flight sync flag AND its fallback timer for a peer. */
export function clearSync(peer) {
  state.syncingPeers.delete(peer);
  const t = state.syncTimers[peer];
  if (t !== undefined) {
    clearTimeout(t);
    delete state.syncTimers[peer];
  }
}

function repaintSync(peer) {
  renderSidebar();
  if (state.currentPeer === peer) {
    updateChatHeader();
    renderMessages();
  }
}

/**
 * One incremental sync per peer at a time.
 *
 * `since: null` lets Rust compute the cursor from the local DB (newest
 * edit_ts among INCOMING messages, minus a small clock-skew overlap), so
 * an up-to-date chat gets an empty reply in milliseconds.
 *
 * `force` skips the cached-presence gate. Background syncs (peer-online /
 * peers events) only run for peers we know are online; an explicit open /
 * accept forces a pull regardless, because the acceptor of a pending chat
 * has no cached presence for the initiator yet.
 */
export async function autoPull(peer, { force = false } = {}) {
  if (!state.serverConnected) return;
  peer = Number(peer);
  if (
    !Number.isInteger(peer) ||
    peer <= 0 ||
    peer === state.meId ||
    peer === NOTES_PEER
  )
    return;
  if (!force && !state.online.has(peer)) return;
  if (state.syncingPeers.has(peer)) return; // dedupe overlapping triggers

  state.syncingPeers.add(peer);
  repaintSync(peer);

  try {
    if (!state.msgCache[peer]) {
      state.msgCache[peer] = await invoke("get_messages", {
        peer,
        beforeTs: null,
        limit: INITIAL_LIMIT,
      });
    }
    await invoke("pull_history", {
      from: peer,
      since: null,
      limit: INITIAL_LIMIT,
      before: null,
    });
  } catch (e) {
    console.warn("[autoPull] failed for", peer, e);
    clearSync(peer);
    repaintSync(peer);
    return;
  }

  // Single fallback timer: if the peer never replies (went offline mid-
  // pull, dropped reply), release the flag so the next presence event can
  // retry. `history-received` / `peer-offline` clear it much sooner.
  if (!state.serverConnected || !state.syncingPeers.has(peer)) return;
  const t = setTimeout(() => {
    delete state.syncTimers[peer];
    if (state.syncingPeers.delete(peer)) repaintSync(peer);
  }, 8000);
  state.syncTimers[peer] = t;
}

export function closeCurrentChat() {
  void stopAllAudio();
  state.currentPeer = null;
  refreshLanDiscovery();
  renderSidebar();
  updateChatHeader();
  renderMessages();
}

export async function loadOlder() {
  const peer = state.currentPeer;
  if (peer === null || peer === NOTES_PEER) return;
  if (state.loadingOlder.has(peer)) return;
  if (state.mightHaveMore[peer] === false) return;
  const msgs = state.msgCache[peer] || [];
  if (msgs.length === 0) return;

  const oldestTs = msgs.reduce(
    (min, m) => (m.ts < min ? m.ts : min),
    msgs[0].ts,
  );
  state.loadingOlder.add(peer);
  state.suppressScrollLoad = true;

  try {
    const older = await invoke("get_messages", {
      peer,
      beforeTs: oldestTs,
      limit: INITIAL_LIMIT,
    });
    if (older.length > 0) {
      const existing = new Set((state.msgCache[peer] || []).map((m) => m.id));
      const merged = [
        ...older.filter((m) => !existing.has(m.id)),
        ...(state.msgCache[peer] || []),
      ];
      merged.sort((a, b) => a.ts - b.ts || a.edit_ts - b.edit_ts);
      state.msgCache[peer] = merged;
      renderMessages(true);
      requestAnimationFrame(() => {
        state.suppressScrollLoad = false;
      });
      state.loadingOlder.delete(peer);
      return;
    }
    state.lastPullLimit[peer] = INITIAL_LIMIT;
    // Backwards pagination is a FULL pull (since 0) bounded by `before`.
    await invoke("pull_history", {
      from: peer,
      since: 0,
      limit: INITIAL_LIMIT,
      before: oldestTs,
    });
  } catch (e) {
    state.loadingOlder.delete(peer);
    delete state.lastPullLimit[peer];
    state.suppressScrollLoad = false;
    toast("Load older error: " + e);
    renderMessages();
  }
}

// ---------- badge ----------

export async function updateBadge() {
  try {
    await invoke("update_badge", { count: totalUnread() });
  } catch (_) {}
}

// ---------- sidebar (mobile) ----------

export function openSidebar() {
  document.getElementById("app-view").classList.add("sidebar-open");
  document.getElementById("sidebar-backdrop").hidden = false;
}

export function closeSidebar() {
  document.getElementById("app-view").classList.remove("sidebar-open");
  document.getElementById("sidebar-backdrop").hidden = true;
}

// ---------- navigation ----------

export function resetToLogin() {
  void stopAllAudio();
  resetState();
  document.getElementById("app-view").hidden = true;
  document.getElementById("login-view").hidden = false;
  document.getElementById("enc-panel").hidden = true;
  document.getElementById("settings-menu").hidden = true;
  document.getElementById("chat-menu").hidden = true;
  document.getElementById("blocked-view").hidden = true;
  document.getElementById("pending-view").hidden = true;
  const transfer = document.getElementById("file-transfer");
  transfer.hidden = true;
  delete transfer.dataset.id;
  closeSidebar();
  renderSidebar();
  renderMessages();
  void updateBadge();
  void refreshEncryptionStatus(null);
}
