use crate::db::{DeliveryRoute, LocalMsg, MsgRow};
use crate::p2p::{signal_route, DirectRoute};
use crate::protocol::{ClientMsg, ServerMsg, StoredMsg, UserStatus};
use crate::sound::play_notification_chirp;
use crate::state::AppState;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
#[cfg(not(target_os = "android"))]
use tauri::UserAttentionType;
use tauri::{Emitter, Manager};
use tauri_plugin_notification::NotificationExt;

mod connection;
pub use connection::{connect, disconnect};

pub const NOTES_PEER: i64 = 0;

/// Soft byte budget for one part of a multi-part history reply.
const HISTORY_BATCH_BYTES: usize = 8 * 1024 * 1024;

async fn close_p2p(state: &AppState, session_id: u64, matches_peer: impl Fn(i64) -> bool) -> bool {
    let mut ws = state.ws.lock().await;
    let Some(session) = ws.as_mut().filter(|session| session.id == session_id) else {
        return false;
    };
    session.cancel_p2p_probes(&matches_peer);
    state.close_direct_sessions(matches_peer).await;
    true
}

async fn finish_profile_lookup(state: &AppState, session_id: u64, name: &str, id: Option<i64>) {
    let mut ws = state.ws.lock().await;
    if let Some(session) = ws.as_mut().filter(|session| session.id == session_id) {
        if let Some(waiters) = session.profile_lookups.remove(name) {
            for waiter in waiters {
                let _ = waiter.send(id);
            }
        }
    }
}

async fn handle_server_msg(state: &Arc<AppState>, sm: ServerMsg, session_id: u64, login_id: u64) {
    match sm {
        ServerMsg::AuthOk { .. } => {}
        ServerMsg::FileStream {
            from,
            from_session,
            packet,
        } => {
            crate::file_transfer::receive_relay(
                state,
                login_id,
                session_id,
                from,
                from_session,
                &packet,
            )
            .await;
        }
        ServerMsg::TurnCredentials { credentials } => {
            let mut ws = state.ws.lock().await;
            if let Some(turn) = ws
                .as_mut()
                .filter(|session| session.id == session_id)
                .and_then(|session| session.turn.as_mut())
            {
                turn.renew(credentials);
            }
        }
        ServerMsg::P2pSignal {
            from,
            from_session,
            signal,
        } => {
            let ws = state.ws.lock().await;
            let Some(session) = ws
                .as_ref()
                .filter(|session| session.id == session_id && session.p2p_ready)
            else {
                return;
            };
            let route = signal_route(&signal);
            if route == DirectRoute::Turn
                && !signal.turn_candidate.is_some_and(|address| {
                    session
                        .turn
                        .as_ref()
                        .is_some_and(|turn| turn.endpoint.permits(address))
                })
            {
                return;
            }
            if let Some(probe) = session
                .p2p_probes
                .get(&route)
                .filter(|probe| probe.peer == from && !probe.signals.is_closed())
            {
                let _ = probe.signals.try_send((from_session, signal.clone()));
            } else if route != DirectRoute::Lan
                && signal.secure == Some(true)
                && signal.reply_to.is_none()
            {
                let active = state.lan_discovery.lock().await;
                if active.task.as_ref().is_some_and(|(peer, _)| *peer == from) {
                    if let Some(offers) = active.wan_offers.get(&route) {
                        let _ = offers.try_send((from_session, signal.clone()));
                    }
                }
            }
            drop(ws);
            let _ = state.app.emit(
                "p2p-signal",
                json!({ "from": from, "from_session": from_session, "signal": signal }),
            );
        }
        ServerMsg::Peers { peers } => {
            let _ = state.app.emit("peers", json!(peers));
        }
        ServerMsg::PendingChats { users } => {
            let mut ws = state.ws.lock().await;
            let Some(session) = ws.as_mut().filter(|session| session.id == session_id) else {
                return;
            };
            session.pending_requested = false;
            drop(ws);
            let _ = state.app.emit(
                "pending-chats",
                json!({
                    "session_id": login_id, "connection_id": session_id, "users": users,
                }),
            );
        }
        ServerMsg::PeerOnline { user_id, status } => {
            let _ = state.app.emit(
                "peer-online",
                json!({ "user_id": user_id, "status": status.as_str() }),
            );
        }
        ServerMsg::PeerOffline { user_id } => {
            let _ = state
                .app
                .emit("peer-offline", json!({ "user_id": user_id }));
        }
        ServerMsg::StatusUpdate { user_id, status } => {
            let me = state.me.read().await.clone();
            if let Some(me) = me {
                if me.id == user_id {
                    *state.my_status.write().await = status;
                }
            }
            let _ = state.app.emit(
                "status-update",
                json!({ "user_id": user_id, "status": status.as_str() }),
            );
        }
        ServerMsg::Message {
            id,
            from,
            ts,
            edit_ts,
            kind,
            payload,
            queue_id,
        } => {
            let stored = handle_incoming(
                state,
                id,
                from,
                ts,
                edit_ts,
                kind.as_str().to_string(),
                payload,
                queue_id,
            )
            .await;
            if stored {
                if let Some(queue_id) = queue_id {
                    let tx = state
                        .ws
                        .lock()
                        .await
                        .as_ref()
                        .filter(|session| session.id == session_id)
                        .map(|session| session.tx.clone());
                    if let Some(tx) = tx {
                        let _ = tx.send(ClientMsg::AckDelivery { queue_id });
                    }
                }
            }
        }
        ServerMsg::SendRejected { id, to, reason } => {
            if let Ok(db) = state.active_db().await {
                db.mark_server_delivery_failed(to, &id).await;
            }
            let _ = state.app.emit(
                "delivery-failed",
                json!({ "id": id, "peer": to, "reason": reason }),
            );
        }
        ServerMsg::NoteMessage {
            id,
            ts,
            edit_ts,
            kind,
            payload,
        } => {
            handle_note_incoming(state, id, ts, edit_ts, kind.as_str().to_string(), payload).await;
        }
        ServerMsg::PullHistoryRequest {
            from,
            since,
            limit,
            before,
        } => {
            handle_pull_request(state, from, since, limit, before).await;
        }
        ServerMsg::HistoryResponse {
            from,
            messages,
            done,
        } => {
            handle_history_response(state, from, messages, done).await;
        }
        ServerMsg::ReadReceipt { from, up_to_ts } => {
            if let Ok(db) = state.active_db().await {
                db.mark_read_up_to(from, up_to_ts).await;
            }
            let _ = state.app.emit(
                "read-receipt",
                json!({ "peer": from, "up_to_ts": up_to_ts }),
            );
        }
        ServerMsg::Error { msg } => {
            if let Some(name) = msg
                .strip_prefix("user '")
                .and_then(|s| s.strip_suffix("' does not exist"))
            {
                finish_profile_lookup(state, session_id, name, None).await;
            }
            let _ = state.app.emit("error", json!(msg));
        }
        ServerMsg::Close { reason } => {
            if close_p2p(state, session_id, |_| true).await {
                let _ = state.app.emit(
                    "session-closed",
                    json!({ "session_id": login_id, "connection_id": session_id, "reason": reason }),
                );
            }
        }
        ServerMsg::ChatLeft { peer } => {
            if !close_p2p(state, session_id, |id| id == peer).await {
                return;
            }
            if let Ok(db) = state.active_db().await {
                db.delete_peer(peer).await;
            }
            crate::file_transfer::clear_peer_files(state, peer).await;
            let _ = state.app.emit("chat-left", json!({ "peer": peer }));
        }
        ServerMsg::Blocked { users } => {
            let mut ws = state.ws.lock().await;
            let Some(session) = ws.as_mut().filter(|session| session.id == session_id) else {
                return;
            };
            let mut discovery = state.lan_discovery.lock().await;
            discovery.blocked = users.iter().map(|user| user.id).collect();
            let blocked = |peer| users.iter().any(|user| user.id == peer);
            session.cancel_p2p_probes(blocked);
            discovery.cancel(blocked);
            state.direct_sessions.close_matching(blocked).await;
            state.cancel_outgoing_file(blocked).await;
            drop(discovery);
            drop(ws);
            state.files.close_peers(state, blocked).await;
            let _ = state.app.emit("blocked", json!(users));
        }
        ServerMsg::Profile {
            user_id,
            username,
            display_name,
            avatar,
        } => {
            if let Ok(db) = state.active_db().await {
                db.upsert_peer(
                    user_id,
                    &username,
                    display_name.as_deref(),
                    avatar.as_deref(),
                )
                .await;
            }
            finish_profile_lookup(state, session_id, &username, Some(user_id)).await;
            let _ = state.app.emit(
                "profile",
                json!({
                    "user_id": user_id,
                    "username": username,
                    "display_name": display_name,
                    "avatar": avatar,
                }),
            );
        }
    }
}

async fn should_alert(state: &Arc<AppState>) -> bool {
    !matches!(*state.my_status.read().await, UserStatus::Busy)
}

pub fn is_window_focused(app: &tauri::AppHandle) -> bool {
    let Some(window) = app.get_webview_window("main") else {
        return false;
    };
    if window.is_minimized().unwrap_or(false) {
        return false;
    }
    window.is_focused().unwrap_or(false)
}

fn request_attention(state: &Arc<AppState>) {
    #[cfg(not(target_os = "android"))]
    {
        let app = state.app.clone();
        tokio::spawn(async move {
            for _ in 0..30 {
                if app.get_webview_window("main").is_none() {
                    return;
                }
                if is_window_focused(&app) {
                    if let Some(w) = app.get_webview_window("main") {
                        let _ = w.request_user_attention(None);
                    }
                    return;
                }
                if let Some(w) = app.get_webview_window("main") {
                    let _ = w.request_user_attention(Some(UserAttentionType::Critical));
                }
                tokio::time::sleep(Duration::from_millis(2000)).await;
            }
            if let Some(w) = app.get_webview_window("main") {
                let _ = w.request_user_attention(None);
            }
        });
    }
}

async fn peer_display_label(state: &Arc<AppState>, peer_id: i64) -> String {
    if let Ok(db) = state.active_db().await {
        if let Some(p) = db.get_peer(peer_id).await {
            if let Some(name) = p.display_name.filter(|s| !s.trim().is_empty()) {
                return name;
            }
            if !p.username.is_empty() {
                return p.username;
            }
        }
    }
    format!("user #{peer_id}")
}

#[allow(clippy::too_many_arguments)]
async fn handle_incoming(
    state: &Arc<AppState>,
    id: String,
    from: i64,
    ts: i64,
    edit_ts: i64,
    kind: String,
    payload: String,
    queue_id: Option<i64>,
) -> bool {
    let (stored, is_plaintext) = state.decode_from_wire(from, &payload).await;
    let mut message = LocalMsg {
        id,
        ts,
        edit_ts,
        kind,
        payload: stored,
        direction: "in".into(),
        plaintext: is_plaintext,
        read: false,
        direct_pending: false,
        delivery_route: (edit_ts == ts).then_some(DeliveryRoute::Server),
    };
    if let Ok(db) = state.active_db().await {
        match db.store_relay_message(from, &message).await {
            Ok(Some(saved)) => message = saved,
            // A duplicate is already durable in this client's history.
            Ok(None) => return true,
            Err(_) if queue_id.is_some() => return false,
            Err(_) => {}
        }
    } else if queue_id.is_some() {
        return false;
    }
    if message.kind == "file" && message.payload.is_empty() {
        crate::file_transfer::remove_local_file(state, from, &message.id, false).await;
    }
    publish_incoming(state, from, &message).await;
    true
}

pub(crate) async fn publish_incoming(state: &Arc<AppState>, from: i64, message: &LocalMsg) {
    let window_focused = is_window_focused(&state.app);
    let _ = state.app.emit(
        "message",
        json!({
            "id": message.id,
            "peer": from,
            "from": from,
            "direction": message.direction,
            "ts": message.ts,
            "edit_ts": message.edit_ts,
            "kind": message.kind,
            "payload": message.payload,
            "plaintext": message.plaintext,
            "delivery_route": message.delivery_route,
            "read": message.read,
            "window_focused": window_focused,
            "windowFocused": window_focused,
        }),
    );

    if window_focused {
        return;
    }
    if !should_alert(state).await {
        return;
    }
    play_notification_chirp();
    let display = peer_display_label(state, from).await;
    let preview = preview_for(&message.kind, &message.payload);
    let title = format!("New message from {display}");
    let _ = state.app.emit(
        "in-app-notification",
        json!({ "title": title, "body": preview, "peer": from }),
    );
    let _ = state
        .app
        .notification()
        .builder()
        .title(title)
        .body(preview)
        .show();
    request_attention(state);
}

fn preview_for(kind: &str, text: &str) -> String {
    match kind {
        "image" => "📷 Photo".to_string(),
        "audio" => "🎤 Audio".to_string(),
        "file" => {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(text) {
                if let Some(n) = v.get("name").and_then(|n| n.as_str()) {
                    return format!("📎 {n}");
                }
            }
            "📎 File".to_string()
        }
        _ => {
            if text.is_empty() {
                "(empty)".to_string()
            } else if text.chars().count() > 80 {
                let mut s: String = text.chars().take(77).collect();
                s.push_str("...");
                s
            } else {
                text.to_string()
            }
        }
    }
}

async fn handle_note_incoming(
    state: &Arc<AppState>,
    id: String,
    ts: i64,
    edit_ts: i64,
    kind: String,
    payload: String,
) {
    let (stored, is_plaintext) = state.decode_from_wire(NOTES_PEER, &payload).await;
    if let Ok(db) = state.active_db().await {
        db.upsert_message(
            NOTES_PEER,
            &id,
            "out",
            ts,
            edit_ts,
            &kind,
            &stored,
            is_plaintext,
            true,
        )
        .await;
    }
    let _ = state.app.emit(
        "note-message",
        json!({ "id": id, "ts": ts, "edit_ts": edit_ts, "kind": kind, "payload": stored }),
    );
}

async fn handle_pull_request(
    state: &Arc<AppState>,
    from: i64,
    since: i64,
    limit: Option<u32>,
    before: Option<i64>,
) {
    let Ok(db) = state.active_db().await else {
        return;
    };
    // Filter IN SQL (indexed by edit_ts) with the limit applied there too.
    // The old code loaded the ENTIRE chat — every base64 media payload —
    // into memory on every pull, even when nothing had changed. An
    // up-to-date chat now answers with an empty list in ~milliseconds.
    let msgs = db.get_messages_since(from, since, before, limit).await;
    let Some(me) = state.me.read().await.clone() else {
        return;
    };

    let mut wire: Vec<StoredMsg> = Vec::with_capacity(msgs.len());
    {
        let enc = state.encryption.read().await;
        let cipher = enc.cipher(from);
        for m in msgs {
            let payload = if !m.plaintext {
                m.payload
            } else if let Some(c) = cipher {
                c.encrypt(&m.payload).unwrap_or(m.payload)
            } else {
                m.payload
            };
            let (from_user, to_user) = if m.direction == "out" {
                (me.id, from)
            } else {
                (from, me.id)
            };
            let kind = match m.kind.as_str() {
                "image" => crate::protocol::MessageKind::Image,
                "audio" => crate::protocol::MessageKind::Audio,
                "file" => crate::protocol::MessageKind::File,
                _ => crate::protocol::MessageKind::Text,
            };
            wire.push(StoredMsg {
                id: m.id,
                from: from_user,
                to: to_user,
                ts: m.ts,
                edit_ts: m.edit_ts,
                kind,
                payload,
            });
        }
    }

    let tx = { state.ws.lock().await.as_ref().map(|s| s.tx.clone()) };
    let Some(tx) = tx else { return };

    // Ship the reply in bounded parts; the final part carries done = true.
    if wire.is_empty() {
        let _ = tx.send(ClientMsg::HistoryResponse {
            to: from,
            messages: Vec::new(),
            done: true,
        });
        return;
    }
    let mut batch: Vec<StoredMsg> = Vec::new();
    let mut batch_bytes: usize = 0;
    for m in wire {
        let size = m.payload.len() + m.id.len() + 64;
        if !batch.is_empty() && batch_bytes + size > HISTORY_BATCH_BYTES {
            let _ = tx.send(ClientMsg::HistoryResponse {
                to: from,
                messages: std::mem::take(&mut batch),
                done: false,
            });
            batch_bytes = 0;
        }
        batch_bytes += size;
        batch.push(m);
    }
    let _ = tx.send(ClientMsg::HistoryResponse {
        to: from,
        messages: batch,
        done: true,
    });
}

async fn handle_history_response(
    state: &Arc<AppState>,
    from: i64,
    messages: Vec<StoredMsg>,
    done: bool,
) {
    let Some(me) = state.me.read().await.clone() else {
        return;
    };
    if let Ok(db) = state.active_db().await {
        // One cipher-lock for the whole part, one SQLite transaction for
        // all rows (was: 50 lock round-trips + 50 separate commits).
        let enc = state.encryption.read().await;
        let cipher = enc.cipher(from);
        let mut rows: Vec<MsgRow> = Vec::with_capacity(messages.len());
        for m in messages {
            // A history only ever contains messages between the two of us.
            if !((m.from == me.id && m.to == from) || (m.from == from && m.to == me.id)) {
                continue;
            }
            let direction = if m.from == me.id { "out" } else { "in" };
            let (stored, is_plaintext) = match cipher {
                Some(c) => match c.decrypt(&m.payload) {
                    Some(pt) => (pt, true),
                    None => (m.payload, false),
                },
                None => (m.payload, false),
            };
            rows.push(MsgRow {
                peer_id: from,
                id: m.id,
                direction: direction.to_string(),
                ts: m.ts,
                edit_ts: m.edit_ts,
                kind: m.kind.as_str().to_string(),
                payload: stored,
                plaintext: is_plaintext,
                read: direction == "out",
            });
        }
        drop(enc);
        db.upsert_many(&rows).await;
    }

    // Notify the UI once per pull (final part), same as before multi-part.
    if done {
        let _ = state
            .app
            .emit("history-received", json!({ "from": from, "peer": from }));
    }
}
