use std::sync::{Arc, Weak};
use std::time::Duration;

use serde::Serialize;
use serde_json::json;
use tauri::{Emitter, Manager, State};
use tauri_plugin_dialog::DialogExt;
use tokio::sync::{mpsc, oneshot, watch};

use crate::crypto::{decode_psk, validate_secret, EncryptionConfig, EncryptionMethod};
use crate::db::{Database, DeliveryRoute, LocalMsg};
use crate::p2p::{
    check_connection, p2p_debug, send_direct_text, AttachmentKind, DirectAttachment, DirectMessage,
    DirectRoute, FileAttempt, LanProbe, PeerSignal, ProbeNetwork, SecureLanProbe, TextFrame,
};
use crate::protocol::{ClientMsg, MessageKind, P2pSignal, UserStatus};
use crate::state::{read_theme, theme_path, user_db_path, ActiveFileSend, AppState};
use crate::util::{decode_data_url, decode_payload_bytes, now_ms, random_id};
use crate::ws;

pub const NOTES_PEER: i64 = 0;

/// Overlap subtracted from the incremental sync cursor. Absorbs small
/// clock skew between the two machines; re-sent messages dedupe by id.
const SYNC_OVERLAP_MS: i64 = 10_000;
const FILE_ROUTE_WAIT: Duration = Duration::from_secs(20);
const MAX_FILE_SESSIONS: usize = 4;

// ---------- auth ----------

#[tauri::command]
pub async fn register(base_url: String, username: String, password: String) -> Result<(), String> {
    let url = format!("{}/register", base_url.trim().trim_end_matches('/'));
    let client = crate::tls::registration_client(crate::tls::client_config())
        .map_err(|e| format!("network setup error: {e}"))?;
    let resp = client
        .post(&url)
        .json(&json!({ "username": username, "password": password }))
        .send()
        .await
        .map_err(|e| format!("network error: {e}"))?;
    if resp.status().is_success() {
        Ok(())
    } else {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        Err(format!("register failed ({status}): {text}"))
    }
}

#[tauri::command]
pub async fn connect(
    base_url: String,
    username: String,
    password: String,
    status: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let st = state.inner().clone();
    let s = UserStatus::parse(&status);
    ws::connect(st, base_url, username, password, s).await
}

#[tauri::command]
pub async fn disconnect(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let st = state.inner().clone();
    ws::disconnect(&st).await
}

#[tauri::command]
pub async fn request_reconnect(
    session_id: u64,
    connection_id: u64,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let _lifecycle = state.login_lifecycle.lock().await;
    if session_id != 0 && *state.login_id.borrow() == session_id {
        let ws = state.ws.lock().await;
        if ws.as_ref().is_none_or(|socket| socket.id == connection_id) {
            state.reconnect_request.send_replace(());
        }
    }
    Ok(())
}

#[tauri::command]
pub async fn direct_chat_peers(
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<(i64, DirectRoute)>, String> {
    Ok(state.direct_sessions.ready_peers().await)
}

/// Returns true iff the main window is visible AND focused.
#[tauri::command]
pub fn is_window_focused(app: tauri::AppHandle) -> bool {
    crate::ws::is_window_focused(&app)
}

// ---------- username resolution ----------

#[tauri::command]
pub async fn resolve_user(
    username: String,
    state: State<'_, Arc<AppState>>,
) -> Result<i64, String> {
    let mut login = state.login_id.subscribe();
    let login_id = *login.borrow_and_update();
    let lookup = async {
        let db = state.active_db().await?;
        if let Some(id) = db.peer_id_by_username(&username).await {
            return Ok(id);
        }
        let mut connection = state.connection_id.subscribe();
        let mut previous = None;
        let mut attempts = 0;
        while attempts < 2 {
            let ready = *connection
                .wait_for(|id| id.is_some() && *id != previous)
                .await
                .map_err(|_| "Server disconnected")?;
            let reply = {
                let mut ws = state.ws.lock().await;
                if *state.login_id.borrow() != login_id {
                    return Err("Search cancelled".into());
                }
                let Some(session) = ws.as_mut().filter(|session| Some(session.id) == ready) else {
                    continue;
                };
                let (tx, rx) = oneshot::channel();
                let waiters = session.profile_lookups.entry(username.clone()).or_default();
                waiters.retain(|waiter| !waiter.is_closed());
                if waiters.is_empty() {
                    let _ = session.tx.send(ClientMsg::GetProfile {
                        username: username.clone(),
                    });
                }
                waiters.push(tx);
                rx
            };

            attempts += 1;
            match tokio::time::timeout(Duration::from_secs(6), reply).await {
                Ok(Ok(Some(id))) => return Ok(id),
                Ok(Ok(None)) => return Err(format!("user '{username}' does not exist")),
                Ok(Err(_)) => {} // The connection dropped. Wait for its replacement.
                Err(_) => {
                    let mut ws = state.ws.lock().await;
                    if let Some(session) = ws.as_mut().filter(|session| Some(session.id) == ready) {
                        if let Some(waiters) = session.profile_lookups.get_mut(&username) {
                            waiters.retain(|waiter| !waiter.is_closed());
                            if waiters.is_empty() {
                                session.profile_lookups.remove(&username);
                            }
                        }
                        state.reconnect_request.send_replace(());
                    }
                }
            }
            previous = ready;
        }
        Err("The server did not answer the search. Try again after reconnecting.".into())
    };
    tokio::select! {
        biased;
        _ = login.changed() => Err("Search cancelled".into()),
        result = tokio::time::timeout(Duration::from_secs(25), lookup) => {
            result.map_err(|_| "Server unavailable. Try again after reconnecting.")?
        }
    }
}

// ---------- messaging ----------

#[tauri::command]
pub async fn send_p2p_signal(
    to: i64,
    signal: P2pSignal,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let ws = state.ws.lock().await;
    let session = ws.as_ref().ok_or_else(|| "not connected".to_string())?;
    if !session.p2p_ready {
        return Err("P2P is not available on this connection".into());
    }
    session
        .tx
        .send(ClientMsg::P2pSignal { to, signal })
        .map_err(|_| "connection closed".to_string())
}

#[tauri::command]
pub async fn check_lan_connection(
    peer: i64,
    secure: Option<bool>,
    internet: Option<bool>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    run_transport_probe(
        state.inner(),
        peer,
        secure.unwrap_or(false),
        if internet.unwrap_or(false) {
            DirectRoute::Internet
        } else {
            DirectRoute::Lan
        },
        false,
        None,
    )
    .await
}

async fn run_transport_probe(
    state: &Arc<AppState>,
    peer: i64,
    secure: bool,
    route: DirectRoute,
    automatic: bool,
    offer: Option<PeerSignal>,
) -> Result<(), String> {
    let local_id = state
        .me
        .read()
        .await
        .as_ref()
        .map(|user| user.id)
        .unwrap_or_default();
    if peer <= 0 || local_id <= 0 || local_id == peer {
        return Err("Select a chat with another user".into());
    }
    let encryption = state.encryption.read().await;
    let protection = if route != DirectRoute::Lan || secure {
        let config = encryption.get_config(peer);
        let key = config
            .secret
            .as_deref()
            .filter(|_| config.method == EncryptionMethod::PreSharedKey)
            .and_then(decode_psk)
            .ok_or("Set the same pre-shared key in this chat on both devices")?;
        Some(SecureLanProbe::new(&key, local_id, peer))
    } else {
        None
    };

    let (network, outbound, registration, incoming) = {
        let mut ws = state.ws.lock().await;
        let session = ws.as_mut().ok_or_else(|| "Not connected".to_string())?;
        if automatic && !state.lan_discovery.lock().await.is_current_task() {
            return Err("P2P check was cancelled".into());
        }
        if !session.p2p_ready {
            return Err("P2P is not available on this connection".into());
        }
        let network = match route {
            DirectRoute::Lan => {
                ProbeNetwork::Lan(session.local_ipv4.filter(|ip| ip.is_private()).ok_or(
                    "No private IPv4 address on this connection. Use the server's LAN address.",
                )?)
            }
            DirectRoute::Internet => ProbeNetwork::Internet {
                local_ip: session
                    .local_ipv4
                    .ok_or("Connect over IPv4 to check Internet P2P")?,
                stun: session
                    .stun_server
                    .ok_or("The server has not configured STUN")?,
            },
            DirectRoute::Turn => {
                let turn = session
                    .turn
                    .as_ref()
                    .ok_or("TURN is unavailable for this connection")?;
                ProbeNetwork::Turn {
                    endpoint: turn.endpoint,
                    credentials: Arc::clone(&turn.credentials),
                }
            }
        };
        if session
            .p2p_probes
            .get(&route)
            .is_some_and(|probe| !probe.signals.is_closed())
        {
            return Err("A check on this route is already running".into());
        }
        let (signals, incoming) = mpsc::channel(8);
        let registration = signals.downgrade();
        if let Some(offer) = offer {
            let _ = signals.try_send(offer);
        }
        session.p2p_probes.insert(route, LanProbe { peer, signals });
        (network, session.tx.clone(), registration, incoming)
    };

    drop(encryption);
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        check_connection(network, peer, protection, outbound, incoming),
    )
    .await
    .unwrap_or_else(|_| Err("P2P route check timed out".into()));
    let mut ws = state.ws.lock().await;
    // A close or a newer check can invalidate this attempt before handoff.
    let Some(session) = ws.as_mut().filter(|session| {
        session.p2p_probes.get(&route).is_some_and(|probe| {
            registration
                .upgrade()
                .is_some_and(|sender| sender.same_channel(&probe.signals))
        })
    }) else {
        return Err("P2P check was cancelled".into());
    };
    session.p2p_probes.remove(&route);
    if let Some(transport) = result? {
        // Serialize the automatic handoff with chat changes and peer blocking.
        let discovery = if automatic {
            let discovery = state.lan_discovery.lock().await;
            if !discovery.is_current_task() {
                return Err("P2P check was cancelled".into());
            }
            Some(discovery)
        } else {
            None
        };
        let db = state.active_db().await?;
        let login_id = *state.login_id.borrow();
        let handler = direct_frame_handler(state, db, login_id, peer, transport.route());
        if automatic {
            state
                .direct_sessions
                .start_if_absent(peer, transport, handler)
                .await;
        } else {
            state.direct_sessions.start(peer, transport, handler).await;
        }
        drop(discovery);
    }
    Ok(())
}

#[tauri::command]
pub async fn set_auto_lan_peer(
    session_id: u64,
    revision: u64,
    peer: Option<i64>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let _lifecycle = state.login_lifecycle.lock().await;
    if session_id == 0 || *state.login_id.borrow() != session_id {
        return Ok(());
    }

    // Encryption updates cancel discovery while holding the same locks in this order.
    let encryption = state.encryption.read().await;
    let mut discovery = state.lan_discovery.lock().await;
    if discovery.session_id == session_id && revision <= discovery.revision {
        return Ok(());
    }
    discovery.session_id = session_id;
    discovery.revision = revision;
    discovery.cancel(|_| true);

    let local_id = state
        .me
        .read()
        .await
        .as_ref()
        .map(|user| user.id)
        .unwrap_or_default();
    let Some(peer) = peer.filter(|peer| *peer > 0 && *peer != local_id && local_id > 0) else {
        return Ok(());
    };
    if discovery.blocked.contains(&peer) {
        return Ok(());
    }
    let config = encryption.get_config(peer);
    let Some(key) = config
        .secret
        .as_deref()
        .filter(|_| config.method == EncryptionMethod::PreSharedKey)
        .and_then(decode_psk)
    else {
        return Ok(());
    };

    let db = state.active_db().await?;
    let weak = Arc::downgrade(state.inner());
    let (internet_offers, internet_incoming) = mpsc::channel(4);
    let (turn_offers, turn_incoming) = mpsc::channel(4);
    let task = tokio::spawn(async move {
        tokio::join!(
            run_lan_discovery(&weak, &db, &key, session_id, local_id, peer),
            run_wan_discovery(
                &weak,
                local_id,
                peer,
                DirectRoute::Internet,
                internet_incoming
            ),
            run_wan_discovery(&weak, local_id, peer, DirectRoute::Turn, turn_incoming),
        );
    });
    discovery.task = Some((peer, task));
    discovery
        .wan_offers
        .insert(DirectRoute::Internet, internet_offers);
    discovery.wan_offers.insert(DirectRoute::Turn, turn_offers);
    Ok(())
}

async fn run_lan_discovery(
    weak: &Weak<AppState>,
    db: &Arc<Database>,
    key: &[u8; 32],
    session_id: u64,
    local_id: i64,
    peer: i64,
) {
    let mut delay = Duration::from_secs(1);
    loop {
        let Some(state) = weak.upgrade() else { return };
        let connected = state
            .direct_sessions
            .has_session(peer, DirectRoute::Lan)
            .await;
        let max_delay = if state.direct_sessions.has_ready_session(peer).await {
            Duration::from_secs(4)
        } else {
            Duration::from_secs(16)
        };
        drop(state);
        if connected {
            delay = Duration::from_secs(1);
            tokio::time::sleep(Duration::from_secs(3)).await;
            continue;
        }

        if let Some(transport) = crate::p2p::discovery::discover(key, local_id, peer).await {
            let Some(state) = weak.upgrade() else { return };
            let current = state.lan_discovery.lock().await;
            if !current.is_current_task() {
                return;
            }
            let handler =
                direct_frame_handler(&state, db.clone(), session_id, peer, transport.route());
            state
                .direct_sessions
                .start_if_absent(peer, transport, handler)
                .await;
            continue;
        }
        tokio::time::sleep(delay.min(max_delay)).await;
        delay = (delay * 2).min(max_delay);
    }
}

async fn run_wan_discovery(
    weak: &Weak<AppState>,
    local_id: i64,
    peer: i64,
    route: DirectRoute,
    mut incoming: mpsc::Receiver<PeerSignal>,
) {
    // Give LAN first chance, then a direct Internet probe. A single
    // initiator per route bounds retries while the other side listens.
    let quick_retry = Duration::from_secs(3);
    let mut delay = if route == DirectRoute::Turn {
        let Some(state) = weak.upgrade() else { return };
        let ws = state.ws.lock().await;
        let Some(session) = ws.as_ref().filter(|session| session.turn.is_some()) else {
            return;
        };
        if session.stun_server.is_some() {
            Duration::from_secs(24)
        } else {
            quick_retry
        }
    } else {
        quick_retry
    };
    loop {
        let offer = tokio::select! {
            offer = incoming.recv() => {
                let Some(offer) = offer else { return };
                Some(offer)
            }
            _ = tokio::time::sleep(delay), if local_id < peer => None,
        };
        let Some(state) = weak.upgrade() else { return };
        if !state.direct_sessions.can_probe(peer, route).await {
            delay = quick_retry;
            continue;
        }

        let _ = run_transport_probe(&state, peer, true, route, true, offer).await;
        delay = (delay * 2).min(Duration::from_secs(30));
        // Offers collected during a probe refer to sockets from before that probe.
        for _ in 0..incoming.len() {
            let _ = incoming.try_recv();
        }
    }
}

impl From<DirectRoute> for DeliveryRoute {
    fn from(route: DirectRoute) -> Self {
        match route {
            DirectRoute::Lan => Self::Lan,
            DirectRoute::Internet => Self::Internet,
            DirectRoute::Turn => Self::Turn,
        }
    }
}

fn direct_frame_handler(
    state: &Arc<AppState>,
    db: Arc<Database>,
    login_id: u64,
    peer: i64,
    route: DirectRoute,
) -> impl Fn(TextFrame) -> futures_util::future::BoxFuture<'static, bool> + Send + use<> {
    let app_state = Arc::downgrade(state);
    let delivery_route = DeliveryRoute::from(route);
    move |frame| {
        let db = db.clone();
        let app_state = app_state.clone();
        Box::pin(async move {
            let Some(state) = app_state.upgrade() else {
                return false;
            };
            if *state.login_id.borrow() != login_id {
                return false;
            }
            let mut local = match frame {
                TextFrame::Message(message) => {
                    LocalMsg::new_text(message.id, message.ts, "in", message.text)
                }
                TextFrame::FileReceived(file) => {
                    let payload = file.payload();
                    let kind = file.offer.kind.as_str();
                    let mut local = LocalMsg::new_text(file.offer.id, file.offer.ts, "in", payload);
                    local.kind = kind.into();
                    local
                }
                TextFrame::Stream(packet) => {
                    crate::file_transfer::receive(
                        &state,
                        login_id,
                        peer,
                        crate::file_transfer::StreamRoute::Direct(route),
                        packet,
                    )
                    .await;
                    return true;
                }
                TextFrame::Receipt { id } => {
                    return match db.confirm_direct_delivery(peer, &id, delivery_route).await {
                        Ok(true) => {
                            let _ = state.app.emit(
                                "direct-delivery-confirmed",
                                json!({
                                    "session_id": login_id,
                                    "peer": peer,
                                    "id": id,
                                    "delivery_route": delivery_route,
                                }),
                            );
                            true
                        }
                        Ok(false) => true,
                        Err(_) => {
                            p2p_debug!("[p2p direct] peer={peer} receipt=storage_error");
                            false
                        }
                    };
                }
                TextFrame::Test { text } if cfg!(debug_assertions) => {
                    let _ = state
                        .app
                        .emit("direct-test-text", json!({ "peer": peer, "text": text }));
                    return true;
                }
                _ => return false,
            };
            local.delivery_route = Some(delivery_route);
            match db.store_direct_message(peer, &local).await {
                Ok(inserted) => {
                    if inserted {
                        ws::publish_incoming(&state, peer, &local).await;
                    }
                    true
                }
                Err(_) => {
                    p2p_debug!("[p2p direct] peer={peer} message=storage_error");
                    false
                }
            }
        })
    }
}

#[tauri::command]
pub async fn send_direct_test_text(
    peer: i64,
    text: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    if !cfg!(debug_assertions) {
        return Err("Direct test text is available in development builds".into());
    }
    state.direct_sessions.send_test_text(peer, text).await
}

fn kind_from_str(s: &str) -> MessageKind {
    match s {
        "image" => MessageKind::Image,
        "audio" => MessageKind::Audio,
        "file" => MessageKind::File,
        _ => MessageKind::Text,
    }
}

#[tauri::command]
pub async fn send_message(
    to: i64,
    text: String,
    state: State<'_, Arc<AppState>>,
) -> Result<TextSendResult, String> {
    if to > 0 && DirectMessage::supports(&text) {
        let lifecycle = state.login_lifecycle.lock().await;
        if state.direct_sessions.has_ready_session(to).await {
            let login_id = *state.login_id.borrow();
            let db = state.active_db().await?;
            let mut message = LocalMsg::new_text(random_id(), now_ms(), "out", text);
            message.direct_pending = true;
            if !db.store_direct_message(to, &message).await? {
                return Err("Message ID conflicts with existing history".into());
            }
            drop(lifecycle);
            return send_saved_text(&state, &db, login_id, to, message, false).await;
        }
    }
    let message = send_media(to, "text".into(), text, state).await?;
    Ok(TextSendResult {
        message,
        direct_delivery: (to > 0).then_some(DirectDelivery::Relayed),
    })
}

#[tauri::command]
pub async fn retry_text_message(
    peer: i64,
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<TextSendResult, String> {
    let lifecycle = state.login_lifecycle.lock().await;
    let login_id = *state.login_id.borrow();
    let db = state.active_db().await?;
    let message = db
        .get_message(peer, &id)
        .await
        .filter(|message| {
            peer > 0
                && message.direction == "out"
                && message.direct_pending
                && message.ts == message.edit_ts
        })
        .ok_or("This message has no pending direct delivery")?;
    drop(lifecycle);
    if let Some(info) = crate::file_transfer::stored_file(&message) {
        let message =
            crate::file_transfer::retry(&state, &db, login_id, peer, message, info).await?;
        return Ok(TextSendResult {
            message,
            direct_delivery: None,
        });
    }
    if let Some(kind) = AttachmentKind::from_kind(&message.kind) {
        let file = DirectAttachment::from_payload(id, message.ts, kind, &message.payload)
            .ok_or("Unsupported attachment")?;
        return send_saved_attachment(&state, &db, login_id, peer, message, file, true).await;
    }
    if message.kind != "text" || !DirectMessage::supports(&message.payload) {
        return Err("Unsupported message".into());
    }
    send_saved_text(&state, &db, login_id, peer, message, true).await
}

async fn send_saved_text(
    state: &AppState,
    db: &Database,
    login_id: u64,
    peer: i64,
    message: LocalMsg,
    retry: bool,
) -> Result<TextSendResult, String> {
    let wire = DirectMessage {
        id: message.id.clone(),
        ts: message.ts,
        text: message.payload.clone(),
    };
    let attempted = send_direct_text(wire, || async {
        // A new connection can replace the sender between attempts. Select
        // it under the same lock that clears old routes when accounts change.
        let _lifecycle = state.login_lifecycle.lock().await;
        let blocked = state.lan_discovery.lock().await.blocked.contains(&peer);
        if *state.login_id.borrow() != login_id
            || blocked
            || !db
                .get_message(peer, &message.id)
                .await
                .is_some_and(|latest| is_pending_version(&latest, &message))
        {
            return Vec::new();
        }
        state.direct_sessions.message_senders(peer).await
    })
    .await;

    finish_saved_send(state, db, login_id, peer, message, attempted, retry).await
}

async fn finish_saved_send(
    state: &AppState,
    db: &Database,
    login_id: u64,
    peer: i64,
    message: LocalMsg,
    attempted: bool,
    retry: bool,
) -> Result<TextSendResult, String> {
    let _lifecycle = state.login_lifecycle.lock().await;
    let latest = db
        .get_message(peer, &message.id)
        .await
        .ok_or("This message is no longer in history")?;
    let confirmed = latest
        .delivery_route
        .is_some_and(DeliveryRoute::has_peer_receipt);
    if confirmed || !is_pending_version(&latest, &message) {
        return Ok(TextSendResult {
            message: latest,
            direct_delivery: confirmed.then_some(DirectDelivery::Confirmed),
        });
    }

    // Preserve the message ID and timestamp across routes. A late copy or
    // receipt can race this fallback, so the receiver deduplicates by ID.
    let relayed = if *state.login_id.borrow() != login_id {
        Err("Login changed while sending the message".into())
    } else if state.lan_discovery.lock().await.blocked.contains(&peer) {
        Err("This contact is blocked".into())
    } else {
        relay_saved_message(state, peer, &message).await
    };
    let direct_delivery = match relayed {
        Ok(()) => {
            let _ = db
                .mark_server_queued(peer, &message.id, !attempted && !retry)
                .await;
            DirectDelivery::Relayed
        }
        Err(_) if attempted => DirectDelivery::Unconfirmed,
        Err(error) => {
            if !retry {
                db.discard_unsent_message(peer, &message).await;
            }
            return Err(error);
        }
    };

    let message = db
        .get_message(peer, &message.id)
        .await
        .ok_or("This message is no longer in history")?;
    let direct_delivery = if message
        .delivery_route
        .is_some_and(DeliveryRoute::has_peer_receipt)
    {
        DirectDelivery::Confirmed
    } else {
        direct_delivery
    };
    Ok(TextSendResult {
        message,
        direct_delivery: Some(direct_delivery),
    })
}

fn is_pending_version(latest: &LocalMsg, original: &LocalMsg) -> bool {
    latest.direct_pending
        && latest.direction == "out"
        && latest.kind == original.kind
        && latest.ts == original.ts
        && latest.edit_ts == original.edit_ts
        && latest.payload == original.payload
}

async fn relay_saved_message(
    state: &AppState,
    peer: i64,
    message: &LocalMsg,
) -> Result<(), String> {
    let tx = server_sender(state).await?;
    let payload = state
        .encryption
        .read()
        .await
        .cipher(peer)
        .and_then(|cipher| cipher.encrypt(&message.payload))
        .ok_or("Set a valid encryption key before relaying this message")?;
    tx.send(ClientMsg::Send {
        to: peer,
        id: message.id.clone(),
        ts: message.ts,
        kind: kind_from_str(&message.kind),
        payload,
        encrypted: true,
    })
    .map_err(|_| "connection closed".into())
}

#[derive(Serialize)]
pub struct TextSendResult {
    #[serde(flatten)]
    message: LocalMsg,
    #[serde(skip_serializing_if = "Option::is_none")]
    direct_delivery: Option<DirectDelivery>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum DirectDelivery {
    Confirmed,
    Unconfirmed,
    Relayed,
}

async fn send_saved_attachment(
    state: &AppState,
    db: &Database,
    login_id: u64,
    peer: i64,
    mut message: LocalMsg,
    file: DirectAttachment,
    retry: bool,
) -> Result<TextSendResult, String> {
    let (cancel, mut cancelled) = watch::channel(false);
    {
        let _lifecycle = state.login_lifecycle.lock().await;
        if *state.login_id.borrow() != login_id {
            return Err("Login changed while sending the file".into());
        }
        let mut active = state.outgoing_file.lock().await;
        if active.is_some() {
            return Err("Another file transfer is in progress".into());
        }
        if !retry {
            message.direct_pending = true;
            if !db.store_direct_message(peer, &message).await? {
                return Err("Message ID conflicts with existing history".into());
            }
        }
        *active = Some(ActiveFileSend {
            id: message.id.clone(),
            peer,
            cancel,
        });
    }

    let mut attempted = false;
    let mut complete_queued = false;
    let mut tried = Vec::new();
    let mut recovery_deadline = None;
    let mut server_route = state.connection_id.subscribe();
    let emit_progress = |route: Option<DirectRoute>, attempt, sent| {
        let _ = state.app.emit(
            "file-transfer-progress",
            json!({
                "session_id": login_id,
                "id": message.id,
                "name": file.offer.name,
                "sent": sent,
                "total": file.offer.size,
                "route": route.map(DeliveryRoute::from),
                "attempt": attempt,
            }),
        );
    };
    while !*cancelled.borrow() && tried.len() < MAX_FILE_SESSIONS {
        let sender = {
            let _lifecycle = state.login_lifecycle.lock().await;
            if *state.login_id.borrow() != login_id
                || state.lan_discovery.lock().await.blocked.contains(&peer)
            {
                break;
            }
            let sender = state.direct_sessions.next_file_sender(peer, &tried).await;
            if sender.is_some()
                && !db
                    .get_message(peer, &message.id)
                    .await
                    .is_some_and(|latest| is_pending_version(&latest, &message))
            {
                break;
            }
            sender
        };
        let Some((route, sender)) = sender else {
            if server_sender(state).await.is_ok() {
                break;
            }
            let deadline = *recovery_deadline.get_or_insert_with(|| {
                emit_progress(None, tried.len(), 0);
                tokio::time::Instant::now() + FILE_ROUTE_WAIT
            });
            tokio::select! {
                biased;
                _ = cancelled.changed() => break,
                _ = tokio::time::sleep_until(deadline) => break,
                _ = state.direct_sessions.wait_for_file_sender(peer, &tried) => {}
                _ = server_route.changed() => {}
            }
            continue;
        };
        recovery_deadline = None;
        tried.push(sender.clone());
        // An empty attachment can be committed as soon as the offer arrives.
        complete_queued |= file.offer.size == 0;
        emit_progress(Some(route), tried.len(), 0);
        let mut percent = 0;
        let result = tokio::select! {
            biased;
            _ = cancelled.changed() => {
                sender.abort_file(&message.id).await;
                break;
            }
            result = sender.send_attachment(&file, |sent| {
                complete_queued |= sent == file.offer.size;
                let progress = 100 * sent / file.offer.size.max(1);
                if progress > percent {
                    percent = progress;
                    emit_progress(Some(route), tried.len(), sent);
                }
            }) => result,
        };
        attempted |= result != FileAttempt::NotStarted;
        if result == FileAttempt::Confirmed {
            break;
        }
    }

    let was_cancelled = {
        let mut active = state.outgoing_file.lock().await;
        let was_cancelled = *cancelled.borrow();
        *active = None;
        was_cancelled
    };
    let _ = state.app.emit(
        "file-transfer-ended",
        json!({ "session_id": login_id, "id": message.id }),
    );
    if was_cancelled {
        let latest = db.get_message(peer, &message.id).await;
        if let Some(latest) = latest {
            if latest
                .delivery_route
                .is_some_and(DeliveryRoute::has_peer_receipt)
            {
                return Ok(TextSendResult {
                    message: latest,
                    direct_delivery: Some(DirectDelivery::Confirmed),
                });
            }
            if complete_queued {
                return Ok(TextSendResult {
                    message: latest,
                    direct_delivery: Some(DirectDelivery::Unconfirmed),
                });
            }
            if !retry {
                db.discard_unsent_message(peer, &message).await;
            }
        }
        return Err("File transfer cancelled".into());
    }
    finish_saved_send(state, db, login_id, peer, message, attempted, retry).await
}

#[tauri::command]
pub async fn cancel_file_transfer(
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    crate::file_transfer::cancel_upload(&state, &id).await;
    if let Some(active) = state.outgoing_file.lock().await.as_ref() {
        if active.id == id {
            active.cancel.send_replace(true);
        }
    }
    Ok(())
}

#[tauri::command]
pub async fn send_media(
    to: i64,
    kind: String,
    payload: String,
    state: State<'_, Arc<AppState>>,
) -> Result<LocalMsg, String> {
    if payload.is_empty() {
        return Err("empty message".into());
    }
    let k = kind_from_str(&kind);
    if to == NOTES_PEER {
        let db = state.active_db().await?;
        let id = random_id();
        let ts = now_ms();
        db.upsert_message(
            NOTES_PEER,
            &id,
            "out",
            ts,
            ts,
            k.as_str(),
            &payload,
            true,
            true,
        )
        .await;
        let wire = state.encrypt_for_wire(NOTES_PEER, &payload).await?;
        let tx = { state.ws.lock().await.as_ref().map(|s| s.tx.clone()) };
        if let Some(tx) = tx {
            let _ = tx.send(ClientMsg::SendToSelf {
                id: id.clone(),
                ts,
                edit_ts: ts,
                kind: k,
                payload: wire,
            });
        }
        return Ok(LocalMsg {
            id,
            direction: "out".into(),
            ts,
            edit_ts: ts,
            kind: k.as_str().into(),
            payload,
            plaintext: true,
            read: true,
            direct_pending: false,
            delivery_route: None,
        });
    }
    let id = random_id();
    let ts = now_ms();
    if let Some(kind) = AttachmentKind::from_kind(k.as_str()) {
        let lifecycle = state.login_lifecycle.lock().await;
        let has_direct_file_route = !state.direct_sessions.file_senders(to).await.is_empty();
        let file = has_direct_file_route
            .then(|| DirectAttachment::from_payload(id.clone(), ts, kind, &payload))
            .flatten();
        if let Some(file) = file {
            let login_id = *state.login_id.borrow();
            let db = state.active_db().await?;
            let mut message = LocalMsg::new_text(id, ts, "out", payload);
            message.kind = kind.as_str().into();
            drop(lifecycle);
            return send_saved_attachment(&state, &db, login_id, to, message, file, false)
                .await
                .map(|result| result.message);
        }
    }
    send_outgoing(&state, to, &id, ts, ts, k, &payload, false).await?;
    Ok(LocalMsg {
        id,
        direction: "out".into(),
        ts,
        edit_ts: ts,
        kind: k.as_str().into(),
        payload,
        plaintext: true,
        read: false,
        direct_pending: false,
        delivery_route: Some(DeliveryRoute::Server),
    })
}

#[tauri::command]
pub async fn edit_message(
    peer: i64,
    id: String,
    text: String,
    state: State<'_, Arc<AppState>>,
) -> Result<LocalMsg, String> {
    if text.is_empty() {
        return Err("empty message".into());
    }
    let db = state.active_db().await?;
    // Primary-key lookup, NOT a full-chat load (media chats are huge).
    let (ts, kind, read, delivery_route) = db
        .get_message(peer, &id)
        .await
        .map(|m| (m.ts, m.kind, m.read, m.delivery_route))
        .unwrap_or_else(|| (now_ms(), "text".into(), false, None));
    let k = kind_from_str(&kind);
    let edit_ts = now_ms();
    if peer == NOTES_PEER {
        db.upsert_message(
            NOTES_PEER,
            &id,
            "out",
            ts,
            edit_ts,
            k.as_str(),
            &text,
            true,
            true,
        )
        .await;
        let wire = state.encrypt_for_wire(NOTES_PEER, &text).await?;
        let tx = { state.ws.lock().await.as_ref().map(|s| s.tx.clone()) };
        if let Some(tx) = tx {
            let _ = tx.send(ClientMsg::SendToSelf {
                id: id.clone(),
                ts,
                edit_ts,
                kind: k,
                payload: wire,
            });
        }
        return Ok(LocalMsg {
            id,
            direction: "out".into(),
            ts,
            edit_ts,
            kind: k.as_str().into(),
            payload: text,
            plaintext: true,
            read: true,
            direct_pending: false,
            delivery_route: None,
        });
    }
    send_outgoing(&state, peer, &id, ts, edit_ts, k, &text, true).await?;
    Ok(LocalMsg {
        id,
        direction: "out".into(),
        ts,
        edit_ts,
        kind: k.as_str().into(),
        payload: text,
        plaintext: true,
        read,
        direct_pending: false,
        delivery_route,
    })
}

#[tauri::command]
pub async fn delete_message(
    peer: i64,
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<LocalMsg, String> {
    let db = state.active_db().await?;
    let previous = db.get_message(peer, &id).await;
    let streamed = previous
        .as_ref()
        .and_then(crate::file_transfer::stored_file)
        .is_some();
    let (ts, kind, read, delivery_route) = previous
        .map(|m| (m.ts, m.kind, m.read, m.delivery_route))
        .unwrap_or_else(|| (now_ms(), "text".into(), false, None));
    let k = kind_from_str(&kind);
    let edit_ts = now_ms();
    if peer == NOTES_PEER {
        db.upsert_message(
            NOTES_PEER,
            &id,
            "out",
            ts,
            edit_ts,
            k.as_str(),
            "",
            true,
            true,
        )
        .await;
        let wire = state.encrypt_for_wire(NOTES_PEER, "").await?;
        let tx = { state.ws.lock().await.as_ref().map(|s| s.tx.clone()) };
        if let Some(tx) = tx {
            let _ = tx.send(ClientMsg::SendToSelf {
                id: id.clone(),
                ts,
                edit_ts,
                kind: k,
                payload: wire,
            });
        }
        if streamed {
            crate::file_transfer::remove_local_file(&state, peer, &id, true).await;
        }
        return Ok(LocalMsg {
            id,
            direction: "out".into(),
            ts,
            edit_ts,
            kind: k.as_str().into(),
            payload: String::new(),
            plaintext: true,
            read: true,
            direct_pending: false,
            delivery_route: None,
        });
    }
    send_outgoing(&state, peer, &id, ts, edit_ts, k, "", true).await?;
    if streamed {
        crate::file_transfer::remove_local_file(&state, peer, &id, true).await;
    }
    Ok(LocalMsg {
        id,
        direction: "out".into(),
        ts,
        edit_ts,
        kind: k.as_str().into(),
        payload: String::new(),
        plaintext: true,
        read,
        direct_pending: false,
        delivery_route,
    })
}

#[allow(clippy::too_many_arguments)]
async fn send_outgoing(
    state: &AppState,
    to: i64,
    id: &str,
    ts: i64,
    edit_ts: i64,
    kind: MessageKind,
    plaintext: &str,
    is_edit: bool,
) -> Result<(), String> {
    let db = state.active_db().await?;
    let tx = server_sender(state).await?;
    let encrypted = state.encryption.read().await.is_encrypted(to);
    let wire_payload = state.encrypt_for_wire(to, plaintext).await?;
    db.upsert_message(
        to,
        id,
        "out",
        ts,
        edit_ts,
        kind.as_str(),
        plaintext,
        true,
        false,
    )
    .await;
    let msg = if is_edit {
        ClientMsg::Edit {
            to,
            id: id.to_string(),
            ts,
            edit_ts,
            kind,
            payload: wire_payload,
        }
    } else {
        ClientMsg::Send {
            to,
            id: id.to_string(),
            ts,
            kind,
            payload: wire_payload,
            encrypted,
        }
    };
    tx.send(msg).map_err(|_| "connection closed".to_string())?;
    if is_edit {
        db.clear_direct_pending(to, id)
            .await
            .map_err(|error| error.to_string())?;
    } else {
        let _ = db.mark_server_queued(to, id, true).await;
    }
    Ok(())
}

async fn server_sender(state: &AppState) -> Result<mpsc::UnboundedSender<ClientMsg>, String> {
    let ws = state.ws.lock().await;
    ws.as_ref()
        .filter(|session| !session.tx.is_closed())
        .map(|session| session.tx.clone())
        .ok_or_else(|| "Server disconnected".to_string())
}

#[tauri::command]
pub async fn pull_history(
    from: i64,
    since: Option<i64>,
    limit: Option<u32>,
    before: Option<i64>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    if from == NOTES_PEER {
        return Ok(());
    }
    // `since = null` means incremental sync: everything changed since the
    // last message we RECEIVED from this peer (minus a small overlap for
    // clock skew). An up-to-date chat yields an empty reply in ~ms instead
    // of re-shipping the whole history.
    let since = match since {
        Some(s) => s,
        None => {
            let db = state.active_db().await?;
            (db.max_incoming_edit_ts(from).await - SYNC_OVERLAP_MS).max(0)
        }
    };
    let tx = {
        let ws = state.ws.lock().await;
        // Background work scheduled by the sync loop: if the socket isn't
        // installed yet, quietly skip — the caller will retry.
        match ws.as_ref() {
            Some(s) => s.tx.clone(),
            None => return Ok(()),
        }
    };
    let _ = tx.send(ClientMsg::PullHistory {
        from,
        since,
        limit,
        before,
    });
    Ok(())
}

#[tauri::command]
pub async fn mark_read(
    peer: i64,
    up_to_ts: i64,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    if peer == NOTES_PEER {
        return Ok(());
    }
    if let Ok(db) = state.active_db().await {
        db.mark_incoming_read(peer, up_to_ts).await;
    }
    let tx = { state.ws.lock().await.as_ref().map(|s| s.tx.clone()) };
    if let Some(tx) = tx {
        let _ = tx.send(ClientMsg::ReadReceipt { to: peer, up_to_ts });
    }
    Ok(())
}

#[tauri::command]
pub async fn get_unread_counts(state: State<'_, Arc<AppState>>) -> Result<Vec<(i64, i64)>, String> {
    let db = state.active_db().await?;
    Ok(db.unread_counts().await)
}

#[tauri::command]
pub async fn list_pending(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let mut ws = state.ws.lock().await;
    if let Some(session) = ws.as_mut().filter(|session| !session.pending_requested) {
        session
            .tx
            .send(ClientMsg::ListPending)
            .map_err(|_| "Server disconnected")?;
        session.pending_requested = true;
    }
    Ok(())
}

#[tauri::command]
pub async fn delete_account(
    password: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let tx = {
        let ws = state.ws.lock().await;
        ws.as_ref()
            .map(|s| s.tx.clone())
            .ok_or_else(|| "not connected".to_string())?
    };
    tx.send(ClientMsg::DeleteAccount { password })
        .map_err(|_| "connection closed".to_string())?;
    Ok(())
}

// ---------- profile ----------

#[tauri::command]
pub async fn set_profile(
    display_name: Option<String>,
    avatar: Option<String>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let tx = {
        let ws = state.ws.lock().await;
        ws.as_ref()
            .map(|s| s.tx.clone())
            .ok_or_else(|| "not connected".to_string())?
    };
    tx.send(ClientMsg::SetProfile {
        display_name,
        avatar,
    })
    .map_err(|_| "connection closed".to_string())?;
    Ok(())
}

// ---------- status / block / leave / clear ----------

#[tauri::command]
pub async fn set_status(status: String, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let s = UserStatus::parse(&status);
    *state.my_status.write().await = s;
    let tx = { state.ws.lock().await.as_ref().map(|s| s.tx.clone()) };
    if let Some(tx) = tx {
        let _ = tx.send(ClientMsg::SetStatus { status: s });
    }
    Ok(())
}

#[tauri::command]
pub async fn clear_chat(peer: i64, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let db = state.active_db().await?;
    db.clear_peer(peer).await;
    crate::file_transfer::clear_peer_files(&state, peer).await;
    Ok(())
}

#[tauri::command]
pub async fn leave_chat(peer: i64, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let db = state.active_db().await?;
    state.close_peer_p2p(peer).await;
    db.delete_peer(peer).await;
    crate::file_transfer::clear_peer_files(&state, peer).await;
    drop(db);
    let tx = { state.ws.lock().await.as_ref().map(|s| s.tx.clone()) };
    if let Some(tx) = tx {
        let _ = tx.send(ClientMsg::LeaveChat { peer });
    }
    Ok(())
}

#[tauri::command]
pub async fn block_user(user_id: i64, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let tx = server_sender(&state).await?;
    state.close_peer_p2p(user_id).await;
    tx.send(ClientMsg::BlockUser { user_id })
        .map_err(|_| "Server disconnected".into())
}

#[tauri::command]
pub async fn check_notifications_enabled(state: State<'_, Arc<AppState>>) -> Result<bool, String> {
    use tauri_plugin_notification::NotificationExt;
    match state.app.notification().permission_state() {
        Ok(s) => Ok(matches!(
            s,
            tauri_plugin_notification::PermissionState::Granted
        )),
        Err(_) => Ok(true),
    }
}

#[tauri::command]
pub async fn unblock_user(user_id: i64, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    server_sender(&state)
        .await?
        .send(ClientMsg::UnblockUser { user_id })
        .map_err(|_| "Server disconnected".into())
}

#[tauri::command]
pub async fn list_blocked(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let tx = { state.ws.lock().await.as_ref().map(|s| s.tx.clone()) };
    if let Some(tx) = tx {
        let _ = tx.send(ClientMsg::ListBlocked);
    }
    Ok(())
}

// ---------- local storage ----------

#[tauri::command]
pub async fn get_messages(
    peer: i64,
    before_ts: Option<i64>,
    limit: Option<u32>,
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<LocalMsg>, String> {
    let db = state.active_db().await?;
    Ok(db.get_messages(peer, before_ts, limit).await)
}

#[tauri::command]
pub async fn has_messages_before(
    peer: i64,
    before_ts: i64,
    state: State<'_, Arc<AppState>>,
) -> Result<bool, String> {
    let db = state.active_db().await?;
    Ok(db.has_messages_before(peer, before_ts).await)
}

#[tauri::command]
pub async fn get_peer(
    id: i64,
    state: State<'_, Arc<AppState>>,
) -> Result<Option<crate::db::LocalPeer>, String> {
    let db = state.active_db().await?;
    Ok(db.get_peer(id).await)
}

#[tauri::command]
pub async fn list_local_peers(
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<crate::db::LocalPeer>, String> {
    let db = state.active_db().await?;
    Ok(db.list_peers().await)
}

#[tauri::command]
pub async fn update_badge(count: i64, app: tauri::AppHandle) -> Result<(), String> {
    if let Some(window) = app.get_webview_window("main") {
        let title = if count > 0 {
            format!("Chat ({count})")
        } else {
            "Chat".to_string()
        };
        let _ = window.set_title(&title);
        #[cfg(any(target_os = "windows", target_os = "linux"))]
        {
            if count > 0 {
                let _ = window.set_badge_count(Some(count));
            } else {
                let _ = window.set_badge_count(None);
            }
        }
        #[cfg(target_os = "macos")]
        {
            let label = if count > 0 {
                Some(count.to_string())
            } else {
                None
            };
            let _ = window.set_badge_label(label);
        }
    }
    Ok(())
}

#[tauri::command]
pub async fn wipe_local_data(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    state.cancel_outgoing_file(|_| true).await;
    state.files.close_peers(&state, |_| true).await;
    let had_db = {
        let guard = state.db.read().await.clone();
        if let Some(db) = guard {
            db.wipe_all().await;
            true
        } else {
            false
        }
    };
    let me = state.me.read().await.clone();
    let server_url = state.server_url.read().await.clone();
    if had_db {
        *state.db.write().await = None;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    if let (Some(m), Some(url)) = (me, server_url) {
        let path = user_db_path(&state.data_dir, &m.username, &url);
        let _ = std::fs::remove_file(&path);
        let _ = tokio::fs::remove_dir_all(path.with_extension("files")).await;
    }
    {
        let mut map = state.encryption.write().await;
        map.clear();
    }
    Ok(())
}

// ---------- file saving ----------

/// Opens a native "save file" dialog and writes the decoded data-URL bytes
/// to the chosen path. Silently no-ops if the user cancels the dialog.
#[tauri::command]
pub async fn save_data_url(
    data_url: String,
    suggested_name: Option<String>,
    app: tauri::AppHandle,
) -> Result<(), String> {
    let bytes = decode_data_url(&data_url)?;
    let name = suggested_name
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "download".to_string());
    let (tx, rx) = oneshot::channel();
    app.dialog()
        .file()
        .set_file_name(&name)
        .save_file(move |picked| {
            let _ = tx.send(picked);
        });
    let picked = rx.await.map_err(|_| "dialog cancelled".to_string())?;
    let Some(path) = picked else {
        return Ok(());
    };
    let path_buf = path.into_path().map_err(|e| e.to_string())?;
    std::fs::write(&path_buf, bytes).map_err(|e| format!("write failed: {e}"))?;
    Ok(())
}

// ---------- native audio playback ----------
//
// Audio is played by rodio on a dedicated Rust thread (crate::audio).
// Commands take only (peer, id): the payload is read from the local DB and
// base64-decoded HERE, so no multi-MiB string crosses the IPC boundary and
// the webview never creates a media element / audio session.

/// Fetches + decodes a message's audio bytes, using the shared bytes cache
/// when possible (replays skip the DB read + JSON parse + base64 decode).
async fn audio_bytes(state: &Arc<AppState>, peer: i64, id: &str) -> Result<Arc<Vec<u8>>, String> {
    if let Some(b) = state.audio.cached_bytes(peer, id) {
        return Ok(b);
    }
    let db = state.active_db().await?;
    let msg = db
        .get_message(peer, id)
        .await
        .ok_or_else(|| "message not found".to_string())?;
    let bytes = Arc::new(decode_payload_bytes(&msg.payload)?);
    state.audio.cache_bytes(peer, id, bytes.clone());
    Ok(bytes)
}

#[tauri::command]
pub async fn audio_play(
    peer: i64,
    id: String,
    volume: Option<f32>,
    position: Option<f64>,
    duration_hint: Option<f64>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let bytes = audio_bytes(&state, peer, &id).await?;
    state.audio.play(
        peer,
        id,
        bytes,
        volume.unwrap_or(1.0),
        position,
        duration_hint,
    )
}

/// Duration-only probe (replaces the old webview <audio> metadata load).
/// Emits `audio-duration`; long headerless files are scanned in background.
#[tauri::command]
pub async fn audio_probe(
    peer: i64,
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let bytes = audio_bytes(&state, peer, &id).await?;
    state.audio.probe(peer, id, bytes)
}

#[tauri::command]
pub async fn audio_pause(
    peer: i64,
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    state.audio.pause(peer, id)
}

#[tauri::command]
pub async fn audio_resume(
    peer: i64,
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    state.audio.resume(peer, id)
}

#[tauri::command]
pub async fn audio_seek(
    peer: i64,
    id: String,
    position: f64,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    state.audio.seek(peer, id, position)
}

#[tauri::command]
pub async fn audio_set_volume(
    peer: i64,
    id: String,
    volume: f32,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    state.audio.set_volume(peer, id, volume)
}

#[tauri::command]
pub async fn audio_stop(
    peer: i64,
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    state.audio.stop(peer, id)
}

#[tauri::command]
pub async fn audio_stop_all(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    state.audio.stop_all()
}

// ---------- encryption ----------

#[derive(Serialize)]
pub struct EncryptionInfo {
    pub method: String,
    pub has_secret: bool,
}

#[tauri::command]
pub async fn get_encryption(
    peer: i64,
    state: State<'_, Arc<AppState>>,
) -> Result<EncryptionInfo, String> {
    let map = state.encryption.read().await;
    let cfg = map.get_config(peer);
    Ok(EncryptionInfo {
        method: cfg.method.as_str().to_string(),
        has_secret: cfg.secret.as_deref().is_some_and(|s| !s.is_empty()),
    })
}

#[tauri::command]
pub async fn set_encryption(
    peer: i64,
    method: String,
    secret: Option<String>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let m = EncryptionMethod::parse(&method);
    let mut secret = secret
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if secret.is_none() {
        let map = state.encryption.read().await;
        let existing = map.get_config(peer);
        if existing.method == m {
            secret = existing.secret.clone();
        }
    }
    if m != EncryptionMethod::None {
        match secret.as_deref() {
            None => return Err("a secret is required for this method".into()),
            Some(s) if !validate_secret(m, s) => {
                return Err(match m {
                    EncryptionMethod::PreSharedKey => {
                        "pre-shared key must be 64 hex characters (32 bytes)".into()
                    }
                    _ => "invalid secret".into(),
                });
            }
            _ => {}
        }
    }
    let config = EncryptionConfig {
        method: m,
        secret: secret.clone(),
    };
    let db = state.active_db().await?;
    db.set_encryption(peer, m.as_str(), secret.as_deref()).await;
    let mut map = state.encryption.write().await;
    map.set(peer, config);
    state.close_peer_p2p(peer).await;
    Ok(())
}

#[tauri::command]
pub fn scan_psk_qr_image(image_base64: String) -> Result<String, String> {
    use base64::Engine;
    if image_base64.len() > 14 * 1024 * 1024 {
        return Err("QR image is too large".into());
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(image_base64)
        .map_err(|_| "invalid image data")?;
    let reader = image::ImageReader::new(std::io::Cursor::new(&bytes))
        .with_guessed_format()
        .map_err(|_| "could not read image")?;
    let (width, height) = reader
        .into_dimensions()
        .map_err(|_| "could not read image")?;
    if width > 8192 || height > 8192 || u64::from(width) * u64::from(height) > 40_000_000 {
        return Err("QR image dimensions are too large".into());
    }
    let image = image::load_from_memory(&bytes)
        .map_err(|_| "could not read image")?
        .to_luma8();
    let mut image = rqrr::PreparedImage::prepare(image);
    for grid in image.detect_grids() {
        if let Ok((_, payload)) = grid.decode() {
            if payload.starts_with("tochat-psk:v1:") {
                return Ok(payload);
            }
        }
    }
    Err("no ToChat QR code found in image".into())
}

#[tauri::command]
pub fn generate_psk_qr_svg(payload: String) -> Result<String, String> {
    let Some((expires, key)) = payload
        .strip_prefix("tochat-psk:v1:")
        .and_then(|value| value.split_once(':'))
    else {
        return Err("invalid QR payload".into());
    };
    if expires.parse::<u64>().is_err()
        || key.len() != 64
        || !key.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("invalid QR payload".into());
    }
    let code = qrcode::QrCode::new(payload.as_bytes()).map_err(|_| "could not generate QR code")?;
    Ok(code
        .render::<qrcode::render::svg::Color>()
        .min_dimensions(192, 192)
        .dark_color(qrcode::render::svg::Color("#111111"))
        .light_color(qrcode::render::svg::Color("#ffffff"))
        .build())
}

#[tauri::command]
pub fn generate_psk() -> String {
    // rand 0.10: OS entropy comes from `SysRng` (a `TryRng`); the old
    // `rand::rngs::OsRng` / `RngCore` names no longer exist.
    use rand::TryRng;
    let mut bytes = [0u8; 32];
    rand::rngs::SysRng
        .try_fill_bytes(&mut bytes)
        .expect("system RNG failed");
    hex::encode(bytes)
}

// ---------- theme ----------

#[tauri::command]
pub async fn get_theme(state: State<'_, Arc<AppState>>) -> Result<String, String> {
    Ok(read_theme(&state.data_dir))
}

#[tauri::command]
pub async fn set_theme(theme: String, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    if !matches!(theme.as_str(), "system" | "light" | "dark") {
        return Err("invalid theme".into());
    }
    let json = serde_json::to_string(&json!({ "theme": theme })).map_err(|e| e.to_string())?;
    std::fs::write(theme_path(&state.data_dir), json).map_err(|e| format!("persist error: {e}"))?;
    apply_window_theme(&state.app, &theme);
    Ok(())
}

pub fn apply_window_theme(app: &tauri::AppHandle, theme: &str) {
    let Some(window) = app.get_webview_window("main") else {
        return;
    };
    let t = match theme {
        "light" => Some(tauri::Theme::Light),
        "dark" => Some(tauri::Theme::Dark),
        _ => None,
    };
    let _ = window.set_theme(t);
}

#[tauri::command]
pub fn is_release() -> bool {
    cfg!(not(debug_assertions))
}
