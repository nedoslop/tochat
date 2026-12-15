use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::json;
use sha2::{Digest, Sha256};
use tauri::{Emitter, State};
use tauri_plugin_dialog::DialogExt;
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::sync::{mpsc, oneshot, watch, Mutex};
use tokio::time::{self, Instant};

use crate::db::{Database, DeliveryRoute, LocalMsg};
use crate::p2p::{DirectRoute, DirectSender};
use crate::protocol::{ClientMsg, MessageKind, MAX_STREAM_MESSAGE_BYTES};
use crate::state::{user_db_path, ActiveFileSend, AppState};
use crate::stream_file::{
    decode_block, file_path, FileInfo, FileSink, PartialFile, StreamFrame, StreamPacket,
    DIRECT_BLOCK, PART_BYTES, RELAY_BLOCK, RELAY_WINDOW_BLOCKS, UPLOAD_BLOCK,
};
use crate::util::{now_ms, random_id};
use crate::ws;

const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const ACK_TIMEOUT: Duration = Duration::from_secs(20);
const RECONNECT_WAIT: Duration = Duration::from_secs(20);
const MAX_ATTEMPTS: usize = 4;
const MAX_RECEIVING: usize = 2;

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum StreamRoute {
    Direct(DirectRoute),
    Relay { connection: u64, remote: u64 },
}

impl StreamRoute {
    fn block_size(self) -> usize {
        match self {
            Self::Direct(_) => DIRECT_BLOCK,
            Self::Relay { .. } => RELAY_BLOCK,
        }
    }

    fn delivery(self) -> DeliveryRoute {
        match self {
            Self::Direct(route) => route.into(),
            Self::Relay { .. } => DeliveryRoute::ServerStream,
        }
    }
}

struct Upload {
    login: u64,
    peer: i64,
    id: String,
    info: FileInfo,
    root: PathBuf,
    sink: FileSink,
}

struct Incoming {
    login: u64,
    route: StreamRoute,
    info: FileInfo,
    ts: i64,
    sink: FileSink,
    updated: Instant,
}

struct Replies {
    login: u64,
    peer: i64,
    id: String,
    attempt: String,
    tx: mpsc::Sender<(StreamRoute, StreamFrame)>,
}

#[derive(Default)]
pub struct Transfers {
    upload: Mutex<Option<Upload>>,
    incoming: Mutex<HashMap<(i64, String, String), Incoming>>,
    replies: Mutex<Option<Replies>>,
}

impl Transfers {
    pub async fn close_peers(&self, state: &AppState, matches: impl Fn(i64) -> bool) {
        let mut upload = self.upload.lock().await;
        if upload.as_ref().is_some_and(|upload| matches(upload.peer)) {
            let removed = upload.take().unwrap();
            transfer_ended(state, removed.login, &removed.id);
        }
        drop(upload);
        self.incoming
            .lock()
            .await
            .retain(|(peer, _, _), _| !matches(*peer));
    }

    pub async fn close_relay(&self, connection: u64) {
        self.incoming.lock().await.retain(|_, incoming| {
            !matches!(incoming.route, StreamRoute::Relay { connection: id, .. } if id == connection)
        });
    }

    pub async fn expire(&self) {
        self.incoming
            .lock()
            .await
            .retain(|_, file| file.updated.elapsed() < IDLE_TIMEOUT);
    }
}

async fn account_dir(state: &AppState) -> Result<PathBuf, String> {
    let me = state.me.read().await;
    let url = state.server_url.read().await;
    let me = me.as_ref().ok_or("Not signed in")?;
    let url = url.as_deref().ok_or("Not signed in")?;
    Ok(user_db_path(&state.data_dir, &me.username, url).with_extension("files"))
}

fn file_row(id: String, ts: i64, direction: &str, info: &FileInfo) -> LocalMsg {
    let mut row = LocalMsg::new_text(id, ts, direction, json!(info).to_string());
    row.kind = "file".into();
    row
}

pub fn stored_file(message: &LocalMsg) -> Option<FileInfo> {
    if message.kind != "file" {
        return None;
    }
    let info: FileInfo = serde_json::from_str(&message.payload).ok()?;
    info.streamed.then_some(info)
}

#[tauri::command]
pub async fn begin_file_upload(
    peer: i64,
    session_id: u64,
    name: String,
    size: u64,
    state: State<'_, Arc<AppState>>,
) -> Result<String, String> {
    let _lifecycle = state.login_lifecycle.lock().await;
    if *state.login_id.borrow() != session_id
        || peer < 0
        || state.lan_discovery.lock().await.blocked.contains(&peer)
    {
        return Err("You cannot send files to this contact".into());
    }
    if state.outgoing_file.lock().await.is_some() {
        return Err("Another file transfer is in progress".into());
    }
    let info = FileInfo::new(name, size)?;
    let root = account_dir(&state).await?;
    let mut upload = state.files.upload.lock().await;
    if upload.is_some() {
        return Err("Another file is being prepared".into());
    }
    let id = random_id();
    let sink = FileSink::new(&root, size).await.map_err(file_error)?;
    let prepared = Upload {
        login: session_id,
        peer,
        id: id.clone(),
        info,
        root,
        sink,
    };
    upload_progress(&state, &prepared);
    *upload = Some(prepared);
    Ok(id)
}

#[tauri::command]
pub async fn append_file_upload(
    id: String,
    offset: u64,
    data: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let bytes = decode_block(&data, UPLOAD_BLOCK)?;
    let mut upload = state.files.upload.lock().await;
    let upload = upload
        .as_mut()
        .filter(|upload| upload.id == id && upload.login == *state.login_id.borrow())
        .ok_or("File upload was cancelled")?;
    let percent = |offset: u64| offset.saturating_mul(100) / upload.info.size.max(1);
    let was = percent(upload.sink.count());
    upload
        .sink
        .append(offset, &bytes)
        .await
        .map_err(file_error)?;
    if percent(upload.sink.count()) > was {
        upload_progress(&state, upload);
    }
    Ok(())
}

#[tauri::command]
pub async fn discard_file_upload(
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    cancel_upload(&state, &id).await;
    Ok(())
}

pub async fn cancel_upload(state: &AppState, id: &str) {
    let mut upload = state.files.upload.lock().await;
    if upload.as_ref().is_some_and(|upload| upload.id == id) {
        let cancelled = upload.take().unwrap();
        transfer_ended(state, cancelled.login, &cancelled.id);
    }
}

fn upload_progress(state: &AppState, upload: &Upload) {
    let _ = state.app.emit("file-transfer-progress", json!({
        "session_id": upload.login, "id": upload.id, "name": upload.info.name,
        "sent": upload.sink.count(), "total": upload.info.size, "route": "preparing", "attempt": 0,
    }));
}

fn transfer_ended(state: &AppState, login: u64, id: &str) {
    let _ = state.app.emit(
        "file-transfer-ended",
        json!({ "session_id": login, "id": id }),
    );
}

#[tauri::command]
pub async fn finish_file_upload(
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<LocalMsg, String> {
    let lifecycle = state.login_lifecycle.lock().await;
    let mut pending = state.files.upload.lock().await;
    if !pending
        .as_ref()
        .is_some_and(|upload| upload.id == id && upload.login == *state.login_id.borrow())
    {
        return Err("File upload was cancelled".into());
    }
    let upload = pending.take().unwrap();
    drop(pending);
    transfer_ended(&state, upload.login, &upload.id);
    let db = state.active_db().await?;
    let path = file_path(&upload.root, upload.peer, &id, true);
    let mut message = file_row(id, now_ms(), "out", &upload.info);
    message.direct_pending = upload.peer > 0;
    message.read = upload.peer == 0;
    let temp = upload.sink.finish(None).await.map_err(file_error)?;
    temp.publish(&path).await.map_err(file_error)?;
    match db.store_direct_message(upload.peer, &message).await {
        Ok(true) => {}
        result => {
            let _ = tokio::fs::remove_file(&path).await;
            return Err(result
                .err()
                .unwrap_or_else(|| "Message ID already exists".into()));
        }
    }
    drop(lifecycle);
    if upload.peer == 0 {
        return Ok(message);
    }
    send_saved_file(
        &state,
        &db,
        upload.login,
        upload.peer,
        message,
        upload.info,
        path,
    )
    .await
}

pub async fn retry(
    state: &AppState,
    db: &Database,
    login: u64,
    peer: i64,
    message: LocalMsg,
    info: FileInfo,
) -> Result<LocalMsg, String> {
    let path = file_path(&account_dir(state).await?, peer, &message.id, true);
    send_saved_file(state, db, login, peer, message, info, path).await
}

#[derive(Clone)]
enum SendRoute {
    Direct(DirectRoute, DirectSender),
    Relay(u64, Option<u64>),
}

impl SendRoute {
    fn same_session(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Direct(_, left), Self::Direct(_, right)) => left.same_session(right),
            (Self::Relay(left, _), Self::Relay(right, _)) => left == right,
            _ => false,
        }
    }

    async fn transmit(
        &self,
        state: &AppState,
        peer: i64,
        packet: StreamPacket,
    ) -> Result<(), String> {
        match self {
            Self::Direct(_, sender) => sender.send_stream(packet).await.map_err(str::to_owned),
            Self::Relay(connection, remote) => {
                send_relay(state, peer, *connection, *remote, &packet).await
            }
        }
    }

    fn block_size(&self) -> usize {
        match self {
            Self::Direct(..) => DIRECT_BLOCK,
            Self::Relay(..) => RELAY_BLOCK,
        }
    }

    fn matches(&mut self, route: StreamRoute) -> bool {
        match (self, route) {
            (Self::Direct(expected, _), StreamRoute::Direct(actual)) => *expected == actual,
            (
                Self::Relay(connection, remote),
                StreamRoute::Relay {
                    connection: actual,
                    remote: sender,
                },
            ) if *connection == actual && remote.is_none_or(|id| id == sender) => {
                *remote = Some(sender);
                true
            }
            _ => false,
        }
    }

    fn progress_route(&self) -> DeliveryRoute {
        match self {
            Self::Direct(route, _) => (*route).into(),
            Self::Relay(..) => DeliveryRoute::ServerStream,
        }
    }
}

async fn send_saved_file(
    state: &AppState,
    db: &Database,
    login: u64,
    peer: i64,
    message: LocalMsg,
    info: FileInfo,
    path: PathBuf,
) -> Result<LocalMsg, String> {
    let (cancel, mut cancelled) = watch::channel(false);
    {
        let _lifecycle = state.login_lifecycle.lock().await;
        if *state.login_id.borrow() != login {
            return Err("Login changed while sending the file".into());
        }
        if state.lan_discovery.lock().await.blocked.contains(&peer) {
            return Err("This contact is blocked".into());
        }
        if state.files.upload.lock().await.is_some() {
            return Ok(message);
        }
        let mut active = state.outgoing_file.lock().await;
        if active.is_some() {
            return Ok(message);
        }
        *active = Some(ActiveFileSend {
            id: message.id.clone(),
            peer,
            cancel,
        });
    }

    let mut routes_changed = state.direct_sessions.watch_file_routes();
    let mut connection_changed = state.connection_id.subscribe();
    let mut tried = Vec::new();
    let mut deadline = None;
    let mut confirmed = None;
    while !*cancelled.borrow() && tried.len() < MAX_ATTEMPTS {
        let routes = available_routes(state, peer).await;
        let Some(mut route) = routes
            .into_iter()
            .find(|route| !tried.iter().any(|old| route.same_session(old)))
        else {
            // Inline fallback stays available for small files and old peers.
            if info.size <= PART_BYTES && state.connection_id.borrow().is_some() {
                break;
            }
            let remaining = *deadline.get_or_insert_with(|| {
                let _ = state.app.emit(
                    "file-transfer-progress",
                    json!({
                        "session_id": login, "id": message.id, "name": info.name,
                        "sent": 0, "total": info.size, "route": null, "attempt": tried.len(),
                    }),
                );
                Instant::now() + RECONNECT_WAIT
            });
            tokio::select! {
                biased;
                _ = cancelled.changed() => break,
                _ = time::sleep_until(remaining) => break,
                _ = routes_changed.changed() => {}
                _ = connection_changed.changed() => {}
            }
            continue;
        };
        deadline = None;
        tried.push(route.clone());
        let attempt = random_id();
        let packet = |frame| StreamPacket {
            id: message.id.clone(),
            attempt: attempt.clone(),
            frame,
        };
        let (tx, mut replies) = mpsc::channel(8);
        *state.files.replies.lock().await = Some(Replies {
            id: message.id.clone(),
            attempt: attempt.clone(),
            peer,
            login,
            tx,
        });
        let progress_route = route.progress_route();
        let progress = |sent| {
            let _ = state.app.emit("file-transfer-progress", json!({
                "session_id": login, "id": message.id, "name": info.name,
                "sent": sent, "total": info.size, "route": progress_route, "attempt": tried.len(),
            }));
        };
        progress(0);
        let result = tokio::select! {
            biased;
            _ = cancelled.changed() => Err("File transfer cancelled".into()),
            result = stream_file(state, peer, &mut route, &mut replies, &packet, message.ts, &info, &path, progress) => result,
        };
        *state.files.replies.lock().await = None;
        if result.is_ok() {
            confirmed = Some(progress_route);
            break;
        }
        let _ = time::timeout(
            Duration::from_secs(1),
            route.transmit(state, peer, packet(StreamFrame::Abort)),
        )
        .await;
    }

    state.outgoing_file.lock().await.take();
    transfer_ended(state, login, &message.id);
    if let Some(route) = confirmed {
        db.confirm_direct_delivery(peer, &message.id, route)
            .await
            .map_err(|error| error.to_string())?;
    }
    if confirmed.is_none() && !*cancelled.borrow() && info.size <= PART_BYTES {
        if let Ok(()) = send_legacy_file(state, login, peer, &message, &info, &path).await {
            let _ = db.mark_server_queued(peer, &message.id, true).await;
        }
    }
    db.get_message(peer, &message.id)
        .await
        .ok_or_else(|| "File is no longer in history".into())
}

#[allow(clippy::too_many_arguments)]
async fn stream_file(
    state: &AppState,
    peer: i64,
    route: &mut SendRoute,
    replies: &mut mpsc::Receiver<(StreamRoute, StreamFrame)>,
    packet: impl Fn(StreamFrame) -> StreamPacket,
    ts: i64,
    info: &FileInfo,
    path: &std::path::Path,
    mut progress: impl FnMut(u64),
) -> Result<(), String> {
    let mut file = File::open(path).await.map_err(file_error)?;
    route
        .transmit(
            state,
            peer,
            packet(StreamFrame::Open {
                ts,
                info: info.clone(),
            }),
        )
        .await?;
    if wait_for_ack(route, replies, Some(0)).await? {
        return Ok(());
    }
    let mut digest = Sha256::new();
    let block = route.block_size();
    let mut buffer = vec![0; block];
    let mut offset = 0;
    let mut last_percent = 0;
    let mut relay_window_blocks = 0;
    while offset < info.size {
        let count = (info.size - offset).min(block as u64) as usize;
        let bytes = &mut buffer[..count];
        file.read_exact(bytes).await.map_err(file_error)?;
        digest.update(&*bytes);
        route
            .transmit(
                state,
                peer,
                packet(StreamFrame::Data {
                    offset,
                    data: STANDARD.encode(bytes),
                }),
            )
            .await?;
        offset += count as u64;
        let checkpoint = if block == RELAY_BLOCK {
            relay_window_blocks += 1;
            let checkpoint = relay_window_blocks >= RELAY_WINDOW_BLOCKS || offset == info.size;
            if checkpoint {
                relay_window_blocks = 0;
            }
            checkpoint
        } else {
            offset % PART_BYTES == 0 || offset == info.size
        };
        if checkpoint {
            if wait_for_ack(route, replies, Some(offset)).await? {
                return Ok(());
            }
        }
        let percent = offset.saturating_mul(100) / info.size;
        if percent > last_percent {
            last_percent = percent;
            progress(offset);
        }
    }
    route
        .transmit(
            state,
            peer,
            packet(StreamFrame::End {
                digest: digest.finalize().into(),
            }),
        )
        .await?;
    if wait_for_ack(route, replies, None).await? {
        Ok(())
    } else {
        Err("Missing file delivery confirmation".into())
    }
}

async fn available_routes(state: &AppState, peer: i64) -> Vec<SendRoute> {
    let mut routes: Vec<_> = state
        .direct_sessions
        .stream_senders(peer)
        .await
        .into_iter()
        .map(|(route, sender)| SendRoute::Direct(route, sender))
        .collect();
    if let Some(connection) = state
        .ws
        .lock()
        .await
        .as_ref()
        .filter(|ws| ws.file_stream)
        .map(|ws| ws.id)
    {
        routes.push(SendRoute::Relay(connection, None));
    }
    routes
}

async fn send_legacy_file(
    state: &AppState,
    login: u64,
    peer: i64,
    message: &LocalMsg,
    info: &FileInfo,
    path: &std::path::Path,
) -> Result<(), String> {
    let _lifecycle = state.login_lifecycle.lock().await;
    if *state.login_id.borrow() != login || state.lan_discovery.lock().await.blocked.contains(&peer)
    {
        return Err("File transfer was cancelled".into());
    }
    let tx = state
        .ws
        .lock()
        .await
        .as_ref()
        .map(|session| session.tx.clone())
        .ok_or("Server disconnected")?;
    let mut bytes = Vec::new();
    File::open(path)
        .await
        .map_err(file_error)?
        .take(PART_BYTES + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(file_error)?;
    if bytes.len() as u64 != info.size {
        return Err("The file changed on disk".into());
    }
    let legacy = json!({
        "name": info.name, "size": info.size,
        "data": format!("data:application/octet-stream;base64,{}", STANDARD.encode(bytes)),
    });
    let payload = state.encrypt_for_wire(peer, &legacy.to_string()).await?;
    tx.send(ClientMsg::Send {
        to: peer,
        id: message.id.clone(),
        ts: message.ts,
        kind: MessageKind::File,
        payload,
        encrypted: false,
    })
    .map_err(|_| "Server disconnected".into())
}

/// A checkpoint returns false. The final receipt or an already saved copy returns true.
async fn wait_for_ack(
    route: &mut SendRoute,
    replies: &mut mpsc::Receiver<(StreamRoute, StreamFrame)>,
    expected: Option<u64>,
) -> Result<bool, String> {
    time::timeout(ACK_TIMEOUT, async {
        while let Some((source, frame)) = replies.recv().await {
            if !route.matches(source) {
                continue;
            }
            match frame {
                StreamFrame::Ack { offset } if expected == Some(offset) => return Ok(false),
                StreamFrame::Complete => return Ok(true),
                StreamFrame::Rejected | StreamFrame::Abort => {
                    return Err("The receiver rejected the file")
                }
                _ => {}
            }
        }
        Err("The file connection closed")
    })
    .await
    .map_err(|_| "Timed out waiting for the receiver")?
    .map_err(str::to_owned)
}

async fn send_relay(
    state: &AppState,
    peer: i64,
    connection: u64,
    reply_to: Option<u64>,
    packet: &StreamPacket,
) -> Result<(), String> {
    let json = serde_json::to_string(packet).map_err(|error| error.to_string())?;
    let packet = state.encrypt_for_wire(peer, &json).await?;
    if packet.len() > MAX_STREAM_MESSAGE_BYTES {
        return Err("File block is too large for relay".into());
    }
    let ws = state.ws.lock().await;
    let ws = ws
        .as_ref()
        .filter(|ws| ws.id == connection && ws.file_stream)
        .ok_or("File relay disconnected")?;
    ws.tx
        .send(ClientMsg::FileStream {
            to: peer,
            reply_to,
            packet,
        })
        .map_err(|_| "File relay disconnected".into())
}

pub async fn receive_relay(
    state: &Arc<AppState>,
    login: u64,
    connection: u64,
    peer: i64,
    remote: u64,
    packet: &str,
) {
    if packet.len() > MAX_STREAM_MESSAGE_BYTES
        || *state.login_id.borrow() != login
        || *state.connection_id.borrow() != Some(connection)
    {
        return;
    }
    let decoded = {
        let encryption = state.encryption.read().await;
        match encryption.cipher(peer) {
            Some(cipher) => cipher.decrypt(packet),
            None => Some(packet.to_owned()),
        }
    };
    if let Some(packet) = decoded.and_then(|payload| serde_json::from_str(&payload).ok()) {
        receive(
            state,
            login,
            peer,
            StreamRoute::Relay { connection, remote },
            packet,
        )
        .await;
    }
}

pub async fn receive(
    state: &Arc<AppState>,
    login: u64,
    peer: i64,
    route: StreamRoute,
    packet: StreamPacket,
) {
    if !packet.valid(route.block_size())
        || peer <= 0
        || *state.login_id.borrow() != login
        || state.lan_discovery.lock().await.blocked.contains(&peer)
    {
        return;
    }
    if matches!(
        packet.frame,
        StreamFrame::Ack { .. } | StreamFrame::Complete | StreamFrame::Rejected
    ) {
        let replies = state.files.replies.lock().await;
        if let Some(replies) = replies.as_ref().filter(|replies| {
            replies.login == login
                && replies.peer == peer
                && replies.id == packet.id
                && replies.attempt == packet.attempt
        }) {
            let _ = replies.tx.try_send((route, packet.frame));
        }
        return;
    }
    let lifecycle = state.login_lifecycle.lock().await;
    if *state.login_id.borrow() != login {
        return;
    }
    if state.lan_discovery.lock().await.blocked.contains(&peer) {
        return;
    }
    let key = (peer, packet.id.clone(), packet.attempt.clone());
    let reply = receive_block(state, login, route, &key, packet.frame)
        .await
        .unwrap_or(Some(StreamFrame::Rejected));
    drop(lifecycle);
    if let Some(frame) = reply {
        let response = StreamPacket { frame, ..packet };
        match route {
            StreamRoute::Relay { connection, remote } => {
                let _ = send_relay(state, peer, connection, Some(remote), &response).await;
            }
            StreamRoute::Direct(route) => {
                if let Some((_, sender)) = state
                    .direct_sessions
                    .stream_senders(peer)
                    .await
                    .into_iter()
                    .find(|(candidate, _)| *candidate == route)
                {
                    sender.queue_stream_reply(response);
                }
            }
        }
    }
}

async fn receive_block(
    state: &Arc<AppState>,
    login: u64,
    route: StreamRoute,
    key: &(i64, String, String),
    frame: StreamFrame,
) -> Result<Option<StreamFrame>, String> {
    let peer = key.0;
    let mut incoming = state.files.incoming.lock().await;
    if let StreamFrame::Open { ts, info } = frame {
        let db = state.active_db().await?;
        let root = account_dir(state).await?;
        let path = file_path(&root, peer, &key.1, false);
        if received_file(&db, peer, &key.1, ts, &info, &path).await? {
            return Ok(Some(StreamFrame::Complete));
        }
        if !incoming.contains_key(key) && incoming.len() >= MAX_RECEIVING {
            return Err("Too many incoming files".into());
        }
        let sink = FileSink::new(&root, info.size).await.map_err(file_error)?;
        incoming.insert(
            key.clone(),
            Incoming {
                login,
                route,
                info,
                ts,
                sink,
                updated: Instant::now(),
            },
        );
        return Ok(Some(StreamFrame::Ack { offset: 0 }));
    }
    let Some(file) = incoming
        .get_mut(key)
        .filter(|file| file.route == route && file.login == login)
    else {
        return Ok(None);
    };
    match frame {
        StreamFrame::Data { offset, data } => {
            let bytes = match decode_block(&data, route.block_size()) {
                Ok(bytes) => bytes,
                Err(error) => {
                    incoming.remove(key);
                    return Err(error);
                }
            };
            if let Err(error) = file.sink.append(offset, &bytes).await {
                incoming.remove(key);
                return Err(file_error(error));
            }
            file.updated = Instant::now();
            let offset = file.sink.count();
            let checkpoint = route.block_size() == RELAY_BLOCK
                || offset % PART_BYTES == 0
                || offset == file.info.size;
            Ok(checkpoint.then_some(StreamFrame::Ack { offset }))
        }
        StreamFrame::End { digest } => {
            let file = incoming.remove(key).unwrap();
            drop(incoming);
            let temp = file.sink.finish(Some(digest)).await.map_err(file_error)?;
            if *state.login_id.borrow() != login {
                return Err("Login changed during transfer".into());
            }
            let db = state.active_db().await?;
            let path = file_path(&account_dir(state).await?, peer, &key.1, false);
            if received_file(&db, peer, &key.1, file.ts, &file.info, &path).await? {
                return Ok(Some(StreamFrame::Complete));
            }
            let mut row = file_row(key.1.clone(), file.ts, "in", &file.info);
            row.delivery_route = Some(route.delivery());
            temp.publish(&path).await.map_err(file_error)?;
            match db.store_direct_message(peer, &row).await {
                Ok(inserted) => {
                    if inserted {
                        ws::publish_incoming(state, peer, &row).await;
                    }
                    state
                        .files
                        .incoming
                        .lock()
                        .await
                        .retain(|(source, id, _), _| *source != peer || id != &key.1);
                    Ok(Some(StreamFrame::Complete))
                }
                Err(error) => {
                    let _ = tokio::fs::remove_file(&path).await;
                    Err(error)
                }
            }
        }
        StreamFrame::Abort => {
            incoming.remove(key);
            Ok(None)
        }
        _ => Ok(None),
    }
}

async fn received_file(
    db: &Database,
    peer: i64,
    id: &str,
    ts: i64,
    info: &FileInfo,
    path: &std::path::Path,
) -> Result<bool, String> {
    let Some(row) = db.get_message(peer, id).await else {
        return Ok(false);
    };
    if row.direction != "in" || row.ts != ts || row.kind != "file" {
        return Err("Message ID conflicts with existing history".into());
    }
    let Some(saved) = stored_file(&row) else {
        // Preserve the first copy or an existing deletion marker.
        return Ok(true);
    };
    if saved != *info {
        return Err("File metadata conflicts with existing history".into());
    }
    tokio::fs::try_exists(path).await.map_err(file_error)
}

#[tauri::command]
pub async fn save_streamed_file(
    peer: i64,
    id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let lifecycle = state.login_lifecycle.lock().await;
    let db = state.active_db().await?;
    let message = db
        .get_message(peer, &id)
        .await
        .ok_or("File is no longer in history")?;
    let info = stored_file(&message).ok_or("Invalid file entry")?;
    let path = file_path(
        &account_dir(&state).await?,
        peer,
        &id,
        message.direction == "out",
    );
    drop(lifecycle);
    let mut input = File::open(path)
        .await
        .map_err(|_| "File is not available on this device")?;
    let (tx, rx) = oneshot::channel();
    let filename = info.name;
    #[cfg(target_os = "windows")]
    let filename = filename.replace([':', '<', '>', '|', '*', '?', '"'], "_");
    state
        .app
        .dialog()
        .file()
        .set_file_name(filename)
        .save_file(move |path| {
            let _ = tx.send(path);
        });
    let Some(path) = rx.await.map_err(|_| "Save dialog closed")? else {
        return Ok(());
    };
    let path = path.into_path().map_err(|error| error.to_string())?;
    let directory = path.parent().ok_or("Choose a destination directory")?;
    let (mut output, temporary) = PartialFile::open(directory).await.map_err(file_error)?;
    tokio::io::copy(&mut input, &mut output)
        .await
        .map_err(file_error)?;
    output.sync_all().await.map_err(file_error)?;
    drop(output);
    temporary.publish(&path).await.map_err(file_error)
}

pub async fn remove_local_file(state: &AppState, peer: i64, id: &str, outgoing: bool) {
    if let Ok(root) = account_dir(state).await {
        let _ = tokio::fs::remove_file(file_path(&root, peer, id, outgoing)).await;
    }
}

pub async fn clear_peer_files(state: &AppState, peer: i64) {
    state.cancel_outgoing_file(|user| user == peer).await;
    state.files.close_peers(state, |user| user == peer).await;
    if let Ok(root) = account_dir(state).await {
        if let Ok(mut entries) = tokio::fs::read_dir(root).await {
            let prefix = format!("{peer}-");
            while let Ok(Some(entry)) = entries.next_entry().await {
                if entry.file_name().to_string_lossy().starts_with(&prefix) {
                    let _ = tokio::fs::remove_file(entry.path()).await;
                }
            }
        }
    }
}

fn file_error(error: std::io::Error) -> String {
    format!("File transfer: {error}")
}
