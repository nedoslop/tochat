use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
#[cfg(debug_assertions)]
use sha2::{Digest, Sha256};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, watch, Mutex, Semaphore};
use tokio::task::{self, JoinHandle};
use tokio::time::{self, Instant, MissedTickBehavior};

use super::attachment::{
    DirectAttachment, FileChunk, FileInbox, FileOutcome, CHUNK_BYTES, FILE_IDLE,
};
use super::text::{
    DirectMessage, TextChannel, TextFrame, MAX_DATAGRAM, MAX_TEST_TEXT_BYTES, QUEUE_FULL,
};
use super::{p2p_debug, random_nonce, Nonce, SecureLanProbe, ACK, PROBE};

use crate::stream_file::StreamPacket;

const PING: u8 = 3;
const PONG: u8 = 4;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);
const IDLE_TIMEOUT: Duration = Duration::from_secs(12);
const TEXT_INTERVAL: Duration = Duration::from_millis(50);
const RECEIPT_TIMEOUT: Duration = Duration::from_secs(6);

struct SendText {
    frame: TextFrame,
    receipt: Option<oneshot::Sender<()>>,
    result: oneshot::Sender<Result<(), &'static str>>,
}

struct PendingReceipt {
    confirmed: oneshot::Sender<()>,
    file: bool,
    #[cfg(debug_assertions)]
    hash: Option<[u8; 32]>,
}

#[cfg(debug_assertions)]
fn message_hash(message: &DirectMessage) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(message.id.as_bytes());
    hash.update(message.ts.to_be_bytes());
    hash.update(message.text.as_bytes());
    hash.finalize().into()
}

#[cfg(debug_assertions)]
fn log_message(stage: &str, from: SocketAddr, to: SocketAddr, hash: [u8; 32]) {
    eprintln!(
        "[p2p direct] message={stage} transport=udp from={from} to={to} sha256={}",
        hex::encode(hash),
    );
}

type AvailabilityChanged = dyn Fn() + Send + Sync;

struct SessionReady {
    text: AtomicBool,
    files: AtomicBool,
    streams: AtomicBool,
    file_routes_changed: watch::Sender<()>,
}

fn set_ready(ready: &AtomicBool, value: bool, notify: &AvailabilityChanged) {
    if ready.swap(value, Ordering::Relaxed) != value {
        notify();
    }
}

pub(super) enum DatagramSocket {
    Udp(UdpSocket),
    Turn(super::turn::TurnSocket),
}

impl From<UdpSocket> for DatagramSocket {
    fn from(socket: UdpSocket) -> Self {
        Self::Udp(socket)
    }
}

impl DatagramSocket {
    pub(super) fn local_addr(&self) -> std::io::Result<SocketAddr> {
        match self {
            Self::Udp(socket) => socket.local_addr(),
            Self::Turn(socket) => Ok(socket.address()),
        }
    }

    pub(super) async fn send_to(&self, data: &[u8], peer: SocketAddr) -> std::io::Result<usize> {
        match self {
            Self::Udp(socket) => socket.send_to(data, peer).await,
            Self::Turn(socket) => socket.send_to(data, peer).await,
        }
    }

    pub(super) async fn recv_from(
        &self,
        buffer: &mut [u8],
    ) -> std::io::Result<(usize, SocketAddr)> {
        match self {
            Self::Udp(socket) => socket.recv_from(buffer).await,
            Self::Turn(socket) => socket.recv_from(buffer).await,
        }
    }
}

pub struct DirectTransport {
    socket: DatagramSocket,
    address: SocketAddr,
    attempt: Nonce,
    attempts: HashSet<Nonce>,
    cipher: SecureLanProbe,
    route: DirectRoute,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectRoute {
    Lan,
    Internet,
    Turn,
}

const ROUTE_PREFERENCE: &[DirectRoute] =
    &[DirectRoute::Lan, DirectRoute::Internet, DirectRoute::Turn];

#[cfg(debug_assertions)]
impl DirectRoute {
    fn as_str(self) -> &'static str {
        match self {
            Self::Lan => "lan",
            Self::Internet => "internet",
            Self::Turn => "turn",
        }
    }
}

impl DirectTransport {
    pub(super) fn new(
        socket: impl Into<DatagramSocket>,
        address: SocketAddr,
        attempt: Nonce,
        routes: HashSet<(SocketAddr, Nonce)>,
        cipher: SecureLanProbe,
        route: DirectRoute,
    ) -> Self {
        // Simultaneous offers can produce two attempt IDs for the same route.
        let attempts = routes
            .into_iter()
            .filter_map(|(candidate, nonce)| (candidate == address).then_some(nonce))
            .collect();
        Self {
            socket: socket.into(),
            address,
            attempt,
            attempts,
            cipher,
            route,
        }
    }

    pub fn route(&self) -> DirectRoute {
        self.route
    }

    async fn maintain<F>(
        self,
        _peer: i64,
        mut outgoing: mpsc::Receiver<SendText>,
        ready: &SessionReady,
        file_capacity: &Arc<Semaphore>,
        availability_changed: &AvailabilityChanged,
        on_frame: impl Fn(TextFrame) -> F,
    ) -> &'static str
    where
        F: Future<Output = bool>,
    {
        let idle = time::sleep(IDLE_TIMEOUT);
        tokio::pin!(idle);
        let mut heartbeat = time::interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut challenge = None;
        let mut established = false;
        let mut receipts = HashMap::<String, PendingReceipt>::new();
        let mut files = FileInbox::default();
        #[cfg(debug_assertions)]
        let local = self.socket.local_addr().ok();
        let mut buffer = [0; MAX_DATAGRAM + 1];
        let clock = Instant::now();
        let mut text_tick = time::interval(TEXT_INTERVAL);
        text_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let Ok(mut text) = TextChannel::new() else {
            return "text_init_error";
        };

        loop {
            tokio::select! {
                _ = &mut idle => return match (established, text.ready()) {
                    (_, true) => "idle_timeout",
                    (true, false) => "no_text_handshake",
                    (false, false) => "no_heartbeat_reply",
                },
                _ = heartbeat.tick() => {
                    if challenge.is_none() {
                        let Ok(fresh) = random_nonce() else { return "entropy_error" };
                        challenge = Some(fresh);
                    }
                    let Some(frame) = challenge.and_then(|echo| self.cipher.seal(PING, self.attempt, echo)) else {
                        return "encryption_error";
                    };
                    let _ = self.socket.send_to(&frame, self.address).await;
                    if established {
                        if let Some(hello) = text.hello(&self.cipher.text) {
                            let _ = self.socket.send_to(&hello, self.address).await;
                        }
                    }
                }
                Some(request) = outgoing.recv() => {
                    receipts.retain(|_, receipt| !receipt.confirmed.is_closed());
                    let result = if receipts.len() >= 16 && request.receipt.is_some() {
                        Err("Too many direct messages are awaiting confirmation")
                    } else {
                        text.send(&request.frame)
                    };
                    if let (Ok(()), Some(confirmed)) = (result, request.receipt) {
                        match request.frame {
                            TextFrame::Message(message) => {
                                #[cfg(debug_assertions)]
                                let hash = local.map(|from| {
                                    let hash = message_hash(&message);
                                    log_message("queued", from, self.address, hash);
                                    hash
                                });
                                receipts.insert(message.id, PendingReceipt {
                                    confirmed,
                                    file: false,
                                    #[cfg(debug_assertions)]
                                    hash,
                                });
                            }
                            TextFrame::FileStart(offer) => {
                                receipts.insert(offer.id, PendingReceipt {
                                    confirmed,
                                    file: true,
                                    #[cfg(debug_assertions)]
                                    hash: None,
                                });
                            }
                            _ => {}
                        }
                    }
                    let _ = request.result.send(result);
                }
                _ = text_tick.tick(), if text.ready() => {
                    if let Some(id) = files.expire() {
                        let _ = text.send(&TextFrame::FileRejected { id });
                    }
                    match text.update(clock.elapsed().as_millis() as u32, &self.cipher.text) {
                        Ok(packets) => {
                            for packet in packets {
                                let _ = self.socket.send_to(&packet, self.address).await;
                            }
                        }
                        Err(reason) => return reason,
                    }
                }
                result = self.socket.recv_from(&mut buffer) => {
                    let (size, source) = match result {
                        Ok(packet) => packet,
                        Err(error) if matches!(error.kind(), ErrorKind::ConnectionReset | ErrorKind::ConnectionRefused) => continue,
                        Err(_) => return "socket_error",
                    };
                    if source != self.address {
                        continue;
                    }
                    if established && TextChannel::is_frame(&buffer[..size]) {
                        let was_ready = text.ready();
                        let mut received = Vec::new();
                        let reply = match text.receive(&self.cipher.text, &buffer[..size], |frame| received.push(frame)) {
                            Ok(reply) => reply,
                            Err(reason) => return reason,
                        };
                        if !was_ready && text.ready() {
                            idle.as_mut().reset(Instant::now() + IDLE_TIMEOUT);
                            // Older clients ignore this frame while still acknowledging KCP.
                            if let Err(reason) = text.send(&TextFrame::FileSupport) {
                                return reason;
                            }
                            if let Err(reason) = text.send(&TextFrame::StreamSupport) {
                                return reason;
                            }
                            set_ready(&ready.text, true, availability_changed);
                            p2p_debug!("[p2p direct] peer={_peer} text=ready route={}", self.route.as_str());
                        }
                        if let Some(reply) = reply {
                            let _ = self.socket.send_to(&reply, self.address).await;
                        }
                        for frame in received {
                            #[cfg(debug_assertions)]
                            let hash = match (&frame, local) {
                                (TextFrame::Message(message), Some(_)) => Some(message_hash(message)),
                                _ => None,
                            };
                            let message_id = match &frame {
                                TextFrame::Receipt { id } => {
                                    let receipt = receipts.remove(id);
                                    let recorded = on_frame(frame).await;
                                    if let Some(receipt) = receipt.filter(|_| recorded) {
                                        #[cfg(debug_assertions)]
                                        if let (Some(from), Some(hash)) = (local, receipt.hash) {
                                            log_message("delivered", from, source, hash);
                                        }
                                        let _ = receipt.confirmed.send(());
                                    }
                                    continue;
                                }
                                TextFrame::Message(message) => Some(message.id.clone()),
                                TextFrame::Test { .. } => None,
                                TextFrame::StreamSupport => {
                                    if !ready.streams.swap(true, Ordering::Relaxed) {
                                        ready.file_routes_changed.send_replace(());
                                    }
                                    continue;
                                }
                                TextFrame::Stream(_) => None,
                                TextFrame::FileSupport => {
                                    if !ready.files.swap(true, Ordering::Relaxed) {
                                        ready.file_routes_changed.send_replace(());
                                    }
                                    continue;
                                }
                                TextFrame::FileRejected { id } => {
                                    if receipts.get(id).is_some_and(|receipt| receipt.file) {
                                        receipts.remove(id);
                                    }
                                    continue;
                                }
                                TextFrame::FileAbort { id } => {
                                    files.abort(id);
                                    continue;
                                }
                                TextFrame::FileStart(_) | TextFrame::FileData(_) => {
                                    let outcome = match frame {
                                        TextFrame::FileStart(offer) => files.start(offer, file_capacity),
                                        TextFrame::FileData(chunk) => files.append(chunk),
                                        _ => unreachable!(),
                                    };
                                    match outcome {
                                        FileOutcome::Complete(file, _reservation) => {
                                            let id = file.offer.id.clone();
                                            let response = if on_frame(TextFrame::FileReceived(file)).await {
                                                TextFrame::Receipt { id }
                                            } else {
                                                TextFrame::FileRejected { id }
                                            };
                                            let _ = text.send(&response);
                                        }
                                        FileOutcome::Rejected(id) => {
                                            let _ = text.send(&TextFrame::FileRejected { id });
                                        }
                                        FileOutcome::Pending => {}
                                    }
                                    continue;
                                }
                                TextFrame::FileReceived(_) => continue,
                            };
                            if let (true, Some(id)) = (on_frame(frame).await, message_id) {
                                #[cfg(debug_assertions)]
                                if let (Some(to), Some(hash)) = (local, hash) {
                                    log_message("received", source, to, hash);
                                }
                                let _receipt_result = text.send(&TextFrame::Receipt { id });
                                #[cfg(debug_assertions)]
                                if _receipt_result.is_err() {
                                    eprintln!("[p2p direct] peer={_peer} text=receipt_not_queued");
                                }
                            }
                        }
                        continue;
                    }
                    let Some((kind, attempt, echo)) = self.cipher.open(&buffer[..size]) else { continue };
                    if !self.attempts.contains(&attempt) {
                        continue;
                    }
                    match kind {
                        // The other device may still be completing its probe.
                        PROBE | PING => {
                            let reply = if kind == PROBE { ACK } else { PONG };
                            let Some(frame) = self.cipher.seal(reply, attempt, echo) else {
                                return "encryption_error";
                            };
                            let _ = self.socket.send_to(&frame, self.address).await;
                        }
                        PONG if attempt == self.attempt && challenge == Some(echo) => {
                            challenge = None;
                            // During setup, a heartbeat alone must not extend
                            // the deadline for opening the text channel.
                            if text.ready() {
                                idle.as_mut().reset(Instant::now() + IDLE_TIMEOUT);
                            }
                            if !established {
                                established = true;
                                p2p_debug!("[p2p direct] peer={_peer} session=established");
                                if let Some(hello) = text.hello(&self.cipher.text) {
                                    let _ = self.socket.send_to(&hello, self.address).await;
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

pub struct DirectSessions {
    sessions: Arc<Mutex<HashMap<(i64, DirectRoute), Session>>>,
    availability_changed: Arc<AvailabilityChanged>,
    incoming_files: Arc<Semaphore>,
    file_routes_changed: watch::Sender<()>,
}

#[cfg(test)]
impl Default for DirectSessions {
    fn default() -> Self {
        Self::new(|| {})
    }
}

struct Session {
    task: JoinHandle<()>,
    outgoing: DirectSender,
    ready: Arc<SessionReady>,
}

impl Session {
    fn is_ready(&self) -> bool {
        self.ready.text.load(Ordering::Relaxed)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
pub struct DirectSender(mpsc::Sender<SendText>);

impl DirectSender {
    async fn submit(
        &self,
        frame: TextFrame,
        receipt: Option<oneshot::Sender<()>>,
    ) -> Result<(), &'static str> {
        let (result, response) = oneshot::channel();
        self.0
            .try_send(SendText {
                frame,
                receipt,
                result,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => QUEUE_FULL,
                mpsc::error::TrySendError::Closed(_) => "The direct session was closed",
            })?;
        response
            .await
            .map_err(|_| "The direct session was closed")?
    }

    pub async fn queue_message(&self, message: DirectMessage) -> Option<oneshot::Receiver<()>> {
        let (receipt, confirmed) = oneshot::channel();
        self.submit(TextFrame::Message(message), Some(receipt))
            .await
            .ok()?;
        Some(confirmed)
    }

    async fn submit_file_frame(&self, frame: TextFrame) -> Result<(), &'static str> {
        time::timeout(FILE_IDLE, async {
            loop {
                match self.submit(frame.clone(), None).await {
                    Err(QUEUE_FULL) => time::sleep(TEXT_INTERVAL).await,
                    result => return result,
                }
            }
        })
        .await
        .map_err(|_| "File transfer stopped making progress")?
    }

    pub fn same_session(&self, other: &Self) -> bool {
        self.0.same_channel(&other.0)
    }

    pub fn queue_stream_reply(&self, packet: StreamPacket) {
        let (result, _) = oneshot::channel();
        let _ = self.0.try_send(SendText {
            frame: TextFrame::Stream(packet),
            receipt: None,
            result,
        });
    }

    pub async fn send_stream(&self, packet: StreamPacket) -> Result<(), &'static str> {
        self.submit_file_frame(TextFrame::Stream(packet)).await
    }

    pub async fn abort_file(&self, id: &str) {
        let _ = time::timeout(
            Duration::from_secs(1),
            self.submit_file_frame(TextFrame::FileAbort { id: id.into() }),
        )
        .await;
    }

    pub async fn send_attachment(
        &self,
        file: &DirectAttachment,
        mut progress: impl FnMut(usize),
    ) -> FileAttempt {
        let (receipt, mut confirmed) = oneshot::channel();
        let start = self.submit(TextFrame::FileStart(file.offer.clone()), Some(receipt));
        if !matches!(time::timeout(FILE_IDLE, start).await, Ok(Ok(()))) {
            self.abort_file(&file.offer.id).await;
            return FileAttempt::NotStarted;
        }
        let transfer = async {
            let mut offset = 0;
            for bytes in file.bytes.chunks(CHUNK_BYTES) {
                self.submit_file_frame(TextFrame::FileData(FileChunk::new(
                    &file.offer.id,
                    offset,
                    bytes,
                )))
                .await?;
                offset += bytes.len();
                progress(offset);
            }
            Ok::<(), &'static str>(())
        };
        let result = tokio::select! {
            result = &mut confirmed => result.is_ok(),
            result = transfer => result.is_ok() && matches!(time::timeout(FILE_IDLE, confirmed).await, Ok(Ok(()))),
        };
        if result {
            FileAttempt::Confirmed
        } else {
            self.abort_file(&file.offer.id).await;
            FileAttempt::Interrupted
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileAttempt {
    NotStarted,
    Interrupted,
    Confirmed,
}

/// Try each route at most once, looking up currently ready routes before
/// every attempt. Returns whether any route accepted the message.
pub async fn send_direct_text<F>(message: DirectMessage, ready_routes: impl Fn() -> F) -> bool
where
    F: Future<Output = Vec<(DirectRoute, DirectSender)>>,
{
    let mut attempted = false;
    let mut tried = HashSet::new();
    while let Some((route, sender)) = ready_routes()
        .await
        .into_iter()
        .find(|(route, _)| !tried.contains(route))
    {
        tried.insert(route);
        let Some(receipt) = sender.queue_message(message.clone()).await else {
            continue;
        };
        attempted = true;
        if matches!(time::timeout(RECEIPT_TIMEOUT, receipt).await, Ok(Ok(()))) {
            break;
        }
    }
    attempted
}

impl DirectSessions {
    pub fn new(availability_changed: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            sessions: Arc::new(Mutex::new(HashMap::new())),
            availability_changed: Arc::new(availability_changed),
            incoming_files: Arc::new(Semaphore::new(2)),
            file_routes_changed: watch::channel(()).0,
        }
    }

    pub async fn has_session(&self, peer: i64, route: DirectRoute) -> bool {
        self.sessions.lock().await.contains_key(&(peer, route))
    }

    pub async fn has_ready_session(&self, peer: i64) -> bool {
        let sessions = self.sessions.lock().await;
        ROUTE_PREFERENCE
            .iter()
            .any(|&route| sessions.get(&(peer, route)).is_some_and(Session::is_ready))
    }

    pub async fn can_probe(&self, peer: i64, route: DirectRoute) -> bool {
        let sessions = self.sessions.lock().await;
        for &candidate in ROUTE_PREFERENCE {
            let session = sessions.get(&(peer, candidate));
            // Avoid a second probe on this route while it is connecting.
            if candidate == route {
                return session.is_none();
            }
            if session.is_some_and(Session::is_ready) {
                return false;
            }
        }
        true
    }

    pub async fn start<F>(
        &self,
        peer: i64,
        transport: DirectTransport,
        on_frame: impl Fn(TextFrame) -> F + Send + 'static,
    ) where
        F: Future<Output = bool> + Send,
    {
        self.install(peer, transport, on_frame, true).await;
    }

    pub async fn start_if_absent<F>(
        &self,
        peer: i64,
        transport: DirectTransport,
        on_frame: impl Fn(TextFrame) -> F + Send + 'static,
    ) where
        F: Future<Output = bool> + Send,
    {
        self.install(peer, transport, on_frame, false).await;
    }

    async fn install<F>(
        &self,
        peer: i64,
        transport: DirectTransport,
        on_frame: impl Fn(TextFrame) -> F + Send + 'static,
        replace: bool,
    ) where
        F: Future<Output = bool> + Send,
    {
        let mut sessions = self.sessions.lock().await;
        let route = transport.route;
        let key = (peer, route);
        if !replace && sessions.contains_key(&key) {
            return;
        }
        let registry = Arc::downgrade(&self.sessions);
        let (outgoing, receiver) = mpsc::channel(4);
        let ready = Arc::new(SessionReady {
            text: AtomicBool::new(false),
            files: AtomicBool::new(false),
            streams: AtomicBool::new(false),
            file_routes_changed: self.file_routes_changed.clone(),
        });
        let task_ready = ready.clone();
        let availability_changed = self.availability_changed.clone();
        let incoming_files = self.incoming_files.clone();
        p2p_debug!("[p2p direct] peer={peer} session=connecting");
        let task = tokio::spawn(async move {
            let _reason = transport
                .maintain(
                    peer,
                    receiver,
                    &task_ready,
                    &incoming_files,
                    &*availability_changed,
                    on_frame,
                )
                .await;
            if let Some(registry) = registry.upgrade() {
                let mut sessions = registry.lock().await;
                if sessions
                    .get(&key)
                    .is_some_and(|session| session.task.id() == task::id())
                {
                    sessions.remove(&key);
                    set_ready(&task_ready.text, false, &*availability_changed);
                    p2p_debug!("[p2p direct] peer={peer} session=closed reason={_reason}");
                }
            }
        });
        if let Some(old) = sessions.insert(
            key,
            Session {
                task,
                outgoing: DirectSender(outgoing),
                ready,
            },
        ) {
            p2p_debug!("[p2p direct] peer={peer} session=replaced");
            if old.is_ready() {
                (self.availability_changed)();
            }
        }
    }

    pub async fn message_senders(&self, peer: i64) -> Vec<(DirectRoute, DirectSender)> {
        self.ready_senders(peer, false).await
    }

    pub fn watch_file_routes(&self) -> watch::Receiver<()> {
        self.file_routes_changed.subscribe()
    }

    pub async fn stream_senders(&self, peer: i64) -> Vec<(DirectRoute, DirectSender)> {
        let sessions = self.sessions.lock().await;
        ROUTE_PREFERENCE
            .iter()
            .filter_map(|&route| {
                let session = sessions.get(&(peer, route))?;
                session
                    .ready
                    .streams
                    .load(Ordering::Relaxed)
                    .then(|| (route, session.outgoing.clone()))
            })
            .collect()
    }

    pub async fn file_senders(&self, peer: i64) -> Vec<(DirectRoute, DirectSender)> {
        self.ready_senders(peer, true).await
    }

    pub async fn next_file_sender(
        &self,
        peer: i64,
        tried: &[DirectSender],
    ) -> Option<(DirectRoute, DirectSender)> {
        self.file_senders(peer)
            .await
            .into_iter()
            .find(|(_, sender)| !tried.iter().any(|old| sender.0.same_channel(&old.0)))
    }

    pub async fn wait_for_file_sender(&self, peer: i64, tried: &[DirectSender]) {
        let mut routes = self.file_routes_changed.subscribe();
        loop {
            if self.next_file_sender(peer, tried).await.is_some() {
                return;
            }
            if routes.changed().await.is_err() {
                return;
            }
        }
    }

    async fn ready_senders(&self, peer: i64, file: bool) -> Vec<(DirectRoute, DirectSender)> {
        let sessions = self.sessions.lock().await;
        ROUTE_PREFERENCE
            .iter()
            .copied()
            .filter_map(|route| {
                sessions
                    .get(&(peer, route))
                    .filter(|session| {
                        session.is_ready() && (!file || session.ready.files.load(Ordering::Relaxed))
                    })
                    .map(|session| (route, session.outgoing.clone()))
            })
            .collect()
    }

    #[cfg(test)]
    async fn message_sender(&self, peer: i64) -> Option<DirectSender> {
        self.message_senders(peer)
            .await
            .into_iter()
            .next()
            .map(|(_, sender)| sender)
    }

    pub async fn ready_peers(&self) -> Vec<(i64, DirectRoute)> {
        let sessions = self.sessions.lock().await;
        let mut routes = HashMap::new();
        // Insert lower-priority routes first so LAN overrides Internet.
        for &route in ROUTE_PREFERENCE.iter().rev() {
            for (&(peer, candidate), session) in &*sessions {
                if route == candidate && session.is_ready() {
                    routes.insert(peer, route);
                }
            }
        }
        routes.into_iter().collect()
    }

    pub async fn send_test_text(&self, peer: i64, text: String) -> Result<(), String> {
        if text.trim().is_empty() || text.len() > MAX_TEST_TEXT_BYTES {
            return Err(format!(
                "Enter between 1 and {MAX_TEST_TEXT_BYTES} bytes of text"
            ));
        }
        let outgoing = self
            .message_senders(peer)
            .await
            .into_iter()
            .next()
            .map(|(_, sender)| sender)
            .ok_or("Direct text is not ready on both devices")?;
        outgoing
            .submit(TextFrame::Test { text }, None)
            .await
            .map_err(str::to_owned)
    }

    pub async fn close_matching(&self, matches: impl Fn(i64) -> bool) {
        let mut removed_ready = false;
        self.sessions.lock().await.retain(|&(peer, _), session| {
            if !matches(peer) {
                return true;
            }
            removed_ready |= session.is_ready();
            p2p_debug!("[p2p direct] peer={peer} session=closed reason=local");
            false
        });
        if removed_ready {
            (self.availability_changed)();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future;
    use std::path::Path;

    use super::*;
    use crate::db::{Database, DeliveryRoute, LocalMsg};
    use crate::p2p::AttachmentKind;
    use crate::util::random_id;

    async fn transport_pair(route: DirectRoute) -> (DirectTransport, DirectTransport) {
        let alice = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let bob = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let alice_address = alice.local_addr().unwrap();
        let bob_address = bob.local_addr().unwrap();
        let alice_attempt = [1; 16];
        let bob_attempt = [2; 16];
        (
            DirectTransport::new(
                alice,
                bob_address,
                alice_attempt,
                HashSet::from([(bob_address, alice_attempt), (bob_address, bob_attempt)]),
                SecureLanProbe::new(&[3; 32], 10, 20),
                route,
            ),
            DirectTransport::new(
                bob,
                alice_address,
                bob_attempt,
                HashSet::from([(alice_address, alice_attempt), (alice_address, bob_attempt)]),
                SecureLanProbe::new(&[3; 32], 20, 10),
                route,
            ),
        )
    }

    #[tokio::test]
    #[ignore = "streams more than 16 MiB over the real UDP transport"]
    async fn streamed_file_crosses_a_part_boundary_over_lan() {
        use crate::stream_file::{
            decode_block, FileInfo, FileSink, StreamFrame, DIRECT_BLOCK, PART_BYTES,
        };
        use base64::{engine::general_purpose::STANDARD, Engine};
        use sha2::{Digest, Sha256};

        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let (left, right) = transport_pair(DirectRoute::Lan).await;
        let (alice_rx, mut acks) = mpsc::channel(8);
        let (bob_rx, mut received) = mpsc::channel(8);
        let (at_alice, at_bob) = (alice_rx.clone(), bob_rx.clone());
        tokio::join!(
            alice.start(20, left, move |frame| {
                let queue = at_alice.clone();
                async move {
                    if let TextFrame::Stream(packet) = frame {
                        return queue.send(packet.frame).await.is_ok();
                    }
                    false
                }
            }),
            bob.start(10, right, move |frame| {
                let queue = at_bob.clone();
                async move {
                    if let TextFrame::Stream(packet) = frame {
                        return queue.send(packet).await.is_ok();
                    }
                    false
                }
            }),
        );

        async fn sender(sessions: &DirectSessions, peer: i64) -> DirectSender {
            loop {
                if let Some((_, sender)) = sessions.stream_senders(peer).await.into_iter().next() {
                    return sender;
                }
                time::sleep(Duration::from_millis(25)).await;
            }
        }

        let root = std::env::temp_dir().join(format!(
            "tochat-large-lan-{}",
            hex::encode(random_id().as_bytes())
        ));
        let length = PART_BYTES + 17;
        let target = root.join("received.bin");
        time::timeout(Duration::from_secs(180), async {
            let (send, reply) = tokio::join!(sender(&alice, 20), sender(&bob, 10));
            let (id, attempt) = (random_id(), random_id());
            let frame = |frame| StreamPacket {
                id: id.clone(),
                attempt: attempt.clone(),
                frame,
            };
            tokio::join!(
                async {
                    send.send_stream(frame(StreamFrame::Open {
                        ts: 1,
                        info: FileInfo::new("prepared.bin".into(), length).unwrap(),
                    }))
                    .await
                    .unwrap();
                    assert!(matches!(
                        acks.recv().await,
                        Some(StreamFrame::Ack { offset: 0 })
                    ));
                    let bytes = [13; DIRECT_BLOCK];
                    let mut digest = Sha256::new();
                    for offset in (0..length).step_by(DIRECT_BLOCK) {
                        let data = &bytes[..(length - offset).min(DIRECT_BLOCK as u64) as usize];
                        send.send_stream(frame(StreamFrame::Data {
                            offset,
                            data: STANDARD.encode(data),
                        }))
                        .await
                        .unwrap();
                        digest.update(data);
                        let next = offset + data.len() as u64;
                        if next % PART_BYTES == 0 || next == length {
                            let ack = acks.recv().await;
                            assert!(
                                matches!(ack, Some(StreamFrame::Ack { offset }) if offset == next)
                            );
                        }
                    }
                    send.send_stream(frame(StreamFrame::End {
                        digest: digest.finalize().into(),
                    }))
                    .await
                    .unwrap();
                    assert!(matches!(acks.recv().await, Some(StreamFrame::Complete)));
                },
                async {
                    let opening = received.recv().await.unwrap();
                    let StreamFrame::Open { info, .. } = opening.frame else {
                        panic!("wrong opening frame")
                    };
                    let mut sink = FileSink::new(&root, info.size).await.unwrap();
                    reply.queue_stream_reply(frame(StreamFrame::Ack { offset: 0 }));
                    loop {
                        let packet = received.recv().await.unwrap();
                        assert_eq!(packet.id, id);
                        assert_eq!(packet.attempt, attempt);
                        match packet.frame {
                            StreamFrame::Data { offset, data } => {
                                let bytes = decode_block(&data, DIRECT_BLOCK).unwrap();
                                sink.append(offset, &bytes).await.unwrap();
                                let offset = sink.count();
                                if offset % PART_BYTES == 0 || offset == info.size {
                                    reply.queue_stream_reply(frame(StreamFrame::Ack { offset }));
                                }
                            }
                            StreamFrame::End { digest } => {
                                sink.finish(Some(digest))
                                    .await
                                    .unwrap()
                                    .publish(&target)
                                    .await
                                    .unwrap();
                                reply.queue_stream_reply(frame(StreamFrame::Complete));
                                break;
                            }
                            other => panic!("unexpected stream frame: {other:?}"),
                        }
                    }
                }
            );
        })
        .await
        .unwrap();
        assert_eq!(tokio::fs::metadata(target).await.unwrap().len(), length);
        tokio::fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn encrypted_lan_attachments_deliver_offline_and_deduplicate_retries() {
        use base64::{engine::general_purpose::STANDARD, Engine};

        async fn receive(db: Database, peer: i64, frame: TextFrame) -> bool {
            match frame {
                TextFrame::FileReceived(file) => {
                    let mut row = LocalMsg::new_text(
                        file.offer.id.clone(),
                        file.offer.ts,
                        "in",
                        file.payload(),
                    );
                    row.kind = file.offer.kind.as_str().into();
                    row.delivery_route = Some(DeliveryRoute::Lan);
                    db.store_direct_message(peer, &row).await.is_ok()
                }
                TextFrame::Receipt { id } => db
                    .confirm_direct_delivery(peer, &id, DeliveryRoute::Lan)
                    .await
                    .is_ok(),
                _ => false,
            }
        }

        async fn file_sender(sessions: &DirectSessions, peer: i64) -> DirectSender {
            loop {
                if let Some((DirectRoute::Lan, sender)) =
                    sessions.file_senders(peer).await.into_iter().next()
                {
                    return sender;
                }
                time::sleep(Duration::from_millis(25)).await;
            }
        }

        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let alice_db = Database::open(Path::new(":memory:")).unwrap();
        let bob_db = Database::open(Path::new(":memory:")).unwrap();
        let alice_store = alice_db.clone();
        let bob_store = bob_db.clone();
        let (left, right) = transport_pair(DirectRoute::Lan).await;
        tokio::join!(
            alice.start(20, left, move |frame| receive(
                alice_store.clone(),
                20,
                frame
            )),
            bob.start(10, right, move |frame| receive(
                bob_store.clone(),
                10,
                frame
            )),
        );

        time::timeout(Duration::from_secs(15), async {
            let (left, right) = tokio::join!(file_sender(&alice, 20), file_sender(&bob, 10));
            let bytes: Vec<_> = (0..3 * CHUNK_BYTES + 19).map(|index| (index % 211) as u8).collect();
            for (sender, outgoing, to, incoming, from, sample) in [
                (left, &alice_db, 20, &bob_db, 10, bytes.as_slice()),
                (right, &bob_db, 10, &alice_db, 20, &[][..]),
            ] {
                let id = random_id();
                let payload = serde_json::json!({
                    "name": "tochat-sample.bin",
                    "data": format!("data:application/octet-stream;base64,{}", STANDARD.encode(sample)),
                })
                .to_string();
                let file = DirectAttachment::from_payload(id.clone(), 1, AttachmentKind::File, &payload)
                    .unwrap();
                let mut row = LocalMsg::new_text(id.clone(), 1, "out", payload);
                row.kind = "file".into();
                row.direct_pending = true;
                assert!(outgoing.store_direct_message(to, &row).await.unwrap());
                if sample.len() > CHUNK_BYTES {
                    sender
                        .submit_file_frame(TextFrame::FileStart(file.offer.clone()))
                        .await
                        .unwrap();
                    sender
                        .submit_file_frame(TextFrame::FileData(FileChunk::new(
                            &id,
                            0,
                            &sample[..CHUNK_BYTES],
                        )))
                        .await
                        .unwrap();
                    sender.abort_file(&id).await;
                }
                for _ in 0..2 {
                    let mut queued = 0;
                    assert_eq!(
                        sender.send_attachment(&file, |sent| queued = sent).await,
                        FileAttempt::Confirmed,
                    );
                    assert_eq!(queued, sample.len());
                    let saved = outgoing.get_message(to, &id).await.unwrap();
                    assert_eq!(saved.delivery_route, Some(DeliveryRoute::Lan));
                    assert!(!saved.direct_pending);
                }
                let saved: Vec<_> = incoming
                    .get_messages(from, None, None)
                    .await
                    .into_iter()
                    .filter(|message| message.direction == "in")
                    .collect();
                assert_eq!(saved.len(), 1);
                assert_eq!(saved[0].id, id);
                assert_eq!(saved[0].kind, "file");
                assert_eq!(saved[0].delivery_route, Some(DeliveryRoute::Lan));
                assert_eq!(crate::util::decode_payload_bytes(&saved[0].payload).unwrap(), sample);
            }
        })
        .await
        .expect("encrypted attachments and delivery receipts without a server");
    }

    #[tokio::test]
    async fn attachment_waits_for_a_replacement_session_and_keeps_its_id() {
        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let db = Database::open(Path::new(":memory:")).unwrap();
        let receiver = |confirm: bool| {
            let db = db.clone();
            move |frame| {
                let db = db.clone();
                async move {
                    if let TextFrame::FileReceived(file) = frame {
                        let mut row = LocalMsg::new_text(
                            file.offer.id.clone(),
                            file.offer.ts,
                            "in",
                            file.payload(),
                        );
                        row.kind = "file".into();
                        assert_eq!(db.store_direct_message(10, &row).await.unwrap(), !confirm);
                        return confirm;
                    }
                    false
                }
            }
        };
        let id = random_id();
        let payload =
            r#"{"name":"attachment.bin","data":"data:application/octet-stream;base64,Y2hhdA=="}"#;
        let file =
            DirectAttachment::from_payload(id.clone(), 42, AttachmentKind::File, payload).unwrap();

        time::timeout(Duration::from_secs(18), async {
            let (left, right) = transport_pair(DirectRoute::Lan).await;
            tokio::join!(
                alice.start(20, left, |_| future::ready(true)),
                bob.start(10, right, receiver(false)),
            );
            alice.wait_for_file_sender(20, &[]).await;
            let (_, sender) = alice.next_file_sender(20, &[]).await.unwrap();
            assert_eq!(
                sender.send_attachment(&file, |_| {}).await,
                FileAttempt::Interrupted
            );
            let tried = [sender];
            assert!(time::timeout(
                Duration::from_millis(100),
                alice.wait_for_file_sender(20, &tried)
            )
            .await
            .is_err());

            tokio::join!(
                alice.close_matching(|peer| peer == 20),
                bob.close_matching(|peer| peer == 10),
            );
            tokio::join!(alice.wait_for_file_sender(20, &tried), async {
                time::sleep(Duration::from_millis(100)).await;
                let (left, right) = transport_pair(DirectRoute::Lan).await;
                tokio::join!(
                    alice.start(20, left, |_| future::ready(true)),
                    bob.start(10, right, receiver(true)),
                );
            });
            let (route, sender) = alice.next_file_sender(20, &tried).await.unwrap();
            assert_eq!(route, DirectRoute::Lan);
            assert_eq!(
                sender.send_attachment(&file, |_| {}).await,
                FileAttempt::Confirmed
            );
        })
        .await
        .unwrap();

        let saved = db.get_messages(10, None, None).await;
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].id, id);
        assert_eq!(saved[0].ts, 42);
        assert_eq!(
            crate::util::decode_payload_bytes(&saved[0].payload).unwrap(),
            b"chat"
        );
    }

    #[tokio::test]
    async fn direct_lan_sessions_deliver_encrypted_text() {
        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let (alice_transport, bob_transport) = transport_pair(DirectRoute::Lan).await;
        let (alice_received, mut from_bob) = mpsc::unbounded_channel();
        let (bob_received, mut from_alice) = mpsc::unbounded_channel();
        tokio::join!(
            alice.start(20, alice_transport, move |frame| {
                if let TextFrame::Test { text } = frame {
                    let _ = alice_received.send(text);
                }
                future::ready(true)
            }),
            bob.start(10, bob_transport, move |frame| {
                if let TextFrame::Test { text } = frame {
                    let _ = bob_received.send(text);
                }
                future::ready(true)
            }),
        );

        async fn send_when_ready(sessions: &DirectSessions, peer: i64, text: &str) {
            loop {
                match sessions.send_test_text(peer, text.to_owned()).await {
                    Ok(()) => return,
                    Err(error) if error == "Direct text is not ready on both devices" => {
                        time::sleep(Duration::from_millis(25)).await;
                    }
                    Err(error) => panic!("unexpected send error: {error}"),
                }
            }
        }

        time::timeout(Duration::from_secs(8), async {
            tokio::join!(
                send_when_ready(&alice, 20, "Привет"),
                send_when_ready(&bob, 10, "Hello"),
            );
            assert_eq!(from_alice.recv().await.as_deref(), Some("Привет"));
            assert_eq!(from_bob.recv().await.as_deref(), Some("Hello"));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn chat_receipts_follow_storage_and_retries_keep_one_history_row() {
        async fn receive(
            db: Database,
            peer: i64,
            events: mpsc::UnboundedSender<String>,
            frame: TextFrame,
        ) -> bool {
            let message = match frame {
                TextFrame::Message(message) => message,
                TextFrame::Receipt { id } => {
                    return db
                        .confirm_direct_delivery(peer, &id, DeliveryRoute::Internet)
                        .await
                        .is_ok()
                }
                _ => return false,
            };
            let mut row = LocalMsg::new_text(message.id, message.ts, "in", message.text);
            row.delivery_route = Some(DeliveryRoute::Internet);
            match db.store_direct_message(peer, &row).await {
                Ok(inserted) => {
                    if inserted {
                        events.send(row.id).unwrap();
                    }
                    true
                }
                Err(_) => false,
            }
        }

        async fn wait_for_sender(sessions: &DirectSessions, peer: i64) -> DirectSender {
            loop {
                if let Some(sender) = sessions.message_sender(peer).await {
                    return sender;
                }
                time::sleep(Duration::from_millis(25)).await;
            }
        }

        let (availability, mut alice_availability) = mpsc::unbounded_channel();
        let alice = DirectSessions::new(move || {
            let _ = availability.send(());
        });
        let bob = DirectSessions::default();
        let alice_db = Database::open(Path::new(":memory:")).unwrap();
        let bob_db = Database::open(Path::new(":memory:")).unwrap();
        let (alice_transport, bob_transport) = transport_pair(DirectRoute::Internet).await;
        let (alice_events, mut from_bob) = mpsc::unbounded_channel();
        let (bob_events, mut from_alice) = mpsc::unbounded_channel();
        let alice_store = alice_db.clone();
        let bob_store = bob_db.clone();
        tokio::join!(
            alice.start(20, alice_transport, move |frame| {
                receive(alice_store.clone(), 20, alice_events.clone(), frame)
            }),
            bob.start(10, bob_transport, move |frame| {
                receive(bob_store.clone(), 10, bob_events.clone(), frame)
            }),
        );

        time::timeout(Duration::from_secs(8), async {
            let (alice_sender, bob_sender) =
                tokio::join!(wait_for_sender(&alice, 20), wait_for_sender(&bob, 10));
            assert_eq!(alice_availability.recv().await, Some(()));
            assert_eq!(alice.ready_peers().await, vec![(20, DirectRoute::Internet)]);
            let alice_message = DirectMessage {
                id: random_id(),
                ts: 100,
                text: "Привет".into(),
            };
            let bob_message = DirectMessage {
                id: random_id(),
                ts: 200,
                text: "Hello ".repeat(1100),
            };
            for (db, peer, message) in
                [(&alice_db, 20, &alice_message), (&bob_db, 10, &bob_message)]
            {
                let mut local =
                    LocalMsg::new_text(message.id.clone(), message.ts, "out", message.text.clone());
                local.direct_pending = true;
                assert!(db.store_direct_message(peer, &local).await.unwrap());
            }
            let (to_bob, to_alice) = tokio::join!(
                alice_sender.queue_message(alice_message.clone()),
                bob_sender.queue_message(bob_message.clone()),
            );
            to_bob.unwrap().await.unwrap();
            to_alice.unwrap().await.unwrap();
            assert_eq!(
                from_alice.recv().await.as_deref(),
                Some(alice_message.id.as_str())
            );
            assert_eq!(
                from_bob.recv().await.as_deref(),
                Some(bob_message.id.as_str())
            );
            assert_eq!(
                alice_db
                    .get_message(20, &bob_message.id)
                    .await
                    .unwrap()
                    .payload,
                bob_message.text
            );
            assert_eq!(
                bob_db
                    .get_message(10, &alice_message.id)
                    .await
                    .unwrap()
                    .payload,
                "Привет"
            );

            for (db, peer) in [(&alice_db, 20), (&bob_db, 10)] {
                let rows = db.get_messages(peer, None, None).await;
                assert_eq!(rows.len(), 2);
                for row in rows {
                    assert_eq!(row.delivery_route, Some(DeliveryRoute::Internet));
                    assert!(!row.direct_pending);
                }
            }

            let mut conflicting = alice_message.clone();
            conflicting.ts += 1;
            let receipt = alice_sender.queue_message(conflicting).await.unwrap();
            assert!(time::timeout(Duration::from_millis(300), receipt)
                .await
                .is_err());

            let repeated = alice_sender.queue_message(alice_message).await.unwrap();
            repeated.await.unwrap();
            assert_eq!(bob_db.get_messages(10, None, None).await.len(), 2);
            assert!(from_alice.try_recv().is_err());

            alice.close_matching(|peer| peer == 20).await;
            assert_eq!(alice_availability.recv().await, Some(()));
            assert!(alice.ready_peers().await.is_empty());
            assert!(alice.message_sender(20).await.is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn chat_prefers_lan_then_internet_then_turn() {
        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let (received, mut incoming) = mpsc::unbounded_channel();
        let start_routes = |alice_route, bob_route, route| {
            let tx = received.clone();
            let alice = &alice;
            let bob = &bob;
            async move {
                tokio::join!(
                    alice.start_if_absent(20, alice_route, |_| future::ready(true)),
                    bob.start_if_absent(10, bob_route, move |frame| {
                        if let TextFrame::Message(message) = frame {
                            let _ = tx.send((route, message.id));
                        }
                        future::ready(true)
                    }),
                );
            }
        };
        let send = |expected| {
            let alice = &alice;
            async move {
                let (route, sender) = loop {
                    if let Some((route, sender)) =
                        alice.message_senders(20).await.into_iter().next()
                    {
                        if route == expected {
                            break (route, sender);
                        }
                    }
                    time::sleep(Duration::from_millis(25)).await;
                };
                assert_eq!(alice.ready_peers().await, vec![(20, route)]);
                let id = random_id();
                sender
                    .queue_message(DirectMessage {
                        id: id.clone(),
                        ts: 1,
                        text: "route test".into(),
                    })
                    .await
                    .unwrap()
                    .await
                    .unwrap();
                id
            }
        };

        time::timeout(Duration::from_secs(22), async {
            let (left, right) = transport_pair(DirectRoute::Turn).await;
            start_routes(left, right, DirectRoute::Turn).await;
            let id = send(DirectRoute::Turn).await;
            assert_eq!(incoming.recv().await, Some((DirectRoute::Turn, id)));

            let (left, right) = transport_pair(DirectRoute::Internet).await;
            start_routes(left, right, DirectRoute::Internet).await;
            let id = send(DirectRoute::Internet).await;
            assert_eq!(incoming.recv().await, Some((DirectRoute::Internet, id)));

            // Start the local route on one side only. Internet stays usable
            // until the peer completes the LAN handshake and text channel.
            let (left, right) = transport_pair(DirectRoute::Lan).await;
            alice
                .start_if_absent(20, left, |_| future::ready(true))
                .await;
            let id = send(DirectRoute::Internet).await;
            assert_eq!(incoming.recv().await, Some((DirectRoute::Internet, id)));
            let tx = received.clone();
            bob.start_if_absent(10, right, move |frame| {
                if let TextFrame::Message(message) = frame {
                    let _ = tx.send((DirectRoute::Lan, message.id));
                }
                future::ready(true)
            })
            .await;
            let id = send(DirectRoute::Lan).await;
            assert_eq!(incoming.recv().await, Some((DirectRoute::Lan, id)));

            alice.sessions.lock().await.remove(&(20, DirectRoute::Lan));
            let id = send(DirectRoute::Internet).await;
            assert_eq!(incoming.recv().await, Some((DirectRoute::Internet, id)));

            alice
                .sessions
                .lock()
                .await
                .remove(&(20, DirectRoute::Internet));
            let id = send(DirectRoute::Turn).await;
            assert_eq!(incoming.recv().await, Some((DirectRoute::Turn, id)));

            alice.close_matching(|peer| peer == 20).await;
            assert!(alice.message_senders(20).await.is_empty());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_heartbeat_without_a_text_channel_cannot_block_a_fallback_route() {
        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let (stalled, heartbeat_peer) = transport_pair(DirectRoute::Lan).await;
        let (pong_count, mut pongs) = tokio::sync::watch::channel(0_u32);
        let heartbeats = tokio::spawn(async move {
            let mut buffer = [0; MAX_DATAGRAM + 1];
            while let Ok((size, source)) = heartbeat_peer.socket.recv_from(&mut buffer).await {
                if let Some((PING, attempt, nonce)) = heartbeat_peer.cipher.open(&buffer[..size]) {
                    let frame = heartbeat_peer.cipher.seal(PONG, attempt, nonce).unwrap();
                    heartbeat_peer.socket.send_to(&frame, source).await.unwrap();
                    pong_count.send_modify(|count| *count += 1);
                }
            }
        });
        alice
            .start_if_absent(20, stalled, |_| future::ready(true))
            .await;

        assert!(alice.has_session(20, DirectRoute::Lan).await);
        assert!(!alice.has_ready_session(20).await);
        assert!(!alice.can_probe(20, DirectRoute::Lan).await);
        assert!(alice.can_probe(20, DirectRoute::Internet).await);
        assert!(alice.can_probe(20, DirectRoute::Turn).await);

        let (left, right) = transport_pair(DirectRoute::Internet).await;
        let (messages, mut received) = mpsc::unbounded_channel();
        tokio::join!(
            alice.start_if_absent(20, left, |_| future::ready(true)),
            bob.start_if_absent(10, right, move |frame| {
                if let TextFrame::Message(message) = frame {
                    messages.send(message.id).unwrap();
                }
                future::ready(true)
            }),
        );
        time::timeout(Duration::from_secs(8), async {
            let sender = loop {
                if let Some((route, sender)) = alice.message_senders(20).await.into_iter().next() {
                    assert_eq!(route, DirectRoute::Internet);
                    break sender;
                }
                time::sleep(Duration::from_millis(25)).await;
            };
            let id = random_id();
            let receipt = sender
                .queue_message(DirectMessage {
                    id: id.clone(),
                    ts: 1,
                    text: "fallback route".into(),
                })
                .await
                .unwrap();
            assert_eq!(received.recv().await, Some(id));
            receipt.await.unwrap();
        })
        .await
        .unwrap();
        assert!(!alice.can_probe(20, DirectRoute::Turn).await);

        time::timeout(IDLE_TIMEOUT + HEARTBEAT_INTERVAL, async {
            while alice.has_session(20, DirectRoute::Lan).await {
                time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert!(*pongs.borrow_and_update() >= 2);
        heartbeats.abort();
        assert!(alice.can_probe(20, DirectRoute::Lan).await);
        assert_eq!(alice.ready_peers().await, vec![(20, DirectRoute::Internet)]);

        let (left, right) = transport_pair(DirectRoute::Lan).await;
        tokio::join!(
            alice.start_if_absent(20, left, |_| future::ready(true)),
            bob.start_if_absent(10, right, |_| future::ready(true)),
        );
        time::timeout(Duration::from_secs(8), async {
            while alice.ready_peers().await != [(20, DirectRoute::Lan)] {
                time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert!(!alice.can_probe(20, DirectRoute::Internet).await);
    }

    #[tokio::test]
    async fn an_in_flight_message_tries_a_route_that_became_ready_after_send() {
        async fn wait_until_ready(sessions: &DirectSessions, peer: i64, route: DirectRoute) {
            while !sessions
                .message_senders(peer)
                .await
                .iter()
                .any(|(ready, _)| *ready == route)
            {
                time::sleep(Duration::from_millis(25)).await;
            }
        }

        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let alice_db = Database::open(Path::new(":memory:")).unwrap();
        let bob_db = Database::open(Path::new(":memory:")).unwrap();
        let (events, mut received) = mpsc::unbounded_channel();
        let receiver = |route| {
            let db = bob_db.clone();
            let events = events.clone();
            move |frame| {
                let db = db.clone();
                let events = events.clone();
                async move {
                    if let TextFrame::Message(message) = frame {
                        let mut row =
                            LocalMsg::new_text(message.id, message.ts, "in", message.text);
                        row.delivery_route = Some(route);
                        let inserted = db.store_direct_message(10, &row).await.unwrap();
                        events.send((route, row.id, inserted)).unwrap();
                    }
                    // The LAN peer stores the message but never sends its receipt.
                    route == DeliveryRoute::Internet
                }
            }
        };
        let confirmation = |route| {
            let db = alice_db.clone();
            move |frame| {
                let db = db.clone();
                async move {
                    if let TextFrame::Receipt { id } = frame {
                        return db.confirm_direct_delivery(20, &id, route).await.unwrap();
                    }
                    false
                }
            }
        };
        let id = random_id();
        let mut row = LocalMsg::new_text(id.clone(), 42, "out", "changing network".into());
        row.direct_pending = true;
        assert!(alice_db.store_direct_message(20, &row).await.unwrap());
        let wire = DirectMessage {
            id: row.id,
            ts: row.ts,
            text: row.payload,
        };

        time::timeout(Duration::from_secs(22), async {
            let (left, right) = transport_pair(DirectRoute::Lan).await;
            tokio::join!(
                alice.start(20, left, confirmation(DeliveryRoute::Lan)),
                bob.start(10, right, receiver(DeliveryRoute::Lan)),
            );
            wait_until_ready(&alice, 20, DirectRoute::Lan).await;
            wait_until_ready(&bob, 10, DirectRoute::Lan).await;

            let (attempted, ()) = tokio::join!(
                send_direct_text(wire, || alice.message_senders(20)),
                async {
                    assert_eq!(
                        received.recv().await,
                        Some((DeliveryRoute::Lan, id.clone(), true))
                    );
                    let (left, right) = transport_pair(DirectRoute::Internet).await;
                    tokio::join!(
                        alice.start(20, left, confirmation(DeliveryRoute::Internet)),
                        bob.start(10, right, receiver(DeliveryRoute::Internet)),
                    );
                    wait_until_ready(&alice, 20, DirectRoute::Internet).await;
                    assert_eq!(alice.ready_peers().await, vec![(20, DirectRoute::Lan)]);
                    assert_eq!(
                        received.recv().await,
                        Some((DeliveryRoute::Internet, id.clone(), false))
                    );
                },
            );
            assert!(attempted);
        })
        .await
        .unwrap();
        let outbound = alice_db.get_message(20, &id).await.unwrap();
        assert_eq!(outbound.delivery_route, Some(DeliveryRoute::Internet));
        assert!(!outbound.direct_pending);
        let inbound = bob_db.get_messages(10, None, None).await;
        assert_eq!(inbound.len(), 1);
        assert_eq!(inbound[0].id, id);
        assert_eq!(inbound[0].ts, 42);
        assert_eq!(inbound[0].delivery_route, Some(DeliveryRoute::Lan));
        assert!(received.try_recv().is_err());
    }

    #[tokio::test]
    async fn simultaneous_sessions_stay_alive_and_release_their_sockets() {
        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let (first_alice, first_bob) = transport_pair(DirectRoute::Lan).await;
        let first_address = first_alice.socket.local_addr().unwrap();
        tokio::join!(
            alice.start(20, first_alice, |_| future::ready(false)),
            bob.start(10, first_bob, |_| future::ready(false))
        );
        let old_task = alice.sessions.lock().await[&(20, DirectRoute::Lan)]
            .task
            .abort_handle();

        let (second_alice, second_bob) = transport_pair(DirectRoute::Lan).await;
        let second_address = second_alice.socket.local_addr().unwrap();
        tokio::join!(
            alice.start(20, second_alice, |_| future::ready(false)),
            bob.start(10, second_bob, |_| future::ready(false))
        );
        time::timeout(Duration::from_secs(2), async {
            while !old_task.is_finished() {
                task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(UdpSocket::bind(first_address).await.is_ok());

        // Both independently chose a different attempt and need valid PONGs
        // to survive longer than the initial deadline.
        time::sleep(IDLE_TIMEOUT + HEARTBEAT_INTERVAL).await;
        assert_eq!(alice.sessions.lock().await.len(), 1);
        assert_eq!(bob.sessions.lock().await.len(), 1);
        assert!(alice.message_sender(20).await.is_some());

        let current_task = alice.sessions.lock().await[&(20, DirectRoute::Lan)]
            .task
            .abort_handle();
        alice.close_matching(|peer| peer == 20).await;
        time::timeout(Duration::from_secs(2), async {
            while !current_task.is_finished() {
                task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(alice.sessions.lock().await.is_empty());
        assert!(UdpSocket::bind(second_address).await.is_ok());

        // Bob has no signaling channel to notify him of the peer closing.
        time::timeout(IDLE_TIMEOUT + HEARTBEAT_INTERVAL, async {
            while !bob.sessions.lock().await.is_empty() {
                time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
    }
}
