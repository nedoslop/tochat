use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::{self, JoinHandle};
use tokio::time::{self, Instant, MissedTickBehavior};

use super::text::{TextChannel, MAX_DATAGRAM, MAX_TEXT_BYTES};
use super::{random_nonce, Nonce, SecureLanProbe, ACK, PROBE};

const PING: u8 = 3;
const PONG: u8 = 4;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);
const IDLE_TIMEOUT: Duration = Duration::from_secs(12);
const TEXT_INTERVAL: Duration = Duration::from_millis(50);

struct SendText {
    text: String,
    result: oneshot::Sender<Result<(), &'static str>>,
}

pub struct DirectTransport {
    socket: UdpSocket,
    address: SocketAddr,
    attempt: Nonce,
    attempts: HashSet<Nonce>,
    cipher: SecureLanProbe,
    lan_text: bool,
}

impl DirectTransport {
    pub(super) fn new(
        socket: UdpSocket,
        address: SocketAddr,
        attempt: Nonce,
        routes: HashSet<(SocketAddr, Nonce)>,
        cipher: SecureLanProbe,
        lan_text: bool,
    ) -> Self {
        // Simultaneous offers can produce two attempt IDs for the same route.
        let attempts = routes
            .into_iter()
            .filter_map(|(candidate, nonce)| (candidate == address).then_some(nonce))
            .collect();
        Self {
            socket,
            address,
            attempt,
            attempts,
            cipher,
            lan_text,
        }
    }

    async fn maintain(
        self,
        peer: i64,
        mut outgoing: mpsc::Receiver<SendText>,
        on_text: impl Fn(String),
    ) -> &'static str {
        let idle = time::sleep(IDLE_TIMEOUT);
        tokio::pin!(idle);
        let mut heartbeat = time::interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut challenge = None;
        let mut established = false;
        let mut buffer = [0; MAX_DATAGRAM + 1];
        let clock = Instant::now();
        let mut text_tick = time::interval(TEXT_INTERVAL);
        text_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut text = if self.lan_text {
            match TextChannel::new() {
                Ok(channel) => Some(channel),
                Err(_) => {
                    eprintln!("[p2p direct] peer={peer} text=closed reason=entropy_error");
                    None
                }
            }
        } else {
            None
        };

        loop {
            tokio::select! {
                _ = &mut idle => return if established { "idle_timeout" } else { "no_heartbeat_reply" },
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
                        if let Some(hello) = text.as_ref().and_then(|channel| channel.hello(&self.cipher.text)) {
                            let _ = self.socket.send_to(&hello, self.address).await;
                        }
                    }
                }
                Some(request) = outgoing.recv() => {
                    let result = match text.as_mut() {
                        Some(channel) => channel.send(&request.text),
                        None if self.lan_text => Err("The direct text channel closed. Run the encrypted LAN check again"),
                        None => Err("Direct test text requires an encrypted LAN session"),
                    };
                    let _ = request.result.send(result);
                }
                _ = text_tick.tick(), if text.as_ref().is_some_and(TextChannel::ready) => {
                    let channel = text.as_mut().expect("ready text channel");
                    match channel.update(clock.elapsed().as_millis() as u32, &self.cipher.text) {
                        Ok(packets) => {
                            for packet in packets {
                                let _ = self.socket.send_to(&packet, self.address).await;
                            }
                        }
                        Err(reason) => {
                            text = None;
                            eprintln!("[p2p direct] peer={peer} text=closed reason={reason}");
                        }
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
                        if let Some(channel) = text.as_mut() {
                            let was_ready = channel.ready();
                            match channel.receive(&self.cipher.text, &buffer[..size], &on_text) {
                                Ok(reply) => {
                                    if !was_ready && channel.ready() {
                                        eprintln!("[p2p direct] peer={peer} text=ready");
                                    }
                                    if let Some(reply) = reply {
                                        let _ = self.socket.send_to(&reply, self.address).await;
                                    }
                                }
                                Err(reason) => {
                                    text = None;
                                    eprintln!("[p2p direct] peer={peer} text=closed reason={reason}");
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
                            idle.as_mut().reset(Instant::now() + IDLE_TIMEOUT);
                            if !established {
                                established = true;
                                eprintln!("[p2p direct] peer={peer} session=established");
                                if let Some(hello) = text.as_ref().and_then(|channel| channel.hello(&self.cipher.text)) {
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

#[derive(Default)]
pub struct DirectSessions {
    sessions: Arc<Mutex<HashMap<i64, Session>>>,
}

struct Session {
    task: JoinHandle<()>,
    outgoing: mpsc::Sender<SendText>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl DirectSessions {
    pub async fn start(
        &self,
        peer: i64,
        transport: DirectTransport,
        on_text: impl Fn(String) + Send + 'static,
    ) {
        let mut sessions = self.sessions.lock().await;
        let registry = Arc::downgrade(&self.sessions);
        let (outgoing, receiver) = mpsc::channel(4);
        eprintln!("[p2p direct] peer={peer} session=connecting");
        let task = tokio::spawn(async move {
            let reason = transport.maintain(peer, receiver, on_text).await;
            if let Some(registry) = registry.upgrade() {
                let mut sessions = registry.lock().await;
                if sessions
                    .get(&peer)
                    .is_some_and(|session| session.task.id() == task::id())
                {
                    sessions.remove(&peer);
                    eprintln!("[p2p direct] peer={peer} session=closed reason={reason}");
                }
            }
        });
        if sessions.insert(peer, Session { task, outgoing }).is_some() {
            eprintln!("[p2p direct] peer={peer} session=replaced");
        }
    }

    pub async fn send_test_text(&self, peer: i64, text: String) -> Result<(), String> {
        if text.trim().is_empty() || text.len() > MAX_TEXT_BYTES {
            return Err(format!(
                "Enter between 1 and {MAX_TEXT_BYTES} bytes of text"
            ));
        }
        let outgoing = self
            .sessions
            .lock()
            .await
            .get(&peer)
            .map(|session| session.outgoing.clone())
            .ok_or("Run the encrypted LAN check on both devices first")?;
        let (result, response) = oneshot::channel();
        outgoing
            .try_send(SendText { text, result })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => "The direct test text queue is full",
                mpsc::error::TrySendError::Closed(_) => "The direct session was closed",
            })?;
        response
            .await
            .map_err(|_| "The direct session was closed")?
            .map_err(str::to_owned)
    }

    pub async fn close_matching(&self, matches: impl Fn(i64) -> bool) {
        self.sessions.lock().await.retain(|&peer, _| {
            if !matches(peer) {
                return true;
            }
            eprintln!("[p2p direct] peer={peer} session=closed reason=local");
            false
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn transport_pair(lan_text: bool) -> (DirectTransport, DirectTransport) {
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
                lan_text,
            ),
            DirectTransport::new(
                bob,
                alice_address,
                bob_attempt,
                HashSet::from([(alice_address, alice_attempt), (alice_address, bob_attempt)]),
                SecureLanProbe::new(&[3; 32], 20, 10),
                lan_text,
            ),
        )
    }

    #[tokio::test]
    async fn direct_lan_sessions_deliver_encrypted_text() {
        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let (alice_transport, bob_transport) = transport_pair(true).await;
        let (alice_received, mut from_bob) = mpsc::unbounded_channel();
        let (bob_received, mut from_alice) = mpsc::unbounded_channel();
        tokio::join!(
            alice.start(20, alice_transport, move |text| {
                let _ = alice_received.send(text);
            }),
            bob.start(10, bob_transport, move |text| {
                let _ = bob_received.send(text);
            }),
        );

        async fn send_when_ready(sessions: &DirectSessions, peer: i64, text: &str) {
            loop {
                match sessions.send_test_text(peer, text.to_owned()).await {
                    Ok(()) => return,
                    Err(error) if error == "Direct LAN text is not ready on both devices" => {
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
    async fn simultaneous_sessions_stay_alive_and_release_their_sockets() {
        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let (first_alice, first_bob) = transport_pair(false).await;
        let first_address = first_alice.socket.local_addr().unwrap();
        tokio::join!(
            alice.start(20, first_alice, |_| {}),
            bob.start(10, first_bob, |_| {})
        );
        let old_task = alice.sessions.lock().await[&20].task.abort_handle();

        let (second_alice, second_bob) = transport_pair(false).await;
        let second_address = second_alice.socket.local_addr().unwrap();
        tokio::join!(
            alice.start(20, second_alice, |_| {}),
            bob.start(10, second_bob, |_| {})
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

        let current_task = alice.sessions.lock().await[&20].task.abort_handle();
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
