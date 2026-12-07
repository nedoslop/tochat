use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::task::{self, JoinHandle};
use tokio::time::{self, Instant, MissedTickBehavior};

use super::{random_nonce, Nonce, SecureLanProbe, ACK, PROBE, SECURE_PACKET_SIZE};

const PING: u8 = 3;
const PONG: u8 = 4;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);
const IDLE_TIMEOUT: Duration = Duration::from_secs(12);

pub struct DirectTransport {
    socket: UdpSocket,
    address: SocketAddr,
    attempt: Nonce,
    attempts: HashSet<Nonce>,
    cipher: SecureLanProbe,
}

impl DirectTransport {
    pub(super) fn new(
        socket: UdpSocket,
        address: SocketAddr,
        attempt: Nonce,
        routes: HashSet<(SocketAddr, Nonce)>,
        cipher: SecureLanProbe,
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
        }
    }

    async fn maintain(self, peer: i64) -> &'static str {
        let idle = time::sleep(IDLE_TIMEOUT);
        tokio::pin!(idle);
        let mut heartbeat = time::interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut challenge = None;
        let mut established = false;
        let mut buffer = [0; SECURE_PACKET_SIZE + 1];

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

struct Session(JoinHandle<()>);

impl Drop for Session {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl DirectSessions {
    pub async fn start(&self, peer: i64, transport: DirectTransport) {
        let mut sessions = self.sessions.lock().await;
        let registry = Arc::downgrade(&self.sessions);
        eprintln!("[p2p direct] peer={peer} session=connecting");
        let task = tokio::spawn(async move {
            let reason = transport.maintain(peer).await;
            if let Some(registry) = registry.upgrade() {
                let mut sessions = registry.lock().await;
                if sessions
                    .get(&peer)
                    .is_some_and(|session| session.0.id() == task::id())
                {
                    sessions.remove(&peer);
                    eprintln!("[p2p direct] peer={peer} session=closed reason={reason}");
                }
            }
        });
        if sessions.insert(peer, Session(task)).is_some() {
            eprintln!("[p2p direct] peer={peer} session=replaced");
        }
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

    async fn transport_pair() -> (DirectTransport, DirectTransport) {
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
            ),
            DirectTransport::new(
                bob,
                alice_address,
                bob_attempt,
                HashSet::from([(alice_address, alice_attempt), (alice_address, bob_attempt)]),
                SecureLanProbe::new(&[3; 32], 20, 10),
            ),
        )
    }

    #[tokio::test]
    async fn simultaneous_sessions_stay_alive_and_release_their_sockets() {
        let alice = DirectSessions::default();
        let bob = DirectSessions::default();
        let (first_alice, first_bob) = transport_pair().await;
        let first_address = first_alice.socket.local_addr().unwrap();
        tokio::join!(alice.start(20, first_alice), bob.start(10, first_bob));
        let old_task = alice.sessions.lock().await[&20].0.abort_handle();

        let (second_alice, second_bob) = transport_pair().await;
        let second_address = second_alice.socket.local_addr().unwrap();
        tokio::join!(alice.start(20, second_alice), bob.start(10, second_bob));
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

        let current_task = alice.sessions.lock().await[&20].0.abort_handle();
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
