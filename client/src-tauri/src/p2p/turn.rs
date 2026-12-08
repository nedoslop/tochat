use std::collections::HashSet;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use tokio::{net::UdpSocket, runtime::Handle, sync::mpsc, time};
use turn::client::{Client, ClientConfig};
use webrtc_util::Conn;

use crate::db::{Database, DeliveryRoute, LocalMsg};

use super::direct::DatagramSocket;
use super::{
    random_nonce, DirectMessage, DirectRoute, DirectSessions, DirectTransport, SecureLanProbe,
    TextFrame,
};

// Keep the socket connected to the TURN server. In particular, macOS
// rejects send_to on a connected UDP socket even for the same destination.
struct ServerSocket {
    socket: UdpSocket,
    server: SocketAddr,
}

#[async_trait::async_trait]
impl Conn for ServerSocket {
    async fn connect(&self, address: SocketAddr) -> webrtc_util::Result<()> {
        self.check_target(address)
    }

    async fn recv(&self, data: &mut [u8]) -> webrtc_util::Result<usize> {
        Ok(self.socket.recv(data).await?)
    }

    async fn recv_from(&self, data: &mut [u8]) -> webrtc_util::Result<(usize, SocketAddr)> {
        Ok((self.socket.recv(data).await?, self.server))
    }

    async fn send(&self, data: &[u8]) -> webrtc_util::Result<usize> {
        Ok(self.socket.send(data).await?)
    }

    async fn send_to(&self, data: &[u8], address: SocketAddr) -> webrtc_util::Result<usize> {
        self.check_target(address)?;
        self.send(data).await
    }

    fn local_addr(&self) -> webrtc_util::Result<SocketAddr> {
        Ok(self.socket.local_addr()?)
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        Some(self.server)
    }

    async fn close(&self) -> webrtc_util::Result<()> {
        // The TURN client cancels its reader and releases this socket.
        Ok(())
    }

    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
        self
    }
}

impl ServerSocket {
    fn check_target(&self, address: SocketAddr) -> webrtc_util::Result<()> {
        if address == self.server {
            Ok(())
        } else {
            Err(io::Error::new(io::ErrorKind::InvalidInput, "Unexpected TURN destination").into())
        }
    }
}

pub(super) struct TurnSocket {
    client: Client,
    relay: Arc<dyn Conn + Send + Sync>,
    address: SocketAddr,
}

impl TurnSocket {
    async fn allocate(server: SocketAddr, username: &str, password: &str) -> io::Result<Self> {
        let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
        socket.connect(server).await?;
        let client = Client::new(ClientConfig {
            conn: Arc::new(ServerSocket { socket, server }),
            turn_serv_addr: server.to_string(),
            stun_serv_addr: String::new(),
            username: username.into(),
            password: password.into(),
            realm: String::new(),
            software: String::new(),
            rto_in_ms: 0,
            vnet: None,
        })
        .await
        .map_err(io::Error::other)?;

        client.listen().await.map_err(io::Error::other)?;
        let result = time::timeout(Duration::from_secs(8), client.allocate()).await;
        let relay = match result {
            Ok(Ok(relay)) => relay,
            Ok(Err(error)) => {
                let _ = client.close().await;
                return Err(io::Error::other(error));
            }
            Err(_) => {
                let _ = client.close().await;
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "TURN allocation timed out",
                ));
            }
        };
        let address = match relay.local_addr() {
            Ok(address) => address,
            Err(error) => {
                let _ = relay.close().await;
                let _ = client.close().await;
                return Err(io::Error::other(error));
            }
        };
        Ok(Self {
            client,
            relay: Arc::new(relay),
            address,
        })
    }

    pub(super) fn address(&self) -> SocketAddr {
        self.address
    }

    pub(super) async fn send_to(&self, data: &[u8], peer: SocketAddr) -> io::Result<usize> {
        self.relay
            .send_to(data, peer)
            .await
            .map_err(io::Error::other)
    }

    pub(super) async fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.relay.recv_from(buffer).await.map_err(io::Error::other)
    }
}

impl Drop for TurnSocket {
    fn drop(&mut self) {
        if let Ok(runtime) = Handle::try_current() {
            let client = self.client.clone();
            let relay = self.relay.clone();
            runtime.spawn(async move {
                let _ = time::timeout(Duration::from_secs(2), relay.close()).await;
                let _ = client.close().await;
            });
        }
    }
}

#[tokio::test]
#[ignore = "requires an authenticated coturn test listener"]
async fn encrypted_text_over_coturn() {
    let path =
        std::env::var("TOCHAT_TEST_TURN_CREDENTIALS").expect("set the test credential file path");
    let settings = std::fs::read_to_string(path).expect("read the test credential file");
    let mut lines = settings.lines();
    let server = lines
        .next()
        .expect("TURN server address")
        .parse()
        .expect("socket address");
    let username = lines.next().expect("TURN username");
    let password = lines.next().expect("TURN password");
    let invalid_password = format!("{password}-invalid");
    assert!(TurnSocket::allocate(server, username, &invalid_password)
        .await
        .is_err());
    let (left, right) = tokio::try_join!(
        TurnSocket::allocate(server, username, password),
        TurnSocket::allocate(server, username, password),
    )
    .expect("allocate two authenticated relays");
    let left_addr = left.address();
    let right_addr = right.address();
    assert_ne!(left_addr, right_addr);
    assert!(!left_addr.ip().is_loopback() && !right_addr.ip().is_loopback());

    let attempt = random_nonce().unwrap();
    let key = [5; 32]; // Synthetic key for the test accounts only.
    let alice = DirectSessions::default();
    let bob = DirectSessions::default();
    let alice_db = Database::open(std::path::Path::new(":memory:")).unwrap();
    let bob_db = Database::open(std::path::Path::new(":memory:")).unwrap();
    let (at_alice, mut alice_incoming) = mpsc::unbounded_channel();
    let (at_bob, mut bob_incoming) = mpsc::unbounded_channel();
    for (sessions, socket, address, local, peer, received, db) in [
        (&alice, left, right_addr, 1, 2, at_alice, alice_db.clone()),
        (&bob, right, left_addr, 2, 1, at_bob, bob_db.clone()),
    ] {
        sessions
            .start(
                peer,
                DirectTransport::new(
                    DatagramSocket::Turn(socket),
                    address,
                    attempt,
                    HashSet::from([(address, attempt)]),
                    SecureLanProbe::new(&key, local, peer),
                    DirectRoute::Turn,
                ),
                move |frame| {
                    let received = received.clone();
                    let db = db.clone();
                    async move {
                        match frame {
                            TextFrame::Message(message) => {
                                let mut row =
                                    LocalMsg::new_text(message.id, message.ts, "in", message.text);
                                row.delivery_route = Some(DeliveryRoute::Turn);
                                match db.store_direct_text(peer, &row).await {
                                    Ok(true) => received.send(row.payload).is_ok(),
                                    Ok(false) => true,
                                    Err(_) => false,
                                }
                            }
                            TextFrame::Receipt { id } => db
                                .confirm_direct_delivery(peer, &id, DeliveryRoute::Turn)
                                .await
                                .is_ok(),
                            TextFrame::Test { .. } => false,
                        }
                    }
                },
            )
            .await;
    }

    time::timeout(Duration::from_secs(15), async {
        async fn sender(sessions: &DirectSessions, peer: i64) -> super::DirectSender {
            loop {
                if let Some((route, sender)) =
                    sessions.message_senders(peer).await.into_iter().next()
                {
                    assert_eq!(route, DirectRoute::Turn);
                    return sender;
                }
                time::sleep(Duration::from_millis(40)).await;
            }
        }
        let (from_alice, from_bob) = tokio::join!(sender(&alice, 2), sender(&bob, 1));
        for (sender, inbox, db, peer, text) in [
            (
                from_alice,
                &mut bob_incoming,
                &alice_db,
                2,
                "alice to bob via TURN",
            ),
            (
                from_bob,
                &mut alice_incoming,
                &bob_db,
                1,
                "bob to alice via TURN",
            ),
        ] {
            let id = crate::util::random_id();
            let mut row = LocalMsg::new_text(id.clone(), 1, "out", text.into());
            row.direct_pending = true;
            assert!(db.store_direct_text(peer, &row).await.unwrap());
            let receipt = sender
                .queue_message(DirectMessage {
                    id: id.clone(),
                    ts: 1,
                    text: text.into(),
                })
                .await
                .expect("queue encrypted relay text");
            assert_eq!(inbox.recv().await.as_deref(), Some(text));
            receipt
                .await
                .expect("receive authenticated delivery receipt");
            let saved = db.get_message(peer, &id).await.unwrap();
            assert_eq!(saved.delivery_route, Some(DeliveryRoute::Turn));
            assert!(!saved.direct_pending);
        }
    })
    .await
    .expect("relay text and receipts in both directions");

    tokio::join!(alice.close_matching(|_| true), bob.close_matching(|_| true));
    time::sleep(Duration::from_millis(300)).await;
}
