use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use tokio::{net::UdpSocket, runtime::Handle, time};
use turn::client::{Client, ClientConfig};
use webrtc_util::Conn;

pub struct TurnCredentials {
    pub server: std::net::SocketAddrV4,
    username: String,
    password: String,
}

impl TurnCredentials {
    pub fn from_file(path: impl AsRef<std::path::Path>) -> io::Result<Self> {
        let contents = std::fs::read_to_string(path)?;
        let mut lines = contents.lines();
        let server = lines.next().and_then(|line| line.parse().ok());
        match (server, lines.next(), lines.next(), lines.next()) {
            (Some(server), Some(username), Some(password), None)
                if !username.is_empty() && !password.is_empty() =>
            {
                Ok(Self {
                    server,
                    username: username.into(),
                    password: password.into(),
                })
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid TURN credentials file",
            )),
        }
    }

    pub fn from_environment() -> Option<Self> {
        let path = std::env::var_os("TOCHAT_TURN_CREDENTIALS")?;
        match Self::from_file(std::path::PathBuf::from(path)) {
            Ok(credentials) => Some(credentials),
            Err(_) => {
                eprintln!("Could not load the TURN credentials file");
                None
            }
        }
    }
}

struct ClientGuard(Option<Client>);

impl Drop for ClientGuard {
    fn drop(&mut self) {
        if let (Ok(runtime), Some(client)) = (Handle::try_current(), self.0.take()) {
            runtime.spawn(async move {
                let _ = client.close().await;
            });
        }
    }
}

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
    pub(super) async fn allocate(credentials: &TurnCredentials) -> io::Result<Self> {
        let server = SocketAddr::V4(credentials.server);
        let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
        socket.connect(server).await?;
        let client = Client::new(ClientConfig {
            conn: Arc::new(ServerSocket { socket, server }),
            turn_serv_addr: server.to_string(),
            stun_serv_addr: String::new(),
            username: credentials.username.clone(),
            password: credentials.password.clone(),
            realm: String::new(),
            software: String::new(),
            rto_in_ms: 0,
            vnet: None,
        })
        .await
        .map_err(io::Error::other)?;

        let mut guard = ClientGuard(Some(client));
        let client = guard.0.as_ref().unwrap();
        client.listen().await.map_err(io::Error::other)?;
        let relay = time::timeout(Duration::from_secs(8), client.allocate())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TURN allocation timed out"))?
            .map_err(io::Error::other)?;
        let address = relay.local_addr().map_err(io::Error::other)?;
        Ok(Self {
            client: guard.0.take().unwrap(),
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
        loop {
            match self.relay.recv_from(buffer).await {
                Err(webrtc_util::Error::Io(error))
                    if error.0.kind() == io::ErrorKind::InvalidInput =>
                {
                    // The TURN library consumed a datagram larger than this buffer.
                    continue;
                }
                result => return result.map_err(io::Error::other),
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Database, DeliveryRoute, LocalMsg};
    use crate::p2p::direct::DatagramSocket;
    use crate::p2p::{
        random_nonce, DirectMessage, DirectRoute, DirectSessions, DirectTransport, SecureLanProbe,
        TextFrame,
    };
    use std::collections::HashSet;
    use tokio::sync::mpsc;

    #[tokio::test]
    #[ignore = "requires an authenticated coturn test listener"]
    async fn encrypted_text_over_coturn() {
        let path = std::env::var("TOCHAT_TEST_TURN_CREDENTIALS")
            .expect("set the test credential file path");
        let mut credentials = TurnCredentials::from_file(path).expect("read test credentials");
        credentials.password.push_str("-invalid");
        assert!(TurnSocket::allocate(&credentials).await.is_err());
        credentials
            .password
            .truncate(credentials.password.len() - "-invalid".len());
        let (left, right) = tokio::try_join!(
            TurnSocket::allocate(&credentials),
            TurnSocket::allocate(&credentials),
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
                                    let mut row = LocalMsg::new_text(
                                        message.id,
                                        message.ts,
                                        "in",
                                        message.text,
                                    );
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
            async fn sender(sessions: &DirectSessions, peer: i64) -> crate::p2p::DirectSender {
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
}
