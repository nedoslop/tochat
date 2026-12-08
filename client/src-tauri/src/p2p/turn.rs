use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::{net::UdpSocket, runtime::Handle, time};
use turn::client::{Client, ClientConfig};
use webrtc_util::Conn;

use super::p2p_debug;
use crate::protocol::{TurnEndpoint, TurnGrant};

pub struct TurnCredentials {
    pub server: SocketAddrV4,
    username: String,
    password: String,
    expires: Option<Instant>,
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
                    expires: None,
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
                p2p_debug!("Could not load the TURN credentials file");
                None
            }
        }
    }

    fn from_grant(server: SocketAddrV4, grant: TurnGrant) -> Option<Self> {
        if grant.valid_for_secs == 0 || grant.username.is_empty() || grant.password.is_empty() {
            return None;
        }
        let expires = Instant::now().checked_add(Duration::from_secs(grant.valid_for_secs))?;
        Some(Self {
            server,
            username: grant.username,
            password: grant.password,
            expires: Some(expires),
        })
    }
}

pub struct TurnAccess {
    pub endpoint: TurnEndpoint,
    pub credentials: Arc<TurnCredentials>,
}

impl TurnAccess {
    pub fn new(
        endpoint: TurnEndpoint,
        grant: Option<TurnGrant>,
        manual: Option<&Arc<TurnCredentials>>,
    ) -> Option<Self> {
        let credentials = grant
            .and_then(|grant| TurnCredentials::from_grant(endpoint.server, grant))
            .map(Arc::new)
            .or_else(|| {
                manual
                    .filter(|credentials| credentials.server == endpoint.server)
                    .cloned()
            })?;
        Some(Self {
            endpoint,
            credentials,
        })
    }

    pub fn renew(&mut self, grant: TurnGrant) {
        if self.credentials.expires.is_some() {
            if let Some(credentials) = TurnCredentials::from_grant(self.endpoint.server, grant) {
                self.credentials = Arc::new(credentials);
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
        if credentials
            .expires
            .is_some_and(|expires| Instant::now() >= expires)
        {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "TURN credentials expired",
            ));
        }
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
        random_nonce, AttachmentKind, DirectAttachment, DirectMessage, DirectRoute, DirectSessions,
        DirectTransport, FileAttempt, SecureLanProbe, TextFrame,
    };
    use base64::{engine::general_purpose::STANDARD, Engine};
    use std::collections::HashSet;
    use tokio::sync::mpsc;

    #[test]
    fn renews_only_issued_credentials_and_keeps_allocations_independent() {
        let endpoint = TurnEndpoint {
            server: "192.0.2.1:3479".parse().unwrap(),
            relay_min: 49300,
            relay_max: 49331,
        };
        let manual = Arc::new(TurnCredentials {
            server: endpoint.server,
            username: "manual".into(),
            password: "test".into(),
            expires: None,
        });
        let grant = |name, valid_for_secs| TurnGrant {
            username: String::from(name),
            password: "test".into(),
            valid_for_secs,
        };
        let mut legacy = TurnAccess::new(endpoint, None, Some(&manual)).unwrap();
        legacy.renew(grant("not-requested", 30));
        assert!(Arc::ptr_eq(&legacy.credentials, &manual));
        assert!(TurnAccess::new(endpoint, Some(grant("expired", 0)), None).is_none());
        let mut issued =
            TurnAccess::new(endpoint, Some(grant("first", 30)), Some(&manual)).unwrap();
        let old = Arc::clone(&issued.credentials);
        issued.renew(grant("expired", 0));
        assert!(Arc::ptr_eq(&old, &issued.credentials));
        issued.renew(grant("refreshed", 60));
        assert_eq!(issued.credentials.username, "refreshed");
        assert_eq!(old.username, "first");
        assert!(issued.credentials.expires > old.expires);
    }

    #[tokio::test]
    #[ignore = "requires an authenticated coturn test listener"]
    async fn encrypted_chat_over_coturn() {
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
                            let mut row = match frame {
                                TextFrame::Message(message) => {
                                    LocalMsg::new_text(message.id, message.ts, "in", message.text)
                                }
                                TextFrame::FileReceived(file) => {
                                    let mut row = LocalMsg::new_text(
                                        file.offer.id.clone(),
                                        file.offer.ts,
                                        "in",
                                        file.payload(),
                                    );
                                    row.kind = file.offer.kind.as_str().into();
                                    row
                                }
                                TextFrame::Receipt { id } => {
                                    return db
                                        .confirm_direct_delivery(peer, &id, DeliveryRoute::Turn)
                                        .await
                                        .is_ok();
                                }
                                _ => return false,
                            };
                            row.delivery_route = Some(DeliveryRoute::Turn);
                            match db.store_direct_message(peer, &row).await {
                                Ok(true) => received.send(row.payload).is_ok(),
                                Ok(false) => true,
                                Err(_) => false,
                            }
                        }
                    },
                )
                .await;
        }

        time::timeout(Duration::from_secs(90), async {
            async fn sender(sessions: &DirectSessions, peer: i64) -> crate::p2p::DirectSender {
                loop {
                    if let Some((route, sender)) =
                        sessions.file_senders(peer).await.into_iter().next()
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
                assert!(db.store_direct_message(peer, &row).await.unwrap());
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

                let id = crate::util::random_id();
                let bytes = (0..96 * 1024).map(|offset| ((offset + peer) % 251) as u8).collect::<Vec<_>>();
                let payload = serde_json::json!({
                    "name": "turn-sample.bin",
                    "data": format!("data:application/octet-stream;base64,{}", STANDARD.encode(&bytes)),
                })
                .to_string();
                let file = DirectAttachment::from_payload(id.clone(), 2, AttachmentKind::File, &payload)
                    .unwrap();
                let mut row = LocalMsg::new_text(id.clone(), 2, "out", payload);
                row.kind = "file".into();
                row.direct_pending = true;
                assert!(db.store_direct_message(peer, &row).await.unwrap());
                assert_eq!(
                    sender.send_attachment(&file, |_| {}).await,
                    FileAttempt::Confirmed,
                );
                let incoming = inbox.recv().await.unwrap();
                assert_eq!(crate::util::decode_payload_bytes(&incoming).unwrap(), bytes);
                let saved = db.get_message(peer, &id).await.unwrap();
                assert_eq!(saved.delivery_route, Some(DeliveryRoute::Turn));
                assert!(!saved.direct_pending);
            }
        })
        .await
        .expect("relay text, attachments, and receipts in both directions");

        tokio::join!(alice.close_matching(|_| true), bob.close_matching(|_| true));
        time::sleep(Duration::from_millis(300)).await;
    }
}
