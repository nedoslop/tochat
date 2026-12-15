use std::net::{IpAddr, SocketAddr, SocketAddrV4, UdpSocket};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tauri::Emitter;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{self, Instant};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WebSocketError, Message};
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};

use crate::db::Database;
use crate::p2p::TurnAccess;
use crate::protocol::{
    ClientMsg, ServerMsg, TurnEndpoint, TurnGrant, UserStatus, FILE_STREAM_HEADER,
    OFFLINE_QUEUE_HEADER, P2P_VERSION, P2P_VERSION_HEADER, TURN_CAPABILITY_HEADER,
    TURN_CREDENTIALS_HEADER,
};
use crate::state::{user_db_path, AppState, Me, WsSession};

use super::handle_server_msg;

const MAX_WS_MESSAGE_BYTES: usize = 128 * 1024 * 1024;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(8);
const PING_INTERVAL: Duration = Duration::from_secs(5);
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(12);
const SEND_TIMEOUT: Duration = Duration::from_secs(8);
const ROUTE_POLL: Duration = Duration::from_secs(2);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(8);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

// A UDP connect selects the kernel's current route without sending a packet.
struct RouteMonitor {
    remote: Option<SocketAddr>,
    source: Option<IpAddr>,
    poll: time::Interval,
}

impl RouteMonitor {
    fn new(remote: Option<SocketAddr>) -> Self {
        let mut poll = time::interval_at(Instant::now() + ROUTE_POLL, ROUTE_POLL);
        poll.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        Self {
            remote,
            source: remote.and_then(route_source),
            poll,
        }
    }

    async fn changed(&mut self) {
        let Some(remote) = self.remote else {
            return std::future::pending().await;
        };
        loop {
            self.poll.tick().await;
            let source = route_source(remote);
            if source != self.source {
                self.source = source;
                return;
            }
        }
    }
}

fn route_source(remote: SocketAddr) -> Option<IpAddr> {
    let bind = if remote.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let socket = UdpSocket::bind(bind).ok()?;
    socket.connect(remote).ok()?;
    let ip = socket.local_addr().ok()?.ip().to_canonical();
    (!ip.is_unspecified()).then_some(ip)
}

struct Credentials {
    url: String,
    authorization: HeaderValue,
    turn_enabled: bool,
    tls: Arc<rustls::ClientConfig>,
}

struct Login {
    id: u64,
    user_id: i64,
    username: String,
    credentials: Credentials,
}

struct Authenticated {
    socket: Socket,
    user_id: i64,
    username: String,
    last_seen: i64,
    p2p_version: Option<u16>,
    file_stream: bool,
    stun_server: Option<SocketAddrV4>,
    turn_endpoint: Option<TurnEndpoint>,
    turn_grant: Option<TurnGrant>,
}

enum ConnectError {
    Rejected,
    Unavailable(String),
}

impl ConnectError {
    fn message(self) -> String {
        match self {
            Self::Rejected => "The server rejected the login".into(),
            Self::Unavailable(message) => message,
        }
    }
}

pub async fn connect(
    state: Arc<AppState>,
    base_url: String,
    username: String,
    password: String,
    initial_status: UserStatus,
) -> Result<(), String> {
    let mut authorization: HeaderValue = format!("{username}:{password}")
        .parse()
        .map_err(|_| "Invalid login credentials")?;
    authorization.set_sensitive(true);
    let credentials = Credentials {
        url: to_ws_url(&base_url)?,
        authorization,
        turn_enabled: state.turn_credentials.is_some(),
        tls: Arc::clone(crate::tls::client_config()),
    };
    let id = state.ws_counter.fetch_add(1, Ordering::Relaxed);
    {
        let _lifecycle = state.login_lifecycle.lock().await;
        state.login_id.send_replace(id);
        clear_account(&state).await;
    }

    let mut current = state.login_id.subscribe();
    if *current.borrow_and_update() != id {
        return Err("Login cancelled".into());
    }
    let connection = tokio::select! {
        result = authenticate(&credentials) => result.map_err(ConnectError::message)?,
        _ = current.changed() => return Err("Login cancelled".into()),
    };

    let _lifecycle = state.login_lifecycle.lock().await;
    if *state.login_id.borrow() != id {
        return Err("Login cancelled".into());
    }
    let db = Database::open(&user_db_path(&state.data_dir, &username, &base_url))
        .map_err(|error| format!("open db: {error}"))?;
    let login = Arc::new(Login {
        id,
        user_id: connection.user_id,
        username: connection.username.clone(),
        credentials,
    });
    *state.db.write().await = Some(Arc::new(db));
    *state.me.write().await = Some(Me {
        id: login.user_id,
        username: login.username.clone(),
    });
    *state.server_url.write().await = Some(base_url);
    *state.my_status.write().await = initial_status;
    state.load_encryption_from_db().await.ok();

    let mut ws = state.ws.lock().await;
    *ws = Some(install_socket(&state, login, connection, id, None));
    Ok(())
}

pub async fn disconnect(state: &AppState) -> Result<(), String> {
    let _lifecycle = state.login_lifecycle.lock().await;
    state.login_id.send_replace(0);
    clear_account(state).await;
    Ok(())
}

async fn clear_account(state: &AppState) {
    shutdown_current_session(state).await;
    state.lan_discovery.lock().await.blocked.clear();
    *state.db.write().await = None;
    *state.me.write().await = None;
    *state.server_url.write().await = None;
    state.encryption.write().await.clear();
}

async fn shutdown_current_session(state: &AppState) {
    let old = {
        let mut ws = state.ws.lock().await;
        let old = ws.take();
        state.connection_id.send_replace(None);
        state.close_direct_sessions(|_| true).await;
        old
    };
    let Some(mut session) = old else { return };
    session.p2p_probes.clear();
    drop(session.tx);
    session.reader.abort();
    if time::timeout(Duration::from_millis(500), &mut session.writer)
        .await
        .is_err()
    {
        session.writer.abort();
        let _ = session.writer.await;
    }
    let _ = session.reader.await;
}

async fn authenticate(credentials: &Credentials) -> Result<Authenticated, ConnectError> {
    let handshake = async {
        let mut request = credentials
            .url
            .as_str()
            .into_client_request()
            .map_err(|error| ConnectError::Unavailable(format!("bad ws url: {error}")))?;
        request
            .headers_mut()
            .insert("Authorization", credentials.authorization.clone());
        request
            .headers_mut()
            .insert(P2P_VERSION_HEADER, HeaderValue::from(P2P_VERSION));
        request
            .headers_mut()
            .insert(FILE_STREAM_HEADER, HeaderValue::from_static("1"));
        request
            .headers_mut()
            .insert(OFFLINE_QUEUE_HEADER, HeaderValue::from_static("1"));
        if credentials.turn_enabled {
            request
                .headers_mut()
                .insert(TURN_CAPABILITY_HEADER, HeaderValue::from_static("1"));
        }
        if request.uri().scheme_str() == Some("wss") {
            request
                .headers_mut()
                .insert(TURN_CREDENTIALS_HEADER, HeaderValue::from_static("1"));
        }
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_WS_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_WS_MESSAGE_BYTES));
        let connector = Connector::Rustls(Arc::clone(&credentials.tls));
        let (mut socket, _) = tokio_tungstenite::connect_async_tls_with_config(
            request,
            Some(config),
            false,
            Some(connector),
        )
        .await
        .map_err(|error| match error {
            WebSocketError::Http(response)
                if matches!(
                    response.status(),
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                ) =>
            {
                ConnectError::Rejected
            }
            other => ConnectError::Unavailable(format!("ws connect failed: {other}")),
        })?;
        while let Some(Ok(message)) = socket.next().await {
            match message {
                Message::Text(payload) => {
                    let Ok(ServerMsg::AuthOk {
                        user_id,
                        username,
                        last_seen,
                        p2p_version,
                        file_stream,
                        stun_server,
                        turn_endpoint,
                        turn_credentials,
                    }) = serde_json::from_str(&payload)
                    else {
                        return Err(ConnectError::Unavailable(
                            "Expected server authentication reply".into(),
                        ));
                    };
                    let turn_grant = turn_credentials
                        .filter(|_| matches!(socket.get_ref(), MaybeTlsStream::Rustls(_)));
                    return Ok(Authenticated {
                        socket,
                        user_id,
                        username,
                        last_seen,
                        p2p_version,
                        file_stream,
                        stun_server,
                        turn_endpoint,
                        turn_grant,
                    });
                }
                Message::Ping(data) => {
                    if socket.send(Message::Pong(data)).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        Err(ConnectError::Unavailable(
            "Server disconnected before authentication".into(),
        ))
    };
    time::timeout(HANDSHAKE_TIMEOUT, handshake)
        .await
        .map_err(|_| ConnectError::Unavailable("Server connection timed out".into()))?
}

fn install_socket(
    state: &Arc<AppState>,
    login: Arc<Login>,
    connection: Authenticated,
    id: u64,
    resume_status: Option<UserStatus>,
) -> WsSession {
    let p2p_version = connection
        .p2p_version
        .filter(|&version| version == P2P_VERSION);
    let stun_server = p2p_version.and(connection.stun_server);
    let turn = p2p_version
        .and(connection.turn_endpoint)
        .and_then(|endpoint| {
            TurnAccess::new(
                endpoint,
                connection.turn_grant,
                state.turn_credentials.as_ref(),
            )
        });
    let tcp = connection.socket.get_ref().get_ref();
    let local_ipv4 = tcp
        .local_addr()
        .ok()
        .and_then(|address| match address.ip().to_canonical() {
            IpAddr::V4(ip) if !ip.is_loopback() && !ip.is_unspecified() => Some(ip),
            _ => None,
        });
    let remote = tcp.peer_addr().ok();
    let mut route = RouteMonitor::new(remote);
    let (mut sink, mut source) = connection.socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<ClientMsg>();
    let (pong_tx, mut pong_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (writer_finished, mut writer_done) = oneshot::channel();

    if let Some(status) = resume_status {
        let _ = tx.send(ClientMsg::SetStatus { status });
    }
    let writer = tokio::spawn(async move {
        let mut ping = time::interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
        ping.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            let frame = tokio::select! {
                _ = route.changed() => break,
                Some(payload) = pong_rx.recv() => Message::Pong(payload.into()),
                msg = rx.recv() => {
                    let Some(msg) = msg else { break };
                    let Ok(payload) = serde_json::to_string(&msg) else { continue };
                    Message::Text(payload.into())
                }
                _ = ping.tick() => Message::Ping(Vec::new().into()),
            };
            let send = async {
                if matches!(frame, Message::Ping(_) | Message::Pong(_)) {
                    matches!(
                        time::timeout(SEND_TIMEOUT, sink.send(frame)).await,
                        Ok(Ok(()))
                    )
                } else {
                    sink.send(frame).await.is_ok()
                }
            };
            let sent = tokio::select! {
                _ = route.changed() => false,
                sent = send => sent,
            };
            if !sent {
                break;
            }
        }
        let _ = writer_finished.send(());
        let _ = sink.close().await;
    });

    state.connection_id.send_replace(Some(id));
    let event = if resume_status.is_some() {
        "server-reconnected"
    } else {
        "auth-ok"
    };
    let _ = state.app.emit(
        event,
        json!({
            "session_id": login.id,
            "connection_id": id,
            "user_id": login.user_id,
            "username": login.username,
            "last_seen": connection.last_seen,
            "p2p_version": p2p_version,
        }),
    );

    let mut network = state.reconnect_request.subscribe();
    let reader_state = state.clone();
    let reader = tokio::spawn(async move {
        let mut closed_by_server = false;
        let mut initial_status = resume_status;
        // A dead route may leave the TCP socket open. Require periodic traffic,
        // usually the server's reply to our WebSocket ping.
        loop {
            let message = tokio::select! {
                biased;
                _ = network.changed() => break,
                result = time::timeout(RECEIVE_TIMEOUT, source.next()) => result.ok().flatten(),
                _ = &mut writer_done => break,
            };
            let Some(Ok(message)) = message else { break };
            match message {
                Message::Text(payload) => {
                    if let Ok(msg) = serde_json::from_str::<ServerMsg>(&payload) {
                        // The server queues its initial status before handling
                        // the status we just restored on this connection.
                        if matches!(&msg, ServerMsg::StatusUpdate { user_id, .. } if *user_id == login.user_id)
                            && initial_status.take().is_some()
                        {
                            continue;
                        }
                        closed_by_server = matches!(msg, ServerMsg::Close { .. });
                        handle_server_msg(&reader_state, msg, id, login.id).await;
                        if closed_by_server {
                            break;
                        }
                    }
                }
                Message::Ping(payload) => {
                    let _ = pong_tx.send(payload.to_vec());
                }
                Message::Close(_) => break,
                _ => {}
            }
        }

        let lost = {
            let mut ws = reader_state.ws.lock().await;
            if ws.as_ref().is_some_and(|session| session.id == id) {
                reader_state.connection_id.send_replace(None);
                ws.take()
            } else {
                None
            }
        };
        if let Some(lost) = lost {
            reader_state.files.close_relay(id).await;
            lost.writer.abort();
            drop(lost);
            if !closed_by_server && *reader_state.login_id.borrow() == login.id {
                let _ = reader_state.app.emit(
                    "server-disconnected",
                    json!({
                        "session_id": login.id,
                        "connection_id": id,
                    }),
                );
                reconnect(&reader_state, login, network, remote).await;
            }
        }
    });

    WsSession {
        id,
        tx,
        p2p_ready: p2p_version.is_some(),
        file_stream: connection.file_stream,
        local_ipv4,
        stun_server,
        turn,
        p2p_probes: Default::default(),
        profile_lookups: Default::default(),
        pending_requested: true,
        reader,
        writer,
    }
}

async fn reconnect(
    state: &Arc<AppState>,
    login: Arc<Login>,
    network: watch::Receiver<()>,
    remote: Option<SocketAddr>,
) {
    let Some(result) = wait_for_reconnect(
        &login.credentials,
        login.id,
        state.login_id.subscribe(),
        network,
        RouteMonitor::new(remote),
    )
    .await
    else {
        return;
    };
    let _lifecycle = state.login_lifecycle.lock().await;
    if *state.login_id.borrow() != login.id {
        return;
    }
    match result {
        Ok(connection)
            if connection.user_id == login.user_id && connection.username == login.username =>
        {
            let status = *state.my_status.read().await;
            let mut ws = state.ws.lock().await;
            if ws.is_none() {
                let id = state.ws_counter.fetch_add(1, Ordering::Relaxed);
                *ws = Some(install_socket(state, login, connection, id, Some(status)));
            }
        }
        // A different account on a restarted server must never inherit the
        // previous account's database or direct sessions.
        _ => {
            state.close_direct_sessions(|_| true).await;
            let _ = state.app.emit(
                "session-closed",
                json!({
                    "session_id": login.id,
                    "reason": "sign_in_required",
                }),
            );
        }
    }
}

async fn wait_for_reconnect(
    credentials: &Credentials,
    id: u64,
    mut current: watch::Receiver<u64>,
    mut network: watch::Receiver<()>,
    mut route: RouteMonitor,
) -> Option<Result<Authenticated, ConnectError>> {
    let mut wait = FIRST_RETRY;
    loop {
        if *current.borrow_and_update() != id {
            return None;
        }
        let attempt = async {
            time::sleep(wait).await;
            authenticate(credentials).await
        };
        let result = tokio::select! {
            _ = current.changed() => return None,
            changed = network.changed() => {
                changed.ok()?;
                wait = Duration::ZERO;
                continue;
            }
            _ = route.changed() => {
                wait = Duration::ZERO;
                continue;
            }
            result = attempt => result,
        };
        match result {
            Err(ConnectError::Unavailable(_)) => wait = (wait * 2).clamp(FIRST_RETRY, MAX_RETRY),
            other => return Some(other),
        }
    }
}

fn to_ws_url(base: &str) -> Result<String, String> {
    let trimmed = base.trim().trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        Ok(format!("wss://{rest}/login"))
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        Ok(format!("ws://{rest}/login"))
    } else if trimmed.starts_with("ws://") || trimmed.starts_with("wss://") {
        Ok(format!("{trimmed}/login"))
    } else {
        Err(format!("unsupported scheme in base url: {base}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::handshake::server::Request;

    #[tokio::test]
    async fn wss_checks_certificate_and_hostname_on_login_and_reconnect() {
        let (acceptor, trusted) = crate::tls::tests::test_tls();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let port = address.port();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (tcp, _) = listener.accept().await.unwrap();
                assert!(acceptor.accept(tcp).await.is_err());
            }
            for _ in 0..2 {
                let (tcp, _) = listener.accept().await.unwrap();
                let tls = acceptor.accept(tcp).await.unwrap();
                let mut socket =
                    tokio_tungstenite::accept_hdr_async(tls, |request: &Request, response| {
                        assert_eq!(request.uri().path(), "/login");
                        assert_eq!(request.headers()["authorization"], "test:test");
                        assert_eq!(request.headers()[P2P_VERSION_HEADER], "1");
                        assert_eq!(request.headers()[TURN_CREDENTIALS_HEADER], "1");
                        assert!(!request.headers().contains_key(TURN_CAPABILITY_HEADER));
                        Ok(response)
                    })
                    .await
                    .unwrap();
                let auth = json!({
                    "type": "auth_ok",
                    "user_id": 42,
                    "username": "test",
                    "last_seen": 0,
                    "p2p_version": 1,
                    "stun_server": "192.0.2.1:3478",
                    "turn_endpoint": {"server": "192.0.2.1:3479", "relay_min": 49300, "relay_max": 49331},
                    "turn_credentials": {"username": "issued-test", "password": "test-token", "valid_for_secs": 3600},
                });
                socket
                    .send(Message::Text(auth.to_string().into()))
                    .await
                    .unwrap();
                socket.close(None).await.unwrap();
            }
        });
        let url = to_ws_url(&format!("https://localhost:{port}")).unwrap();
        let mut credentials = Credentials {
            url: url.clone(),
            authorization: HeaderValue::from_static("test:test"),
            turn_enabled: false,
            tls: Arc::clone(crate::tls::client_config()),
        };
        assert!(matches!(
            authenticate(&credentials).await,
            Err(ConnectError::Unavailable(message)) if message.starts_with("ws connect failed")
        ));
        credentials.url = to_ws_url(&format!("https://{address}")).unwrap();
        credentials.tls = Arc::new(trusted);
        assert!(matches!(
            authenticate(&credentials).await,
            Err(ConnectError::Unavailable(message)) if message.starts_with("ws connect failed")
        ));

        credentials.url = url;
        let mut first = authenticate(&credentials)
            .await
            .map_err(ConnectError::message)
            .unwrap();
        assert_eq!(first.user_id, 42);
        assert_eq!(
            first.socket.get_ref().get_ref().peer_addr().unwrap(),
            address
        );
        assert!(matches!(
            first.socket.next().await,
            Some(Ok(Message::Close(_)))
        ));
        let (_login, current) = watch::channel(7);
        let (_network, network) = watch::channel(());
        let reconnected = time::timeout(
            Duration::from_secs(8),
            wait_for_reconnect(
                &credentials,
                7,
                current,
                network,
                RouteMonitor::new(Some(address)),
            ),
        )
        .await
        .unwrap()
        .unwrap()
        .map_err(ConnectError::message)
        .unwrap();
        assert_eq!(reconnected.user_id, first.user_id);
        assert_eq!(reconnected.p2p_version, Some(P2P_VERSION));
        assert_eq!(reconnected.stun_server, first.stun_server);
        let turn = TurnAccess::new(
            reconnected.turn_endpoint.unwrap(),
            reconnected.turn_grant,
            None,
        );
        assert!(turn.is_some());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn reconnect_retries_and_accepts_a_server_without_p2p() {
        let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = reservation.local_addr().unwrap();
        drop(reservation);
        let credentials = Credentials {
            url: format!("ws://{address}/login"),
            authorization: HeaderValue::from_static("test:test"),
            turn_enabled: false,
            tls: Arc::clone(crate::tls::client_config()),
        };
        let (_login, current) = watch::channel(7);
        let (_network, network) = watch::channel(());
        let existing_server_comes_back = async {
            time::sleep(FIRST_RETRY + Duration::from_millis(100)).await;
            let listener = TcpListener::bind(address).await.unwrap();
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket =
                tokio_tungstenite::accept_hdr_async(tcp, |request: &Request, response| {
                    assert!(!request.headers().contains_key(TURN_CREDENTIALS_HEADER));
                    Ok(response)
                })
                .await
                .unwrap();
            socket
                .send(Message::Text(
                    json!({
                        "type": "auth_ok", "user_id": 42, "username": "test", "last_seen": 0,
                        "turn_credentials": {"username": "issued-test", "password": "test-token", "valid_for_secs": 3600},
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            socket
        };
        let (result, _server) = time::timeout(Duration::from_secs(8), async {
            tokio::join!(
                wait_for_reconnect(&credentials, 7, current, network, RouteMonitor::new(None)),
                existing_server_comes_back
            )
        })
        .await
        .unwrap();
        let connection = result.unwrap().map_err(ConnectError::message).unwrap();
        assert_eq!(connection.user_id, 42);
        assert_eq!(connection.p2p_version, None);
        assert!(connection.turn_grant.is_none());
    }

    #[tokio::test]
    async fn restored_network_replaces_a_stalled_handshake() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let credentials = Credentials {
            url: format!("ws://{}/login", listener.local_addr().unwrap()),
            authorization: HeaderValue::from_static("test:test"),
            turn_enabled: false,
            tls: Arc::clone(crate::tls::client_config()),
        };
        let (_login, current) = watch::channel(7);
        let (restored, network) = watch::channel(());
        let server = async {
            let (_stalled, _) = listener.accept().await.unwrap();
            restored.send_replace(());
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let auth = json!({
                "type": "auth_ok",
                "user_id": 42,
                "username": "test",
                "last_seen": 0,
            });
            socket
                .send(Message::Text(auth.to_string().into()))
                .await
                .unwrap();
            socket
        };
        // Finish before the stale socket's eight-second handshake timeout.
        let (result, _socket) = time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                wait_for_reconnect(&credentials, 7, current, network, RouteMonitor::new(None)),
                server
            )
        })
        .await
        .unwrap();
        assert_eq!(
            result
                .unwrap()
                .map_err(ConnectError::message)
                .unwrap()
                .user_id,
            42
        );
    }

    #[tokio::test]
    async fn native_route_change_wakes_reconnect_without_a_window_event() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let credentials = Credentials {
            url: format!("ws://{address}/login"),
            authorization: HeaderValue::from_static("test:test"),
            turn_enabled: false,
            tls: Arc::clone(crate::tls::client_config()),
        };
        let (_login, current) = watch::channel(7);
        let (_window, network) = watch::channel(());
        let mut route = RouteMonitor::new(Some(address));
        assert_eq!(route.source, Some(address.ip()));
        // Simulate the outgoing address changing since the last poll.
        route.source = Some("192.0.2.1".parse().unwrap());
        route.poll.reset_immediately();
        let server = async {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let auth = json!({
                "type": "auth_ok",
                "user_id": 42,
                "username": "test",
                "last_seen": 0,
            });
            socket
                .send(Message::Text(auth.to_string().into()))
                .await
                .unwrap();
            socket
        };

        // A route change makes the attempt run before the normal retry delay.
        let (result, _socket) = time::timeout(Duration::from_millis(750), async {
            tokio::join!(
                wait_for_reconnect(&credentials, 7, current, network, route),
                server
            )
        })
        .await
        .unwrap();
        assert_eq!(
            result
                .unwrap()
                .map_err(ConnectError::message)
                .unwrap()
                .user_id,
            42
        );
    }

    #[tokio::test]
    async fn explicit_logout_cancels_the_reconnect_delay() {
        let credentials = Credentials {
            url: "ws://127.0.0.1:1/login".into(),
            authorization: HeaderValue::from_static("test:test"),
            turn_enabled: false,
            tls: Arc::clone(crate::tls::client_config()),
        };
        let (login, current) = watch::channel(7);
        let (_network, network) = watch::channel(());
        let logout = async {
            time::sleep(Duration::from_millis(25)).await;
            login.send_replace(0);
        };
        let (result, ()) = time::timeout(Duration::from_millis(500), async {
            tokio::join!(
                wait_for_reconnect(&credentials, 7, current, network, RouteMonitor::new(None)),
                logout
            )
        })
        .await
        .unwrap();
        assert!(result.is_none());
    }
}
