use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use tauri::{AppHandle, Emitter};
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock};
use tokio::task::JoinHandle;

use crate::audio::AudioManager;
use crate::crypto::{build_cipher, Cipher, EncryptionConfig, EncryptionMethod};
use crate::db::Database;
use crate::p2p::{DirectRoute, DirectSessions, LanProbe, PeerSignal, TurnAccess, TurnCredentials};
use crate::protocol::{ClientMsg, UserStatus};

/// Per-peer encryption: config + cached cipher.
///
/// Encryption in this app is end-to-end: each chat is its own trust
/// domain with its own key. The server never sees keys and never sees
/// plaintext. There is deliberately no global key.
pub struct EncryptionMap {
    configs: HashMap<i64, EncryptionConfig>,
    ciphers: HashMap<i64, Box<dyn Cipher>>,
}

impl EncryptionMap {
    pub fn new() -> Self {
        Self {
            configs: HashMap::new(),
            ciphers: HashMap::new(),
        }
    }

    pub fn clear(&mut self) {
        self.configs.clear();
        self.ciphers.clear();
    }

    /// Sets the config for `peer_id`. `method = None` removes the entry.
    pub fn set(&mut self, peer_id: i64, config: EncryptionConfig) {
        self.ciphers.remove(&peer_id);
        if config.method == EncryptionMethod::None {
            self.configs.remove(&peer_id);
            return;
        }
        if let Some(c) = build_cipher(config.method, config.secret.as_deref()) {
            self.ciphers.insert(peer_id, c);
        }
        // Keep the config even if the cipher couldn't be built, so the
        // UI can surface "secret is set but invalid" states.
        self.configs.insert(peer_id, config);
    }

    pub fn get_config(&self, peer_id: i64) -> EncryptionConfig {
        self.configs.get(&peer_id).cloned().unwrap_or_default()
    }

    pub fn cipher(&self, peer_id: i64) -> Option<&dyn Cipher> {
        self.ciphers.get(&peer_id).map(|b| b.as_ref())
    }

    pub fn is_encrypted(&self, peer_id: i64) -> bool {
        self.cipher(peer_id).is_some()
    }
}

impl Default for EncryptionMap {
    fn default() -> Self {
        Self::new()
    }
}

type LookupWaiters = HashMap<String, Vec<oneshot::Sender<Option<i64>>>>;

pub struct WsSession {
    pub id: u64,
    pub tx: mpsc::UnboundedSender<ClientMsg>,
    pub p2p_ready: bool,
    pub file_stream: bool,
    pub local_ipv4: Option<Ipv4Addr>,
    pub stun_server: Option<SocketAddrV4>,
    pub turn: Option<TurnAccess>,
    pub p2p_probes: HashMap<DirectRoute, LanProbe>,
    pub profile_lookups: LookupWaiters,
    pub pending_requested: bool,
    pub reader: JoinHandle<()>,
    pub writer: JoinHandle<()>,
}

impl WsSession {
    pub fn cancel_p2p_probes(&mut self, matches_peer: impl Fn(i64) -> bool) {
        self.p2p_probes.retain(|_, probe| !matches_peer(probe.peer));
    }
}

#[derive(Default)]
pub struct LanDiscovery {
    pub session_id: u64,
    pub revision: u64,
    pub task: Option<(i64, JoinHandle<()>)>,
    pub wan_offers: HashMap<DirectRoute, mpsc::Sender<PeerSignal>>,
    pub blocked: HashSet<i64>,
}

impl LanDiscovery {
    pub fn is_current_task(&self) -> bool {
        self.task
            .as_ref()
            .is_some_and(|(_, task)| task.id() == tokio::task::id())
    }

    pub fn cancel(&mut self, matches: impl Fn(i64) -> bool) {
        if self.task.as_ref().is_some_and(|(peer, _)| matches(*peer)) {
            if let Some((_, task)) = self.task.take() {
                task.abort();
                self.wan_offers.clear();
            }
        }
    }
}

/// The currently logged-in user (id + username).
#[derive(Clone)]
pub struct Me {
    pub id: i64,
    pub username: String,
}

pub struct ActiveFileSend {
    pub id: String,
    pub peer: i64,
    pub cancel: watch::Sender<bool>,
}

pub struct AppState {
    pub app: AppHandle,
    pub data_dir: PathBuf,
    /// Native (rodio) audio-message playback. Lives for the whole app so
    /// the OS volume mixer shows this app, never the webview.
    pub audio: AudioManager,
    /// Base URL of the currently-connected server (used to pick DB file).
    pub server_url: RwLock<Option<String>>,
    pub db: RwLock<Option<Arc<Database>>>,
    pub me: RwLock<Option<Me>>,
    pub ws: Mutex<Option<WsSession>>,
    pub lan_discovery: Mutex<LanDiscovery>,
    pub direct_sessions: DirectSessions,
    pub outgoing_file: Mutex<Option<ActiveFileSend>>,
    pub files: crate::file_transfer::Transfers,
    pub turn_credentials: Option<Arc<TurnCredentials>>,
    /// Per-peer encryption state (in memory; persisted in the local DB).
    pub encryption: RwLock<EncryptionMap>,
    pub my_status: RwLock<UserStatus>,
    pub ws_counter: AtomicU64,
    pub login_id: watch::Sender<u64>,
    pub reconnect_request: watch::Sender<()>,
    pub login_lifecycle: Mutex<()>,
    pub connection_id: watch::Sender<Option<u64>>,
}

impl AppState {
    pub fn new(app: AppHandle, data_dir: PathBuf) -> Self {
        let audio = AudioManager::new(app.clone());
        let direct_app = app.clone();
        Self {
            app,
            data_dir,
            audio,
            server_url: RwLock::new(None),
            db: RwLock::new(None),
            me: RwLock::new(None),
            ws: Mutex::new(None),
            lan_discovery: Mutex::default(),
            turn_credentials: TurnCredentials::from_environment().map(Arc::new),
            outgoing_file: Mutex::new(None),
            files: Default::default(),
            direct_sessions: DirectSessions::new(move || {
                let _ = direct_app.emit("direct-peers-changed", ());
            }),
            encryption: RwLock::new(EncryptionMap::new()),
            my_status: RwLock::new(UserStatus::Online),
            ws_counter: AtomicU64::new(1),
            login_id: watch::channel(0).0,
            reconnect_request: watch::channel(()).0,
            login_lifecycle: Mutex::new(()),
            connection_id: watch::channel(None).0,
        }
    }

    pub async fn close_peer_p2p(&self, peer: i64) {
        let mut ws = self.ws.lock().await;
        if let Some(session) = ws.as_mut() {
            session.cancel_p2p_probes(|id| id == peer);
        }
        self.close_direct_sessions(|id| id == peer).await;
    }

    pub async fn close_direct_sessions(&self, matches: impl Fn(i64) -> bool) {
        self.cancel_outgoing_file(&matches).await;
        self.files.close_peers(self, &matches).await;
        let mut discovery = self.lan_discovery.lock().await;
        discovery.cancel(&matches);
        self.direct_sessions.close_matching(matches).await;
    }

    pub async fn cancel_outgoing_file(&self, matches: impl Fn(i64) -> bool) {
        if let Some(active) = self.outgoing_file.lock().await.as_ref() {
            if matches(active.peer) {
                active.cancel.send_replace(true);
            }
        }
    }

    pub async fn active_db(&self) -> Result<Arc<Database>, String> {
        self.db
            .read()
            .await
            .clone()
            .ok_or_else(|| "not logged in".to_string())
    }

    /// Loads every persisted per-peer encryption config from the DB into
    /// memory. Called once after a successful login (the DB is per-user,
    /// per-server, so switching servers/users reloads from scratch).
    pub async fn load_encryption_from_db(&self) -> Result<(), String> {
        let db = self.active_db().await?;
        let rows = db.load_all_encryption().await;
        let mut map = self.encryption.write().await;
        map.clear();
        for (peer_id, method_str, secret) in rows {
            let method = EncryptionMethod::parse(&method_str);
            map.set(peer_id, EncryptionConfig { method, secret });
        }
        Ok(())
    }

    pub async fn encrypt_for_wire(&self, peer_id: i64, plaintext: &str) -> Result<String, String> {
        let map = self.encryption.read().await;
        match map.cipher(peer_id) {
            Some(c) => c
                .encrypt(plaintext)
                .ok_or_else(|| "encryption failed".to_string()),
            None => Ok(plaintext.to_string()),
        }
    }

    pub async fn decode_from_wire(&self, peer_id: i64, wire: &str) -> (String, bool) {
        let map = self.encryption.read().await;
        match map.cipher(peer_id) {
            Some(c) => match c.decrypt(wire) {
                Some(pt) => (pt, true),
                None => (wire.to_string(), false),
            },
            None => (wire.to_string(), false),
        }
    }
}

pub fn theme_path(dir: &Path) -> PathBuf {
    dir.join("theme.json")
}

pub fn read_theme(dir: &Path) -> String {
    let raw = std::fs::read_to_string(theme_path(dir)).unwrap_or_default();
    let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap_or_default();
    let theme = parsed
        .get("theme")
        .and_then(|v| v.as_str())
        .unwrap_or("system");
    if matches!(theme, "system" | "light" | "dark") {
        theme.to_string()
    } else {
        "system".to_string()
    }
}

/// Sanitizes a string so it can be used as a file-name component.
fn sanitize(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// FNV-1a hash of the server URL; used to namespace per-server DB files.
fn server_key(url: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in url.trim().trim_end_matches('/').bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{:016x}", h)
}

/// Path of the per-user, per-server local message database.
pub fn user_db_path(dir: &Path, username: &str, server_url: &str) -> PathBuf {
    let u = sanitize(username);
    let s = server_key(server_url);
    dir.join(format!("{u}_{s}.db"))
}
