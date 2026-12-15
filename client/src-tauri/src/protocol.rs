use std::net::{SocketAddr, SocketAddrV4};

use serde::{Deserialize, Serialize};

pub const FILE_STREAM_HEADER: &str = "x-tochat-file-stream";
pub const MAX_STREAM_MESSAGE_BYTES: usize = 160 * 1024;

pub const P2P_VERSION_HEADER: &str = "x-tochat-p2p-version";
pub const P2P_VERSION: u16 = 1;

pub const TURN_CAPABILITY_HEADER: &str = "x-tochat-turn";
pub const TURN_CREDENTIALS_HEADER: &str = "x-tochat-turn-credentials";
pub const OFFLINE_QUEUE_HEADER: &str = "x-tochat-offline-queue";

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
pub struct TurnEndpoint {
    pub server: SocketAddrV4,
    pub relay_min: u16,
    pub relay_max: u16,
}

impl TurnEndpoint {
    pub fn permits(self, candidate: SocketAddrV4) -> bool {
        candidate.ip() == self.server.ip()
            && candidate.port() != 0
            && (self.relay_min..=self.relay_max).contains(&candidate.port())
    }
}

#[derive(Clone, Deserialize)]
pub struct TurnGrant {
    pub username: String,
    pub password: String,
    pub valid_for_secs: u64,
}

impl std::fmt::Debug for TurnGrant {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TurnGrant")
            .field("valid_for_secs", &self.valid_for_secs)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct P2pSignal {
    pub attempt_id: String,
    pub candidates: Vec<SocketAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secure: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stun_candidate: Option<SocketAddrV4>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_candidate: Option<SocketAddrV4>,
    /// Omitted for an offer. An answer targets the session that sent the offer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<u64>,
}

/// Serde default for flags that must be `true` when absent (older peers).
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    #[default]
    Text,
    Image,
    Audio,
    File,
}

impl MessageKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Image => "image",
            Self::Audio => "audio",
            Self::File => "file",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum UserStatus {
    #[default]
    Online,
    Away,
    Busy,
    Invisible,
}

impl UserStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Online => "online",
            Self::Away => "away",
            Self::Busy => "busy",
            Self::Invisible => "invisible",
        }
    }
    pub fn parse(s: &str) -> Self {
        match s {
            "away" => Self::Away,
            "busy" => Self::Busy,
            "invisible" => Self::Invisible,
            _ => Self::Online,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    pub id: i64,
    pub username: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    P2pSignal {
        to: i64,
        signal: P2pSignal,
    },
    FileStream {
        to: i64,
        reply_to: Option<u64>,
        packet: String,
    },
    Send {
        to: i64,
        id: String,
        ts: i64,
        kind: MessageKind,
        payload: String,
        #[serde(default)]
        encrypted: bool,
    },
    Edit {
        to: i64,
        id: String,
        ts: i64,
        edit_ts: i64,
        kind: MessageKind,
        payload: String,
    },
    SendToSelf {
        id: String,
        ts: i64,
        edit_ts: i64,
        kind: MessageKind,
        payload: String,
    },
    PullHistory {
        from: i64,
        since: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        before: Option<i64>,
    },
    HistoryResponse {
        to: i64,
        messages: Vec<StoredMsg>,
        /// `false` for intermediate parts of a multi-part history reply,
        /// `true` for the final (or only) part.
        done: bool,
    },
    ListPending,
    DeleteAccount {
        password: String,
    },
    SetStatus {
        status: UserStatus,
    },
    LeaveChat {
        peer: i64,
    },
    BlockUser {
        user_id: i64,
    },
    UnblockUser {
        user_id: i64,
    },
    ListBlocked,
    ReadReceipt {
        to: i64,
        up_to_ts: i64,
    },
    AckDelivery {
        queue_id: i64,
    },
    GetProfile {
        username: String,
    },
    SetProfile {
        display_name: Option<String>,
        avatar: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredMsg {
    pub id: String,
    pub from: i64,
    pub to: i64,
    pub ts: i64,
    pub edit_ts: i64,
    #[serde(default)]
    pub kind: MessageKind,
    pub payload: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMsg {
    AuthOk {
        user_id: i64,
        username: String,
        last_seen: i64,
        p2p_version: Option<u16>,
        #[serde(default)]
        file_stream: bool,
        stun_server: Option<SocketAddrV4>,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_endpoint: Option<TurnEndpoint>,
        turn_credentials: Option<TurnGrant>,
    },
    TurnCredentials {
        credentials: TurnGrant,
    },
    P2pSignal {
        from: i64,
        from_session: u64,
        signal: P2pSignal,
    },
    FileStream {
        from: i64,
        from_session: u64,
        packet: String,
    },
    Peers {
        peers: Vec<PeerInfo>,
    },
    PendingChats {
        users: Vec<PeerInfo>,
    },
    PeerOnline {
        user_id: i64,
        status: UserStatus,
    },
    PeerOffline {
        user_id: i64,
    },
    StatusUpdate {
        user_id: i64,
        status: UserStatus,
    },
    Message {
        id: String,
        from: i64,
        ts: i64,
        edit_ts: i64,
        kind: MessageKind,
        payload: String,
        #[serde(default)]
        queue_id: Option<i64>,
    },
    SendRejected {
        id: String,
        to: i64,
        reason: String,
    },
    NoteMessage {
        id: String,
        ts: i64,
        edit_ts: i64,
        kind: MessageKind,
        payload: String,
    },
    PullHistoryRequest {
        from: i64,
        since: i64,
        #[serde(default)]
        limit: Option<u32>,
        #[serde(default)]
        before: Option<i64>,
    },
    HistoryResponse {
        from: i64,
        messages: Vec<StoredMsg>,
        /// `true` when this is the final (or only) part of the reply.
        /// Defaults to `true` for servers that don't send the flag.
        #[serde(default = "default_true")]
        done: bool,
    },
    ReadReceipt {
        from: i64,
        up_to_ts: i64,
    },
    Error {
        msg: String,
    },
    Close {
        reason: String,
    },
    ChatLeft {
        peer: i64,
    },
    Blocked {
        users: Vec<PeerInfo>,
    },
    Profile {
        user_id: i64,
        username: String,
        #[serde(default)]
        display_name: Option<String>,
        #[serde(default)]
        avatar: Option<String>,
    },
}

#[cfg(test)]
mod offline_delivery_compat_tests {
    use super::ServerMsg;

    #[test]
    fn messages_from_older_servers_still_decode_without_queue_ids() {
        let message: ServerMsg = serde_json::from_value(serde_json::json!({
            "type": "message",
            "id": "legacy-id",
            "from": 7,
            "ts": 1,
            "edit_ts": 1,
            "kind": "text",
            "payload": "legacy-payload"
        }))
        .unwrap();
        assert!(matches!(message, ServerMsg::Message { queue_id: None, .. }));
    }
}
